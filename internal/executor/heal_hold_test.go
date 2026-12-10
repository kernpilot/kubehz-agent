package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/kernpilot/kubehz-agent/internal/actions"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

// THE HOLD AFTER A STORM BRAKE. The machines of an outage serve again one by
// one. When the brake ends, the last of them is still NotReady, and its
// unhealthy time is as long as the outage. The pool holds for unhealthyAfter
// (5 minutes in healingDoc) after the end, so that the last machine gets the
// same time as a new failure before it is replaced.

// outagePool is a pool of six machines, pool-a-a to pool-a-f, with the nodes
// w-a to w-f. A ledger that is not nil goes on the MachineDeployment.
func outagePool(ledger *healLedger) *dynamicfake.FakeDynamicClient {
	md := selectorMDWithReplicas("pool-a", 6)
	if ledger != nil {
		md = withLedger(md, *ledger)
	}
	objs := []runtime.Object{md}
	for _, n := range []string{"a", "b", "c", "d", "e", "f"} {
		objs = append(objs, workerMachine("pool-a-"+n, "pool-a", "w-"+n, t0.Add(-2*time.Hour)))
	}
	return fakeDyn(objs...)
}

// poolNodes returns the six nodes of outagePool. A node in down is NotReady
// since the time that down gives, the other nodes are Ready.
func poolNodes(down map[string]time.Time) []*corev1.Node {
	var out []*corev1.Node
	for _, n := range []string{"a", "b", "c", "d", "e", "f"} {
		if since, ok := down[n]; ok {
			out = append(out, notReadyNode("w-"+n, corev1.ConditionFalse, since, false))
			continue
		}
		out = append(out, readyNode("w-"+n))
	}
	return out
}

// theOutage: three nodes of outagePool are down, more than maxUnhealthy 1.
func theOutage() []*corev1.Node {
	return poolNodes(map[string]time.Time{
		"a": t0.Add(-time.Hour), "b": t0.Add(-50 * time.Minute), "c": t0.Add(-40 * time.Minute),
	})
}

// lastDown: the outage is over, but w-a is still NotReady.
func lastDown() []*corev1.Node {
	return poolNodes(map[string]time.Time{"a": t0.Add(-time.Hour)})
}

// newHoldRun builds an executor on dyn that reads the nodes from *nodes. The
// pass it returns runs one pass at t0+at with maxUnhealthy 1.
func newHoldRun(dyn *dynamicfake.FakeDynamicClient, nodes *[]*corev1.Node) (func(at time.Duration), *actions.Store) {
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) { return *nodes, nil }
	doc := healingDoc(4, 1)
	return func(at time.Duration) {
		exec.now = func() time.Time { return t0.Add(at) }
		exec.Reconcile(context.Background(), doc)
	}, store
}

// failMDPatches makes each patch of a MachineDeployment fail while the
// returned flag is true.
func failMDPatches(dyn *dynamicfake.FakeDynamicClient) *bool {
	on := new(bool)
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		if *on {
			return true, nil, errors.New("the apiserver did not answer")
		}
		return false, nil, nil
	})
	return on
}

// conflictMDPatches makes the next *n patches of a MachineDeployment meet a
// conflict, as after an edit by another writer that leaves the heal ledger
// as it is. The pass then reads the pool again (rereadPool).
func conflictMDPatches(dyn *dynamicfake.FakeDynamicClient) *int {
	n := new(int)
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		if *n <= 0 {
			return false, nil, nil
		}
		*n--
		return true, nil, apierrors.NewConflict(mdsGR, "pool-a", errors.New("the object has been modified"))
	})
	return n
}

// wantHold fails the test unless a is the hold of the episode since t0 with
// left of the hold.
func wantHold(t *testing.T, when string, a state.Action, left string) {
	t.Helper()
	if a.Status != state.ActionPending || a.Reason != state.HealStormBrake || a.Since != t0.Format(time.RFC3339) ||
		!strings.Contains(a.Detail, "the storm brake of pool pool-a ended") ||
		!strings.Contains(a.Detail, "next remediation allowed in "+left) {
		t.Errorf("%s: action = %+v, want the hold of the episode since t0 with %s left", when, a, left)
	}
}

// wantHealed fails the test unless pool-a-a was replaced.
func wantHealed(t *testing.T, when string, dyn *dynamicfake.FakeDynamicClient, store *actions.Store) {
	t.Helper()
	if machineExists(t, dyn, "pool-a-a") {
		t.Errorf("%s: pool-a-a was not healed: %+v", when, findAction(t, store, "pool-a-a"))
		return
	}
	if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionDone || a.Reason != state.HealReplaced {
		t.Errorf("%s: action = %+v, want the heal", when, a)
	}
}

// The recovery sequence: the brake ends, the last NotReady machine is not
// healed within unhealthyAfter, and it is healed after it.
func TestHeal_HoldsThePoolAfterTheBrake(t *testing.T) {
	dyn := outagePool(nil)
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)

	pass(0)
	if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionFailed || a.Reason != state.HealStormBrake {
		t.Fatalf("at t0: action = %+v, want the storm brake", a)
	}

	nodes = lastDown()
	pass(10 * time.Minute)
	wantHold(t, "at the end", findAction(t, store, "pool-a-a"), "5m0s")
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.Equal(t0.Add(10*time.Minute)) {
		t.Fatalf("brake = %+v, want the start t0 and the end t0+10m", l.Brake)
	}
	pass(14 * time.Minute)
	wantHold(t, "inside the hold", findAction(t, store, "pool-a-a"), "1m0s")
	if !machineExists(t, dyn, "pool-a-a") {
		t.Fatalf("pool-a-a was healed inside the hold")
	}

	pass(15 * time.Minute)
	wantHealed(t, "after the hold", dyn, store)
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake != nil {
		t.Errorf("the episode stayed in the ledger after the hold: %+v", l.Brake)
	}
}

// A machine that serves again inside the hold is not healed. Its report
// goes, and the record goes when the hold is over.
func TestHeal_MachineThatServesInTheHoldIsNotHealed(t *testing.T) {
	dyn := outagePool(nil)
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)

	pass(0)
	nodes = lastDown()
	pass(10 * time.Minute)
	nodes = poolNodes(nil)
	pass(13 * time.Minute)
	if snap := store.Snapshot(); len(snap) != 0 {
		t.Errorf("reports of a pool that serves = %+v, want none", snap)
	}
	pass(15 * time.Minute)
	if !machineExists(t, dyn, "pool-a-a") {
		t.Errorf("pool-a-a was deleted, but it serves")
	}
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake != nil {
		t.Errorf("the record stayed after the hold: %+v", l.Brake)
	}
}

// A RESTART inside the hold: the ledger holds the end, so the new process
// holds for the rest of the hold, not for nothing and not in full.
func TestHeal_HoldSurvivesARestart(t *testing.T) {
	dyn := outagePool(nil)
	nodes := theOutage()
	pass, _ := newHoldRun(dyn, &nodes)
	pass(0)
	nodes = lastDown()
	pass(10 * time.Minute)

	restarted, store := newHoldRun(dyn, &nodes)
	restarted(12 * time.Minute)
	wantHold(t, "after the restart", findAction(t, store, "pool-a-a"), "3m0s")
	if !machineExists(t, dyn, "pool-a-a") {
		t.Fatalf("pool-a-a was healed inside the hold after a restart")
	}
	restarted(15 * time.Minute)
	wantHealed(t, "after the hold", dyn, store)
}

// The first read of an ended record (a restart, a lease handover) counts
// the time since the end on the wall clock, at most unhealthyAfter. An end
// after now (the clock of the writer was ahead) counts as now.
func TestHeal_HoldFromAStoredEnd(t *testing.T) {
	cases := []struct {
		name   string
		ended  time.Time
		left   string        // "" = no hold
		healAt time.Duration // the hold is over at this time
	}{
		{"the rest of the hold", t0.Add(-2 * time.Minute), "3m0s", 3 * time.Minute},
		{"an end after now counts as now", t0.Add(10 * time.Minute), "5m0s", 5 * time.Minute},
		{"a hold that is over", t0.Add(-time.Hour), "", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			md := withLedger(selectorMDWithReplicas("pool-a", 3), healLedger{Brake: &ledgerBrake{At: t0.Add(-2 * time.Hour), Ended: tc.ended}})
			dyn, nodes := threeMachinePool(md)
			exec, store := newHealExecutor(dyn, nodes)
			doc := healingDoc(4, 1)

			exec.Reconcile(context.Background(), doc)
			if tc.left != "" {
				a := findAction(t, store, "pool-a-1")
				if a.Status != state.ActionPending || a.Reason != state.HealStormBrake ||
					a.Since != t0.Add(-2*time.Hour).Format(time.RFC3339) || !strings.Contains(a.Detail, "allowed in "+tc.left) {
					t.Errorf("action = %+v, want the hold with %s left", a, tc.left)
				}
				if !machineExists(t, dyn, "pool-a-1") {
					t.Fatalf("pool-a-1 was healed inside the hold")
				}
				exec.now = func() time.Time { return t0.Add(tc.healAt) }
				exec.Reconcile(context.Background(), doc)
			}
			if machineExists(t, dyn, "pool-a-1") {
				t.Errorf("pool-a-1 was not healed after the hold: %+v", findAction(t, store, "pool-a-1"))
			}
			if l := ledgerOf(t, dyn, "pool-a"); l.Brake != nil {
				t.Errorf("the record stayed after the hold: %+v", l.Brake)
			}
		})
	}
}

// A BRAKE INSIDE THE HOLD continues the episode: the same since, and no end
// in the ledger. Two nodes that went down during the outage become
// candidates after the end. When they serve again, the hold starts again
// from the new end.
func TestHeal_BrakeInsideTheHoldContinuesTheEpisode(t *testing.T) {
	dyn := outagePool(nil)
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)
	pass(0)

	late := t0.Add(8 * time.Minute)
	nodes = poolNodes(map[string]time.Time{"a": t0.Add(-time.Hour), "d": late, "e": late})
	pass(10 * time.Minute)
	wantHold(t, "at the end", findAction(t, store, "pool-a-a"), "5m0s")

	pass(13 * time.Minute)
	if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionFailed || a.Reason != state.HealStormBrake ||
		a.Since != t0.Format(time.RFC3339) {
		t.Errorf("the brake inside the hold: action = %+v, want the storm brake since t0", a)
	}
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.IsZero() {
		t.Errorf("brake = %+v, want the episode since t0 without an end", l.Brake)
	}

	nodes = lastDown()
	pass(20 * time.Minute)
	wantHold(t, "at the second end", findAction(t, store, "pool-a-a"), "5m0s")
	pass(24 * time.Minute)
	wantHold(t, "inside the second hold", findAction(t, store, "pool-a-a"), "1m0s")
	if !machineExists(t, dyn, "pool-a-a") {
		t.Fatalf("pool-a-a was healed inside the second hold")
	}
	pass(25 * time.Minute)
	wantHealed(t, "after the second hold", dyn, store)
}

// A FAILED WRITE OF THE END: the pool holds anyway, and the hold counts from
// the first end. The ledger gets that end when a write succeeds.
func TestHeal_FailedEndWriteHoldsFromTheFirstEnd(t *testing.T) {
	dyn := outagePool(nil)
	failing := failMDPatches(dyn)
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)
	pass(0)

	*failing = true
	nodes = lastDown()
	pass(10 * time.Minute)
	wantHold(t, "the failed end write", findAction(t, store, "pool-a-a"), "5m0s")
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.Ended.IsZero() {
		t.Fatalf("precondition: the end is stored: %+v", l.Brake)
	}
	pass(12 * time.Minute)
	wantHold(t, "the next failed write", findAction(t, store, "pool-a-a"), "3m0s")

	*failing = false
	pass(14 * time.Minute)
	wantHold(t, "the stored end", findAction(t, store, "pool-a-a"), "1m0s")
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.Ended.Equal(t0.Add(10*time.Minute)) {
		t.Errorf("brake = %+v, want the first end t0+10m", l.Brake)
	}
	if !machineExists(t, dyn, "pool-a-a") {
		t.Fatalf("pool-a-a was healed inside the hold")
	}
	pass(15 * time.Minute)
	wantHealed(t, "after the hold", dyn, store)
}

// AN EPISODE THAT NO WRITE STORED: its end holds the pool too, and the
// record of the end carries the start that the memory held.
func TestHeal_UnstoredEpisodeEndsWithAHold(t *testing.T) {
	dyn := outagePool(nil)
	failing := failMDPatches(dyn)
	*failing = true
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)

	pass(0)
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake != nil {
		t.Fatalf("precondition: the brake is stored: %+v", l.Brake)
	}
	nodes = lastDown()
	pass(10 * time.Minute)
	wantHold(t, "the end of an unstored episode", findAction(t, store, "pool-a-a"), "5m0s")

	*failing = false
	pass(12 * time.Minute)
	wantHold(t, "the stored end", findAction(t, store, "pool-a-a"), "3m0s")
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.Equal(t0.Add(10*time.Minute)) {
		t.Errorf("brake = %+v, want the start t0 and the end t0+10m", l.Brake)
	}
	pass(15 * time.Minute)
	wantHealed(t, "after the hold", dyn, store)
}

// A LATER END OF THE SAME EPISODE (another writer saw a brake inside the
// hold and its end) starts the hold again from that end.
func TestHeal_ALaterEndOfTheEpisodeHoldsAgain(t *testing.T) {
	start := t0.Add(-2 * time.Hour)
	md := withLedger(selectorMDWithReplicas("pool-a", 3), healLedger{Brake: &ledgerBrake{At: start, Ended: t0.Add(-4 * time.Minute)}})
	dyn, nodes := threeMachinePool(md)
	exec, store := newHealExecutor(dyn, nodes)
	doc := healingDoc(4, 1)

	exec.Reconcile(context.Background(), doc)
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealStormBrake || !strings.Contains(a.Detail, "allowed in 1m0s") {
		t.Fatalf("at t0: action = %+v, want the hold with 1m0s left", a)
	}

	obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
	if err != nil {
		t.Fatal(err)
	}
	later := withLedger(obj.(*unstructured.Unstructured).DeepCopy(), healLedger{Brake: &ledgerBrake{At: start, Ended: t0.Add(time.Minute)}})
	if err := dyn.Tracker().Update(MachineDeploymentGVR, later, ns); err != nil {
		t.Fatal(err)
	}
	exec.now = func() time.Time { return t0.Add(2 * time.Minute) }
	exec.Reconcile(context.Background(), doc)
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealStormBrake || !strings.Contains(a.Detail, "allowed in 4m0s") {
		t.Errorf("after the later end: action = %+v, want the hold with 4m0s left", a)
	}
	if !machineExists(t, dyn, "pool-a-1") {
		t.Errorf("pool-a-1 was healed inside the hold of the later end")
	}
}

// A NEW EPISODE AFTER THE HOLD whose start no write stored keeps that start
// on the next passes. The record of the old episode does not give it back
// its old since.
func TestHeal_NewEpisodeAfterTheHoldKeepsItsSince(t *testing.T) {
	old := t0.Add(-2 * time.Hour)
	dyn := outagePool(&healLedger{Brake: &ledgerBrake{At: old, Ended: t0.Add(-time.Hour)}})
	failing := failMDPatches(dyn)
	*failing = true
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)
	since := t0.Format(time.RFC3339)

	pass(0)
	if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != since {
		t.Fatalf("at t0: action = %+v, want a new episode since t0", a)
	}
	pass(5 * time.Minute)
	if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != since {
		t.Errorf("at +5m: action = %+v, want the same since t0", a)
	}
	*failing = false
	pass(10 * time.Minute)
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.IsZero() {
		t.Errorf("brake = %+v, want the new episode since t0", l.Brake)
	}
}

// A BRAKE INSIDE THE HOLD THAT NO WRITE STORED: the episode goes on in this
// process, and its second end starts a new hold, also while the ledger still
// holds the first end.
func TestHeal_UnstoredBrakeInsideTheHoldEndsWithAHold(t *testing.T) {
	dyn := outagePool(nil)
	failing := failMDPatches(dyn)
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)
	pass(0)
	late := t0.Add(8 * time.Minute)
	nodes = poolNodes(map[string]time.Time{"a": t0.Add(-time.Hour), "d": late, "e": late})
	pass(10 * time.Minute)

	*failing = true
	pass(13 * time.Minute)
	pass(20 * time.Minute)
	if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionFailed || a.Reason != state.HealStormBrake ||
		a.Since != t0.Format(time.RFC3339) {
		t.Errorf("the brake after the first hold: action = %+v, want the episode since t0", a)
	}

	nodes = lastDown()
	pass(25 * time.Minute)
	wantHold(t, "the second end", findAction(t, store, "pool-a-a"), "5m0s")
	*failing = false
	pass(27 * time.Minute)
	wantHold(t, "the stored second end", findAction(t, store, "pool-a-a"), "3m0s")
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.Equal(t0.Add(25*time.Minute)) {
		t.Errorf("brake = %+v, want the start t0 and the second end t0+25m", l.Brake)
	}
	if !machineExists(t, dyn, "pool-a-a") {
		t.Fatalf("pool-a-a was healed inside the second hold")
	}
	pass(30 * time.Minute)
	wantHealed(t, "after the second hold", dyn, store)
}

// The ledger value: an ongoing episode writes no end, the value that an
// agent without the hold writes. An end reads back.
func TestHealLedger_BrakeEndInTheValue(t *testing.T) {
	ongoing, err := json.Marshal(healLedger{V: healLedgerVersion, Brake: &ledgerBrake{At: t0}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"v":1,"brake":{"at":"2026-07-06T12:00:00Z"}}`; string(ongoing) != want {
		t.Errorf("an ongoing episode = %s, want %s", ongoing, want)
	}
	raw, err := json.Marshal(healLedger{V: healLedgerVersion, Brake: &ledgerBrake{At: t0, Ended: t0.Add(time.Minute)}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"v":1,"brake":{"at":"2026-07-06T12:00:00Z","ended":"2026-07-06T12:01:00Z"}}`; string(raw) != want {
		t.Errorf("an ended episode = %s, want %s", raw, want)
	}
	var back healLedger
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.Brake == nil || !back.Brake.At.Equal(t0) || !back.Brake.Ended.Equal(t0.Add(time.Minute)) {
		t.Errorf("read back = %+v from %s, want the start t0 and the end t0+1m", back.Brake, raw)
	}
}

// A BRAKE INSIDE THE HOLD WHOSE WRITE MEETS A CONFLICT: the ledger as read
// still holds the first end. The episode goes on in this process, and its
// second end starts a new hold. With two conflicts the write of the second
// end meets one too, and the next pass stores the end of the pass before.
func TestHeal_ConflictOnABrakeInsideTheHold(t *testing.T) {
	for _, conflicts := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d conflicts", conflicts), func(t *testing.T) {
			dyn := outagePool(nil)
			conflicting := conflictMDPatches(dyn)
			nodes := theOutage()
			pass, store := newHoldRun(dyn, &nodes)
			pass(0)
			nodes = lastDown()
			pass(10 * time.Minute)
			late := t0.Add(7 * time.Minute)
			nodes = poolNodes(map[string]time.Time{"a": t0.Add(-time.Hour), "d": late, "e": late})
			*conflicting = conflicts
			pass(13 * time.Minute)
			if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionFailed || a.Reason != state.HealStormBrake ||
				a.Since != t0.Format(time.RFC3339) {
				t.Errorf("the brake inside the hold: action = %+v, want the episode since t0", a)
			}

			nodes = lastDown()
			pass(14 * time.Minute)
			wantHold(t, "the second end", findAction(t, store, "pool-a-a"), "5m0s")
			pass(15 * time.Minute)
			wantHold(t, "after the second end", findAction(t, store, "pool-a-a"), "4m0s")
			if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.Equal(t0.Add(14*time.Minute)) {
				t.Errorf("brake = %+v, want the start t0 and the second end t0+14m", l.Brake)
			}
			pass(18 * time.Minute)
			wantHold(t, "inside the second hold", findAction(t, store, "pool-a-a"), "1m0s")
			if !machineExists(t, dyn, "pool-a-a") {
				t.Fatalf("pool-a-a was healed inside the second hold")
			}
			pass(19 * time.Minute)
			wantHealed(t, "after the second hold", dyn, store)
		})
	}
}

// A NEW EPISODE OVER A RECORD AFTER ITS HOLD, while the writes do not store:
// the ledger as read still holds the record of the old episode. The new
// episode keeps its since on each pass, and its end holds the pool.
func TestHeal_NewEpisodeOverAnOldRecordHolds(t *testing.T) {
	faults := []struct {
		name  string
		start func(*dynamicfake.FakeDynamicClient) (stop func())
	}{
		{"a failed write", func(dyn *dynamicfake.FakeDynamicClient) func() {
			on := failMDPatches(dyn)
			*on = true
			return func() { *on = false }
		}},
		{"a conflict", func(dyn *dynamicfake.FakeDynamicClient) func() {
			n := conflictMDPatches(dyn)
			*n = 1 << 20
			return func() { *n = 0 }
		}},
	}
	for _, f := range faults {
		t.Run(f.name, func(t *testing.T) {
			dyn := outagePool(&healLedger{Brake: &ledgerBrake{At: t0.Add(-2 * time.Hour), Ended: t0.Add(-time.Hour)}})
			stop := f.start(dyn)
			nodes := theOutage()
			pass, store := newHoldRun(dyn, &nodes)
			since := t0.Format(time.RFC3339)

			pass(0)
			if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionFailed || a.Reason != state.HealStormBrake || a.Since != since {
				t.Fatalf("at t0: action = %+v, want a new episode since t0", a)
			}
			nodes = lastDown()
			pass(10 * time.Minute)
			wantHold(t, "the end of the new episode", findAction(t, store, "pool-a-a"), "5m0s")

			stop()
			pass(12 * time.Minute)
			wantHold(t, "the stored end", findAction(t, store, "pool-a-a"), "3m0s")
			if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.Equal(t0.Add(10*time.Minute)) {
				t.Errorf("brake = %+v, want the start t0 and the end t0+10m", l.Brake)
			}
			if !machineExists(t, dyn, "pool-a-a") {
				t.Fatalf("pool-a-a was healed inside the hold")
			}
			pass(15 * time.Minute)
			wantHealed(t, "after the hold", dyn, store)
		})
	}
}

// WRITES THAT NEVER STORE (no patch right, for example): the held start goes
// when the hold is over, so a later outage is a new episode with a since of
// its own. A heal still needs its ledger write first.
func TestHeal_HeldStartGoesAfterTheHold(t *testing.T) {
	dyn := outagePool(nil)
	failing := failMDPatches(dyn)
	*failing = true
	nodes := theOutage()
	pass, store := newHoldRun(dyn, &nodes)

	pass(0)
	nodes = lastDown()
	pass(10 * time.Minute)
	wantHold(t, "the end", findAction(t, store, "pool-a-a"), "5m0s")
	pass(15 * time.Minute)
	if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealLedger || !machineExists(t, dyn, "pool-a-a") {
		t.Errorf("after the hold: action = %+v, want the refusal of a heal that the ledger cannot record", a)
	}

	late := t0.Add(14 * time.Minute)
	nodes = poolNodes(map[string]time.Time{"a": t0.Add(-time.Hour), "b": late, "c": late})
	pass(20 * time.Minute)
	if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionFailed || a.Reason != state.HealStormBrake ||
		a.Since != t0.Add(20*time.Minute).Format(time.RFC3339) {
		t.Errorf("a later outage: action = %+v, want a new episode since t0+20m", a)
	}
}

// otherReplicaStores makes the first patch of a MachineDeployment meet a
// conflict: another agent replica stored the start of an episode at at.
func otherReplicaStores(dyn *dynamicfake.FakeDynamicClient, at time.Time) {
	done := false
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		if done {
			return false, nil, nil
		}
		done = true
		obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
		if err != nil {
			return true, nil, err
		}
		other := withLedger(obj.(*unstructured.Unstructured).DeepCopy(), healLedger{Brake: &ledgerBrake{At: at}})
		if err := dyn.Tracker().Update(MachineDeploymentGVR, other, ns); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(mdsGR, "pool-a", errors.New("the object has been modified"))
	})
}

// TWO REPLICAS: another replica stores the start of the episode first, and
// the brake write of this process meets a conflict. The stored start wins:
// the end of the episode carries it, and the held start of this process
// goes on the next pass that sees the stored episode.
func TestHeal_StoredStartOfAnotherReplicaWins(t *testing.T) {
	other := t0.Add(-5 * time.Minute)
	start := func(t *testing.T) (*dynamicfake.FakeDynamicClient, *[]*corev1.Node, func(time.Duration), *actions.Store) {
		t.Helper()
		dyn := outagePool(nil)
		otherReplicaStores(dyn, other)
		nodes := theOutage()
		pass, store := newHoldRun(dyn, &nodes)
		pass(0)
		if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != t0.Format(time.RFC3339) {
			t.Fatalf("at t0: action = %+v, want the episode that this pass started", a)
		}
		return dyn, &nodes, pass, store
	}
	wantStoredHold := func(t *testing.T, dyn *dynamicfake.FakeDynamicClient, store *actions.Store) {
		t.Helper()
		if a := findAction(t, store, "pool-a-a"); a.Status != state.ActionPending || a.Reason != state.HealStormBrake ||
			a.Since != other.Format(time.RFC3339) || !strings.Contains(a.Detail, "next remediation allowed in 5m0s") {
			t.Errorf("the end: action = %+v, want the hold of the stored episode", a)
		}
		if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(other) || !l.Brake.Ended.Equal(t0.Add(2*time.Minute)) {
			t.Errorf("brake = %+v, want the stored start and the end t0+2m", l.Brake)
		}
	}

	t.Run("the brake ends on the next pass", func(t *testing.T) {
		dyn, nodes, pass, store := start(t)
		*nodes = lastDown()
		pass(2 * time.Minute)
		wantStoredHold(t, dyn, store)
	})
	t.Run("the brake goes on, then ends", func(t *testing.T) {
		dyn, nodes, pass, store := start(t)
		pass(time.Minute)
		if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != other.Format(time.RFC3339) {
			t.Errorf("at +1m: action = %+v, want the stored episode", a)
		}
		*nodes = lastDown()
		pass(2 * time.Minute)
		wantStoredHold(t, dyn, store)
	})
	t.Run("a user removes the ledger during the brake", func(t *testing.T) {
		dyn, _, pass, store := start(t)
		pass(time.Minute)
		obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
		if err != nil {
			t.Fatal(err)
		}
		reset := obj.(*unstructured.Unstructured).DeepCopy()
		ann := reset.GetAnnotations()
		delete(ann, HealLedgerAnnotation)
		reset.SetAnnotations(ann)
		if err := dyn.Tracker().Update(MachineDeploymentGVR, reset, ns); err != nil {
			t.Fatal(err)
		}
		pass(2 * time.Minute)
		if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != t0.Add(2*time.Minute).Format(time.RFC3339) {
			t.Errorf("after the reset: action = %+v, want a new episode since t0+2m", a)
		}
	})
}
