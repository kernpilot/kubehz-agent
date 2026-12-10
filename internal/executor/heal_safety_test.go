package executor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/kernpilot/kubehz-agent/internal/machines"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

var (
	machinesGR = schema.GroupResource{Group: "cluster.k8s.io", Resource: "machines"}
	mdsGR      = schema.GroupResource{Group: "cluster.k8s.io", Resource: "machinedeployments"}
)

// strictPatches makes the fake apiserver check the resourceVersion of a
// MachineDeployment patch, as the apiserver does: a patch with another
// version is refused with a conflict, and a patch that applies moves the
// version on and returns the object. The patches of the agent here set or
// remove the heal ledger annotation.
func strictPatches(dyn *dynamicfake.FakeDynamicClient) {
	dyn.PrependReactor("patch", "machinedeployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pa := action.(k8stesting.PatchAction)
		var patch struct {
			Metadata struct {
				ResourceVersion string             `json:"resourceVersion"`
				Annotations     map[string]*string `json:"annotations"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(pa.GetPatch(), &patch); err != nil {
			return true, nil, err
		}
		obj, err := dyn.Tracker().Get(MachineDeploymentGVR, pa.GetNamespace(), pa.GetName())
		if err != nil {
			return true, nil, err
		}
		u := obj.(*unstructured.Unstructured).DeepCopy()
		if patch.Metadata.ResourceVersion != u.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(mdsGR, pa.GetName(), errors.New("the object has been modified"))
		}
		ann := u.GetAnnotations()
		if ann == nil {
			ann = map[string]string{}
		}
		for k, v := range patch.Metadata.Annotations {
			if v == nil {
				delete(ann, k)
			} else {
				ann[k] = *v
			}
		}
		u.SetAnnotations(ann)
		rv, err := strconv.Atoi(u.GetResourceVersion())
		if err != nil {
			return true, nil, err
		}
		u.SetResourceVersion(strconv.Itoa(rv + 1))
		if err := dyn.Tracker().Update(MachineDeploymentGVR, u, pa.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, u, nil
	})
}

// threeMachinePool is a pool of three serving slots whose first node is
// NotReady for 30 minutes: one heal candidate inside the fraction cap.
func threeMachinePool(md *unstructured.Unstructured) (*dynamicfake.FakeDynamicClient, []*corev1.Node) {
	dyn := fakeDyn(md,
		workerMachine("pool-a-1", "pool-a", "w-1", t0.Add(-time.Hour)),
		workerMachine("pool-a-2", "pool-a", "w-2", t0.Add(-time.Hour)),
		workerMachine("pool-a-3", "pool-a", "w-3", t0.Add(-time.Hour)))
	return dyn, []*corev1.Node{
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		readyNode("w-2"), readyNode("w-3"),
	}
}

// A DELETE WITH AN UNKNOWN RESULT (a timeout, a dropped connection, a 5xx)
// can have deleted the Machine. The heal stays in the ledger and counts
// (cooldown, budget), the unwedge follows the Machine, and the pass halts
// (the candidate of pool-b queues). The next pass does not delete again at
// once.
func TestHeal_UncertainDeleteKeepsTheHeal(t *testing.T) {
	for name, derr := range map[string]error{
		"timeout":             apierrors.NewTimeoutError("the request did not complete in time", 0),
		"internal error":      apierrors.NewInternalError(errors.New("the admission webhook did not answer")),
		"service unavailable": apierrors.NewServiceUnavailable("the apiserver is shutting down"),
		"dropped connection":  errors.New("read tcp: connection reset by peer"),
		// A proxy or a gateway answered, not the apiserver: the status code
		// is no refusal of the apiserver.
		"proxy forbidden": apierrors.NewGenericServerResponse(http.StatusForbidden, "delete", machinesGR, "pool-a-1",
			"<html>denied by the proxy</html>", 0, true),
		"proxy too many requests": apierrors.NewGenericServerResponse(http.StatusTooManyRequests, "delete", machinesGR, "pool-a-1",
			"<html>slow down</html>", 0, true),
	} {
		t.Run(name, func(t *testing.T) {
			dyn, nodes := threeMachinePool(selectorMDWithReplicas("pool-a", 3))
			for _, obj := range []runtime.Object{
				selectorMDWithReplicas("pool-b", 3),
				workerMachine("pool-b-1", "pool-b", "b-1", t0.Add(-time.Hour)),
				workerMachine("pool-b-2", "pool-b", "b-2", t0.Add(-time.Hour)),
				workerMachine("pool-b-3", "pool-b", "b-3", t0.Add(-time.Hour)),
			} {
				if err := dyn.Tracker().Add(obj); err != nil {
					t.Fatal(err)
				}
			}
			nodes = append(nodes, notReadyNode("b-1", corev1.ConditionFalse, t0.Add(-20*time.Minute), false),
				readyNode("b-2"), readyNode("b-3"))
			dyn.PrependReactor("delete", "machines", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, derr
			})
			exec, store := newHealExecutor(dyn, nodes)

			exec.Reconcile(context.Background(), healingDoc(4, 1))

			if b := findAction(t, store, "pool-b-1"); b.Status != state.ActionPending || b.Reason != state.HealQueued {
				t.Errorf("pool-b-1 = %+v, want queued behind the unknown result", b)
			}
			a := findAction(t, store, "pool-a-1")
			if a.Status != state.ActionFailed || a.Reason != state.HealDeleteFailed ||
				!strings.Contains(a.Detail, "delete result unknown") ||
				!strings.Contains(a.Detail, "the heal stays in the ledger and counts") {
				t.Errorf("action = %+v, want the unknown delete result", a)
			}
			if l := ledgerOf(t, dyn, "pool-a"); len(l.Heals) != 1 || l.Heals[0].Machine != "pool-a-1" || !l.Heals[0].At.Equal(t0) {
				t.Errorf("the heal of a delete with an unknown result left the ledger: %+v", l)
			}
			if exec.healDeleted["pool-a-1"] == nil {
				t.Errorf("the unwedge does not follow a machine that the apiserver can have deleted")
			}
			if got := exec.ownHeals["pool-a"]; len(got) != 1 || !got[0].Equal(t0) {
				t.Errorf("own heals = %v, want the heal at t0", got)
			}

			exec.now = func() time.Time { return t0.Add(5 * time.Minute) }
			exec.Reconcile(context.Background(), healingDoc(4, 1))
			if a := findAction(t, store, "pool-a-1"); a.Status != state.ActionPending || a.Reason != state.HealCooldown ||
				!strings.Contains(a.Detail, "allowed in 10m0s") {
				t.Errorf("next pass: action = %+v, want the cooldown of the counted heal", a)
			}
			if a := findAction(t, store, "pool-a-1"); a.Status != state.ActionPending || a.Reason != state.HealCooldown {
				t.Errorf("next pass: pool-a-1 = %+v, want the cooldown", a)
			}
			if n := deleteCount(dyn); n != 2 {
				t.Errorf("%d deletes, want 2 (pool-a-1 once, then pool-b-1 once): pool-a-1 was deleted again inside the cooldown", n)
			}
		})
	}
}

// A REFUSED DELETE: the apiserver answered and did not delete the Machine.
// The heal comes out of the ledger again: it uses no budget. The fake
// apiserver checks the resourceVersion, so the removal must carry the
// version that the write of the heal returned.
func TestHeal_RefusedDeleteRollsTheHealBack(t *testing.T) {
	for name, derr := range map[string]error{
		"forbidden":            apierrors.NewForbidden(machinesGR, "pool-a-1", errors.New("no delete verb")),
		"unauthorized":         apierrors.NewUnauthorized("the token expired"),
		"bad request":          apierrors.NewBadRequest("the request is not valid"),
		"invalid":              apierrors.NewInvalid(schema.GroupKind{Group: "cluster.k8s.io", Kind: "Machine"}, "pool-a-1", nil),
		"conflict":             apierrors.NewConflict(machinesGR, "pool-a-1", errors.New("the object has been modified")),
		"too many requests":    apierrors.NewTooManyRequests("the apiserver is busy", 1),
		"method not supported": apierrors.NewMethodNotSupported(machinesGR, "delete"),
	} {
		t.Run(name, func(t *testing.T) {
			md := selectorMDWithReplicas("pool-a", 3)
			md.SetResourceVersion("5")
			dyn, nodes := threeMachinePool(md)
			strictPatches(dyn)
			dyn.PrependReactor("delete", "machines", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, derr
			})
			exec, store := newHealExecutor(dyn, nodes)

			exec.Reconcile(context.Background(), healingDoc(4, 1))

			if n := patchCount(dyn); n != 2 {
				t.Errorf("%d patches, want 2 (the heal, then its removal)", n)
			}
			a := findAction(t, store, "pool-a-1")
			if a.Status != state.ActionFailed || a.Reason != state.HealDeleteFailed || !strings.Contains(a.Detail, "delete failed") {
				t.Errorf("action = %+v, want the refused delete", a)
			}
			if l := ledgerOf(t, dyn, "pool-a"); len(l.Heals) != 0 {
				t.Errorf("the ledger keeps the heal of a refused delete: %+v", l)
			}
			if exec.healDeleted["pool-a-1"] != nil || len(exec.ownHeals["pool-a"]) != 0 {
				t.Errorf("a refused delete counts as a heal: tracked %v, own heals %v",
					exec.healDeleted["pool-a-1"], exec.ownHeals["pool-a"])
			}
		})
	}
}

// TWO WRITERS: every ledger write carries the resourceVersion of the listed
// MachineDeployment. When another agent replica healed in the pool since this
// pass listed it, the write is refused with a conflict. The pass reads the
// pool again, deletes nothing and keeps the other replica's heals; the next
// pass counts them against the budget. The precondition comes from the
// object the pass listed, not from a constant.
func TestHeal_LedgerWriteConflictKeepsTheOtherWriter(t *testing.T) {
	ctx := context.Background()
	md := selectorMDWithReplicas("pool-a", 3)
	md.SetResourceVersion("7")
	dyn, nodes := threeMachinePool(md)
	var patches []string
	conflicted := false
	dyn.PrependReactor("patch", "machinedeployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patches = append(patches, string(action.(k8stesting.PatchAction).GetPatch()))
		if conflicted {
			return false, nil, nil
		}
		conflicted = true
		obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
		if err != nil {
			return true, nil, err
		}
		other := withLedger(obj.(*unstructured.Unstructured).DeepCopy(), healLedger{Heals: []ledgerHeal{
			{Machine: "pool-a-x", At: t0.Add(-2 * time.Minute)},
			{Machine: "pool-a-y", At: t0.Add(-time.Minute)},
		}})
		other.SetResourceVersion("8")
		if err := dyn.Tracker().Update(MachineDeploymentGVR, other, ns); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(mdsGR, "pool-a", errors.New("the object has been modified"))
	})
	exec, store := newHealExecutor(dyn, nodes)
	doc := healingDoc(4, 1)

	exec.Reconcile(ctx, doc)

	if len(patches) != 1 || !strings.Contains(patches[0], `"resourceVersion":"7"`) {
		t.Fatalf("patches = %q, want one write with the listed resourceVersion 7", patches)
	}
	if !machineExists(t, dyn, "pool-a-1") || deleteCount(dyn) != 0 {
		t.Fatalf("a machine was deleted although its heal was not recorded")
	}
	a := findAction(t, store, "pool-a-1")
	if a.Status != state.ActionFailed || a.Reason != state.HealLedger ||
		!strings.Contains(a.Detail, "the MachineDeployment changed since this pass read it") {
		t.Errorf("action = %+v, want the ledger refusal after the conflict", a)
	}
	if l := ledgerOf(t, dyn, "pool-a"); len(l.Heals) != 2 || l.Heals[0].Machine != "pool-a-x" || l.Heals[1].Machine != "pool-a-y" {
		t.Fatalf("the heals of the other writer are lost: %+v", l)
	}

	// The next pass counts the other replica's heals: the pool budget is used up.
	exec.now = func() time.Time { return t0.Add(time.Minute) }
	exec.Reconcile(ctx, doc)
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealBudget ||
		a.Since != t0.Add(-time.Minute).UTC().Format(time.RFC3339) {
		t.Errorf("next pass: action = %+v, want the budget pause of the other writer's heals", a)
	}
	if deleteCount(dyn) != 0 {
		t.Fatalf("a third heal inside one hour across two writers")
	}

	// An hour on, the heal goes through, and its write carries the
	// resourceVersion that this pass listed.
	exec.now = func() time.Time { return t0.Add(61 * time.Minute) }
	exec.Reconcile(ctx, doc)
	if len(patches) != 2 || !strings.Contains(patches[1], `"resourceVersion":"8"`) {
		t.Fatalf("patches = %q, want a second write with the listed resourceVersion 8", patches)
	}
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("the heal did not happen after the budget had room again")
	}
	if l := ledgerOf(t, dyn, "pool-a"); len(l.Heals) != 3 {
		t.Errorf("ledger = %+v, want the two heals of the other writer and this one", l)
	}
}

// A conflict on a state change: the pass reads the state of the other writer
// and decides on it. Here the brake write of this pass meets a freeze that
// another replica stored: the pool reports the freeze.
func TestHeal_LedgerConflictReadsTheOtherWritersState(t *testing.T) {
	ctx := context.Background()
	md := selectorMDWithReplicas("pool-a", 6)
	md.SetResourceVersion("3")
	objs := []runtime.Object{md}
	var nodes []*corev1.Node
	for i := 0; i < 6; i++ {
		name := string(rune('a' + i))
		objs = append(objs, workerMachine("pool-a-"+name, "pool-a", "w-"+name, t0.Add(-2*time.Hour)))
		if i < 3 {
			nodes = append(nodes, notReadyNode("w-"+name, corev1.ConditionFalse, t0.Add(-time.Duration(60-10*i)*time.Minute), false))
			continue
		}
		nodes = append(nodes, readyNode("w-"+name))
	}
	dyn := fakeDyn(objs...)
	frozenAt := t0.Add(-5 * time.Minute)
	dyn.PrependReactor("patch", "machinedeployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
		obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
		if err != nil {
			return true, nil, err
		}
		other := obj.(*unstructured.Unstructured).DeepCopy()
		if other.GetResourceVersion() != "3" {
			return false, nil, nil
		}
		other = withLedger(other, healLedger{Frozen: &ledgerFreeze{At: frozenAt, Machine: "pool-a-z", Reason: "replacement pool-a-z did not join"}})
		other.SetResourceVersion("4")
		if err := dyn.Tracker().Update(MachineDeploymentGVR, other, ns); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(mdsGR, "pool-a", errors.New("the object has been modified"))
	})
	exec, store := newHealExecutor(dyn, nodes)

	exec.Reconcile(ctx, healingDoc(4, 1))

	if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealFrozen || a.Since != frozenAt.UTC().Format(time.RFC3339) {
		t.Errorf("action = %+v, want the freeze of the other writer", a)
	}
	if deleteCount(dyn) != 0 {
		t.Errorf("a machine of a frozen pool was deleted")
	}
}

// A conflict in the middle of a pass: the end of a storm-brake episode meets
// an edit of the MachineDeployment. The roll state and the counts of the
// pass come from its first list, so the pass deletes nothing in the pool.
// The next pass stores the end, and the first pass after the hold heals.
func TestHeal_ConflictMidPassHealsNothingMoreInThePool(t *testing.T) {
	ctx := context.Background()
	md := withLedger(selectorMDWithReplicas("pool-a", 3), healLedger{Brake: &ledgerBrake{At: t0.Add(-30 * time.Minute)}})
	md.SetResourceVersion("3")
	dyn, nodes := threeMachinePool(md)
	conflicted := false
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		if conflicted {
			return false, nil, nil
		}
		conflicted = true
		obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
		if err != nil {
			return true, nil, err
		}
		edited := obj.(*unstructured.Unstructured).DeepCopy()
		edited.SetResourceVersion("4")
		if err := dyn.Tracker().Update(MachineDeploymentGVR, edited, ns); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(mdsGR, "pool-a", errors.New("the object has been modified"))
	})
	exec, store := newHealExecutor(dyn, nodes)
	doc := healingDoc(4, 1)

	exec.Reconcile(ctx, doc)

	if !machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("a machine was deleted in a pool that changed during the pass")
	}
	if a := findAction(t, store, "pool-a-1"); a.Status != state.ActionPending || a.Reason != state.HealLedger ||
		!strings.Contains(a.Detail, "MachineDeployment pool-a changed during this pass") {
		t.Errorf("action = %+v, want the wait for the next pass", a)
	}

	exec.now = func() time.Time { return t0.Add(time.Minute) }
	exec.Reconcile(ctx, doc)
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.Ended.Equal(t0.Add(time.Minute)) {
		t.Errorf("the end of the brake episode is not stored: %+v", l.Brake)
	}
	if !machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("pool-a-1 was healed inside the hold after the brake")
	}

	exec.now = func() time.Time { return t0.Add(6 * time.Minute) }
	exec.Reconcile(ctx, doc)
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("the first pass after the hold did not heal")
	}
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake != nil {
		t.Errorf("the record stayed after the hold: %+v", l.Brake)
	}
}

// CLOCKS: a heal time after now (an agent with a clock ahead wrote it, or
// this clock stepped back) counts as now, and an old heal drops out. The
// freeze and brake times (the since of an event, and the end of a brake)
// stay.
func TestHealLedger_Settle(t *testing.T) {
	eventAt := t0.Add(30 * time.Minute)
	l := healLedger{
		Heals: []ledgerHeal{
			{Machine: "ahead", At: t0.Add(20 * time.Minute)},
			{Machine: "old", At: t0.Add(-7 * time.Hour)},
			{Machine: "recent", At: t0.Add(-30 * time.Minute)},
		},
		Frozen: &ledgerFreeze{At: eventAt, Machine: "m-1"},
		Brake:  &ledgerBrake{At: eventAt, Ended: eventAt},
	}
	l.settle(t0)
	if len(l.Heals) != 2 || l.Heals[0].Machine != "recent" || l.Heals[1].Machine != "ahead" || !l.Heals[1].At.Equal(t0) {
		t.Errorf("heals = %+v, want recent, then ahead at now", l.Heals)
	}
	if !l.Frozen.At.Equal(eventAt) || !l.Brake.At.Equal(eventAt) || !l.Brake.Ended.Equal(eventAt) {
		t.Errorf("settle moved the since of an event: %+v %+v", l.Frozen, l.Brake)
	}
}

// A heal of the ledger in the future starts a wait of the full length from
// now: never a longer one, and never a shorter one.
func TestHeal_FutureLedgerHealCountsAsNow(t *testing.T) {
	md := withLedger(selectorMDWithReplicas("pool-a", 3), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-0", At: t0.Add(20 * time.Minute)},
	}})
	dyn, nodes := threeMachinePool(md)
	exec, store := newHealExecutor(dyn, nodes)

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if !machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("deleted inside the cooldown of a heal")
	}
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealCooldown || !strings.Contains(a.Detail, "allowed in 15m0s") {
		t.Errorf("action = %+v, want the cooldown of 15m0s from now", a)
	}
}

// A ledger heal after now counts as at the time this process first read
// it, on every pass: the budget pause that it starts keeps one since, so
// the api records one event and not one per beat.
func TestHeal_FutureLedgerHealKeepsItsFirstTime(t *testing.T) {
	ctx := context.Background()
	md := withLedger(selectorMDWithReplicas("pool-a", 3), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-0", At: t0.Add(-30 * time.Minute)},
		{Machine: "pool-a-9", At: t0.Add(20 * time.Minute)},
	}})
	dyn, nodes := threeMachinePool(md)
	exec, store := newHealExecutor(dyn, nodes)
	doc := healingDoc(4, 1)
	since := t0.UTC().Format(time.RFC3339)

	exec.Reconcile(ctx, doc)
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealBudget || a.Since != since {
		t.Fatalf("at t0: action = %+v, want the budget pause since %s", a, since)
	}

	exec.now = func() time.Time { return t0.Add(5 * time.Minute) }
	exec.Reconcile(ctx, doc)
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealBudget || a.Since != since ||
		!strings.Contains(a.Detail, "next remediation allowed in 25m0s") {
		t.Errorf("at +5m: action = %+v, want the same since %s and 25m0s to wait", a, since)
	}
	if len(exec.clampedHeals) != 1 {
		t.Errorf("clamped heals = %v, want the one heal after now", exec.clampedHeals)
	}

	// A user removes the ledger: the memory of the heal goes too.
	obj, err := dyn.Tracker().Get(MachineDeploymentGVR, ns, "pool-a")
	if err != nil {
		t.Fatal(err)
	}
	reset := obj.(*unstructured.Unstructured).DeepCopy()
	reset.SetAnnotations(nil)
	if err := dyn.Tracker().Update(MachineDeploymentGVR, reset, ns); err != nil {
		t.Fatal(err)
	}
	exec.now = func() time.Time { return t0.Add(10 * time.Minute) }
	exec.Reconcile(ctx, doc)
	if len(exec.clampedHeals) != 0 {
		t.Errorf("clamped heals = %v after the ledger was removed, want none", exec.clampedHeals)
	}
}

func TestInsertHealSorted(t *testing.T) {
	at := func(m int) ledgerHeal { return ledgerHeal{At: t0.Add(time.Duration(m) * time.Minute)} }
	got := []ledgerHeal{at(1), at(3)}
	for _, h := range []ledgerHeal{at(2), at(0), at(4), at(3)} {
		got = insertHealSorted(got, h)
	}
	want := []int{0, 1, 2, 3, 3, 4}
	if len(got) != len(want) {
		t.Fatalf("got %d heals, want %d", len(got), len(want))
	}
	for i, m := range want {
		if !got[i].At.Equal(at(m).At) {
			t.Errorf("heal %d at %s, want %s", i, got[i].At.Sub(t0), at(m).At.Sub(t0))
		}
	}
}

// THIS PROCESS'S HEALS hold the budgets and the backoff when the ledger
// shows fewer (in production, on the monotonic clock, a forward step of the
// wall clock ages the ledger times but not these).
func TestHeal_OwnHealsHoldTheBudgetsAndTheBackoff(t *testing.T) {
	for _, tc := range []struct {
		name   string
		own    map[string][]time.Duration
		reason string
		detail string
	}{
		{"pool budget", map[string][]time.Duration{"pool-a": {-50 * time.Minute, -40 * time.Minute}},
			state.HealBudget, "2 machines replaced in the last hour (budget 2 per pool and hour); next remediation allowed in 10m0s"},
		{"cluster budget", map[string][]time.Duration{
			"pool-b": {-50 * time.Minute, -45 * time.Minute},
			"pool-c": {-40 * time.Minute, -35 * time.Minute},
		}, state.HealClusterBudget, "4 machines replaced in this cluster in the last hour (budget 4 per cluster and hour); next remediation allowed in 10m0s"},
		{"backoff", map[string][]time.Duration{"pool-a": {-5 * time.Hour, -4 * time.Hour, -2 * time.Hour, -65 * time.Minute}},
			state.HealBackoff, "had 4 remediations in the last 6h0m0s; next remediation allowed in 55m0s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dyn, nodes := threeMachinePool(selectorMDWithReplicas("pool-a", 3))
			// The pools of the seeded heals exist (the heals of a pool that
			// is gone count no more).
			for _, pool := range []string{"pool-b", "pool-c"} {
				if err := dyn.Tracker().Add(selectorMDWithReplicas(pool, 1)); err != nil {
					t.Fatal(err)
				}
			}
			exec, store := newHealExecutor(dyn, nodes)
			for pool, agos := range tc.own {
				for _, ago := range agos {
					exec.ownHeals[pool] = append(exec.ownHeals[pool], t0.Add(ago))
				}
			}

			exec.Reconcile(context.Background(), healingDoc(4, 1))

			if !machineExists(t, dyn, "pool-a-1") {
				t.Fatalf("deleted although this process's heals use the budget up")
			}
			if a := findAction(t, store, "pool-a-1"); a.Reason != tc.reason || !strings.Contains(a.Detail, tc.detail) {
				t.Errorf("action = %+v, want %s: %q", a, tc.reason, tc.detail)
			}
		})
	}
}

// A heal records itself in this process's memory: when the ledger times read
// two hours older (the view after a forward step of the wall clock), the
// pool budget still holds.
func TestHeal_OwnHealsCountWhenTheLedgerTimesAge(t *testing.T) {
	ctx := context.Background()
	objs := []runtime.Object{selectorMDWithReplicas("pool-a", 9)}
	var nodes []*corev1.Node
	for i := 0; i < 9; i++ {
		name := "pool-a-" + string(rune('a'+i))
		node := "w-" + string(rune('a'+i))
		objs = append(objs, workerMachine(name, "pool-a", node, t0.Add(-2*time.Hour)))
		if i < 3 {
			nodes = append(nodes, notReadyNode(node, corev1.ConditionFalse, t0.Add(-time.Duration(60-20*i)*time.Minute), false))
			continue
		}
		nodes = append(nodes, readyNode(node))
	}
	dyn := fakeDyn(objs...)
	exec, store := newHealExecutor(dyn, nodes)
	doc := healingDoc(4, 3)
	doc.Healing.CooldownSeconds = 0
	pass := func(at time.Time) {
		exec.now = func() time.Time { return at }
		exec.Reconcile(ctx, doc)
	}
	pass(t0)
	pass(t0.Add(6 * time.Minute))
	if machineExists(t, dyn, "pool-a-a") || machineExists(t, dyn, "pool-a-b") {
		t.Fatalf("precondition: the first two heals did not happen")
	}

	got, err := dyn.Resource(MachineDeploymentGVR).Namespace(ns).Get(ctx, "pool-a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	l, err := readHealLedger(got)
	if err != nil {
		t.Fatal(err)
	}
	for i := range l.Heals {
		l.Heals[i].At = l.Heals[i].At.Add(-2 * time.Hour)
	}
	if _, err := dyn.Resource(MachineDeploymentGVR).Namespace(ns).Update(ctx, withLedger(got, *l), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	pass(t0.Add(30 * time.Minute))
	if !machineExists(t, dyn, "pool-a-c") {
		t.Fatalf("a third heal inside one hour of this process")
	}
	if a := findAction(t, store, "pool-a-c"); a.Reason != state.HealBudget {
		t.Errorf("action = %+v, want the budget pause from this process's heals", a)
	}
}

// The heals of a pool that is gone count no more: here four heals of it in
// the last hour would use the cluster budget up.
func TestHeal_OwnHealsOfAGonePoolCountNoMore(t *testing.T) {
	dyn, nodes := threeMachinePool(selectorMDWithReplicas("pool-a", 3))
	exec, store := newHealExecutor(dyn, nodes)
	exec.ownHeals["pool-gone"] = []time.Time{
		t0.Add(-50 * time.Minute), t0.Add(-45 * time.Minute), t0.Add(-40 * time.Minute), t0.Add(-35 * time.Minute),
	}

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if _, ok := exec.ownHeals["pool-gone"]; ok {
		t.Errorf("the heals of a pool that is gone are still counted: %v", exec.ownHeals)
	}
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("the heals of a pool that is gone used the cluster budget up: %+v", findAction(t, store, "pool-a-1"))
	}
}

// budgetTimes matches the ledger and this process's heals from the newest
// back and takes the later time at each place; on equal times the own one
// (in production it carries the monotonic reading).
func TestBudgetTimes(t *testing.T) {
	at := func(d time.Duration) time.Time { return t0.Add(d) }
	heals := func(ds ...time.Duration) []ledgerHeal {
		var out []ledgerHeal
		for _, d := range ds {
			out = append(out, ledgerHeal{At: at(d)})
		}
		return out
	}
	for _, tc := range []struct {
		name   string
		ledger []ledgerHeal
		own    []time.Time
		want   []time.Time
	}{
		{"ledger only", heals(-50*time.Minute, -30*time.Minute), nil, []time.Time{at(-50 * time.Minute), at(-30 * time.Minute)}},
		{"own only", nil, []time.Time{at(-40 * time.Minute)}, []time.Time{at(-40 * time.Minute)}},
		{"a later own heal", heals(-50*time.Minute, -30*time.Minute), []time.Time{at(-20 * time.Minute)},
			[]time.Time{at(-50 * time.Minute), at(-20 * time.Minute)}},
		{"more own heals", heals(-50 * time.Minute), []time.Time{at(-45 * time.Minute), at(-20 * time.Minute)},
			[]time.Time{at(-45 * time.Minute), at(-20 * time.Minute)}},
		{"a later ledger heal", heals(-10 * time.Minute), []time.Time{at(-30 * time.Minute)}, []time.Time{at(-10 * time.Minute)}},
	} {
		got := budgetTimes(tc.ledger, tc.own)
		if len(got) != len(tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
			continue
		}
		for i := range got {
			if !got[i].Equal(tc.want[i]) {
				t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
				break
			}
		}
	}
	// Equal times: the own one, told apart here by its location.
	own := at(-30 * time.Minute).UTC()
	ledger := []ledgerHeal{{At: own.In(time.FixedZone("plus-one", 3600))}}
	if got := budgetTimes(ledger, []time.Time{own}); len(got) != 1 || got[0].Location() != time.UTC {
		t.Errorf("equal times: got %v, want the own time", got)
	}
}

func TestRecordOwnHeal_KeepsTheBackoffWindow(t *testing.T) {
	exec, _ := newHealExecutor(fakeDyn(), nil)
	exec.ownHeals["pool-a"] = []time.Time{t0.Add(-7 * time.Hour), t0.Add(-5 * time.Hour), t0.Add(-2 * time.Hour)}
	exec.ownHeals["pool-b"] = []time.Time{t0.Add(-30 * time.Minute)}

	exec.recordOwnHeal("pool-a", t0)

	got := exec.ownHeals["pool-a"]
	if len(got) != 3 || !got[0].Equal(t0.Add(-5*time.Hour)) || !got[2].Equal(t0) {
		t.Errorf("own heals = %v, want the heals of the last six hours and the new one", got)
	}
	if n := len(exec.ownHealsWithin("pool-a", t0, healBudgetWindow)); n != 1 {
		t.Errorf("pool-a heals in the budget hour = %d, want 1", n)
	}
	if n := len(exec.ownHealsWithin("", t0, healBudgetWindow)); n != 2 {
		t.Errorf("cluster heals in the budget hour = %d, want 2", n)
	}
	if n := len(exec.ownHealsWithin("", t0, healBackoffWindow)); n != 4 {
		t.Errorf("cluster heals in the backoff window = %d, want 4", n)
	}
}

// AN OLD HEAL has no effect. The node of a Machine that a heal deleted seven
// hours ago is a static worker again, although no write removed the heal
// from the annotation.
func TestHeal_OldLedgerHealDoesNotHideAStaticWorker(t *testing.T) {
	md := withLedger(selectorMD("pool-a"), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-healed", Node: "w-healed", At: t0.Add(-7 * time.Hour)},
	}})
	dyn := fakeDyn(md)
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		notReadyNode("w-healed", corev1.ConditionUnknown, t0.Add(-8*time.Hour), false),
	})

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if a := findAction(t, store, "w-healed"); a.Status != state.ActionFailed || a.Reason != state.HealStaticWorker {
		t.Errorf("action = %+v, want the static-worker report", a)
	}
}

// A SCALE-UP hours after a heal is no replacement of it: its machine that
// does not join is healed, and the pool does not freeze.
func TestHeal_LaterScaleUpDoesNotFreezeThePool(t *testing.T) {
	md := withLedger(selectorMDWithReplicas("pool-a", 3), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-old", Node: "w-old", At: t0.Add(-3 * time.Hour)},
	}})
	dyn := fakeDyn(md,
		workerMachine("pool-a-1", "pool-a", "w-1", t0.Add(-4*time.Hour)),
		workerMachine("pool-a-2", "pool-a", "w-2", t0.Add(-4*time.Hour)),
		workerMachine("pool-a-3", "pool-a", "", t0.Add(-20*time.Minute)))
	exec, store := newHealExecutor(dyn, []*corev1.Node{readyNode("w-1"), readyNode("w-2")})

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if l := ledgerOf(t, dyn, "pool-a"); l.Frozen != nil {
		t.Fatalf("a scale-up three hours after a heal froze the pool: %+v", l.Frozen)
	}
	if machineExists(t, dyn, "pool-a-3") {
		t.Errorf("the machine of the scale-up that did not join was not healed")
	}
	if a := findAction(t, store, "pool-a-3"); a.Status != state.ActionDone || a.Reason != state.HealReplaced {
		t.Errorf("action = %+v, want the heal", a)
	}
}

// THE GAP: a frozen pool without spec.replicas, between the delete of its
// machine and the create of the replacement, has no machine at all. It has
// one slot (machine-controller's default), and it stays frozen.
func TestHeal_FrozenPoolWithoutReplicasStaysFrozenInTheGap(t *testing.T) {
	md := withLedger(selectorMD("pool-a"), healLedger{
		Frozen: &ledgerFreeze{At: t0.Add(-30 * time.Minute), Machine: "pool-a-2", Reason: "replacement pool-a-2 did not join"},
	})
	dyn := fakeDyn(md)
	exec, _ := newHealExecutor(dyn, nil)

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if l := ledgerOf(t, dyn, "pool-a"); l.Frozen == nil {
		t.Errorf("a pool without a machine was unfrozen")
	}
	if n := patchCount(dyn); n != 0 {
		t.Errorf("%d patches, want none", n)
	}
}

// rollingPool is a pool whose template declares kubelet v1.35.1, without
// spec.replicas, so its size is its machines.
func rollingPool() *unstructured.Unstructured {
	u := versionedMD("pool-a", 4, "v1.35.1")
	unstructured.RemoveNestedField(u.Object, "spec", "replicas")
	return u
}

// deleteMachine removes a Machine from the fake apiserver without a recorded
// delete action (its teardown is over).
func deleteMachine(t *testing.T, dyn *dynamicfake.FakeDynamicClient, name string) {
	t.Helper()
	if err := dyn.Tracker().Delete(machines.MachineGVR, ns, name); err != nil {
		t.Fatal(err)
	}
}

// joinlessMachine is a machine at kubelet v1.35.1 whose node did not join.
func joinlessMachine(name string, created time.Time) *unstructured.Unstructured {
	m := versionedMachine(name, "pool-a", "v1.35.1", "")
	m.SetCreationTimestamp(metav1.NewTime(created))
	return m
}

// A PAUSED pool does not roll: machine-controller does not replace its
// machines. Healing does not wait for it, and the report says why.
func TestHeal_PausedPoolDoesNotHoldHealing(t *testing.T) {
	md := versionedMD("pool-a", 3, "v1.35.1")
	if err := unstructured.SetNestedField(md.Object, true, "spec", "paused"); err != nil {
		t.Fatal(err)
	}
	dyn := fakeDyn(md,
		versionedMachine("pool-a-1", "pool-a", "v1.34.2", "w-1"),
		versionedMachine("pool-a-2", "pool-a", "v1.34.2", "w-2"),
		versionedMachine("pool-a-3", "pool-a", "v1.34.2", "w-3"))
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		readyNode("w-2"), readyNode("w-3"),
	})

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("healing waits for the roll of a paused pool")
	}
	if a := findAction(t, store, "pool-a-1"); a.Status != state.ActionDone ||
		!strings.Contains(a.Detail, "pool pool-a is paused (spec.paused)") {
		t.Errorf("action = %+v, want the heal with the paused note", a)
	}
}

// A STALLED ROLL stops holding healing back after maxRollStall without
// progress. One fewer machine on the old version is progress.
func TestHeal_StalledRollStopsHoldingHealing(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDyn(rollingPool(),
		versionedMachine("pool-a-1", "pool-a", "v1.35.1", "w-1"),
		versionedMachine("pool-a-2", "pool-a", "v1.34.2", "w-2"),
		versionedMachine("pool-a-3", "pool-a", "v1.34.2", "w-3"),
		versionedMachine("pool-a-4", "pool-a", "v1.35.1", "w-4"))
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		readyNode("w-2"), readyNode("w-3"), readyNode("w-4"),
	})
	doc := healingDoc(4, 1)
	pass := func(at time.Duration) state.Action {
		exec.now = func() time.Time { return t0.Add(at) }
		exec.Reconcile(ctx, doc)
		return findAction(t, store, "pool-a-1")
	}

	if a := pass(0); a.Reason != state.HealRoll || !strings.Contains(a.Detail, "machine pool-a-2 declares v1.34.2") {
		t.Fatalf("at t0: action = %+v, want the roll wait", a)
	}
	deleteMachine(t, dyn, "pool-a-3")
	if a := pass(90 * time.Minute); a.Reason != state.HealRoll {
		t.Fatalf("at +90m: action = %+v, want the roll wait", a)
	}
	if a := pass(2 * time.Hour); a.Reason != state.HealRoll {
		t.Fatalf("at +2h: action = %+v, want the roll wait (the roll made progress 30m ago)", a)
	}
	a := pass(3*time.Hour + 30*time.Minute)
	if machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("healing still waits for a roll without progress for %s", maxRollStall)
	}
	if a.Status != state.ActionDone || !strings.Contains(a.Detail, "made no progress for 2h0m0s") {
		t.Errorf("action = %+v, want the heal with the stall note", a)
	}
}

// A HEAL AFTER A STALL is no roll progress: the healed machine of the target
// version goes, its replacement joins, and the most machines done is the
// same as before. Healing does not wait for the stalled roll again.
func TestHeal_AHealAfterAStallIsNoRollProgress(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDyn(rollingPool(),
		versionedMachine("pool-a-1", "pool-a", "v1.35.1", "w-1"),
		versionedMachine("pool-a-2", "pool-a", "v1.34.2", "w-2"),
		versionedMachine("pool-a-4", "pool-a", "v1.35.1", "w-4"),
		versionedMachine("pool-a-5", "pool-a", "v1.35.1", "w-5"))
	nodes := map[string]*corev1.Node{
		"w-1": notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		"w-2": readyNode("w-2"), "w-4": readyNode("w-4"), "w-5": readyNode("w-5"),
	}
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) {
		var out []*corev1.Node
		for _, name := range []string{"w-1", "w-2", "w-4", "w-5", "w-6"} {
			if n := nodes[name]; n != nil {
				out = append(out, n)
			}
		}
		return out, nil
	}
	doc := healingDoc(4, 1)
	pass := func(at time.Duration) {
		exec.now = func() time.Time { return t0.Add(at) }
		exec.Reconcile(ctx, doc)
	}

	pass(0)
	if a := findAction(t, store, "pool-a-1"); a.Reason != state.HealRoll {
		t.Fatalf("at t0: action = %+v, want the roll wait", a)
	}
	pass(2 * time.Hour)
	if machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("precondition: the stalled roll still holds healing back")
	}
	delete(nodes, "w-1")
	pass(2*time.Hour + 5*time.Minute)

	// The replacement joins: as many machines are done as before the heal.
	replacement := versionedMachine("pool-a-6", "pool-a", "v1.35.1", "w-6")
	replacement.SetCreationTimestamp(metav1.NewTime(t0.Add(2*time.Hour + time.Minute)))
	if _, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Create(ctx, replacement, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	nodes["w-6"] = readyNode("w-6")
	pass(2*time.Hour + 10*time.Minute)

	// Another node of the pool fails. The last pass is after the cooldown
	// and the backoff of the first heal.
	nodes["w-4"] = notReadyNode("w-4", corev1.ConditionFalse, t0.Add(2*time.Hour+10*time.Minute), false)
	pass(2*time.Hour + 45*time.Minute)
	if a := findAction(t, store, "pool-a-4"); a.Reason == state.HealRoll {
		t.Fatalf("action = %+v: the heal and its replacement counted as roll progress", a)
	}
	if machineExists(t, dyn, "pool-a-4") {
		t.Errorf("pool-a-4 was not healed: %+v", findAction(t, store, "pool-a-4"))
	}
}

// THE TAIL OF A ROLL: no machine declares the old version any more, but new
// machines have not joined yet. Healing waits; one more joined machine is
// progress; when every machine serves, healing acts.
func TestHeal_WaitsForTheTailOfARoll(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDyn(rollingPool(),
		versionedMachine("pool-a-0", "pool-a", "v1.34.2", "w-0"),
		versionedMachine("pool-a-1", "pool-a", "v1.35.1", "w-1"),
		versionedMachine("pool-a-2", "pool-a", "v1.35.1", "w-2"),
		joinlessMachine("pool-a-5", t0),
		joinlessMachine("pool-a-6", t0))
	nodes := []*corev1.Node{
		readyNode("w-0"),
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		readyNode("w-2"),
	}
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) { return nodes, nil }
	doc := healingDoc(4, 1)
	doc.Healing.NodeStartupTimeoutSeconds = 4 * 3600
	pass := func(at time.Duration) state.Action {
		exec.now = func() time.Time { return t0.Add(at) }
		exec.Reconcile(ctx, doc)
		return findAction(t, store, "pool-a-1")
	}

	if a := pass(0); a.Reason != state.HealRoll || !strings.Contains(a.Detail, "machine pool-a-0 declares v1.34.2") {
		t.Fatalf("at t0: action = %+v, want the roll wait", a)
	}
	deleteMachine(t, dyn, "pool-a-0")
	nodes = nodes[1:]
	if a := pass(time.Minute); a.Reason != state.HealRoll ||
		!strings.Contains(a.Detail, "(2 of 4 machines run it with a joined node)") {
		t.Fatalf("at +1m: action = %+v, want the wait for the tail", a)
	}
	bindNode(t, dyn, "pool-a-5", "w-5")
	nodes = append(nodes, readyNode("w-5"))
	if a := pass(90 * time.Minute); a.Reason != state.HealRoll {
		t.Fatalf("at +90m: action = %+v, want the wait for the tail", a)
	}
	if a := pass(2*time.Hour + 30*time.Minute); a.Reason != state.HealRoll {
		t.Fatalf("at +2h30m: action = %+v, want the wait (one more machine joined 60m ago)", a)
	}
	bindNode(t, dyn, "pool-a-6", "w-6")
	nodes = append(nodes, readyNode("w-6"))
	pass(2*time.Hour + 31*time.Minute)
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("healing still waits after every machine of the roll joined")
	}
}

// A new machine of a roll that did not join within the startup timeout ends
// the wait: it is a heal candidate, not a roll in progress.
func TestHeal_RollDoesNotWaitForAMachineThatFailedToJoin(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDyn(rollingPool(),
		versionedMachine("pool-a-0", "pool-a", "v1.34.2", "w-0"),
		versionedMachine("pool-a-1", "pool-a", "v1.35.1", "w-1"),
		versionedMachine("pool-a-2", "pool-a", "v1.35.1", "w-2"),
		versionedMachine("pool-a-3", "pool-a", "v1.35.1", "w-3"))
	nodes := []*corev1.Node{
		readyNode("w-0"),
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		readyNode("w-2"), readyNode("w-3"),
	}
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) { return nodes, nil }
	doc := healingDoc(4, 2)
	pass := func(at time.Duration) state.Action {
		exec.now = func() time.Time { return t0.Add(at) }
		exec.Reconcile(ctx, doc)
		return findAction(t, store, "pool-a-1")
	}

	if a := pass(0); a.Reason != state.HealRoll {
		t.Fatalf("at t0: action = %+v, want the roll wait", a)
	}
	deleteMachine(t, dyn, "pool-a-0")
	nodes = nodes[1:]
	if _, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Create(ctx,
		joinlessMachine("pool-a-5", t0), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if a := pass(time.Minute); a.Reason != state.HealRoll {
		t.Fatalf("at +1m: action = %+v, want the wait for the tail", a)
	}
	if a := pass(11 * time.Minute); a.Reason == state.HealRoll {
		t.Errorf("at +11m: action = %+v, the roll still waits for a machine that failed to join", a)
	}
}

// A FAILED BRAKE WRITE keeps the since of the episode: the next passes
// report the same since, so the api records one event. After the write
// succeeds, the end is stored, and an episode after the hold has a since of
// its own.
func TestHeal_FailedBrakeWriteKeepsTheSince(t *testing.T) {
	ctx := context.Background()
	objs := []runtime.Object{selectorMDWithReplicas("pool-a", 6)}
	for i := 0; i < 6; i++ {
		objs = append(objs, workerMachine("pool-a-"+string(rune('a'+i)), "pool-a", "w-"+string(rune('a'+i)), t0.Add(-2*time.Hour)))
	}
	dyn := fakeDyn(objs...)
	failing := true
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failing {
			return true, nil, errors.New("the apiserver did not answer")
		}
		return false, nil, nil
	})
	unhealthy := func(from time.Time) []*corev1.Node {
		var out []*corev1.Node
		for i := 0; i < 6; i++ {
			name := "w-" + string(rune('a'+i))
			if i < 3 {
				out = append(out, notReadyNode(name, corev1.ConditionFalse, from.Add(time.Duration(10*i)*time.Minute), false))
				continue
			}
			out = append(out, readyNode(name))
		}
		return out
	}
	nodes := unhealthy(t0.Add(-time.Hour))
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) { return nodes, nil }
	doc := healingDoc(4, 1)
	pass := func(at time.Time) {
		exec.now = func() time.Time { return at }
		exec.Reconcile(ctx, doc)
	}
	since := func(at time.Time) string { return at.UTC().Format(time.RFC3339) }

	pass(t0)
	pass(t0.Add(5 * time.Minute))
	if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != since(t0) {
		t.Fatalf("action = %+v, want the brake since %s on every pass", a, since(t0))
	}

	failing = false
	pass(t0.Add(10 * time.Minute))
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) {
		t.Fatalf("the brake stored = %+v, want the since %s", l.Brake, since(t0))
	}

	nodes = unhealthy(t0.Add(time.Hour)) // all three recover first
	for i := 0; i < 3; i++ {
		nodes[i] = readyNode(nodes[i].Name)
	}
	pass(t0.Add(20 * time.Minute))
	if l := ledgerOf(t, dyn, "pool-a"); l.Brake == nil || !l.Brake.At.Equal(t0) || !l.Brake.Ended.Equal(t0.Add(20*time.Minute)) {
		t.Fatalf("the end of the brake = %+v, want the start %s and the end at +20m", l.Brake, since(t0))
	}
	nodes = unhealthy(t0.Add(30 * time.Minute))
	pass(t0.Add(time.Hour + 30*time.Minute))
	if a := findAction(t, store, "pool-a-a"); a.Reason != state.HealStormBrake || a.Since != since(t0.Add(time.Hour+30*time.Minute)) {
		t.Errorf("a later episode: action = %+v, want a new since", a)
	}
}

// A stored freeze does not drop the start of a brake episode that an
// earlier pass could not store: the freeze write starts from the ledger as
// read, which does not hold that start.
func TestHeal_StoredFreezeKeepsAHeldBrakeStart(t *testing.T) {
	ctx := context.Background()
	md := withLedger(selectorMDWithReplicas("pool-a", 6), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-old", Node: "w-old", At: t0.Add(-30 * time.Minute)},
	}})
	objs := []runtime.Object{md}
	var nodes []*corev1.Node
	for i := 0; i < 6; i++ {
		name := string(rune('a' + i))
		objs = append(objs, workerMachine("pool-a-"+name, "pool-a", "w-"+name, t0.Add(-2*time.Hour)))
		if i < 3 {
			nodes = append(nodes, notReadyNode("w-"+name, corev1.ConditionFalse, t0.Add(-time.Duration(60-10*i)*time.Minute), false))
			continue
		}
		nodes = append(nodes, readyNode("w-"+name))
	}
	dyn := fakeDyn(objs...)
	failing := true
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failing {
			return true, nil, errors.New("the apiserver did not answer")
		}
		return false, nil, nil
	})
	exec, _ := newHealExecutor(dyn, nodes)
	doc := healingDoc(4, 1)

	// Pass 1: the brake write fails, and the start t0 is held.
	exec.Reconcile(ctx, doc)

	// Pass 2: the writes work again, and the replacement of the old heal did
	// not join. The first loop stores the freeze, the second the brake.
	failing = false
	if _, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Create(ctx,
		workerMachine("pool-a-r", "pool-a", "", t0.Add(-25*time.Minute)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	exec.now = func() time.Time { return t0.Add(5 * time.Minute) }
	exec.Reconcile(ctx, doc)

	l := ledgerOf(t, dyn, "pool-a")
	if l.Frozen == nil || l.Frozen.Machine != "pool-a-r" {
		t.Fatalf("precondition: the freeze is not stored: %+v", l)
	}
	if l.Brake == nil || !l.Brake.At.Equal(t0) {
		t.Errorf("brake = %+v, want the held start t0", l.Brake)
	}
}

// A FAILED FREEZE WRITE: the pool is frozen for the pass anyway, with the
// same since on the next passes. The replacement comes 20 minutes after the
// heal (a drain held the delete up): later than the startup timeout, inside
// the window of one hour.
func TestHeal_FailedFreezeWriteKeepsThePoolFrozen(t *testing.T) {
	ctx := context.Background()
	md := withLedger(selectorMDWithReplicas("pool-a", 1), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-1", Node: "w-1", At: t0.Add(-30 * time.Minute)},
	}})
	dyn := fakeDyn(md, workerMachine("pool-a-2", "pool-a", "", t0.Add(-10*time.Minute)))
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("the apiserver did not answer")
	})
	exec, store := newHealExecutor(dyn, nil)
	doc := healingDoc(4, 1)

	for _, at := range []time.Duration{0, 5 * time.Minute} {
		now := t0.Add(at)
		exec.now = func() time.Time { return now }
		exec.Reconcile(ctx, doc)
		if !machineExists(t, dyn, "pool-a-2") {
			t.Fatalf("at +%s: the replacement was deleted although the pool froze", at)
		}
		if a := findAction(t, store, "pool-a-2"); a.Reason != state.HealFrozen || a.Since != t0.UTC().Format(time.RFC3339) {
			t.Errorf("at +%s: action = %+v, want frozen since t0", at, a)
		}
	}
}
