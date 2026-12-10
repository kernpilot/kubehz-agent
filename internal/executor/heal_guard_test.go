package executor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/kernpilot/kubehz-agent/internal/actions"
	"github.com/kernpilot/kubehz-agent/internal/desired"
	"github.com/kernpilot/kubehz-agent/internal/machines"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

// ledgerOf reads a pool's heal ledger from the fake apiserver.
func ledgerOf(t *testing.T, dyn *dynamicfake.FakeDynamicClient, pool string) *healLedger {
	t.Helper()
	md, err := dyn.Resource(MachineDeploymentGVR).Namespace(ns).Get(context.Background(), pool, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	l, err := readHealLedger(md)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// withLedger puts a heal ledger on a fixture MachineDeployment.
func withLedger(md *unstructured.Unstructured, l healLedger) *unstructured.Unstructured {
	l.V = healLedgerVersion
	b, err := json.Marshal(l)
	if err != nil {
		panic(err)
	}
	ann := md.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[HealLedgerAnnotation] = string(b)
	md.SetAnnotations(ann)
	return md
}

// bindNode sets a fake Machine's nodeRef (its node joined).
func bindNode(t *testing.T, dyn *dynamicfake.FakeDynamicClient, machine, node string) {
	t.Helper()
	m, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Get(context.Background(), machine, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m.Object["status"] = map[string]any{"nodeRef": map[string]any{"kind": "Node", "name": node}}
	if _, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Update(context.Background(), m, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func deleteCount(dyn *dynamicfake.FakeDynamicClient) int {
	n := 0
	for _, a := range dyn.Actions() {
		if a.GetVerb() == "delete" && a.GetResource().Resource == "machines" {
			n++
		}
	}
	return n
}

// FREEZE (a repeat in a small pool): a one-machine pool heals once, and the
// replacement never joins. The agent does not delete the replacement and buy
// another server every cooldown. The pool freezes, and it stays frozen across
// passes and an agent restart, with the same since, until the replacement
// serves. Then healing works again.
func TestHeal_ReplacementThatNeverJoinsFreezesThePool(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDyn(selectorMDWithReplicas("pool-a", 1),
		workerMachine("pool-a-1", "pool-a", "w-1", t0.Add(-time.Hour)))
	nodes := []*corev1.Node{notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-time.Hour), false)}
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) { return nodes, nil }
	doc := healingDoc(4, 1)

	// Pass 1: the broken machine goes, and the heal is in the ledger.
	exec.Reconcile(ctx, doc)
	if machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("the first remediation did not happen")
	}
	if l := ledgerOf(t, dyn, "pool-a"); len(l.Heals) != 1 || l.Heals[0].Machine != "pool-a-1" || !l.Heals[0].At.Equal(t0) {
		t.Fatalf("the heal is not in the ledger: %+v", l)
	}

	// The MachineSet creates the replacement a minute later. It never joins,
	// and the old node is gone with the old machine.
	if _, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Create(ctx,
		workerMachine("pool-a-2", "pool-a", "", t0.Add(time.Minute)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	nodes = nil

	// Pass 2, 30 minutes on: past the startup timeout and the cooldown.
	frozenAt := t0.Add(30 * time.Minute)
	exec.now = func() time.Time { return frozenAt }
	exec.Reconcile(ctx, doc)
	if !machineExists(t, dyn, "pool-a-2") {
		t.Fatalf("the replacement that never joined was deleted: the pool must freeze instead")
	}
	frozenSince := frozenAt.UTC().Format(time.RFC3339)
	a := findAction(t, store, "pool-a-2")
	if a.Status != state.ActionFailed || a.Reason != state.HealFrozen || a.Pool != "pool-a" || a.Since != frozenSince ||
		!strings.Contains(a.Detail, "replacement pool-a-2 did not join within 10m0s") {
		t.Errorf("action = %+v, want failed/frozen since %s", a, frozenSince)
	}
	if l := ledgerOf(t, dyn, "pool-a"); l.Frozen == nil || l.Frozen.Machine != "pool-a-2" || !l.Frozen.At.Equal(frozenAt) {
		t.Fatalf("the freeze is not in the ledger: %+v", l)
	}

	// Hours later, after a restart: still frozen, the same since, and still
	// only the one delete.
	restarted, store2 := newHealExecutor(dyn, nil)
	restarted.nodes = func() ([]*corev1.Node, error) { return nodes, nil }
	for _, d := range []time.Duration{3 * time.Hour, 5 * time.Hour, 9 * time.Hour} {
		at := t0.Add(d)
		restarted.now = func() time.Time { return at }
		restarted.Reconcile(ctx, doc)
	}
	if !machineExists(t, dyn, "pool-a-2") || deleteCount(dyn) != 1 {
		t.Fatalf("the frozen pool lost a machine (%d deletes, want 1)", deleteCount(dyn))
	}
	if a := findAction(t, store2, "pool-a-2"); a.Reason != state.HealFrozen || a.Since != frozenSince {
		t.Errorf("after a restart: action = %+v, want frozen since %s", a, frozenSince)
	}

	// The replacement joins and serves: the pool is no longer frozen.
	bindNode(t, dyn, "pool-a-2", "w-2")
	nodes = []*corev1.Node{readyNode("w-2")}
	at := t0.Add(10 * time.Hour)
	restarted.now = func() time.Time { return at }
	restarted.Reconcile(ctx, doc)
	if l := ledgerOf(t, dyn, "pool-a"); l.Frozen != nil {
		t.Fatalf("a pool whose every machine serves is still frozen: %+v", l)
	}

	// And it heals again when its node fails.
	nodes = []*corev1.Node{notReadyNode("w-2", corev1.ConditionFalse, at, false)}
	at = t0.Add(11 * time.Hour)
	restarted.Reconcile(ctx, doc)
	if machineExists(t, dyn, "pool-a-2") {
		t.Errorf("healing did not come back after the pool was unfrozen")
	}
}

// FREEZE needs a ledger heal before the machine: a machine that was there
// before the heal (here: one that never joined, created three minutes before
// it) is not the heal's replacement, and the skew allows two minutes only.
// A machine created more than the window after the heal (a later scale-up)
// is not its replacement either.
func TestHealLedger_ReplacementOf(t *testing.T) {
	l := healLedger{Heals: []ledgerHeal{{Machine: "m-1", At: t0}}}
	for _, tc := range []struct {
		created time.Time
		want    bool
	}{
		{t0.Add(5 * time.Minute), true},
		{t0, true},
		{t0.Add(-time.Minute), true}, // inside the clock skew
		{t0.Add(-3 * time.Minute), false},
		{t0.Add(time.Hour), true}, // the end of the window
		{t0.Add(time.Hour + time.Second), false},
		{t0.Add(3 * time.Hour), false},
	} {
		if _, got := l.replacementOf(tc.created, time.Hour); got != tc.want {
			t.Errorf("replacementOf(%s) = %v, want %v", tc.created.Sub(t0), got, tc.want)
		}
	}
}

// BUDGET (per pool): at most two heals of one pool per hour, whatever the
// document says. The third candidate waits until the first heal is an hour
// old, and the pause is an event: reason budget, since = the heal that used
// the budget up, the same on every pass of the pause.
func TestHeal_HourlyBudgetPausesThePool(t *testing.T) {
	objs := []runtime.Object{selectorMDWithReplicas("pool-a", 9)}
	var nodes []*corev1.Node
	for i := 0; i < 9; i++ {
		name := "pool-a-" + string(rune('a'+i))
		node := "w-" + string(rune('a'+i))
		objs = append(objs, workerMachine(name, "pool-a", node, t0.Add(-2*time.Hour)))
		if i < 3 {
			// Staggered by twenty minutes: no outage signature.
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
		exec.Reconcile(context.Background(), doc)
	}

	pass(t0)                      // heal 1: pool-a-a
	pass(t0.Add(6 * time.Minute)) // heal 2: pool-a-b
	if machineExists(t, dyn, "pool-a-a") || machineExists(t, dyn, "pool-a-b") {
		t.Fatalf("precondition: the first two heals did not happen")
	}

	wantSince := t0.Add(6 * time.Minute).UTC().Format(time.RFC3339)
	for _, at := range []time.Duration{30 * time.Minute, 50 * time.Minute} {
		pass(t0.Add(at))
		if !machineExists(t, dyn, "pool-a-c") {
			t.Fatalf("a third heal inside one hour: the pool budget did not hold")
		}
		a := findAction(t, store, "pool-a-c")
		if a.Status != state.ActionPending || a.Reason != state.HealBudget || a.Since != wantSince ||
			!strings.Contains(a.Detail, "2 machines replaced in the last hour (budget 2 per pool and hour)") {
			t.Errorf("at +%s: action = %+v, want the budget pause since %s", at, a, wantSince)
		}
	}
	if a := findAction(t, store, "pool-a-c"); !strings.Contains(a.Detail, "next remediation allowed in 10m0s") {
		t.Errorf("action = %+v, want the wait until the first heal is an hour old", a)
	}

	// One hour after the first heal the budget has room again, and the
	// backoff of two heals (twice the cooldown) is over too.
	pass(t0.Add(61 * time.Minute))
	if machineExists(t, dyn, "pool-a-c") {
		t.Errorf("the third heal did not happen after the budget had room again")
	}
}

// BUDGET (cluster): the storm brake and the in-flight budget count per pool,
// so a cluster of many pools has one more bound: at most four heals per hour
// across all pools.
func TestHeal_ClusterBudgetPausesEveryPool(t *testing.T) {
	recent := func(pool string) healLedger {
		return healLedger{Heals: []ledgerHeal{
			{Machine: pool + "-x", At: t0.Add(-50 * time.Minute)},
			{Machine: pool + "-y", At: t0.Add(-40 * time.Minute)},
		}}
	}
	dyn := fakeDyn(
		withLedger(selectorMDWithReplicas("pool-a", 2), recent("pool-a")),
		withLedger(selectorMDWithReplicas("pool-b", 2), recent("pool-b")),
		selectorMDWithReplicas("pool-c", 3),
		workerMachine("pool-a-1", "pool-a", "a-1", t0.Add(-time.Hour)),
		workerMachine("pool-a-2", "pool-a", "a-2", t0.Add(-time.Hour)),
		workerMachine("pool-b-1", "pool-b", "b-1", t0.Add(-time.Hour)),
		workerMachine("pool-b-2", "pool-b", "b-2", t0.Add(-time.Hour)),
		workerMachine("pool-c-1", "pool-c", "c-1", t0.Add(-time.Hour)),
		workerMachine("pool-c-2", "pool-c", "c-2", t0.Add(-time.Hour)),
		workerMachine("pool-c-3", "pool-c", "c-3", t0.Add(-time.Hour)))
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		readyNode("a-1"), readyNode("a-2"), readyNode("b-1"), readyNode("b-2"),
		notReadyNode("c-1", corev1.ConditionFalse, t0.Add(-20*time.Minute), false),
		readyNode("c-2"), readyNode("c-3"),
	})

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if !machineExists(t, dyn, "pool-c-1") {
		t.Fatalf("a fifth heal inside one hour: the cluster budget did not hold")
	}
	a := findAction(t, store, "pool-c-1")
	wantSince := t0.Add(-40 * time.Minute).UTC().Format(time.RFC3339)
	if a.Status != state.ActionPending || a.Reason != state.HealClusterBudget || a.Since != wantSince ||
		!strings.Contains(a.Detail, "4 machines replaced in this cluster in the last hour (budget 4 per cluster and hour); next remediation allowed in 10m0s") {
		t.Errorf("action = %+v, want the cluster budget pause since %s", a, wantSince)
	}
}

// BACKOFF: each further heal of a pool inside six hours doubles the wait. A
// pool whose nodes keep failing after their replacement (a crash loop on
// boot) does not spin servers at the cooldown rate.
func TestHeal_BackoffDoublesPerHeal(t *testing.T) {
	var l healLedger
	for _, ago := range []time.Duration{5 * time.Hour, 4 * time.Hour, 2 * time.Hour, 65 * time.Minute} {
		l.Heals = append(l.Heals, ledgerHeal{Machine: "pool-a-old", At: t0.Add(-ago)})
	}
	dyn := fakeDyn(withLedger(selectorMDWithReplicas("pool-a", 3), l),
		workerMachine("pool-a-1", "pool-a", "w-1", t0.Add(-time.Hour)),
		workerMachine("pool-a-2", "pool-a", "w-2", t0.Add(-time.Hour)),
		workerMachine("pool-a-3", "pool-a", "w-3", t0.Add(-time.Hour)))
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
		readyNode("w-2"), readyNode("w-3"),
	})

	// cooldown 900s and four heals: 15m times 8 = 2h after the last heal.
	exec.Reconcile(context.Background(), healingDoc(4, 1))
	if !machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("deleted inside the backoff")
	}
	a := findAction(t, store, "pool-a-1")
	if a.Status != state.ActionPending || a.Reason != state.HealBackoff ||
		!strings.Contains(a.Detail, "had 4 remediations in the last 6h0m0s; next remediation allowed in 55m0s") {
		t.Errorf("action = %+v, want the backoff wait", a)
	}

	exec.now = func() time.Time { return t0.Add(56 * time.Minute) }
	exec.Reconcile(context.Background(), healingDoc(4, 1))
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("still blocked after the backoff elapsed")
	}
}

func TestHealBackoff(t *testing.T) {
	for _, tc := range []struct {
		cooldown time.Duration
		n        int
		want     time.Duration
	}{
		{15 * time.Minute, 0, 0},
		{15 * time.Minute, 1, 15 * time.Minute},
		{15 * time.Minute, 2, 30 * time.Minute},
		{15 * time.Minute, 4, 2 * time.Hour},
		{15 * time.Minute, 6, 6 * time.Hour}, // 15m times 32 is capped
		{15 * time.Minute, 50, 6 * time.Hour},
		{24 * time.Hour, 3, 24 * time.Hour}, // a cooldown above the cap stays the wait
	} {
		if got := healBackoff(tc.cooldown, tc.n); got != tc.want {
			t.Errorf("healBackoff(%s, %d) = %s, want %s", tc.cooldown, tc.n, got, tc.want)
		}
	}
}

// ROLL IN FLIGHT (a heal during an upgrade): the upgrade loop starts the roll
// of pool-a in the same pass. Healing does not delete a machine of a pool
// that rolls: it waits until every machine declares the template's version,
// and then it heals.
func TestHeal_WaitsWhileThePoolRolls(t *testing.T) {
	ctx := context.Background()
	dyn := fakeDyn(versionedMD("pool-a", 3, "v1.34.2"),
		versionedMachine("pool-a-1", "pool-a", "v1.34.2", "w-1"),
		versionedMachine("pool-a-2", "pool-a", "v1.34.2", "w-2"),
		versionedMachine("pool-a-3", "pool-a", "v1.34.2", "w-3"))
	store := actions.New(nil)
	exec := New(dyn, store, Options{
		Namespace:       ns,
		MaxReplicas:     50,
		ObservedVersion: func() string { return "v1.35.1" },
		Nodes: func() ([]*corev1.Node, error) {
			return []*corev1.Node{
				notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-30*time.Minute), false),
				readyNode("w-2"), readyNode("w-3"),
			}, nil
		},
		Now: func() time.Time { return t0 },
	})
	exec.baseline = t0.Add(-time.Hour)
	target := "v1.35.1"
	doc := healingDoc(4, 1)
	doc.KubernetesVersion = &target
	doc.WorkerPools = []desired.WorkerPool{{Name: "pool-a"}}
	doc.Execution.Upgrades = true

	exec.Reconcile(ctx, doc)

	if got := mdKubelet(t, dyn, "pool-a"); got != target {
		t.Fatalf("precondition: the upgrade loop did not start the roll (kubelet %q)", got)
	}
	if !machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("healing deleted a machine of a pool that rolls")
	}
	a := findAction(t, store, "pool-a-1")
	if a.Status != state.ActionPending || a.Reason != state.HealRoll ||
		!strings.Contains(a.Detail, "pool pool-a rolls to kubelet v1.35.1 (machine pool-a-1 declares v1.34.2)") {
		t.Errorf("action = %+v, want the roll wait", a)
	}

	// The roll is done: every machine declares the target. Healing acts.
	for _, name := range []string{"pool-a-1", "pool-a-2", "pool-a-3"} {
		m, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(m.Object, target, "spec", "versions", "kubelet"); err != nil {
			t.Fatal(err)
		}
		if _, err := dyn.Resource(machines.MachineGVR).Namespace(ns).Update(ctx, m, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	exec.Reconcile(ctx, doc)
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("healing still waits after the roll is done")
	}
}

// STATIC WORKER: an unhealthy worker node that no Machine backs cannot be
// replaced by the agent. It is reported (target = the node), not skipped in
// silence. A control-plane node, the node of a machine that is being
// deleted and the node of a machine that a ledger heal deleted (its Node
// object can stay for a while) are not reported. A node that recovers loses
// its report.
func TestHeal_ReportsStaticWorkers(t *testing.T) {
	going := workerMachine("pool-a-going", "pool-a", "w-going", t0.Add(-time.Hour))
	delTS := metav1.NewTime(t0)
	going.SetDeletionTimestamp(&delTS)
	going.SetFinalizers([]string{"machine.cluster.k8s.io"})
	healed := withLedger(selectorMD("pool-a"), healLedger{Heals: []ledgerHeal{
		{Machine: "pool-a-healed", Node: "w-healed", At: t0.Add(-10 * time.Minute)},
	}})
	dyn := fakeDyn(healed, going)
	since := t0.Add(-time.Hour)
	nodes := []*corev1.Node{
		notReadyNode("static-1", corev1.ConditionUnknown, since, false),
		notReadyNode("cp-1", corev1.ConditionFalse, since, true),
		notReadyNode("w-going", corev1.ConditionFalse, since, false),
		notReadyNode("w-healed", corev1.ConditionUnknown, since, false),
		readyNode("static-2"),
	}
	exec, store := newHealExecutor(dyn, nil)
	exec.nodes = func() ([]*corev1.Node, error) { return nodes, nil }

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	snap := store.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("snapshot = %+v, want only the static worker", snap)
	}
	a := snap[0]
	wantSince := since.UTC().Format(time.RFC3339)
	if a.Target != "static-1" || a.Status != state.ActionFailed || a.Reason != state.HealStaticWorker ||
		a.Pool != "" || a.Since != wantSince ||
		!strings.Contains(a.Detail, "node static-1 is Unknown since "+wantSince+" and has no Machine (a static worker)") {
		t.Errorf("action = %+v, want the static-worker report", a)
	}

	nodes[0] = readyNode("static-1")
	exec.Reconcile(context.Background(), healingDoc(4, 1))
	if snap := store.Snapshot(); snap != nil {
		t.Errorf("a recovered static worker is still reported: %+v", snap)
	}
}

// WRITE AHEAD: the heal goes into the ledger before the delete. When the
// ledger cannot be written, nothing is deleted: a heal that the agent cannot
// count must not happen.
func TestHeal_LedgerWriteFailureDeletesNothing(t *testing.T) {
	dyn := fakeDyn(selectorMD("pool-a"),
		workerMachine("pool-a-1", "pool-a", "w-1", t0.Add(-time.Hour)))
	dyn.PrependReactor("patch", "machinedeployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("machinedeployments.cluster.k8s.io is forbidden")
	})
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-time.Hour), false),
	})

	exec.Reconcile(context.Background(), healingDoc(4, 1))

	if !machineExists(t, dyn, "pool-a-1") || deleteCount(dyn) != 0 {
		t.Fatalf("a machine was deleted although its heal could not be recorded")
	}
	a := findAction(t, store, "pool-a-1")
	if a.Status != state.ActionFailed || a.Reason != state.HealLedger ||
		!strings.Contains(a.Detail, "cannot record the heal in the annotation "+HealLedgerAnnotation) {
		t.Errorf("action = %+v, want the ledger refusal", a)
	}
}

// An unreadable ledger refuses the pool: the agent cannot know its budget or
// whether it is frozen. A user removes the annotation to reset the pool.
func TestHeal_UnreadableLedgerRefusesThePool(t *testing.T) {
	ctx := context.Background()
	md := selectorMD("pool-a")
	md.SetAnnotations(map[string]string{HealLedgerAnnotation: "{not json"})
	dyn := fakeDyn(md, workerMachine("pool-a-1", "pool-a", "w-1", t0.Add(-time.Hour)))
	exec, store := newHealExecutor(dyn, []*corev1.Node{
		notReadyNode("w-1", corev1.ConditionFalse, t0.Add(-time.Hour), false),
	})

	exec.Reconcile(ctx, healingDoc(4, 1))

	if !machineExists(t, dyn, "pool-a-1") {
		t.Fatalf("deleted in a pool whose ledger cannot be read")
	}
	if a := findAction(t, store, "pool-a-1"); a.Status != state.ActionFailed || a.Reason != state.HealLedger ||
		!strings.Contains(a.Detail, "the heal ledger of pool pool-a cannot be read") {
		t.Errorf("action = %+v, want the ledger refusal", a)
	}

	got, err := dyn.Resource(MachineDeploymentGVR).Namespace(ns).Get(ctx, "pool-a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got.SetAnnotations(nil)
	if _, err := dyn.Resource(MachineDeploymentGVR).Namespace(ns).Update(ctx, got, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	exec.Reconcile(ctx, healingDoc(4, 1))
	if machineExists(t, dyn, "pool-a-1") {
		t.Errorf("the pool does not heal after the user removed the ledger")
	}
}
