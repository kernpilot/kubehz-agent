package executor

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/kernpilot/kubehz-agent/internal/actions"
	"github.com/kernpilot/kubehz-agent/internal/desired"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

// THE WAIT AFTER A RECOVERY. After an outage the machines serve again one by
// one. A machine that does not serve waits while another worker node serves
// again after it, until unhealthyAfter (5 minutes in healingDoc) after the
// latest such recovery (recoveryHold). The table runs the cases of an outage
// on four shapes of a cluster:
//
//   - all down: each machine of the shape does not serve;
//   - all recovering: the outage is over, but no node is Ready yet. The
//     agent sees the same as all down, only later;
//   - the last one recovering: each other node serves again;
//   - one healthy plus recovering ones: one node serves again, two do not.
//     A pool of two machines has no such case: it is the last one
//     recovering.

// recoveryNodeCreated is the creation time of the Nodes and Machines of the
// table, long before each outage.
var recoveryNodeCreated = t0.Add(-2 * time.Hour)

// t0Plus returns t0+d.
func t0Plus(d time.Duration) time.Time { return t0.Add(d) }

// recoveryNode builds a worker node whose Ready condition has status since
// at, and whose Node was created at created.
func recoveryNode(name string, status corev1.ConditionStatus, at, created time.Time) *corev1.Node {
	n := notReadyNode(name, status, at, false)
	n.CreationTimestamp = metav1.NewTime(created)
	return n
}

// nodeDown is node w-<l>, NotReady since since.
func nodeDown(l string, since time.Time) *corev1.Node {
	return recoveryNode("w-"+l, corev1.ConditionFalse, since, recoveryNodeCreated)
}

// nodeBack is node w-<l>, Ready since at.
func nodeBack(l string, at time.Time) *corev1.Node {
	return recoveryNode("w-"+l, corev1.ConditionTrue, at, recoveryNodeCreated)
}

// recoveryPool is one pool of the table: machine <name>-<l> with node w-<l>
// for each letter l of letters, and a MachineDeployment sized by them.
type recoveryPool struct {
	name    string
	letters string
}

// recoveryCluster builds the pools.
func recoveryCluster(pools []recoveryPool) *dynamicfake.FakeDynamicClient {
	var objs []runtime.Object
	for _, p := range pools {
		objs = append(objs, selectorMDWithReplicas(p.name, int64(len(p.letters))))
		for _, l := range p.letters {
			objs = append(objs, workerMachine(p.name+"-"+string(l), p.name, "w-"+string(l), recoveryNodeCreated))
		}
	}
	return fakeDyn(objs...)
}

// recoveryWant is what one pass leaves for one machine: healed; quiet (kept
// and not reported); or kept with a report of status and reason whose detail
// holds each text of has.
type recoveryWant struct {
	healed bool
	quiet  bool
	status string
	reason string
	has    []string
}

func isHealed() recoveryWant { return recoveryWant{healed: true} }

func isQuiet() recoveryWant { return recoveryWant{quiet: true} }

func isRefused(reason string) recoveryWant {
	return recoveryWant{status: state.ActionFailed, reason: reason}
}

func isWaiting(reason string, has ...string) recoveryWant {
	return recoveryWant{status: state.ActionPending, reason: reason, has: has}
}

// servesAgain is the part of the wait detail that names the recovery.
func servesAgain(node string, at time.Time) string {
	return "Node " + node + " serves again since " + at.UTC().Format(time.RFC3339)
}

// allowedIn is the part of a wait detail that gives the rest of the wait.
func allowedIn(left string) string { return "next remediation allowed in " + left }

// wants maps a machine name to what a pass leaves for it.
type wants = map[string]recoveryWant

// recoveryStep is one pass at t0+at with these nodes.
type recoveryStep struct {
	at    time.Duration
	nodes []*corev1.Node
	want  wants
}

func step(at time.Duration, nodes []*corev1.Node, want wants) recoveryStep {
	return recoveryStep{at: at, nodes: nodes, want: want}
}

// runRecoverySteps runs each step as one pass of one executor, and then
// checks the machines of its want.
func runRecoverySteps(t *testing.T, dyn *dynamicfake.FakeDynamicClient, doc *desired.Doc, steps []recoveryStep) {
	t.Helper()
	exec, store := newHealExecutor(dyn, nil)
	var nodes []*corev1.Node
	exec.nodes = func() ([]*corev1.Node, error) { return nodes, nil }
	for _, s := range steps {
		nodes = s.nodes
		now := t0.Add(s.at)
		exec.now = func() time.Time { return now }
		exec.Reconcile(context.Background(), doc)
		names := make([]string, 0, len(s.want))
		for name := range s.want {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			checkRecoveryWant(t, fmt.Sprintf("t0+%s, %s", s.at, name), dyn, store, name, s.want[name])
		}
	}
}

// checkRecoveryWant fails the test unless machine name is as w says.
func checkRecoveryWant(t *testing.T, when string, dyn *dynamicfake.FakeDynamicClient, store *actions.Store, name string, w recoveryWant) {
	t.Helper()
	exists := machineExists(t, dyn, name)
	if w.healed {
		if exists {
			t.Errorf("%s: not healed: %+v", when, store.Snapshot())
			return
		}
		if a := findAction(t, store, name); a.Status != state.ActionDone || a.Reason != state.HealReplaced {
			t.Errorf("%s: action = %+v, want the heal", when, a)
		}
		return
	}
	if !exists {
		t.Errorf("%s: the machine was deleted, want it kept", when)
		return
	}
	if w.quiet {
		for _, a := range store.Snapshot() {
			if a.Target == name {
				t.Errorf("%s: action = %+v, want no report", when, a)
			}
		}
		return
	}
	a := findAction(t, store, name)
	if a.Status != w.status || a.Reason != w.reason {
		t.Errorf("%s: action = %+v, want %s/%s", when, a, w.status, w.reason)
	}
	for _, text := range w.has {
		if !strings.Contains(a.Detail, text) {
			t.Errorf("%s: detail %q does not hold %q", when, a.Detail, text)
		}
	}
}

func TestHeal_RecoveryWaitInAnOutage(t *testing.T) {
	mi := time.Minute
	two := []recoveryPool{{"pool-a", "ab"}}
	three := []recoveryPool{{"pool-a", "abc"}}
	single := []recoveryPool{{"pool-a", "a"}, {"pool-b", "b"}, {"pool-c", "c"}}
	// The outages start at s. In the straddle they start at early, so the
	// nodes become candidates at t0+1m, and the first node is back before
	// that.
	s := t0Plus(-10 * mi)
	early := t0Plus(-4 * mi)
	brake := isRefused(state.HealStormBrake)
	outage := isRefused(state.HealOutage)

	cases := []struct {
		name         string
		pools        []recoveryPool
		maxUnhealthy int
		steps        []recoveryStep
	}{
		// TWO MACHINES, maxUnhealthy 1, THE BRAKE PATH. The brake engages,
		// and the hold after it (brakeHold) outlasts the wait after the
		// recovery.
		{"two machines, brake: all down", two, 1, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s)}, wants{"pool-a-a": brake, "pool-a-b": brake}),
		}},
		{"two machines, brake: all recovering", two, 1, []recoveryStep{
			step(30*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s)}, wants{"pool-a-a": brake, "pool-a-b": brake}),
		}},
		{"two machines, brake: the last one recovering", two, 1, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s)}, wants{"pool-a-a": brake}),
			step(2*mi, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi))},
				wants{"pool-a-a": isWaiting(state.HealStormBrake, "the storm brake of pool pool-a ended", allowedIn("5m0s"))}),
			step(6*mi+30*time.Second, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi))},
				wants{"pool-a-a": isWaiting(state.HealStormBrake, allowedIn("30s"))}),
			step(7*mi, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi))}, wants{"pool-a-a": isHealed()}),
		}},

		// TWO MACHINES, maxUnhealthy 1, THE STRADDLE. The first node serves
		// again before the first pass in which both are candidates, so the
		// brake never engages. Without the wait, the pass at t0+1m deletes
		// the last machine.
		{"two machines, straddle: all down", two, 1, []recoveryStep{
			step(mi, []*corev1.Node{nodeDown("a", early), nodeDown("b", early)}, wants{"pool-a-a": brake, "pool-a-b": brake}),
		}},
		{"two machines, straddle: all recovering", two, 1, []recoveryStep{
			step(30*mi, []*corev1.Node{nodeDown("a", early), nodeDown("b", early)}, wants{"pool-a-a": brake, "pool-a-b": brake}),
		}},
		{"two machines, straddle: the last one recovering", two, 1, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", early), nodeDown("b", early)}, wants{"pool-a-a": isQuiet(), "pool-a-b": isQuiet()}),
			step(mi, []*corev1.Node{nodeDown("a", early), nodeBack("b", t0Plus(30*time.Second))},
				wants{"pool-a-a": isWaiting(state.HealOutage, servesAgain("w-b", t0Plus(30*time.Second)), allowedIn("4m30s"))}),
			step(5*mi+29*time.Second, []*corev1.Node{nodeDown("a", early), nodeBack("b", t0Plus(30*time.Second))},
				wants{"pool-a-a": isWaiting(state.HealOutage, allowedIn("1s"))}),
			step(5*mi+30*time.Second, []*corev1.Node{nodeDown("a", early), nodeBack("b", t0Plus(30*time.Second))},
				wants{"pool-a-a": isHealed()}),
		}},

		// THREE MACHINES, maxUnhealthy 3. The pool never brakes. While all
		// are down, the rule of the simultaneous failure refuses.
		{"three machines, maxUnhealthy 3: all down", three, 3, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)},
				wants{"pool-a-a": outage, "pool-a-b": outage, "pool-a-c": outage}),
		}},
		{"three machines, maxUnhealthy 3: all recovering", three, 3, []recoveryStep{
			step(30*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)},
				wants{"pool-a-a": outage, "pool-a-b": outage, "pool-a-c": outage}),
		}},
		{"three machines, maxUnhealthy 3: the last one recovering", three, 3, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)}, wants{"pool-a-a": outage}),
			step(3*mi, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi)), nodeBack("c", t0Plus(2*mi))},
				wants{"pool-a-a": isWaiting(state.HealOutage, servesAgain("w-c", t0Plus(2*mi)), allowedIn("4m0s"))}),
			step(7*mi, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi)), nodeBack("c", t0Plus(2*mi))},
				wants{"pool-a-a": isHealed()}),
		}},
		{"three machines, maxUnhealthy 3: one healthy plus recovering ones", three, 3, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)}, wants{"pool-a-a": outage}),
			step(2*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeBack("c", t0Plus(mi))}, wants{
				"pool-a-a": isWaiting(state.HealOutage, servesAgain("w-c", t0Plus(mi)), allowedIn("4m0s")),
				"pool-a-b": isWaiting(state.HealOutage, servesAgain("w-c", t0Plus(mi)), allowedIn("4m0s")),
			}),
			// After the wait, the third of the pool that may be out of
			// service holds the two machines.
			step(6*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeBack("c", t0Plus(mi))}, wants{
				"pool-a-a": isWaiting(state.HealOutOfService),
				"pool-a-b": isWaiting(state.HealOutOfService),
			}),
		}},

		// THREE POOLS OF ONE MACHINE, maxUnhealthy 1. A pool of one machine
		// never brakes. While all are down, the cluster-wide rule of the
		// simultaneous failure refuses. Without the wait, the first node
		// that serves again ends that rule, and the other machines are
		// deleted in the same pass.
		{"one-machine pools: all down", single, 1, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)},
				wants{"pool-a-a": outage, "pool-b-b": outage, "pool-c-c": outage}),
		}},
		{"one-machine pools: all recovering", single, 1, []recoveryStep{
			step(30*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)},
				wants{"pool-a-a": outage, "pool-b-b": outage, "pool-c-c": outage}),
		}},
		{"one-machine pools: the last one recovering", single, 1, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)}, wants{"pool-a-a": outage}),
			step(3*mi, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi)), nodeBack("c", t0Plus(2*mi))},
				wants{"pool-a-a": isWaiting(state.HealOutage, servesAgain("w-c", t0Plus(2*mi)), allowedIn("4m0s"))}),
			step(7*mi, []*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(mi)), nodeBack("c", t0Plus(2*mi))},
				wants{"pool-a-a": isHealed()}),
		}},
		{"one-machine pools: one healthy plus recovering ones", single, 1, []recoveryStep{
			step(0, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeDown("c", s)}, wants{"pool-a-a": outage}),
			step(2*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeBack("c", t0Plus(mi))}, wants{
				"pool-a-a": isWaiting(state.HealOutage, servesAgain("w-c", t0Plus(mi)), allowedIn("4m0s")),
				"pool-b-b": isWaiting(state.HealOutage, servesAgain("w-c", t0Plus(mi)), allowedIn("4m0s")),
			}),
			step(6*mi, []*corev1.Node{nodeDown("a", s), nodeDown("b", s), nodeBack("c", t0Plus(mi))},
				wants{"pool-a-a": isHealed(), "pool-b-b": isHealed()}),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runRecoverySteps(t, recoveryCluster(tc.pools), healingDoc(4, tc.maxUnhealthy), tc.steps)
		})
	}
}

// One failure that is no outage heals at once: no other node served again
// after it. Each row has machine pool-a-a NotReady since s, in a pool of
// two (three for the last two rows) with maxUnhealthy 1.
func TestHeal_RecoveryWaitNeedsARecoveryAfterTheFailure(t *testing.T) {
	mi := time.Minute
	s := t0Plus(-10 * mi)
	healthy := nodeBack("b", t0Plus(-time.Hour))
	cp := recoveryNode("cp-1", corev1.ConditionTrue, t0Plus(-mi), recoveryNodeCreated)
	cp.Labels["node-role.kubernetes.io/control-plane"] = ""

	cases := []struct {
		name  string
		pools []recoveryPool
		nodes []*corev1.Node
		want  recoveryWant
	}{
		{"a node created after the failure is no recovery",
			[]recoveryPool{{"pool-a", "ab"}, {"pool-b", "n"}},
			[]*corev1.Node{nodeDown("a", s), healthy, recoveryNode("w-n", corev1.ConditionTrue, t0Plus(-mi), t0Plus(-2*mi))},
			isHealed()},
		{"a node created at the failure is no recovery",
			[]recoveryPool{{"pool-a", "ab"}, {"pool-b", "n"}},
			[]*corev1.Node{nodeDown("a", s), healthy, recoveryNode("w-n", corev1.ConditionTrue, t0Plus(-mi), s)},
			isHealed()},
		{"a recovery unhealthyAfter ago is no recovery",
			[]recoveryPool{{"pool-a", "ab"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(-5*mi))},
			isHealed()},
		{"a recovery less than unhealthyAfter ago waits",
			[]recoveryPool{{"pool-a", "ab"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(-5*mi+time.Second))},
			isWaiting(state.HealOutage, servesAgain("w-b", t0Plus(-5*mi+time.Second)), allowedIn("1s"))},
		{"a control-plane node that serves again is no recovery",
			[]recoveryPool{{"pool-a", "ab"}},
			[]*corev1.Node{nodeDown("a", s), healthy, cp},
			isHealed()},
		{"a node that just failed is no recovery",
			[]recoveryPool{{"pool-a", "ab"}, {"pool-b", "c"}},
			[]*corev1.Node{nodeDown("a", s), healthy, nodeDown("c", t0Plus(-mi))},
			isHealed()},
		{"a recovery time less than unhealthyAfter ahead counts",
			[]recoveryPool{{"pool-a", "ab"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(4*mi))},
			isWaiting(state.HealOutage, servesAgain("w-b", t0Plus(4*mi)), allowedIn("9m0s"))},
		{"a recovery time unhealthyAfter ahead does not count",
			[]recoveryPool{{"pool-a", "ab"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(5*mi))},
			isHealed()},
		{"a recovery time far ahead does not count",
			[]recoveryPool{{"pool-a", "ab"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(time.Hour))},
			isHealed()},
		{"of two recoveries the later one counts",
			[]recoveryPool{{"pool-a", "abc"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("b", t0Plus(-2*mi)), nodeBack("c", t0Plus(-3*mi))},
			isWaiting(state.HealOutage, servesAgain("w-b", t0Plus(-2*mi)), allowedIn("3m0s"))},
		{"of two recoveries at the same time the first name counts",
			[]recoveryPool{{"pool-a", "abc"}},
			[]*corev1.Node{nodeDown("a", s), nodeBack("c", t0Plus(-mi)), nodeBack("b", t0Plus(-mi)), nil},
			isWaiting(state.HealOutage, servesAgain("w-b", t0Plus(-mi)), allowedIn("4m0s"))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runRecoverySteps(t, recoveryCluster(tc.pools), healingDoc(4, 1),
				[]recoveryStep{step(0, tc.nodes, wants{"pool-a-a": tc.want})})
		})
	}
}

// A machine whose node never joined does not serve from its creation on. A
// node that served again after the creation makes it wait, and one that
// served again before it, or at it, does not. The startup timeout is 60s,
// shorter than unhealthyAfter, so a recovery less than unhealthyAfter ago
// can lie before the creation.
func TestHeal_RecoveryWaitForAMachineThatNeverJoined(t *testing.T) {
	mi := time.Minute
	created := t0Plus(-2 * mi)
	cases := []struct {
		name string
		back time.Time
		want recoveryWant
	}{
		{"a recovery after the creation waits", t0Plus(-mi),
			isWaiting(state.HealOutage, servesAgain("w-b", t0Plus(-mi)), allowedIn("4m0s"))},
		{"a recovery at the creation does not count", created, isHealed()},
		{"a recovery before the creation does not count", t0Plus(-4 * mi), isHealed()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dyn := fakeDyn(
				selectorMDWithReplicas("pool-a", 1),
				workerMachine("pool-a-b", "pool-a", "w-b", recoveryNodeCreated),
				selectorMDWithReplicas("pool-b", 1),
				workerMachine("pool-b-x", "pool-b", "", created),
			)
			doc := healingDoc(4, 1)
			doc.Healing.NodeStartupTimeoutSeconds = 60
			runRecoverySteps(t, dyn, doc,
				[]recoveryStep{step(0, []*corev1.Node{nodeBack("b", tc.back)}, wants{"pool-b-x": tc.want})})
		})
	}
}
