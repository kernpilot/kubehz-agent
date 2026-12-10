// P5 SELF-HEALING (managed-platform-spec §4): remediate unhealthy WORKER
// machines by DELETING the backing Machine — machine-controller/MachineSet
// then recreates it with the cluster's own credentials. Deleting a Machine is
// the sharpest permission this agent holds, so every guardrail here is hard
// and refusal-biased:
//
//   - SERVER-GATED twice over: execution.healing AND healing.enabled (the
//     doc's policy mirror) must both be true; the policy NUMBERS (maxUnhealthy,
//     timeouts, cooldown) are server-owned — the agent obeys, never computes.
//   - NEVER control-plane: CP nodes are skipped at detection (node role
//     labels), CP-labeled machines are skipped, and a candidate whose owning
//     MachineDeployment looks CP (same isControlPlane heuristic the scale
//     executor uses) is refused loudly. On KubeOne, CP nodes are static (no
//     Machine at all) — these are belt and braces for other topologies.
//   - STORM BRAKE, per pool: when more nodes of a pool are unhealthy than
//     maxUnhealthy, NOTHING in that pool is deleted. A mass outage is a
//     network, hcloud or control-plane problem, not per-node hardware
//     failure, and deleting machines into it makes it worse. Every candidate
//     of the pool is reported failed with the refusal, and the start of the
//     episode is kept in the heal ledger, so the api records one event (and
//     sends one notification) per episode.
//   - CONCURRENCY BUDGET, per pool: at most maxUnhealthy disruptions in
//     flight in a pool; ANY machine of the pool that is already deleting
//     (ours, a scale-down, a P6 roll replacement) counts against the budget.
//   - PER-POOL COOLDOWN AND BACKOFF: cooldownSeconds between remediations in
//     the same pool, FLOORED at minHealCooldown agent-side (a document cannot
//     lower it), with the executor's construction time as a baseline. An
//     agent RESTART starts a fresh cooldown, so a crash-looping agent can
//     never become a machine-delete loop. Each further heal of the pool
//     inside healBackoffWindow doubles the wait, up to maxHealBackoff.
//   - HOURLY BUDGETS, agent constants: at most healBudgetPerPool heals of one
//     pool and healBudgetPerCluster heals of the whole cluster per hour.
//     Then healing in the pool (or the cluster) pauses until the hour is
//     over, and the pause is reported as an event of its own.
//   - FREEZE: a replacement that does not join within the startup timeout is
//     NOT deleted. Its pool freezes: nothing in it is deleted until every
//     machine of the pool serves again, or until a user removes the heal
//     ledger. A replacement that never joins is a broken image, a quota or a
//     configuration fault, and deleting it again only buys another server.
//   - ROLL IN FLIGHT: a pool whose machines do not all run the kubelet
//     version of the pool template rolls (a P6 upgrade, or a user's roll).
//     Healing waits until the roll is done and never fights it.
//   - LOCAL SANITY BOUNDS, owed to no server number: healing acts on a pool
//     only while at most a THIRD of it (floored at one machine) is out of
//     service, and every machine slot without a Ready node counts, the
//     remediation candidates and the failed replacements included; a pool — or
//     the whole worker set — whose nodes ALL went unhealthy inside one short
//     window is refused outright; and a pool with a not-Ready node whose
//     failure time is unknown is refused too. Simultaneous failure is an
//     outage or a partition, and a partitioned node is indistinguishable
//     from a dead one from here. See localBoundsFor.
//   - AUTOSCALER POOLS are skipped (refused loudly): the cluster-autoscaler
//     owns their machine lifecycle; fighting it is worse than a NotReady node.
//   - UNOWNED machines are refused: deleting a Machine no MachineSet/
//     MachineDeployment recreates would permanently remove capacity.
//   - STATIC WORKERS (an unhealthy worker node that no Machine backs) cannot
//     be replaced by the agent. Each one is reported, so that the user knows
//     the node needs a repair by hand.
//
// The pool state that must survive a restart (the recent heals, a freeze, a
// storm-brake episode) is the heal ledger, one annotation on the pool's
// MachineDeployment (heal_ledger.go).
//
// Detection (both windows floored at 60s agent-side — clamping a guardrail
// TIGHTER is safe; the server's PATCH validation enforces ≥60 anyway):
//
//   - a node whose Ready condition is != True continuously for
//     unhealthyAfterSeconds (duration from the condition's own
//     lastTransitionTime — no agent-side bookkeeping to lose on restart);
//   - a machine whose node NEVER appeared within nodeStartupTimeoutSeconds
//     of creation (status.nodeRef still unset).
//
// FOLLOW-THROUGH: a remediated Machine whose node is truly dead can wedge on
// eviction (pods stuck Terminating on an unreachable node never confirm) and
// sit deleting indefinitely — a zombie server billing the user. The bounded
// eviction unwedge in unwedge.go force-deletes exactly those stuck pods, only
// for machines THIS agent heal-deleted, once per machine, after
// KUBEHZ_HEAL_EVICTION_TIMEOUT_SECONDS.
//
// Every remediation and every refusal is a `heal` action riding the
// heartbeat. The action TARGET is the MACHINE name (contract decision: stable
// pre-join — the startup-timeout case has no node name at all; dashboards
// treat the target as an opaque identifier); the node name, when known, is in
// the detail. A static worker has no Machine, so its report names the node.
// Each report carries a Reason (state.Heal*), the Pool and, for an event, the
// Since of the event. Stale pending/refused reports are pruned once a node
// recovers on its own; done reports stay visible for the revision.
package executor

import (
	"context"
	"fmt"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/kernpilot/kubehz-agent/internal/desired"
	"github.com/kernpilot/kubehz-agent/internal/machines"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

// minDetectionWindow is the agent-side FLOOR for both detection windows: a
// junk-proofed server row could legally carry 0, and sub-minute remediation
// would fight the kubelet's own grace periods.
const minDetectionWindow = 60 * time.Second

// minHealCooldown is the agent-side FLOOR for cooldownSeconds. The cooldown
// is a server number, and a document that sends 0 would let healing delete
// machines of one pool back to back, pass after pass. With the floor a pool
// loses at most one machine to healing per five minutes, whatever the
// document says.
const minHealCooldown = 5 * time.Minute

// LOCAL SANITY BOUNDS. maxUnhealthy, the cooldown and the in-flight budget are
// all SERVER-owned numbers, and a wrong-but-plausible document (maxUnhealthy
// 50 on a 12-machine cluster) satisfies every one of them while real servers
// are torn down one cooldown apart. The bounds below need no server input:
// they are computed from what the agent sees in its own cluster.
const (
	// healFractionNumerator/healFractionDenominator cap how much of a pool
	// may be OUT OF SERVICE while healing acts on it: rounded down, floored
	// at one so a small pool still heals. Out of service is the pool's
	// intended size minus its machines that back a Ready node. That counts
	// every candidate, every machine being deleted, every replacement that
	// has not joined or is not Ready yet (a failed replacement that became a
	// candidate itself too) and every replica that does not exist yet.
	//
	// Deleting a machine that does not serve does not change this count, so
	// a deletion never "frees" room: room comes back only when a machine
	// serves again. Healing can therefore never have more than this fraction
	// of a pool out of service because of its own deletions, across passes
	// and restarts, and the blast radius never scales with a number the
	// platform sent. A pool that is out of service beyond the fraction is
	// not healed by the agent at all: that is an outage, not node hardware.
	healFractionNumerator   = 1
	healFractionDenominator = 3

	// simultaneousFailureWindow: nodes that ALL stop reporting inside this
	// window failed TOGETHER. Independent hardware does not do that; a network
	// partition, an apiserver outage or a control-plane restart does — and in
	// those the servers are alive and still running the user's workload while
	// their nodes read Unknown. The agent cannot tell a dead node from a
	// partitioned one, so it does not guess: it refuses and reports.
	//
	// Five minutes, not seconds: the node controller flips every unreachable
	// node within one grace period, and a partition that spreads over a few
	// minutes is still a partition. The cost of the wide window is a delayed
	// remediation, which the cluster survives; the cost of a narrow one is a
	// deleted healthy server.
	simultaneousFailureWindow = 5 * time.Minute

	// minSimultaneousNodes: simultaneity needs at least two nodes to mean
	// anything. A one-node pool has nothing to fail together with, and
	// refusing there would disable healing for exactly the case it exists for
	// (the cluster-wide check still covers such pools).
	minSimultaneousNodes = 2
)

// poolCensus is the LOCAL evidence one pass has about a pool: its intended
// size, how many of its machines serve (back a Ready node), how many of them
// joined a node, when each unhealthy node last changed its Ready condition,
// and which not-Ready nodes report no such time.
type poolCensus struct {
	md        *unstructured.Unstructured
	machines  int // not deleting
	all       int // including deleting
	serving   int // not deleting, backing a Ready node
	nodes     int
	unhealthy []time.Time
	unknown   []string // not Ready, no Ready transition time
}

// size is the pool's intended size: the MachineDeployment's spec.replicas,
// never below the machines that exist (a scale-down in progress). Without a
// readable spec.replicas every machine counts, deleting ones included — the
// conservative direction.
func (c *poolCensus) size() int {
	if c.md != nil {
		if r, ok := currentReplicas(c.md); ok {
			return max(int(r), c.machines)
		}
	}
	return c.all
}

// workerCensus is the census of every pool plus the worker-set totals the
// cluster-wide outage rule reads.
type workerCensus struct {
	pools     map[string]*poolCensus
	nodes     int
	unknown   int
	unhealthy []time.Time
}

// localBounds is what the cluster's own state says one pass may do:
// refuseEverything (an outage signature across the whole worker set),
// refusePool (the same signature, or missing evidence, inside one pool),
// maxOut (the fraction cap per pool), size (the pool's intended size) and
// outOfService (the pool's slots without a serving machine).
type localBounds struct {
	refuseEverything string
	refusePool       map[string]string
	maxOut           map[string]int
	size             map[string]int
	outOfService     map[string]int
}

// capFor is how many machines of one pool may be out of service while
// healing acts on it.
func (b localBounds) capFor(pool string) int {
	if n, ok := b.maxOut[pool]; ok {
		return n
	}
	return 1
}

// healCandidate is one unhealthy worker machine.
type healCandidate struct {
	machineName string
	pool        string                     // "" = unresolved (refused)
	md          *unstructured.Unstructured // nil = unresolved (refused)
	node        string                     // node name ("" = never joined)
	cause       string                     // human cause for the action detail
	created     time.Time                  // the Machine's creationTimestamp
}

// poolHealState is what one pass knows about one pool (one
// MachineDeployment) beyond the census: its heal ledger, how many of its
// machines are candidates or deleting, and whether it rolls.
type poolHealState struct {
	md         *unstructured.Unstructured
	ledger     *healLedger // nil when ledgerErr is set
	ledgerErr  error
	healable   bool // not control-plane, not autoscaler: the agent may write its ledger
	candidates int
	inFlight   int
	rolling    string // "" = no roll; otherwise the wait detail
}

// healPassInput is the pass-wide input of decideHeal.
type healPassInput struct {
	pol      desired.Healing
	now      time.Time
	cooldown time.Duration
	bounds   localBounds
	// clusterHeals: the heals of every healable pool inside
	// healBudgetWindow, oldest first. A remediation of this pass appends to it.
	clusterHeals []ledgerHeal
}

// healDecision is the outcome of decideHeal for one candidate: act, or a
// report.
type healDecision struct {
	act    bool
	status string
	reason string
	detail string
	since  time.Time
}

// staticWorker is an unhealthy worker node that no Machine backs.
type staticWorker struct {
	node   string
	status corev1.ConditionStatus
	since  time.Time
}

// healPass runs one remediation evaluation. It never returns an error — a
// failed read fails soft (healing re-evaluates on the next poll tick), and
// every acted-on or refused candidate is reported through the actions store.
func (e *Executor) healPass(ctx context.Context, doc *desired.Doc) {
	pol := doc.Healing
	now := e.now()
	unhealthyAfter := flooredWindow(pol.UnhealthyAfterSeconds)
	startupTimeout := flooredWindow(pol.NodeStartupTimeoutSeconds)
	cooldown := flooredCooldown(pol.CooldownSeconds)

	lctx, cancel := context.WithTimeout(ctx, callTimeout)
	mds, err := machines.ListMachineDeployments(lctx, e.dyn, e.namespace)
	cancel()
	if err != nil {
		e.log.Warn("heal: machinedeployment list failed (fail-soft; retrying next poll)",
			"namespace", e.namespace, "error", err.Error())
		return
	}
	lctx, cancel = context.WithTimeout(ctx, callTimeout)
	machineList, err := machines.ListMachines(lctx, e.dyn, e.namespace)
	cancel()
	if err != nil {
		e.log.Warn("heal: machine list failed (fail-soft; is the managed overlay's machines RBAC applied?)",
			"namespace", e.namespace, "error", err.Error())
		return
	}
	nodes, err := e.nodes()
	if err != nil {
		e.log.Warn("heal: node read failed (fail-soft; retrying next poll)", "error", err.Error())
		return
	}

	resolver := machines.NewPoolResolver(mds)

	// Post-heal follow-through: unwedge evictions stuck on machines THIS agent
	// heal-deleted whose node is still unreachable (see unwedge.go). Runs
	// before detection so it fires even when there is no new candidate.
	e.unwedgePass(ctx, doc.Revision, machineList, nodes, now)

	// active collects every target reported THIS pass; stale heal reports
	// (recovered nodes) are pruned afterwards — done outcomes are kept.
	active := make(map[string]bool)
	defer func() { e.store.Prune(state.ActionHeal, active) }()

	// Per pool: the heal ledger, the in-flight disruptions and the roll
	// state. ANY machine of a pool that is already being deleted counts as
	// in flight, whether we deleted it, a scale-down did, or a P6 roll is
	// replacing it: healing never stacks disruption on top of disruption.
	pools := e.poolHealStates(mds, machineList, resolver)

	byNodeName := make(map[string]*unstructured.Unstructured, len(machineList))
	machineNodes := make(map[string]bool, len(machineList)) // every nodeRef, deleting machines included
	// The nodes of the Machines that a ledger heal deleted. machine-controller
	// deletes the Node before it releases the Machine, but a Node object that
	// stays for a while after the heal is not a static worker: the agent
	// replaced it. The ledger keeps a heal for healBackoffWindow, so the rule
	// holds across a restart.
	healedNodes := make(map[string]bool)
	for _, st := range pools {
		if st.ledger == nil {
			continue
		}
		for _, h := range st.ledger.Heals {
			if h.Node != "" {
				healedNodes[h.Node] = true
			}
		}
	}
	for i := range machineList {
		m := &machineList[i]
		n := machines.NodeRefName(m)
		if n == "" {
			continue
		}
		machineNodes[n] = true
		if !machines.Deleting(m) {
			byNodeName[n] = m
		}
	}

	// ── Detection ────────────────────────────────────────────────────────────
	var cands []healCandidate
	var statics []staticWorker
	seen := make(map[string]bool)
	add := func(m *unstructured.Unstructured, node, cause string) {
		name := m.GetName()
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		pool, md := resolver.PoolFor(m)
		cands = append(cands, healCandidate{
			machineName: name, pool: pool, md: md, node: node, cause: cause,
			created: m.GetCreationTimestamp().Time,
		})
	}

	// (a) Machines whose node never joined within the startup timeout.
	for i := range machineList {
		m := &machineList[i]
		if machines.Deleting(m) || machines.NodeRefName(m) != "" {
			continue
		}
		age := machines.Age(m, now)
		if age <= 0 || age < startupTimeout {
			continue
		}
		if isControlPlaneMachine(m) {
			e.log.Warn("heal: control-plane-labeled machine without a node ignored", "machine", m.GetName())
			continue
		}
		add(m, "", fmt.Sprintf("no node joined within %s of creation (nodeStartupTimeout %s)",
			age.Truncate(time.Second), startupTimeout))
	}

	// (b) Nodes continuously NotReady/Unknown beyond the unhealthy window.
	for _, node := range nodes {
		if node == nil {
			continue
		}
		status, since := nodeReadyCondition(node)
		if status == corev1.ConditionTrue {
			continue
		}
		if since.IsZero() || now.Sub(since) < unhealthyAfter {
			continue // can't establish the duration, or not unhealthy long enough
		}
		if isControlPlaneNode(node) {
			continue // NEVER a control-plane node — not this agent's domain
		}
		m := byNodeName[node.Name]
		if m == nil {
			// A node of a machine that is being deleted is in flight already,
			// and the node of a healed machine is replaced (healedNodes). A
			// node that no Machine backs at all is a static worker: the agent
			// cannot replace it, and it says so.
			if !machineNodes[node.Name] && !healedNodes[node.Name] {
				statics = append(statics, staticWorker{node: node.Name, status: status, since: since})
			}
			continue
		}
		add(m, node.Name, fmt.Sprintf("node %s %s for %s (unhealthyAfter %s)",
			node.Name, readyStateText(status), now.Sub(since).Truncate(time.Second), unhealthyAfter))
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].machineName < cands[j].machineName })
	sort.Slice(statics, func(i, j int) bool { return statics[i].node < statics[j].node })

	for _, s := range statics {
		active[s.node] = true
		e.reportHealAction(doc.Revision, s.node, "", state.ActionFailed, state.HealStaticWorker,
			fmt.Sprintf("not healed: node %s is %s since %s and has no Machine (a static worker). The agent replaces only workers that a MachineDeployment owns: repair or replace this node by hand",
				s.node, readyStateText(s.status), sinceText(s.since)),
			s.since)
	}

	for _, c := range cands {
		if st := pools[c.pool]; st != nil {
			st.candidates++
		}
	}

	census := censusFor(machineList, nodes, byNodeName, resolver)

	// The ledger state changes of this pass (freeze, unfreeze, brake start
	// and end) are written before any decision, so the decisions read them.
	e.updateHealLedgers(ctx, pools, cands, census, pol, startupTimeout, now)

	if len(cands) == 0 {
		return
	}

	// ── LOCAL SANITY BOUNDS (independent of the server's numbers).
	in := &healPassInput{
		pol:          pol,
		now:          now,
		cooldown:     cooldown,
		bounds:       e.localBoundsFor(cands, census),
		clusterHeals: clusterHealsWithin(pools, now),
	}

	halted := false
	for _, c := range cands {
		active[c.machineName] = true
		if halted {
			e.reportHealAction(doc.Revision, c.machineName, c.pool, state.ActionPending, state.HealQueued,
				"queued: an earlier remediation failed; retrying next poll", time.Time{})
			continue
		}
		st := pools[c.pool]
		d := e.decideHeal(c, st, in)
		if !d.act {
			e.reportHealAction(doc.Revision, c.machineName, c.pool, d.status, d.reason, d.detail, d.since)
			continue
		}
		at, ok := e.remediate(ctx, doc.Revision, c, st, now)
		if !ok {
			halted = true // §3 halt-on-failure: queue the rest, retry next poll
			continue
		}
		st.inFlight++
		in.clusterHeals = append(in.clusterHeals, ledgerHeal{Machine: c.machineName, Node: c.node, At: at})
	}
}

// poolHealStates reads every pool's heal ledger and counts its deleting
// machines. A pool rolls when one of its machines (deleting ones included)
// declares a kubelet version other than the pool template's. The detail
// names the lexicographically first such machine, so it stays the same from
// pass to pass.
func (e *Executor) poolHealStates(mds []unstructured.Unstructured, machineList []unstructured.Unstructured, resolver *machines.PoolResolver) map[string]*poolHealState {
	pools := make(map[string]*poolHealState, len(mds))
	for i := range mds {
		name := mds[i].GetName()
		md := resolver.MD(name)
		if md == nil {
			continue
		}
		st := &poolHealState{md: md, healable: !isControlPlane(md) && !hasAutoscalerKey(md)}
		st.ledger, st.ledgerErr = readHealLedger(md)
		pools[name] = st
	}
	rollMachine := make(map[string]string)
	for i := range machineList {
		m := &machineList[i]
		pool, md := resolver.PoolFor(m)
		st := pools[pool]
		if md == nil || st == nil {
			continue
		}
		if machines.Deleting(m) {
			st.inFlight++
		}
		mv, dv := machines.MachineKubeletVersion(m), machines.MDKubeletVersion(md)
		if mv == "" || dv == "" || sameVersion(mv, dv) {
			continue
		}
		if prev, ok := rollMachine[pool]; ok && prev <= m.GetName() {
			continue
		}
		rollMachine[pool] = m.GetName()
		st.rolling = fmt.Sprintf("waiting: pool %s rolls to kubelet %s (machine %s declares %s); healing waits until the roll is done",
			pool, dv, m.GetName(), mv)
	}
	return pools
}

// updateHealLedgers writes the ledger state changes of one pass, only for
// pools the agent may heal:
//
//   - FREEZE: a candidate that never joined and that is the replacement of a
//     ledger heal (created after it, see replacementOf) freezes its pool.
//   - UNFREEZE: a frozen pool without candidates whose every machine slot
//     serves (a Ready node behind each one) is no longer frozen.
//   - BRAKE: a storm-brake episode starts when the pool has more candidates
//     than maxUnhealthy, and ends when it has not.
//
// A failed write is logged, and the pass goes on with the new state (a
// freeze still holds for this pass). The next pass reads the annotation
// again and tries the same change again.
func (e *Executor) updateHealLedgers(ctx context.Context, pools map[string]*poolHealState, cands []healCandidate,
	census workerCensus, pol desired.Healing, startupTimeout time.Duration, now time.Time) {
	at := now.UTC().Truncate(time.Second)

	for _, c := range cands {
		st := pools[c.pool]
		if st == nil || !st.healable || st.ledger == nil || st.ledger.Frozen != nil || c.node != "" {
			continue
		}
		h, ok := st.ledger.replacementOf(c.created)
		if !ok {
			continue
		}
		next := st.ledger.clone()
		next.Frozen = &ledgerFreeze{
			At:      at,
			Machine: c.machineName,
			Reason: fmt.Sprintf("replacement %s did not join within %s (it was created after the heal of %s)",
				c.machineName, startupTimeout, h.Machine),
		}
		if err := e.writeHealLedger(ctx, st.md, next, now); err != nil {
			e.log.Warn("heal: cannot record the freeze of a pool; it stays frozen for this pass",
				"pool", c.pool, "machine", c.machineName, "error", err.Error())
		}
		st.ledger = next
		e.log.Warn("heal: a replacement did not join; pool frozen",
			"pool", c.pool, "machine", c.machineName, "healed", h.Machine)
	}

	names := make([]string, 0, len(pools))
	for name := range pools {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, pool := range names {
		st := pools[pool]
		if !st.healable || st.ledger == nil {
			continue
		}
		next := st.ledger.clone()
		changed := false
		if next.Frozen != nil && st.candidates == 0 {
			c := census.pools[pool]
			if c == nil {
				c = &poolCensus{md: st.md}
			}
			if c.serving >= c.size() {
				next.Frozen = nil
				changed = true
				e.log.Info("heal: every machine of a frozen pool serves; pool unfrozen", "pool", pool)
			}
		}
		braked := pol.MaxUnhealthy > 0 && st.candidates > pol.MaxUnhealthy
		switch {
		case braked && next.Brake == nil:
			next.Brake = &ledgerBrake{At: at}
			changed = true
			e.log.Warn("heal: storm brake engaged", "pool", pool,
				"unhealthy", st.candidates, "maxUnhealthy", pol.MaxUnhealthy)
		case !braked && next.Brake != nil:
			next.Brake = nil
			changed = true
		}
		if !changed {
			continue
		}
		if err := e.writeHealLedger(ctx, st.md, next, now); err != nil {
			e.log.Warn("heal: cannot write the heal ledger of a pool (fail-soft; retrying next poll)",
				"pool", pool, "error", err.Error())
		}
		st.ledger = next
	}
}

// clusterHealsWithin collects the heals of every healable pool with a
// readable ledger inside healBudgetWindow, oldest first.
func clusterHealsWithin(pools map[string]*poolHealState, now time.Time) []ledgerHeal {
	var out []ledgerHeal
	for _, st := range pools {
		if !st.healable || st.ledger == nil {
			continue
		}
		out = append(out, st.ledger.healsWithin(now, healBudgetWindow)...)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out
}

// decideHeal returns what the pass does with one candidate. The first rule
// that holds decides; act is set only when no rule holds.
func (e *Executor) decideHeal(c healCandidate, st *poolHealState, in *healPassInput) healDecision {
	refuse := func(reason, detail string, since time.Time) healDecision {
		return healDecision{status: state.ActionFailed, reason: reason, detail: detail, since: since}
	}
	wait := func(reason, detail string, since time.Time) healDecision {
		return healDecision{status: state.ActionPending, reason: reason, detail: detail, since: since}
	}
	none := time.Time{}

	switch {
	case c.md == nil || st == nil:
		return refuse(state.HealRefused,
			"refusing to heal: no owning MachineDeployment resolved — deleting an unowned machine would remove capacity permanently", none)
	case isControlPlane(c.md):
		return refuse(state.HealRefused,
			"refusing to heal: owning MachineDeployment looks like a control-plane pool (label/name heuristic)", none)
	case hasAutoscalerKey(c.md):
		key, _ := hasAutoscalerAnnotations(c.md)
		return refuse(state.HealRefused,
			"refusing to heal: pool "+c.pool+" is managed by cluster-autoscaler ("+key+" present)", none)
	case st.ledgerErr != nil:
		return refuse(state.HealLedger,
			fmt.Sprintf("refusing to heal: the heal ledger of pool %s cannot be read (%s). Remove the annotation %s from the MachineDeployment to reset the healing state of the pool",
				c.pool, errDetail(st.ledgerErr), HealLedgerAnnotation), none)
	case st.ledger.Frozen != nil:
		f := st.ledger.Frozen
		return refuse(state.HealFrozen,
			fmt.Sprintf("healing paused in pool %s: %s. Nothing in the pool is deleted until every machine of it serves, or until a user removes the annotation %s",
				c.pool, f.Reason, HealLedgerAnnotation), f.At)
	case in.pol.MaxUnhealthy == 0:
		return refuse(state.HealPolicy, "not healed: the healing policy sets maxUnhealthy 0 (never remediate)", none)
	case st.candidates > in.pol.MaxUnhealthy:
		since := in.now.UTC().Truncate(time.Second)
		if st.ledger.Brake != nil {
			since = st.ledger.Brake.At
		}
		return refuse(state.HealStormBrake,
			fmt.Sprintf("unhealthy count %d in pool %s exceeds maxUnhealthy %d: refusing (possible outage)",
				st.candidates, c.pool, in.pol.MaxUnhealthy), since)
	case in.bounds.refuseEverything != "":
		return refuse(state.HealOutage, in.bounds.refuseEverything, none)
	case in.bounds.refusePool[c.pool] != "":
		return refuse(state.HealOutage, in.bounds.refusePool[c.pool], none)
	case st.rolling != "":
		return wait(state.HealRoll, st.rolling, none)
	case st.inFlight >= in.pol.MaxUnhealthy:
		return wait(state.HealInFlight,
			fmt.Sprintf("waiting: %d disruption(s) already in flight in pool %s (maxUnhealthy %d)",
				st.inFlight, c.pool, in.pol.MaxUnhealthy), none)
	}

	// The hourly budgets: the pool's, then the cluster's.
	if within := st.ledger.healsWithin(in.now, healBudgetWindow); len(within) >= healBudgetPerPool {
		next := within[len(within)-healBudgetPerPool].At.Add(healBudgetWindow).Sub(in.now).Truncate(time.Second)
		return wait(state.HealBudget,
			fmt.Sprintf("healing paused in pool %s: %d machines replaced in the last hour (budget %d per pool and hour); next remediation allowed in %s",
				c.pool, len(within), healBudgetPerPool, next), within[len(within)-1].At)
	}
	if n := len(in.clusterHeals); n >= healBudgetPerCluster {
		next := in.clusterHeals[n-healBudgetPerCluster].At.Add(healBudgetWindow).Sub(in.now).Truncate(time.Second)
		return wait(state.HealClusterBudget,
			fmt.Sprintf("healing paused: %d machines replaced in this cluster in the last hour (budget %d per cluster and hour); next remediation allowed in %s",
				n, healBudgetPerCluster, next), in.clusterHeals[n-1].At)
	}

	// The cooldown (from this process's last heal or its start) and the
	// backoff (from the ledger's last heal, doubled for each further heal).
	memWait := in.cooldown - in.now.Sub(e.lastHealTime(c.pool))
	recent := len(st.ledger.healsWithin(in.now, healBackoffWindow))
	var ledgerWait time.Duration
	if recent > 0 {
		ledgerWait = healBackoff(in.cooldown, recent) - in.now.Sub(st.ledger.lastHeal())
	}
	if recent >= 2 && ledgerWait > 0 && ledgerWait >= memWait {
		return wait(state.HealBackoff,
			fmt.Sprintf("backoff: pool %s had %d remediations in the last %s; next remediation allowed in %s",
				c.pool, recent, healBackoffWindow, ledgerWait.Truncate(time.Second)), none)
	}
	if w := max(memWait, ledgerWait); w > 0 {
		return wait(state.HealCooldown,
			fmt.Sprintf("cooldown: next remediation in pool %s allowed in %s", c.pool, w.Truncate(time.Second)), none)
	}

	if in.bounds.outOfService[c.pool] > in.bounds.capFor(c.pool) {
		return wait(state.HealOutOfService,
			fmt.Sprintf("waiting: pool %s has %d of its %d machines out of service (not Ready, not joined, deleting or not created yet); healing acts on a pool only while at most %d/%d of it (%d) is out of service",
				c.pool, in.bounds.outOfService[c.pool], in.bounds.size[c.pool],
				healFractionNumerator, healFractionDenominator, in.bounds.capFor(c.pool)), none)
	}
	return healDecision{act: true}
}

// censusFor counts every pool's machines and nodes (see poolCensus) and the
// worker-set totals. Nodes that no Machine backs (static workers) and nodes
// of unresolved machines are no evidence.
func censusFor(
	machineList []unstructured.Unstructured,
	nodes []*corev1.Node,
	byNodeName map[string]*unstructured.Unstructured,
	resolver *machines.PoolResolver,
) workerCensus {
	wc := workerCensus{pools: make(map[string]*poolCensus)}
	entry := func(pool string) *poolCensus {
		c, ok := wc.pools[pool]
		if !ok {
			c = &poolCensus{}
			wc.pools[pool] = c
		}
		return c
	}

	for i := range machineList {
		m := &machineList[i]
		pool, md := resolver.PoolFor(m)
		if pool == "" {
			continue
		}
		c := entry(pool)
		c.md = md
		c.all++
		if !machines.Deleting(m) {
			c.machines++
		}
	}

	for _, node := range nodes {
		if node == nil || isControlPlaneNode(node) {
			continue
		}
		m := byNodeName[node.Name]
		if m == nil {
			continue // no backing machine (static worker): not healable, not evidence
		}
		pool, _ := resolver.PoolFor(m)
		if pool == "" {
			continue
		}
		c := entry(pool)
		c.nodes++
		wc.nodes++
		status, since := nodeReadyCondition(node)
		switch {
		case status == corev1.ConditionTrue:
			c.serving++
		case since.IsZero():
			c.unknown = append(c.unknown, node.Name)
			wc.unknown++
		default:
			c.unhealthy = append(c.unhealthy, since)
			wc.unhealthy = append(wc.unhealthy, since)
		}
	}
	return wc
}

// localBoundsFor reads the cluster's OWN evidence and returns what this pass
// may do. Three rules, all computed locally, all refusal-biased:
//
//  1. SIMULTANEOUS FAILURE → refuse. Every node of a pool (or of the whole
//     worker set) unhealthy, with the Ready transitions inside
//     simultaneousFailureWindow, is an outage or a partition, not hardware.
//     Deleting those machines would destroy healthy capacity to "fix" a
//     reachability problem. Needs at least minSimultaneousNodes nodes — one
//     node has nothing to be simultaneous with.
//  2. MISSING EVIDENCE → refuse. A not-Ready node without a Ready transition
//     time could have failed at the same moment as all the others, so it
//     never weakens rule 1: inside its pool it refuses remediation outright,
//     and across the worker set it counts as failed inside the window.
//  3. FRACTION → cap. Healing acts on a pool only while at most healFraction
//     of it (floored at one machine) is out of service. Out of service is
//     the pool's intended size minus its serving machines, with NOTHING taken
//     off: the candidates count, and so do the disruptions of earlier passes
//     that have not recovered (a machine being deleted, a replacement not yet
//     Ready or one that failed and became a candidate, a replica not yet
//     created). A deletion does not change the count, and only a machine
//     that serves again lowers it. maxUnhealthy cannot express this: it is
//     one absolute number for clusters of any size.
//
// Rule 3 also stops every pool that rule 1 refuses (a pool with no serving
// node is out of service beyond the fraction). Rule 1 still runs: it names
// the cause and reports a refusal instead of a wait, and the cluster-wide
// form covers one-machine pools, which the fraction cannot.
func (e *Executor) localBoundsFor(cands []healCandidate, wc workerCensus) localBounds {
	candidates := make(map[string]int)
	for _, c := range cands {
		if c.pool != "" {
			candidates[c.pool]++
		}
	}

	bounds := localBounds{
		refusePool:   make(map[string]string, len(wc.pools)),
		maxOut:       make(map[string]int, len(wc.pools)),
		size:         make(map[string]int, len(wc.pools)),
		outOfService: make(map[string]int, len(wc.pools)),
	}
	for pool, c := range wc.pools {
		size := c.size()
		bounds.size[pool] = size
		bounds.maxOut[pool] = maxOutOfService(size)
		bounds.outOfService[pool] = max(0, size-c.serving)
	}

	// An unknown failure time could be the same time as every other one.
	if wc.nodes >= minSimultaneousNodes &&
		len(wc.unhealthy)+wc.unknown == wc.nodes &&
		(len(wc.unhealthy) == 0 || withinWindow(wc.unhealthy)) {
		bounds.refuseEverything = fmt.Sprintf(
			"refusing to heal: all %d worker nodes went unhealthy within %s — an outage or a partition, not node hardware",
			wc.nodes, simultaneousFailureWindow)
		e.log.Warn("heal: every worker node failed at once; refusing all remediation",
			"nodes", wc.nodes, "window", simultaneousFailureWindow.String())
		return bounds
	}

	for _, pool := range sortedKeys(wc.pools) {
		c := wc.pools[pool]
		if candidates[pool] == 0 {
			continue
		}
		if len(c.unknown) > 0 {
			unknown := append([]string(nil), c.unknown...)
			sort.Strings(unknown)
			bounds.refusePool[pool] = fmt.Sprintf(
				"refusing to heal: node %s of pool %s is not Ready and reports no Ready transition time — without it the agent cannot rule out a simultaneous failure",
				unknown[0], pool)
			e.log.Warn("heal: a not-Ready node reports no Ready transition time; refusing its pool's remediation",
				"pool", pool, "node", unknown[0])
			continue
		}
		if c.nodes >= minSimultaneousNodes && len(c.unhealthy) == c.nodes && withinWindow(c.unhealthy) {
			bounds.refusePool[pool] = fmt.Sprintf(
				"refusing to heal: all %d nodes of pool %s went unhealthy within %s — an outage or a partition, not node hardware",
				c.nodes, pool, simultaneousFailureWindow)
			e.log.Warn("heal: every node of a pool failed at once; refusing its remediation",
				"pool", pool, "nodes", c.nodes, "window", simultaneousFailureWindow.String())
		}
	}
	return bounds
}

// maxOutOfService is how many machines of a pool of this size may be out of
// service while healing acts on it: the configured fraction, rounded down,
// floored at one.
func maxOutOfService(poolSize int) int {
	n := poolSize * healFractionNumerator / healFractionDenominator
	if n < 1 {
		return 1
	}
	return n
}

// withinWindow reports whether every transition time lies inside
// simultaneousFailureWindow (first to last).
func withinWindow(times []time.Time) bool {
	if len(times) == 0 {
		return false
	}
	first, last := times[0], times[0]
	for _, t := range times[1:] {
		if t.Before(first) {
			first = t
		}
		if t.After(last) {
			last = t
		}
	}
	return last.Sub(first) <= simultaneousFailureWindow
}

// sortedKeys returns a map's keys in a deterministic order (log and report
// order must not depend on map iteration).
func sortedKeys(m map[string]*poolCensus) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// remediate deletes one candidate's Machine, reporting in-progress →
// done/failed. It returns the heal time and false on failure (halts the
// pass).
//
// The heal goes into the pool's ledger BEFORE the delete: when the ledger
// cannot be written, nothing is deleted. When the delete fails, the entry is
// removed again.
func (e *Executor) remediate(ctx context.Context, revision int, c healCandidate, st *poolHealState, now time.Time) (time.Time, bool) {
	at := now.UTC().Truncate(time.Second)

	next := st.ledger.clone()
	next.Heals = append(next.Heals, ledgerHeal{Machine: c.machineName, Node: c.node, At: at})
	if err := e.writeHealLedger(ctx, c.md, next, now); err != nil {
		detail := fmt.Sprintf("refusing to heal: cannot record the heal in the annotation %s of MachineDeployment %s: %s",
			HealLedgerAnnotation, c.pool, errDetail(err))
		if apierrors.IsForbidden(err) {
			detail += "; is the managed RBAC overlay (deploy/managed) applied?"
		}
		e.reportHealAction(revision, c.machineName, c.pool, state.ActionFailed, state.HealLedger, detail, time.Time{})
		e.log.Warn("heal: cannot write the heal ledger; nothing deleted",
			"machine", c.machineName, "pool", c.pool, "namespace", e.namespace, "error", err.Error())
		return time.Time{}, false
	}
	st.ledger = next

	e.reportHealAction(revision, c.machineName, c.pool, state.ActionInProgress, state.HealDeleting,
		"deleting Machine ("+c.cause+")", time.Time{})

	dctx, cancel := context.WithTimeout(ctx, callTimeout)
	err := e.dyn.Resource(machines.MachineGVR).Namespace(e.namespace).Delete(dctx, c.machineName, metav1.DeleteOptions{})
	cancel()
	if err != nil && !apierrors.IsNotFound(err) { // already gone = converged
		back := st.ledger.clone()
		kept := back.Heals[:0]
		for _, h := range back.Heals {
			if h.Machine != c.machineName || !h.At.Equal(at) {
				kept = append(kept, h)
			}
		}
		back.Heals = kept
		if werr := e.writeHealLedger(ctx, c.md, back, now); werr != nil {
			e.log.Warn("heal: cannot remove the heal of a failed delete from the ledger; it keeps counting",
				"machine", c.machineName, "pool", c.pool, "error", werr.Error())
		} else {
			st.ledger = back
		}
		detail := "delete failed: " + errDetail(err)
		if apierrors.IsForbidden(err) {
			detail += " — is the managed RBAC overlay (deploy/managed) applied?"
		}
		e.reportHealAction(revision, c.machineName, c.pool, state.ActionFailed, state.HealDeleteFailed, detail, time.Time{})
		e.log.Warn("heal: machine delete failed",
			"machine", c.machineName, "pool", c.pool, "namespace", e.namespace, "error", err.Error())
		return time.Time{}, false
	}
	if err == nil {
		// Track OUR deletion for the eviction unwedge (unwedge.go): only a
		// machine the agent itself heal-deleted is ever unwedge-eligible. A
		// NotFound is not tracked — nothing was deleted by us just now.
		e.healDeleted[c.machineName] = &healDeletion{node: c.node, pool: c.pool, deletedAt: now, healedAt: at}
	}

	e.lastHeal[c.pool] = now
	e.reportHealAction(revision, c.machineName, c.pool, state.ActionDone, state.HealReplaced,
		fmt.Sprintf("deleted Machine (%s); machine-controller/MachineSet recreates it with the cluster's own credentials", c.cause), at)
	e.log.Info("heal: machine remediated",
		"machine", c.machineName, "pool", c.pool, "namespace", e.namespace, "cause", c.cause)
	return at, true
}

// lastHealTime returns the pool's last remediation time, never earlier than
// the executor's construction baseline (restart = conservative fresh cooldown).
func (e *Executor) lastHealTime(pool string) time.Time {
	if t, ok := e.lastHeal[pool]; ok && t.After(e.baseline) {
		return t
	}
	return e.baseline
}

// reportHeal records a heal action without a reason, pool or since (the
// stale-document refusal, which names a pool as its target).
func (e *Executor) reportHeal(revision int, target, status, detail string) {
	e.reportHealAction(revision, target, "", status, "", detail, time.Time{})
}

// reportHealAction records a heal action with its reason, its pool and, for
// an event, the start of that event.
func (e *Executor) reportHealAction(revision int, target, pool, status, reason, detail string, since time.Time) {
	e.store.Upsert(state.Action{
		Type:     state.ActionHeal,
		Target:   target,
		Status:   status,
		Detail:   detail,
		Revision: revision,
		Reason:   reason,
		Pool:     pool,
		Since:    sinceText(since),
	})
}

// flooredCooldown converts cooldownSeconds to a duration, flooring at
// minHealCooldown (a longer pause is safe; a shorter one is not).
func flooredCooldown(seconds int) time.Duration {
	d := time.Duration(seconds) * time.Second
	if d < minHealCooldown {
		return minHealCooldown
	}
	return d
}

// flooredWindow converts a policy seconds value to a duration, flooring at
// minDetectionWindow (tightening a guardrail is safe; loosening never is).
func flooredWindow(seconds int) time.Duration {
	d := time.Duration(seconds) * time.Second
	if d < minDetectionWindow {
		return minDetectionWindow
	}
	return d
}

// nodeReadyCondition extracts the node's Ready condition status and its
// lastTransitionTime. A node WITHOUT a Ready condition reports Unknown with a
// zero time. Detection skips such a node (no way to establish a duration),
// and the local bounds read it as missing evidence and refuse its pool.
func nodeReadyCondition(node *corev1.Node) (corev1.ConditionStatus, time.Time) {
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status, c.LastTransitionTime.Time
		}
	}
	return corev1.ConditionUnknown, time.Time{}
}

// readyStateText renders a non-True Ready status for action details.
func readyStateText(s corev1.ConditionStatus) string {
	if s == corev1.ConditionUnknown {
		return "Unknown"
	}
	return "NotReady"
}

// isControlPlaneNode reports whether the node carries a control-plane role
// label — such nodes are never remediation candidates.
func isControlPlaneNode(node *corev1.Node) bool {
	for _, key := range controlPlaneLabelKeys {
		if _, ok := node.Labels[key]; ok {
			return true
		}
	}
	return false
}

// isControlPlaneMachine reports whether the machine itself is CP-labeled
// (metadata labels or the node-template labels in spec.metadata).
func isControlPlaneMachine(m *unstructured.Unstructured) bool {
	for _, path := range [][]string{
		{"metadata", "labels"},
		{"spec", "metadata", "labels"},
	} {
		lbls, found, _ := unstructured.NestedStringMap(m.Object, path...)
		if !found {
			continue
		}
		for _, key := range controlPlaneLabelKeys {
			if _, ok := lbls[key]; ok {
				return true
			}
		}
	}
	return false
}

// hasAutoscalerKey adapts hasAutoscalerAnnotations for switch-case use.
func hasAutoscalerKey(md *unstructured.Unstructured) bool {
	_, ok := hasAutoscalerAnnotations(md)
	return ok
}
