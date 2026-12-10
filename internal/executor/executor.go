// Package executor is the ACTING side of the desired-state loop
// (managed-platform-spec §1.3.3): P3 worker scaling (MachineDeployment
// spec.replicas merge patches), P5 self-healing (deleting unhealthy worker
// Machines, see heal.go), and P6 worker upgrades (rolling each pool MD's
// spec.template.spec.versions.kubelet, see upgrade.go) — so that the
// cluster's OWN machine-controller (which already holds the cluster's own
// hcloud credentials) does all provisioning/deprovisioning. The agent builds
// no provisioner and carries no cloud credential; its entire acting surface
// is patches/deletes on the machine-controller's namespaced custom resources.
//
// Safety posture (every rule enforced here, in one place):
//
//   - SERVER-GATED: acting requires the /desired doc's server-computed
//     execution flags (scaling / upgrades / healing). There is no agent-side
//     override to enable any of them; when a flag is off the corresponding
//     loop touches nothing, and with everything off the executor clears its
//     reports entirely (fail toward report-only, §1.3.4).
//   - Pools are matched to MachineDeployments BY NAME in one configurable
//     namespace (KUBEHZ_MD_NAMESPACE, KubeOne default kube-system). The
//     platform's worker_pools.name is assumed to equal the MD's
//     metadata.name — the lok8s/KubeOne provisioning path creates both from
//     the same spec. An unmatched pool is skipped and reported failed.
//   - Control-plane protection: an MD that LOOKS like a control-plane pool
//     (label or name heuristics, see isControlPlane) is refused. KubeOne
//     control-plane nodes are static (not MDs at all), so this guards other
//     topologies and mislabeled pools — belt and braces.
//   - Autoscaler-conflict refusal (spec P3): an MD carrying
//     cluster-autoscaler node-group min/max annotations belongs to the
//     autoscaler; scaling it manually would fight a control loop. Refused.
//   - Replica bounds: desiredReplicas outside 0..KUBEHZ_MAX_REPLICAS is
//     REFUSED and reported failed — never rewritten to the bound and
//     applied. Writing a number the server did not ask for would silently
//     diverge intent from outcome.
//   - One action at a time: pools are processed sequentially in name order,
//     and the first TRANSIENT failure halts the pass (remaining pools report
//     pending and are retried on the next poll) — the §3 halt-on-failure
//     discipline, sized to P3.
//   - Idempotent: a pool already at desiredReplicas reports done without
//     patching, so restarts/re-polls reconverge with zero cluster writes.
//   - MD edits touch exactly TWO spec fields: spec.replicas (scaling) and
//     spec.template.spec.versions.kubelet (upgrades). The healer also writes
//     one annotation of its own, the heal ledger (kubehz.dev/heal-ledger, see
//     heal_ledger.go). It is metadata and starts no roll. No MD creates, no
//     MD deletes, no machineType changes: anything else
//     authorized-but-unbuilt is reported as unsupported/failed rather than
//     improvised.
//   - The P5 healer's guardrails (CP refusal, storm brake, cooldown and
//     backoff, hourly budgets, freeze, roll wait, autoscaler skip) are
//     documented in heal.go; the P6 roll discipline (CP-version pre-flight,
//     one pool at a time) in upgrade.go.
package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/kernpilot/kubehz-agent/internal/actions"
	"github.com/kernpilot/kubehz-agent/internal/desired"
	"github.com/kernpilot/kubehz-agent/internal/machines"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

// MachineDeploymentGVR is re-exported from internal/machines (the single
// source of truth for the machine-controller API surface). KubeOne's bundled
// kubermatic machine-controller serves MachineDeployment / MachineSet /
// Machine on cluster.k8s.io/v1alpha1 — the LEGACY machine-api group, NOT
// cluster.x-k8s.io (real CAPI). Grounded in spec §0: the pilot runs
// quay.io/kubermatic/machine-controller v1.65.0 on exactly this group; the
// old manifests' cluster.x-k8s.io RBAC was one of the fictions P0 retired.
var MachineDeploymentGVR = machines.MachineDeploymentGVR

// FieldManager identifies the agent's patches in managedFields/audit logs.
const FieldManager = "kubehz-agent"

// callTimeout bounds each apiserver call so a wedged connection can never
// stall the poll loop.
const callTimeout = 15 * time.Second

// maxPoolsPerPass bounds how many desired pools one pass processes — the
// platform is authenticated but still external input; a runaway document
// must not turn into an unbounded patch storm. (The server's own per-cluster
// pool count is far below this.)
const maxPoolsPerPass = 100

// maxLoggedPools bounds how many MachineDeployment names one log line carries
// (the undeclared-pool note): a cluster with hundreds of pools must not write
// a kilobyte log line.
const maxLoggedPools = 10

// autoscalerAnnotationKeys mark an MD as cluster-autoscaler-managed. The
// clusterapi provider reads its node-group bounds from these annotations —
// both the legacy cluster.k8s.io and the cluster.x-k8s.io spellings are
// treated as ownership claims (heuristic, deliberately broad: when in doubt,
// do not fight another controller).
var autoscalerAnnotationKeys = []string{
	"cluster.k8s.io/cluster-api-autoscaler-node-group-min-size",
	"cluster.k8s.io/cluster-api-autoscaler-node-group-max-size",
	"cluster.x-k8s.io/cluster-api-autoscaler-node-group-min-size",
	"cluster.x-k8s.io/cluster-api-autoscaler-node-group-max-size",
}

// controlPlaneLabelKeys mark a control-plane machine template.
var controlPlaneLabelKeys = []string{
	"node-role.kubernetes.io/control-plane",
	"node-role.kubernetes.io/master",
}

// NodeSource supplies the current nodes (the agent wires the node informer
// lister; tests wire fixtures). nil disables node-health-based healing —
// only the joinless-machine case can then fire.
type NodeSource func() ([]*corev1.Node, error)

// PodSource supplies the current pods (the agent wires the pod informer
// lister; tests wire fixtures). nil disables the post-heal eviction unwedge
// (see unwedge.go) — healing itself is unaffected.
type PodSource func() ([]*corev1.Pod, error)

// defaultEvictionTimeout mirrors config.DefaultHealEvictionTimeout: how long
// a heal-deleted Machine may sit deleting before the eviction unwedge
// considers it wedged (see unwedge.go).
const defaultEvictionTimeout = 300 * time.Second

// Executor implements desired.Actor. One instance, driven by the Poller.
type Executor struct {
	dyn         dynamic.Interface
	namespace   string
	maxReplicas int
	store       *actions.Store
	// observedVersion returns the cluster's current server version (may be
	// empty when unknown) — the P6 pre-flight's control-plane truth and the
	// upgrade-report gate.
	observedVersion func() string
	// nodes supplies node health for the P5 healer.
	nodes NodeSource
	// pods supplies pods for the post-heal eviction unwedge (unwedge.go).
	// nil = unwedge disabled.
	pods PodSource
	log  *slog.Logger

	// now is the healer's clock (injectable for tests).
	now func() time.Time
	// baseline is the executor's construction time: a RESTART starts a fresh,
	// conservative cooldown — an agent crash-looping for any reason can never
	// turn into a machine-delete loop (spec §4 "restart = fresh cooldown").
	baseline time.Time
	// lastHeal tracks the last remediation per pool in this process. With
	// baseline it gives the restart cooldown. The heal state that must
	// survive a restart (the backoff, the budgets, a freeze) is the heal
	// ledger on the pool's MachineDeployment (heal_ledger.go), not a PV or
	// a CRD the user has to clean up.
	lastHeal map[string]time.Time
	// rollFrom remembers each pool's pre-roll kubelet version so P6 progress
	// details can say "vFROM → vTO (n/m)" across passes. In-memory; after a
	// restart mid-roll it is re-derived from the machines still on the old
	// version (see deriveFromVersion).
	rollFrom map[string]string
	// healDeleted tracks the machines THIS agent heal-deleted (unwedge.go's
	// hard scope bound: never a manually-deleted machine). In-memory ON
	// PURPOSE — a restarted agent forgets its deletions and the unwedge is
	// then disabled for them, which is the conservative failure mode (a stuck
	// teardown bills a zombie server; it never threatens availability).
	healDeleted map[string]*healDeletion
	// ownHeals: the heals of this process per pool inside the budget hour,
	// on this process's clock (monotonic in production). The hourly budgets
	// count these or the ledger's, whichever are more (heal.go budgetTimes).
	ownHeals map[string][]time.Time
	// rollWatch follows each pool's roll across passes, so that a roll
	// without progress stops holding healing back (heal.go rollState);
	// rollNoted is the last note logged per pool. In-memory: a restart starts
	// the progress clock again, which only makes healing wait longer.
	rollWatch map[string]*rollWatch
	rollNoted map[string]string
	// unstored holds the start of a freeze or a storm-brake episode that a
	// failed ledger write did not store, so the next passes report the same
	// since (heal.go heldSince).
	unstored map[unstoredEvent]time.Time
	// clampedHeals holds, for a ledger heal with a time after now, the time
	// at which this process first read it (heal_ledger.go settleLedger).
	clampedHeals map[clampKey]time.Time
	// brakeEnds holds, per pool, the end of its storm-brake episode as this
	// process first saw it, on its own clock (heal.go brakeHold).
	brakeEnds map[string]brakeEnd
	// evictionTimeout is how long a heal-deleted Machine may sit deleting
	// before the unwedge fires (KUBEHZ_HEAL_EVICTION_TIMEOUT_SECONDS).
	evictionTimeout time.Duration
	// machineTypeWarned remembers the last machine type reported as diverging
	// per pool, so the log line is written once per change instead of once per
	// poll (the divergence itself rides every beat in the action detail).
	machineTypeWarned map[string]string
	// undeclaredPools remembers the last set of MachineDeployments the document
	// did not declare, for the same once-per-change logging.
	undeclaredPools string
}

// Options configures New. Namespace and MaxReplicas are required by the
// caller (config defaults them); everything else may be zero.
type Options struct {
	Namespace       string
	MaxReplicas     int
	ObservedVersion func() string
	Nodes           NodeSource
	// Pods feeds the post-heal eviction unwedge (unwedge.go). nil disables it.
	Pods PodSource
	// EvictionTimeout is the unwedge trigger (<=0 → 300s default).
	EvictionTimeout time.Duration
	Now             func() time.Time // injectable clock (tests)
	Logger          *slog.Logger
}

// New builds an Executor.
func New(dyn dynamic.Interface, store *actions.Store, opts Options) *Executor {
	if opts.ObservedVersion == nil {
		opts.ObservedVersion = func() string { return "" }
	}
	if opts.Nodes == nil {
		opts.Nodes = func() ([]*corev1.Node, error) { return nil, nil }
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.EvictionTimeout <= 0 {
		opts.EvictionTimeout = defaultEvictionTimeout
	}
	return &Executor{
		dyn:               dyn,
		namespace:         opts.Namespace,
		maxReplicas:       opts.MaxReplicas,
		store:             store,
		observedVersion:   opts.ObservedVersion,
		nodes:             opts.Nodes,
		pods:              opts.Pods,
		log:               opts.Logger,
		now:               opts.Now,
		baseline:          opts.Now(),
		lastHeal:          make(map[string]time.Time),
		rollFrom:          make(map[string]string),
		healDeleted:       make(map[string]*healDeletion),
		ownHeals:          make(map[string][]time.Time),
		rollWatch:         make(map[string]*rollWatch),
		rollNoted:         make(map[string]string),
		unstored:          make(map[unstoredEvent]time.Time),
		clampedHeals:      make(map[clampKey]time.Time),
		brakeEnds:         make(map[string]brakeEnd),
		evictionTimeout:   opts.EvictionTimeout,
		machineTypeWarned: make(map[string]string),
	}
}

// Reconcile drives the cluster toward doc, reporting every outcome into the
// actions store (the heartbeat carries the store's snapshot on every beat).
// Returns true when a re-run on the next poll tick is needed: after a
// transient failure, and ALWAYS while healing is enabled — healing is a
// continuous control loop (nodes fail independently of revision changes), so
// it re-evaluates at the poll cadence rather than only on a new revision.
func (e *Executor) Reconcile(ctx context.Context, doc *desired.Doc) (retry bool) {
	if doc == nil {
		return false
	}
	// Healing requires BOTH the execution flag and the policy's enabled
	// mirror (defense in depth against a half-updated server).
	healing := doc.Execution.Healing && doc.Healing.Enabled
	if !doc.Execution.Scaling && !doc.Execution.Upgrades && !healing {
		// Report-only posture: the server (tier gate × access × kill switch)
		// says no acting. Clear any previous reports — the next beat's absent
		// actions[] is the server's "clear" signal — and touch NOTHING.
		e.store.Clear()
		return false
	}

	e.store.Begin(doc.Revision)

	// Order matters: scale first (capacity before disruption), then roll
	// versions, then heal — the healer's in-flight budget already counts any
	// machines the first two set deleting.
	if doc.Execution.Scaling {
		retry = e.scalePools(ctx, doc)
	}
	if doc.Execution.Upgrades {
		retry = e.upgradePools(ctx, doc) || retry
	}
	if healing {
		e.healPass(ctx, doc)
		retry = true // continuous loop: re-evaluate health every poll tick
	}
	return retry
}

// RefuseStale implements desired.Actor. The poller has found the cached
// document too old to act on (no revalidation succeeded inside the Poller's
// freshness bounds), so the refusal is REPORTED where the outcomes are: on
// the heartbeat, not only in the agent's log.
//
// One report per declared pool, for each armed loop. A heal action normally
// carries a MACHINE name; a refusal has no candidate machine, so the pool name
// stands in — the contract treats action targets as opaque identifiers, and
// the next healing pass prunes the report as soon as acting resumes.
func (e *Executor) RefuseStale(_ context.Context, doc *desired.Doc, reason string) {
	if doc == nil {
		return
	}
	healing := doc.Execution.Healing && doc.Healing.Enabled
	upgrading := doc.Execution.Upgrades && doc.KubernetesVersion != nil && strings.TrimSpace(*doc.KubernetesVersion) != ""
	if !doc.Execution.Scaling && !upgrading && !healing {
		return
	}
	names := validPoolNames(doc)
	if len(names) == 0 {
		return
	}
	e.store.Begin(doc.Revision)
	for _, name := range names {
		if doc.Execution.Scaling {
			e.report(doc.Revision, name, state.ActionFailed, reason)
		}
		if upgrading {
			e.reportUpgrade(doc.Revision, name, state.ActionFailed, reason)
		}
		if healing {
			e.reportHeal(doc.Revision, name, state.ActionFailed, reason)
		}
	}
}

// validPoolNames returns the doc's reportable pool names: sorted, deduplicated,
// DNS-1123 valid (an invalid target 400s the whole beat) and capped at
// maxPoolsPerPass.
func validPoolNames(doc *desired.Doc) []string {
	seen := make(map[string]bool, len(doc.WorkerPools))
	names := make([]string, 0, len(doc.WorkerPools))
	for _, p := range doc.WorkerPools {
		if p.Name == "" || seen[p.Name] || len(validation.IsDNS1123Subdomain(p.Name)) > 0 {
			continue
		}
		seen[p.Name] = true
		names = append(names, p.Name)
	}
	sort.Strings(names)
	if len(names) > maxPoolsPerPass {
		names = names[:maxPoolsPerPass]
	}
	return names
}

// scalePools processes the desired pools sequentially (name order, one action
// at a time). Returns true if any pool needs a retry.
func (e *Executor) scalePools(ctx context.Context, doc *desired.Doc) (retry bool) {
	pools := make([]desired.WorkerPool, len(doc.WorkerPools))
	copy(pools, doc.WorkerPools)
	sort.Slice(pools, func(i, j int) bool { return pools[i].Name < pools[j].Name })
	if len(pools) > maxPoolsPerPass {
		e.log.Warn("desired doc has more pools than one pass processes; truncating",
			"pools", len(pools), "max", maxPoolsPerPass)
		pools = pools[:maxPoolsPerPass]
	}
	if len(pools) == 0 {
		return false
	}

	// One List per pass: the executor deliberately runs NO informer on MDs —
	// it reads fresh state only when the server authorizes acting.
	lctx, cancel := context.WithTimeout(ctx, callTimeout)
	list, err := e.dyn.Resource(MachineDeploymentGVR).Namespace(e.namespace).List(lctx, metav1.ListOptions{})
	cancel()
	if err != nil {
		// Nothing can be diffed: every pool fails transiently, retry next poll.
		detail := "cannot list MachineDeployments in " + e.namespace + ": " + errDetail(err)
		for _, pool := range pools {
			e.report(doc.Revision, pool.Name, state.ActionFailed, detail)
		}
		e.log.Warn("machinedeployment list failed", "namespace", e.namespace, "error", err.Error())
		return true
	}
	byName := make(map[string]*unstructured.Unstructured, len(list.Items))
	for i := range list.Items {
		byName[list.Items[i].GetName()] = &list.Items[i]
	}
	e.noteUndeclaredPools(byName, pools)

	halted := false
	for _, pool := range pools {
		if halted {
			// Halt-on-failure: everything behind the failed action stays
			// pending and is retried on the next poll.
			e.report(doc.Revision, pool.Name, state.ActionPending, "queued: an earlier action failed; retrying next poll")
			continue
		}
		outcome := e.scaleOne(ctx, doc.Revision, pool, byName[pool.Name])
		switch outcome {
		case outcomeTransient:
			halted = true
			retry = true
		case outcomeRefused:
			// A policy refusal is a final verdict for this revision — it does
			// not halt the pass and does not warrant a retry.
		case outcomeConverged:
		}
	}
	return retry
}

// scaleOne outcomes.
type outcome int

const (
	outcomeConverged outcome = iota // done (patched or already at desired)
	outcomeRefused                  // policy refusal — final for this revision
	outcomeTransient                // transient failure — retry next poll
)

// scaleOne applies one pool's desired replicas to its MD, reporting
// pending → in-progress → done/failed as it goes.
func (e *Executor) scaleOne(ctx context.Context, revision int, pool desired.WorkerPool, md *unstructured.Unstructured) outcome {
	// Boundary validation: the pool name becomes an action target and an API
	// request path. A name the server should never send (empty, oversized,
	// not a DNS subdomain) is refused outright; an EMPTY name cannot even be
	// reported (no valid target), so it is logged only.
	if pool.Name == "" {
		e.log.Warn("desired pool with empty name ignored", "revision", revision)
		return outcomeRefused
	}
	if len(validation.IsDNS1123Subdomain(pool.Name)) > 0 {
		e.report(revision, pool.Name, state.ActionFailed, "invalid pool name (not a DNS-1123 subdomain); refusing")
		return outcomeRefused
	}

	e.report(revision, pool.Name, state.ActionPending, "")

	if md == nil {
		// POOL CREATE is out of scope, permanently: a MachineDeployment carries
		// the image, network, SSH keys and cloud-init of the user's own
		// provisioning, none of which the agent may invent. The RBAC overlay
		// grants patch, never create. Say so, so nobody waits for it.
		e.report(revision, pool.Name, state.ActionFailed,
			fmt.Sprintf("no MachineDeployment named %q in namespace %q — the agent never creates pools; create it with your own tooling (lo provision / kubeone apply)", pool.Name, e.namespace))
		return outcomeRefused
	}
	if isControlPlane(md) {
		e.report(revision, pool.Name, state.ActionFailed,
			"refusing to scale: MachineDeployment looks like a control-plane pool (label/name heuristic)")
		return outcomeRefused
	}
	if key, ok := hasAutoscalerAnnotations(md); ok {
		e.report(revision, pool.Name, state.ActionFailed,
			"refusing to scale: pool is managed by cluster-autoscaler ("+key+" present)")
		return outcomeRefused
	}
	if pool.DesiredReplicas < 0 || pool.DesiredReplicas > e.maxReplicas {
		e.report(revision, pool.Name, state.ActionFailed,
			fmt.Sprintf("desiredReplicas %d outside the agent's allowed range 0..%d (KUBEHZ_MAX_REPLICAS); refusing — bounds are never rewritten and applied", pool.DesiredReplicas, e.maxReplicas))
		return outcomeRefused
	}

	// The document may also carry a machineType. The agent reads it, never
	// applies it, and reports the divergence (see machineTypeNote).
	typeNote := e.machineTypeNote(pool, md)

	current, known := currentReplicas(md)
	if known && current == int64(pool.DesiredReplicas) {
		// Idempotent no-op: already converged; confirm without a write.
		e.report(revision, pool.Name, state.ActionDone,
			fmt.Sprintf("already at %d replicas", pool.DesiredReplicas)+typeNote)
		return outcomeConverged
	}

	e.report(revision, pool.Name, state.ActionInProgress,
		fmt.Sprintf("patching spec.replicas to %d", pool.DesiredReplicas))

	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"replicas": pool.DesiredReplicas}})
	if err != nil { // unreachable for this shape; guard anyway
		e.report(revision, pool.Name, state.ActionFailed, "internal: marshal patch: "+errDetail(err))
		return outcomeTransient
	}
	pctx, cancel := context.WithTimeout(ctx, callTimeout)
	_, err = e.dyn.Resource(MachineDeploymentGVR).Namespace(e.namespace).Patch(
		pctx, pool.Name, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: FieldManager})
	cancel()
	if err != nil {
		detail := "patch failed: " + errDetail(err)
		if apierrors.IsForbidden(err) {
			detail += " — is the managed RBAC overlay (deploy/managed) applied?"
		}
		e.report(revision, pool.Name, state.ActionFailed, detail)
		e.log.Warn("machinedeployment patch failed",
			"pool", pool.Name, "namespace", e.namespace, "error", err.Error())
		return outcomeTransient
	}

	from := "unknown"
	if known {
		from = fmt.Sprintf("%d", current)
	}
	e.report(revision, pool.Name, state.ActionDone,
		fmt.Sprintf("replicas %s to %d; machine-controller reconciles the machines with the cluster's own credentials", from, pool.DesiredReplicas)+typeNote)
	e.log.Info("machinedeployment scaled",
		"pool", pool.Name, "namespace", e.namespace, "from", from, "to", pool.DesiredReplicas, "revision", revision)
	return outcomeConverged
}

// machineTypeNote compares the document's machineType with the one the pool
// template declares and returns a sentence for the action detail when they
// differ.
//
// The agent NEVER changes a machine type. machine-controller would replace
// every server in the pool, and the same template holds the image, the network
// and the SSH keys — a rewrite the agent has no business improvising. The
// divergence is REPORTED instead, so the platform can see that the change did
// not land (it used to be decoded and dropped in silence). An unreadable
// template type reports nothing: unknown is never a mismatch.
func (e *Executor) machineTypeNote(pool desired.WorkerPool, md *unstructured.Unstructured) string {
	want := strings.TrimSpace(pool.MachineType)
	have := machines.MDMachineType(md)
	if want == "" || have == "" || strings.EqualFold(want, have) {
		delete(e.machineTypeWarned, pool.Name)
		return ""
	}
	if e.machineTypeWarned[pool.Name] != want {
		e.machineTypeWarned[pool.Name] = want
		e.log.Warn("desired machineType differs from the pool template; the agent never changes machine types",
			"pool", pool.Name, "desired", want, "declared", have, "namespace", e.namespace)
	}
	return fmt.Sprintf("; machineType %s not applied (pool runs %s) — the agent never changes machine types", want, have)
}

// noteUndeclaredPools names the MachineDeployments the document does not
// declare. POOL DELETE is out of scope, permanently: a delete tears down every
// server in the pool, and a document that dropped a pool looks exactly like a
// partial one. Such pools are left untouched, and named once per change so an
// operator can remove them deliberately.
func (e *Executor) noteUndeclaredPools(byName map[string]*unstructured.Unstructured, pools []desired.WorkerPool) {
	declared := make(map[string]bool, len(pools))
	for _, p := range pools {
		declared[p.Name] = true
	}
	extra := make([]string, 0, len(byName))
	for name := range byName {
		if !declared[name] {
			extra = append(extra, name)
		}
	}
	sort.Strings(extra)
	listed := extra
	suffix := ""
	if len(listed) > maxLoggedPools {
		listed = listed[:maxLoggedPools]
		suffix = fmt.Sprintf(" (+%d more)", len(extra)-maxLoggedPools)
	}
	joined := strings.Join(listed, ",") + suffix
	if joined == e.undeclaredPools {
		return
	}
	e.undeclaredPools = joined
	if len(extra) == 0 {
		return
	}
	e.log.Info("MachineDeployments the platform does not declare are left untouched (the agent never deletes a pool)",
		"machinedeployments", joined, "namespace", e.namespace)
}

func (e *Executor) report(revision int, target, status, detail string) {
	e.store.Upsert(state.Action{
		Type:     state.ActionScale,
		Target:   target,
		Status:   status,
		Detail:   detail,
		Revision: revision,
	})
}

// currentReplicas reads spec.replicas tolerantly (int64 from the apiserver's
// JSON decoding, but float64 survives some merge-patch paths and fakes).
func currentReplicas(md *unstructured.Unstructured) (int64, bool) {
	v, found, _ := unstructured.NestedFieldNoCopy(md.Object, "spec", "replicas")
	if !found {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		return n, true
	case float64:
		return int64(n), true
	case int:
		return int64(n), true
	default:
		return 0, false
	}
}

// isControlPlane decides whether an MD looks like a control-plane pool.
// HEURISTIC, deliberately biased toward refusal (a false positive means "we
// won't scale it" — safe; a false negative on a real control plane would be
// dangerous): control-plane/master node-role labels on the MD or its machine
// template, or a name containing "control-plane"/"controlplane"/"master", or
// a delimiter-separated "cp" segment (so "prod-cp-1" matches but "cpx31" —
// a Hetzner machine type — does not).
func isControlPlane(md *unstructured.Unstructured) bool {
	labelPaths := [][]string{
		{"metadata", "labels"},
		{"spec", "template", "metadata", "labels"},
		{"spec", "template", "spec", "metadata", "labels"},
		{"spec", "template", "spec", "labels"},
	}
	for _, path := range labelPaths {
		m, found, _ := unstructured.NestedStringMap(md.Object, path...)
		if !found {
			continue
		}
		for _, key := range controlPlaneLabelKeys {
			if _, ok := m[key]; ok {
				return true
			}
		}
	}

	name := strings.ToLower(md.GetName())
	if strings.Contains(name, "control-plane") || strings.Contains(name, "controlplane") || strings.Contains(name, "master") {
		return true
	}
	for _, seg := range strings.FieldsFunc(name, func(r rune) bool {
		return r == '-' || r == '.' || r == '_'
	}) {
		if seg == "cp" {
			return true
		}
	}
	return false
}

// hasAutoscalerAnnotations reports whether the MD carries cluster-autoscaler
// node-group annotations (and which key matched, for the refusal detail).
func hasAutoscalerAnnotations(md *unstructured.Unstructured) (string, bool) {
	ann := md.GetAnnotations()
	for _, key := range autoscalerAnnotationKeys {
		if _, ok := ann[key]; ok {
			return key, true
		}
	}
	return "", false
}

// errDetail renders an error for an action detail: single line, bounded (the
// payload caps clamp again — this just keeps logs/reports readable). The
// truncation is rune-safe so a multi-byte apiserver message never yields
// invalid UTF-8.
func errDetail(err error) string {
	s := strings.ReplaceAll(err.Error(), "\n", " ")
	if r := []rune(s); len(r) > 160 {
		s = string(r[:160]) + "…"
	}
	return s
}

// sameVersion compares two Kubernetes versions ignoring a leading "v".
func sameVersion(a, b string) bool {
	return strings.TrimPrefix(a, "v") == strings.TrimPrefix(b, "v")
}
