// The heal ledger: the healing state of one pool that must survive an agent
// restart. It is one annotation on the pool's MachineDeployment, written with
// the same merge-patch verb the scaling and upgrade loops use. The agent
// keeps no other durable state, so a user resets a pool's healing state by
// removing the annotation. A running agent also counts its own heals of the
// last six hours in memory for the budgets and the backoff (heal.go
// budgetTimes), so after a removal those still hold until they age out or
// the agent restarts.
//
// What the ledger holds:
//
//   - heals: the recent remediations of the pool (machine name, node name
//     and time), the input of the backoff, the hourly budget and the freeze
//     rule. A node that a heal names is not a static worker (see heal.go). The
//     agent writes the entry BEFORE it deletes the Machine. If the write
//     fails, nothing is deleted. If the apiserver then refuses the delete
//     (see deleteRefused), the agent removes the entry again. A delete whose
//     result is unknown (a timeout, a dropped connection, a 5xx) keeps the
//     entry, because the apiserver can have deleted the Machine. When the
//     removal fails too, the entry stays, which is the conservative
//     direction.
//   - frozen: set when a replacement does not join. The pool is not healed
//     again until every one of its machines serves, or a user removes the
//     annotation.
//   - brake: the start of a storm-brake episode, so that every beat of one
//     episode carries the same `since` (one record and one notification in
//     the api, also across a restart), and its end. After the end, the pool
//     holds for unhealthyAfter (heal.go brakeHold). The ended episode stays
//     in the ledger until the hold is over, so that a restart keeps the
//     rest of the hold. An agent without the hold ignores the end and
//     removes the record, so the format version stays 1.
//
// The agent writes the annotation only when the state changes (a heal, a
// freeze, an unfreeze, a brake start or end, the end of a hold), never on a
// pass that only reads. The value is small: heals older than
// healBackoffWindow go, and at most maxLedgerHeals entries stay. A pass also
// drops them when it reads the ledger (settle), so an old heal has no effect
// even when nothing was written since.
//
// Each write carries the resourceVersion of the MachineDeployment that the
// pass listed. When the object changed since (a second agent replica during
// a lease handover, a user edit, a scale or upgrade patch), the apiserver
// refuses the write with a conflict. The pass then lists the pool again,
// reads the current ledger and does not make the change; the next pass
// decides on the current state. Two writers can thus never overwrite each
// other's heals, so they cannot go past the budgets together.
package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/kernpilot/kubehz-agent/internal/machines"
)

// HealLedgerAnnotation is the MachineDeployment annotation that holds the
// pool's heal ledger.
const HealLedgerAnnotation = "kubehz.dev/heal-ledger"

// healLedgerVersion is the ledger format. A ledger with another version is
// unreadable, and its pool is not healed until a user removes it.
const healLedgerVersion = 1

const (
	// healBackoffWindow: heals older than this do not count for the backoff,
	// and the ledger drops them.
	healBackoffWindow = 6 * time.Hour
	// maxHealBackoff caps the backoff wait.
	maxHealBackoff = 6 * time.Hour
	// healBudgetWindow is the window of the hourly heal budgets.
	healBudgetWindow = time.Hour
	// healBudgetPerPool: at most this many heals of one pool per hour. The
	// spec's per-pool remediation budget. It is an agent constant, so a
	// document cannot raise it.
	healBudgetPerPool = 2
	// healBudgetPerCluster: at most this many heals across all pools per
	// hour. The storm brake and the in-flight budget count per pool, so this
	// is the bound for a cluster with many pools.
	healBudgetPerCluster = 4
	// maxLedgerHeals caps the heals one ledger keeps.
	maxLedgerHeals = 16
	// replacementSkew: a Machine created at most this long before a ledger
	// heal still counts as that heal's replacement. The heal time is the
	// agent's clock and the creation time is the apiserver's, so the rule
	// allows for a small difference between the two. A larger value only
	// freezes more pools, which is the conservative direction.
	replacementSkew = 2 * time.Minute
)

// healLedger is the value of HealLedgerAnnotation.
type healLedger struct {
	V      int           `json:"v"`
	Heals  []ledgerHeal  `json:"heals,omitempty"`
	Frozen *ledgerFreeze `json:"frozen,omitempty"`
	Brake  *ledgerBrake  `json:"brake,omitempty"`
}

// ledgerHeal is one remediation. Node is the node of the deleted Machine
// ("" for a Machine that never joined, and in a ledger of an older agent).
type ledgerHeal struct {
	Machine string    `json:"machine"`
	Node    string    `json:"node,omitempty"`
	At      time.Time `json:"at"`
}

// ledgerFreeze records why and when the pool froze.
type ledgerFreeze struct {
	At      time.Time `json:"at"`
	Machine string    `json:"machine"`
	Reason  string    `json:"reason"`
}

// ledgerBrake records a storm-brake episode: its start, and its end when
// the pool has no more candidates than maxUnhealthy (zero while the episode
// goes on). An ongoing episode writes no end.
type ledgerBrake struct {
	At    time.Time `json:"at"`
	Ended time.Time `json:"ended,omitzero"`
}

// empty reports whether the ledger holds nothing (the annotation is then
// removed instead of written).
func (l *healLedger) empty() bool {
	return len(l.Heals) == 0 && l.Frozen == nil && l.Brake == nil
}

// clone returns a deep copy, so a failed write leaves the pass's copy as it
// was.
func (l *healLedger) clone() *healLedger {
	out := &healLedger{V: l.V}
	out.Heals = append([]ledgerHeal(nil), l.Heals...)
	if l.Frozen != nil {
		f := *l.Frozen
		out.Frozen = &f
	}
	if l.Brake != nil {
		b := *l.Brake
		out.Brake = &b
	}
	return out
}

// prune drops the heals outside healBackoffWindow and keeps at most
// maxLedgerHeals, the newest.
func (l *healLedger) prune(now time.Time) {
	kept := l.Heals[:0]
	for _, h := range l.Heals {
		if now.Sub(h.At) < healBackoffWindow {
			kept = append(kept, h)
		}
	}
	sort.Slice(kept, func(i, j int) bool { return kept[i].At.Before(kept[j].At) })
	if len(kept) > maxLedgerHeals {
		kept = kept[len(kept)-maxLedgerHeals:]
	}
	l.Heals = kept
}

// healsWithin returns the heals newer than now-window, oldest first.
func (l *healLedger) healsWithin(now time.Time, window time.Duration) []ledgerHeal {
	var out []ledgerHeal
	for _, h := range l.Heals {
		if now.Sub(h.At) < window {
			out = append(out, h)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out
}

// lastHeal returns the newest heal time (zero when there is none).
func (l *healLedger) lastHeal() time.Time {
	var last time.Time
	for _, h := range l.Heals {
		if h.At.After(last) {
			last = h.At
		}
	}
	return last
}

// replacementOf reports whether a Machine created at created is the
// replacement of a ledger heal: created at most replacementSkew before a
// heal, or after it.
//
// The relation has an upper bound too: the Machine must be created at most
// window after the heal. machine-controller creates a replacement soon after
// the delete, so a machine that comes much later (a scale-up) is not one,
// and its failure to join does not freeze the pool.
func (l *healLedger) replacementOf(created time.Time, window time.Duration) (ledgerHeal, bool) {
	for _, h := range l.Heals {
		if !created.Before(h.At.Add(-replacementSkew)) && !created.After(h.At.Add(window)) {
			return h, true
		}
	}
	return ledgerHeal{}, false
}

// settle readies a ledger that a pass read from the cluster for decisions at
// now. A heal time after now counts as now: the clock of the agent that wrote
// it was ahead, or this clock stepped back. Such a heal then sorts before a
// heal of this pass, and every wait that it starts runs in full from now (a
// clock that steps back never makes a backoff shorter, and the clamp keeps it
// from growing without bound). Then prune drops the heals outside
// healBackoffWindow, so an old heal neither freezes the pool on a later
// machine nor hides a static worker. The freeze and brake times stay as they
// are: they are the since of an event and must not move.
func (l *healLedger) settle(now time.Time) {
	for i := range l.Heals {
		if l.Heals[i].At.After(now) {
			l.Heals[i].At = now
		}
	}
	l.prune(now)
}

// clampKey names one heal of a pool ledger as the annotation holds it.
type clampKey struct {
	pool    string
	machine string
	at      int64 // the heal time of the annotation, in Unix nanoseconds
}

// settleLedger is settle with this process's memory of the heal times after
// now. Such a heal counts as at the time at which this process first read
// it, on every pass: the heal was written before that read, so the waits
// that start from it stay in full. Without the memory, the heal would count
// as at now on each pass, and the since of a budget pause would move from
// pass to pass (the api records each new since as a new event). seen
// collects the remembered heals of the pass, so that the caller can forget
// the others.
func (e *Executor) settleLedger(pool string, l *healLedger, now time.Time, seen map[clampKey]bool) {
	for i := range l.Heals {
		h := &l.Heals[i]
		k := clampKey{pool: pool, machine: h.Machine, at: h.At.UnixNano()}
		if t, ok := e.clampedHeals[k]; ok {
			h.At = t
		} else if h.At.After(now) {
			e.clampedHeals[k] = now
			h.At = now
		} else {
			continue
		}
		seen[k] = true
	}
	l.settle(now)
}

// insertHealSorted inserts h into heals, which is sorted oldest first, and
// keeps the order (the budget rules read the newest entries at the end).
func insertHealSorted(heals []ledgerHeal, h ledgerHeal) []ledgerHeal {
	i := sort.Search(len(heals), func(i int) bool { return heals[i].At.After(h.At) })
	heals = append(heals, ledgerHeal{})
	copy(heals[i+1:], heals[i:])
	heals[i] = h
	return heals
}

// healBackoff is the wait after a pool's last heal when the pool had n heals
// inside healBackoffWindow: the cooldown for the first, then doubled for
// each further heal, capped at maxHealBackoff (or at the cooldown, when the
// cooldown is longer). It is never shorter than the cooldown.
func healBackoff(cooldown time.Duration, n int) time.Duration {
	if n <= 0 {
		return 0
	}
	limit := max(maxHealBackoff, cooldown)
	wait := cooldown
	for i := 1; i < n && wait < limit; i++ {
		wait *= 2
	}
	return min(wait, limit)
}

// readHealLedger parses the pool's ledger from its MachineDeployment. No
// annotation is an empty ledger. A value the agent cannot read returns an
// error, and the caller refuses to heal the pool.
func readHealLedger(md *unstructured.Unstructured) (*healLedger, error) {
	raw, ok := md.GetAnnotations()[HealLedgerAnnotation]
	if !ok || raw == "" {
		return &healLedger{V: healLedgerVersion}, nil
	}
	var l healLedger
	if err := json.Unmarshal([]byte(raw), &l); err != nil {
		return nil, fmt.Errorf("annotation %s is not valid JSON: %w", HealLedgerAnnotation, err)
	}
	if l.V != healLedgerVersion {
		return nil, fmt.Errorf("annotation %s has format version %d, the agent reads version %d",
			HealLedgerAnnotation, l.V, healLedgerVersion)
	}
	return &l, nil
}

// writeHealLedger stores the ledger on the pool's MachineDeployment: a merge
// patch of the one annotation (null removes it when the ledger is empty),
// with the resourceVersion of md as a precondition. On success md becomes the
// patched object, so the rest of the pass reads what it wrote and its next
// write carries the new resourceVersion. A conflict is returned as it is;
// storeLedger handles it.
func (e *Executor) writeHealLedger(ctx context.Context, md *unstructured.Unstructured, l *healLedger, now time.Time) error {
	l.prune(now)
	var value any
	if !l.empty() {
		l.V = healLedgerVersion
		b, err := json.Marshal(l)
		if err != nil {
			return fmt.Errorf("marshal the heal ledger: %w", err)
		}
		value = string(b)
	}
	meta := map[string]any{
		"annotations": map[string]any{HealLedgerAnnotation: value},
	}
	// The precondition. Without a resourceVersion (an object that never had
	// one) the patch is unconditional, as before.
	if rv := md.GetResourceVersion(); rv != "" {
		meta["resourceVersion"] = rv
	}
	patch, err := json.Marshal(map[string]any{"metadata": meta})
	if err != nil {
		return fmt.Errorf("marshal the heal ledger patch: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, callTimeout)
	got, err := e.dyn.Resource(machines.MachineDeploymentGVR).Namespace(e.namespace).Patch(
		pctx, md.GetName(), types.MergePatchType, patch, metav1.PatchOptions{FieldManager: FieldManager})
	cancel()
	if err != nil {
		return err
	}
	if got != nil && got.GetName() == md.GetName() {
		md.Object = got.Object
		return nil
	}
	ann := md.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	if s, ok := value.(string); ok {
		ann[HealLedgerAnnotation] = s
	} else {
		delete(ann, HealLedgerAnnotation)
	}
	md.SetAnnotations(ann)
	return nil
}

// storeLedger writes next as the ledger of the pool st. On success the pass
// reads next. On a conflict (the MachineDeployment changed since the pass
// listed it) the pool is read again (rereadPool) and the change is not made:
// the pass reads the current ledger, and the next pass decides again. On any
// other error the pass keeps the ledger it had. The caller decides what a
// failed write means for the rest of the pass.
func (e *Executor) storeLedger(ctx context.Context, st *poolHealState, next *healLedger, now time.Time) error {
	err := e.writeHealLedger(ctx, st.md, next, now)
	switch {
	case err == nil:
		st.ledger, st.ledgerErr = next, nil
	case apierrors.IsConflict(err):
		e.rereadPool(ctx, st, now)
	}
	return err
}

// rereadPool lists the MachineDeployments again (the agent has list, not get,
// on them) and reads the current object and ledger of the pool st. When that
// fails, the ledger of the pool is unknown for the rest of the pass, and the
// pass refuses to heal the pool (ledgerErr), which is the conservative
// direction. Either way the pool is marked changed: the rest of its state
// (the roll, the counts) comes from the first list, so the pass deletes
// nothing more in it.
func (e *Executor) rereadPool(ctx context.Context, st *poolHealState, now time.Time) {
	st.changed = true
	name := st.md.GetName()
	lctx, cancel := context.WithTimeout(ctx, callTimeout)
	mds, err := machines.ListMachineDeployments(lctx, e.dyn, e.namespace)
	cancel()
	if err == nil {
		err = fmt.Errorf("MachineDeployment %s is gone", name)
		for i := range mds {
			if mds[i].GetName() == name {
				st.md.Object = mds[i].Object
				err = nil
				break
			}
		}
	}
	if err != nil {
		st.ledger, st.ledgerErr = nil, fmt.Errorf("the MachineDeployment changed, and reading it again failed: %w", err)
		return
	}
	st.ledger, st.ledgerErr = readHealLedger(st.md)
	if st.ledger != nil {
		// The heals that this read remembers stay until the next pass reads
		// the pools again (poolHealStates).
		e.settleLedger(name, st.ledger, now, make(map[clampKey]bool))
	}
}

// sinceText renders a ledger time for an action's Since field.
func sinceText(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
