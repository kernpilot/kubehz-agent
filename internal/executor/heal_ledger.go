// The heal ledger: the healing state of one pool that must survive an agent
// restart. It is one annotation on the pool's MachineDeployment, written with
// the same merge-patch verb the scaling and upgrade loops use. The agent
// keeps no other durable state, so a user resets a pool's healing state by
// removing the annotation.
//
// What the ledger holds:
//
//   - heals: the recent remediations of the pool (machine name, node name
//     and time), the input of the backoff, the hourly budget and the freeze
//     rule. A node that a heal names is not a static worker (see heal.go). The
//     agent writes the entry BEFORE it deletes the Machine. If the write
//     fails, nothing is deleted. If the delete then fails, the agent removes
//     the entry again (when that write fails too, the entry stays, which is
//     the conservative direction).
//   - frozen: set when a replacement does not join. The pool is not healed
//     again until every one of its machines serves, or a user removes the
//     annotation.
//   - brake: the start of a storm-brake episode, so that every beat of one
//     episode carries the same `since` (one record and one notification in
//     the api, also across a restart).
//
// The agent writes the annotation only when the state changes (a heal, a
// freeze, an unfreeze, a brake start or end), never on a pass that only
// reads. The value is small: heals older than healBackoffWindow go, and at
// most maxLedgerHeals entries stay.
package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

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

// ledgerBrake records the start of a storm-brake episode.
type ledgerBrake struct {
	At time.Time `json:"at"`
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
func (l *healLedger) replacementOf(created time.Time) (ledgerHeal, bool) {
	for _, h := range l.Heals {
		if !created.Before(h.At.Add(-replacementSkew)) {
			return h, true
		}
	}
	return ledgerHeal{}, false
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
// patch of the one annotation (null removes it when the ledger is empty).
// On success the annotation of the listed object is updated too, so the rest
// of the pass reads what it wrote.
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
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]any{HealLedgerAnnotation: value},
		},
	})
	if err != nil {
		return fmt.Errorf("marshal the heal ledger patch: %w", err)
	}
	pctx, cancel := context.WithTimeout(ctx, callTimeout)
	_, err = e.dyn.Resource(machines.MachineDeploymentGVR).Namespace(e.namespace).Patch(
		pctx, md.GetName(), types.MergePatchType, patch, metav1.PatchOptions{FieldManager: FieldManager})
	cancel()
	if err != nil {
		return err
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

// sinceText renders a ledger time for an action's Since field.
func sinceText(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
