//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/kernpilot/kubehz-agent/internal/actions"
	"github.com/kernpilot/kubehz-agent/internal/desired"
	"github.com/kernpilot/kubehz-agent/internal/executor"
	"github.com/kernpilot/kubehz-agent/internal/machines"
	"github.com/kernpilot/kubehz-agent/internal/state"
)

const (
	machineCRDName = "machines.cluster.k8s.io"
	healPool       = "pool-heal"
	// healWait bounds the waits on the real node: the node controller marks
	// a node that stopped reporting not Ready after its grace period (about
	// 40 to 50 seconds), and the agent floors both detection windows at 60
	// seconds.
	healWait = 6 * time.Minute
	// healKubelet is the kubelet version of the pool template and of every
	// Machine, so the pool never reads as rolling.
	healKubelet = "v1.35.8"
)

// TestHealingLoopAgainstRealNodes drives the healing loop on a kind cluster
// with two worker nodes. The Machines are bound to the real kind workers
// through status.nodeRef, and the test pauses one worker's container (docker
// pause: every process of the node stops, as on a hung server), so the node
// controller (not a fake) marks the node unhealthy. The paused container
// keeps its address, so unpause brings the same node back. Healing is the
// loop that deletes, so the test checks each guard on the real objects:
//
//  1. Both nodes Ready: nothing is deleted, nothing is written.
//  2. One node stops: its Machine is deleted, and the heal is in the ledger
//     annotation on the real MachineDeployment, written with a real merge
//     patch that leaves the spec alone.
//  3. A replacement (created by the test, as the MachineSet would) never
//     joins: it is NOT deleted, and the pool freezes. The stopped node now
//     has no Machine (no machine-controller deletes it), but its ledger heal
//     names it, so it is not reported as a static worker.
//  4. A new agent process (a restart) reads the freeze from the annotation
//     and still deletes nothing.
//  5. The node runs again and the replacement joins it: the pool is no
//     longer frozen.
//
// No machine-controller runs, so no server is created or deleted: the test
// only proves what the agent writes and deletes. It needs a kind cluster
// with two workers and the docker CLI (it pauses a kind node container, and
// unpauses it again at the end, also when it fails):
//
//	kind create cluster --name kubehz-agent-it --config test/integration/kind-heal.yaml
//	go test -tags integration -count=1 -v -run TestHealingLoopAgainstRealNodes ./test/integration/...
//	kind delete cluster --name kubehz-agent-it
//
// It refuses to run on a cluster whose nodes are not kind nodes.
func TestHealingLoopAgainstRealNodes(t *testing.T) {
	ctx := context.Background()
	cfg := restConfig(t)
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("kubernetes client: %v", err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("dynamic client: %v", err)
	}

	workers := kindWorkers(ctx, t, client)
	keep, stop := workers[0], workers[1]

	ensureMachineDeploymentCRD(ctx, t, dyn)
	ensureMachineCRD(ctx, t, dyn)
	ns := createNamespace(ctx, t, client)

	mds := dyn.Resource(executor.MachineDeploymentGVR).Namespace(ns)
	ms := dyn.Resource(machines.MachineGVR).Namespace(ns)
	create(ctx, t, mds, machineDeployment(healPool, 2))
	create(ctx, t, ms, healMachine("pool-heal-a", keep.name))
	create(ctx, t, ms, healMachine("pool-heal-b", stop.name))

	nodes := func() ([]*corev1.Node, error) {
		list, err := client.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
		if err != nil {
			return nil, err
		}
		out := make([]*corev1.Node, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, &list.Items[i])
		}
		return out, nil
	}
	doc := &desired.Doc{
		Revision:  21,
		Execution: desired.Execution{Healing: true},
		Healing: desired.Healing{
			Enabled:                   true,
			MaxUnhealthy:              1,
			NodeStartupTimeoutSeconds: 60,
			UnhealthyAfterSeconds:     60,
			CooldownSeconds:           300,
		},
	}
	healer, store := newHealExecutor(dyn, ns, nodes)

	// 1. Both nodes Ready.
	waitForReady(ctx, t, client, keep.name, corev1.ConditionTrue)
	waitForReady(ctx, t, client, stop.name, corev1.ConditionTrue)
	mdBefore := get(ctx, t, mds, healPool)
	healer.Reconcile(ctx, doc)
	if snap := store.Snapshot(); len(snap) != 0 {
		t.Fatalf("heal reports with every node Ready: %+v", snap)
	}
	if rv := get(ctx, t, mds, healPool).GetResourceVersion(); rv != mdBefore.GetResourceVersion() {
		t.Errorf("a pass with nothing to heal wrote the MachineDeployment (resourceVersion %s to %s)",
			mdBefore.GetResourceVersion(), rv)
	}

	// 2. One node stops.
	docker(t, "pause", stop.container)
	paused := true
	t.Cleanup(func() {
		if paused {
			if err := dockerRun("unpause", stop.container); err != nil {
				t.Errorf("unpause the kind node container %s: %v", stop.container, err)
			}
		}
	})
	waitForReady(ctx, t, client, stop.name, corev1.ConditionUnknown, corev1.ConditionFalse)
	pollReconcile(ctx, t, healer, doc, "the Machine of the stopped node to be deleted", func() bool {
		_, err := ms.Get(ctx, "pool-heal-b", metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	a := action(t, store, state.ActionHeal, "pool-heal-b")
	if a.Status != state.ActionDone || a.Reason != state.HealReplaced || a.Pool != healPool || a.Since == "" {
		t.Errorf("heal action = %+v, want done/replaced with pool and since", a)
	}
	if _, err := ms.Get(ctx, "pool-heal-a", metav1.GetOptions{}); err != nil {
		t.Fatalf("the Machine of the Ready node is gone: %v", err)
	}
	md := get(ctx, t, mds, healPool)
	l := ledgerOf(t, md)
	if len(l.Heals) != 1 || l.Heals[0].Machine != "pool-heal-b" || l.Heals[0].Node != stop.name {
		t.Fatalf("the ledger on the real MachineDeployment = %+v, want the one heal of node %s", l, stop.name)
	}
	if replicas(ctx, t, mds, healPool) != 2 || machines.MDKubeletVersion(md) != healKubelet {
		t.Errorf("the ledger patch changed the spec: %+v", md.Object["spec"])
	}

	// 3. The replacement never joins.
	create(ctx, t, ms, healMachine("pool-heal-c", ""))
	pollReconcile(ctx, t, healer, doc, "the pool to freeze", func() bool {
		return ledgerOf(t, get(ctx, t, mds, healPool)).Frozen != nil
	})
	if _, err := ms.Get(ctx, "pool-heal-c", metav1.GetOptions{}); err != nil {
		t.Fatalf("the replacement that never joined was deleted: %v", err)
	}
	frozen := action(t, store, state.ActionHeal, "pool-heal-c")
	if frozen.Status != state.ActionFailed || frozen.Reason != state.HealFrozen || frozen.Since == "" {
		t.Errorf("replacement action = %+v, want failed/frozen", frozen)
	}
	for _, a := range store.Snapshot() {
		if a.Target == stop.name {
			t.Errorf("the node of the healed Machine is reported: %+v", a)
		}
	}

	// 4. A restart reads the freeze from the annotation.
	restarted, store2 := newHealExecutor(dyn, ns, nodes)
	restarted.Reconcile(ctx, doc)
	if _, err := ms.Get(ctx, "pool-heal-c", metav1.GetOptions{}); err != nil {
		t.Fatalf("the restarted agent deleted the frozen pool's replacement: %v", err)
	}
	if a := action(t, store2, state.ActionHeal, "pool-heal-c"); a.Reason != state.HealFrozen || a.Since != frozen.Since {
		t.Errorf("after a restart: action = %+v, want frozen since %s", a, frozen.Since)
	}

	// 5. The node runs again and the replacement joins it.
	docker(t, "unpause", stop.container)
	paused = false
	waitForReady(ctx, t, client, stop.name, corev1.ConditionTrue)
	c := get(ctx, t, ms, "pool-heal-c")
	c.Object["status"] = map[string]any{"nodeRef": map[string]any{"kind": "Node", "name": stop.name}}
	if _, err := ms.Update(ctx, c, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("bind the replacement to %s: %v", stop.name, err)
	}
	restarted.Reconcile(ctx, doc)
	if l := ledgerOf(t, get(ctx, t, mds, healPool)); l.Frozen != nil {
		t.Errorf("the pool is still frozen after every machine serves: %+v", l)
	}
}

// kindWorker is one kind worker node and its container.
type kindWorker struct {
	name      string
	container string
}

// kindWorkers returns the cluster's worker nodes, sorted by name. Every node
// must be a kind node (providerID kind://docker/<cluster>/<container>): the
// test pauses a node container, and it must never do that to a real server.
func kindWorkers(ctx context.Context, t *testing.T, client kubernetes.Interface) []kindWorker {
	t.Helper()
	list, err := client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list nodes: %v", err)
	}
	var out []kindWorker
	for _, n := range list.Items {
		id := n.Spec.ProviderID
		if !strings.HasPrefix(id, "kind://") {
			t.Fatalf("node %s has providerID %q: this test pauses node containers and runs only on a kind cluster", n.Name, id)
		}
		if _, cp := n.Labels["node-role.kubernetes.io/control-plane"]; cp {
			continue
		}
		out = append(out, kindWorker{name: n.Name, container: id[strings.LastIndex(id, "/")+1:]})
	}
	if len(out) < 2 {
		t.Fatalf("the cluster has %d worker node(s), the test needs 2.\ncreate it with the test's kind config:\n"+
			"  kind create cluster --name kubehz-agent-it --config test/integration/kind-heal.yaml", len(out))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// newHealExecutor builds an executor whose restart baseline lies an hour in
// the past, so the five-minute restart cooldown does not hold the test up.
// Every later call of the clock is the real time, so every window the agent
// computes (detection, startup, replacement) uses real apiserver times.
func newHealExecutor(dyn dynamic.Interface, ns string, nodes executor.NodeSource) (*executor.Executor, *actions.Store) {
	var started atomic.Bool
	clock := func() time.Time {
		if !started.Load() {
			return time.Now().Add(-time.Hour)
		}
		return time.Now()
	}
	store := actions.New(nil)
	healer := executor.New(dyn, store, executor.Options{Namespace: ns, MaxReplicas: maxReplicas, Nodes: nodes, Now: clock})
	started.Store(true)
	return healer, store
}

// healMachine builds a Machine of the heal pool, bound to node ("" = not
// joined).
func healMachine(name, node string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "cluster.k8s.io/v1alpha1",
		"kind":       "Machine",
		"metadata": map[string]any{
			"name":   name,
			"labels": map[string]any{"workerset": healPool},
		},
		"spec": map[string]any{
			"versions": map[string]any{"kubelet": healKubelet},
		},
	}}
	if node != "" {
		u.Object["status"] = map[string]any{"nodeRef": map[string]any{"kind": "Node", "name": node}}
	}
	return u
}

// healLedger is the part of the agent's ledger annotation the test reads.
type healLedger struct {
	Heals []struct {
		Machine string    `json:"machine"`
		Node    string    `json:"node"`
		At      time.Time `json:"at"`
	} `json:"heals"`
	Frozen *struct {
		Machine string `json:"machine"`
	} `json:"frozen"`
}

func ledgerOf(t *testing.T, md *unstructured.Unstructured) healLedger {
	t.Helper()
	var l healLedger
	raw, ok := md.GetAnnotations()[executor.HealLedgerAnnotation]
	if !ok {
		return l
	}
	if err := json.Unmarshal([]byte(raw), &l); err != nil {
		t.Fatalf("the ledger annotation is not valid JSON: %v (%q)", err, raw)
	}
	return l
}

// pollReconcile runs a healing pass every five seconds until done holds.
func pollReconcile(ctx context.Context, t *testing.T, healer *executor.Executor, doc *desired.Doc, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(healWait)
	for {
		healer.Reconcile(ctx, doc)
		if done() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", healWait, what)
		}
		time.Sleep(5 * time.Second)
	}
}

// waitForReady waits until the node's Ready condition has one of the given
// statuses.
func waitForReady(ctx context.Context, t *testing.T, client kubernetes.Interface, node string, want ...corev1.ConditionStatus) {
	t.Helper()
	deadline := time.Now().Add(healWait)
	for {
		n, err := client.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
		if err == nil {
			for _, c := range n.Status.Conditions {
				if c.Type != corev1.NodeReady {
					continue
				}
				for _, w := range want {
					if c.Status == w {
						return
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for node %s to be Ready=%v", healWait, node, want)
		}
		time.Sleep(2 * time.Second)
	}
}

// docker runs one docker CLI command against a kind node container and
// fails the test when it fails.
func docker(t *testing.T, verb, container string) {
	t.Helper()
	if err := dockerRun(verb, container); err != nil {
		t.Fatalf("%v", err)
	}
}

// dockerRun runs one docker CLI command against a kind node container,
// bounded in time.
func dockerRun(verb, container string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", verb, container).CombinedOutput(); err != nil {
		return fmt.Errorf("docker %s %s: %w\n%s", verb, container, err, out)
	}
	return nil
}

// ensureMachineCRD installs a stand-in for machine-controller's Machine CRD
// (cluster.k8s.io/v1alpha1). It keeps unknown fields and has no status
// subresource, so the test can set status.nodeRef the way machine-controller
// does after a join.
func ensureMachineCRD(ctx context.Context, t *testing.T, dyn dynamic.Interface) {
	t.Helper()
	crd := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata": map[string]any{
			"name": machineCRDName,
			// cluster.k8s.io is a protected group; see
			// ensureMachineDeploymentCRD.
			"annotations": map[string]any{
				"api-approved.kubernetes.io": "unapproved, legacy API",
			},
		},
		"spec": map[string]any{
			"group": "cluster.k8s.io",
			"names": map[string]any{
				"kind":     "Machine",
				"listKind": "MachineList",
				"plural":   "machines",
				"singular": "machine",
			},
			"scope": "Namespaced",
			"versions": []any{map[string]any{
				"name":    "v1alpha1",
				"served":  true,
				"storage": true,
				"schema": map[string]any{"openAPIV3Schema": map[string]any{
					"type":                                 "object",
					"x-kubernetes-preserve-unknown-fields": true,
				}},
			}},
		},
	}}
	if _, err := dyn.Resource(crdGVR).Create(ctx, crd, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("install the Machine CRD: %v", err)
	}
	waitFor(t, "the Machine CRD to be established", func() bool {
		got, err := dyn.Resource(crdGVR).Get(ctx, machineCRDName, metav1.GetOptions{})
		if err != nil {
			return false
		}
		conds, _, _ := unstructured.NestedSlice(got.Object, "status", "conditions")
		for _, c := range conds {
			m, ok := c.(map[string]any)
			if ok && m["type"] == "Established" && m["status"] == "True" {
				return true
			}
		}
		return false
	})
}
