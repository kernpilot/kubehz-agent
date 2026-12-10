# Deploying kubehz-agent (live view + desired state)

**Install the agent with `lo kubehz deploy`.** Set `spec.kubehz.agent: operator`
(with `access: registered` or `managed`) in the `cluster.lok8s.yaml` of the
cluster, then run `lo kubehz deploy`. lok8s ships these manifests, fills in
what they leave open, and creates the identity of the cluster first. With
`access: managed`, it also applies the acting overlay (`deploy/managed/`).

A raw `kubectl apply` of these manifests lacks three things, and without them
the agent cannot report:

- **The kubehz API URL.** The ConfigMap `kubehz-live-agent-config` holds
  `KUBEHZ_API_URL_PLACEHOLDER`. `lo kubehz deploy` puts `spec.kubehz.apiUrl`
  there.
- **The cluster id.** The same ConfigMap holds `CLUSTER_ID_PLACEHOLDER`.
  `lo kubehz deploy` puts the domain of the cluster there.
- **The Secret `kubehz-agent`** in `kubehz-system`: the identity of the
  cluster. Only the lok8s heartbeat bootstrap creates it (see the shared
  objects below).

**On a lok8s cluster, update the agent only with `lo kubehz deploy`**, after a
lok8s release that carries the newer manifests. An apply of a newer
`install.yaml` there puts the two placeholders back.

The raw manifests, for reference (each one needs the three things above):

```bash
# One exact release, pinned: that release's own manifests (vX.Y.Z = the tag).
# Registered tier: observe + report only (no ACTING RBAC; the single write is
# the ClusterInventory status mirror, see below).
kubectl apply -f https://github.com/kernpilot/kubehz-agent/releases/download/vX.Y.Z/install.yaml
# Managed tier: adds the acting permission for server-gated worker scaling.
kubectl apply -f https://github.com/kernpilot/kubehz-agent/releases/download/vX.Y.Z/install-managed.yaml

# Or from this tree, on main only (a tag holds an older image):
kubectl apply -k deploy/
kubectl apply -k deploy/managed/
```

A release's manifests carry that release's own image. `deploy/` on `main`
pins the newest release. At a tag, `deploy/` holds the manifests of that tag
but an **older** image: the image digest of a tag exists only after the tag is
built, so the tag cannot hold it (see [Image](#image)). That mix is not a
release, so do not install from a tag. `SHA256SUMS` on the release covers both
manifests.

## The base/managed RBAC split

The base carries **no acting permission**: read-only on nodes/pods/events and
the lok8s `ClusterInventory` (`clusterinventories.lok8s.dev`), plus one
narrowly-scoped write — `patch` on `clusterinventories/status`. That write is
a **visibility feature, not acting** (which is why it lives in the base, so
registered-tier users get it too): the agent mirrors the server-computed
addon `availableUpdates` onto the status of the cluster's own reporting
object, making updates `kubectl`-visible without a dashboard
(`kubectl get clusterinventory cluster -o yaml`). Nothing reconciles that
status — no machine, pod, or credential can be moved through it — and the
status subresource cannot touch the lo-owned spec. Dropping the rule only
loses the kubectl mirror (the agent warns once and keeps beating).

`deploy/managed/` is the base **plus** `rbac-managed.yaml`, which grants
exactly four things to the `kubehz-live-agent` ServiceAccount:

1. **MachineDeployment patch** (namespaced Role, kube-system):
   `list,patch` on `machinedeployments.cluster.k8s.io` (KubeOne's
   machine-controller API group — **not** `cluster.x-k8s.io`). Patch covers
   the two spec fields the executors edit: `spec.replicas` (P3 scaling) and
   `spec.template.spec.versions.kubelet` (P6 worker rolls), and one
   annotation, `kubehz.dev/heal-ledger` (the P5 healing state; metadata, so
   it starts no roll).
2. **Machine list + delete** (same Role): the list feeds `machineIssues[]`
   and the P5/P6 loops; **delete is the P5 self-healing permission** — loudly
   documented in the file, removable independently (healing then fails
   closed as a reported Forbidden). Neither resource gets `get` or `watch`:
   the agent reads both with one LIST per pass and runs no informer on them.
3. **Pods delete** (ClusterRole `kubehz-live-agent-eviction-unwedge` —
   delete verb ONLY): exists solely to **unwedge evictions of heal-deleted
   machines' dead nodes**. When healing deletes a Machine whose node is
   truly unreachable, the pods stuck Terminating there never confirm and
   machine-controller retries eviction forever — a zombie server billing the
   user. After `KUBEHZ_HEAL_EVICTION_TIMEOUT_SECONDS` (default 300) the
   agent force-deletes exactly those already-Terminating pods, once per
   machine, UID-preconditioned, and only while the node is still
   unreachable. It has to be a ClusterRole (the stuck pods span arbitrary
   namespaces); drop it and the unwedge is disabled while healing keeps
   working.

4. **The acting Lease** (namespaced Role, kubehz-system): `create` on
   `leases.coordination.k8s.io` plus `get,update` on the single name
   `kubehz-live-agent`. Acting is single-writer — the per-pool cooldown, the
   in-flight budget and the one-pool-at-a-time roll are per-process state
   that a second replica cannot see, so two actors would double every bound.
   **Without this Role the agent does not act at all**: it logs once that
   it may not read the lease, keeps reporting, and reads it again every 5
   minutes. Upgrading from an agent that predates leader election means
   re-applying this overlay.

Every write is executed only when the platform's `/desired` document
authorizes it — the overlay grants ability, never intent.

**Registered-tier users should apply the base, not the overlay** — acting is
server-gated off for their tier, so the extra permissions buy nothing and
least privilege says an unused write should not exist. Without the overlay a
(mis)authorized acting attempt fails closed as a reported Forbidden action.

If you relocate the pools (`KUBEHZ_MD_NAMESPACE`), move the Role's
`namespace` in `rbac-managed.yaml` accordingly — the machine-side grants are
deliberately namespaced Roles.

## Coexistence with the bash heartbeat CronJob (read this first)

Two kubehz agents can run in the same cluster:

| | bash heartbeat (registered tier) | **this agent** (live view, managed tier) |
|---|---|---|
| workload | CronJob `kubehz-heartbeat` (lok8s-managed) | Deployment `kubehz-live-agent` |
| SA / RBAC / ConfigMap prefix | `kubehz-agent*` | `kubehz-live-agent*` |
| ClusterRole rules | nodes, componentstatuses, namespaces, CSRs, `/readyz`, `/version`, kube-system pod list, Secret **create** | nodes/pods/events/clusterinventories `get,list,watch` + CSRs `list` + `/readyz`,`/version` `get` + clusterinventories/status `patch` + scoped Secret `get` |

The name split is deliberate and load-bearing: the two RBAC sets are
**different**, so reusing the `kubehz-agent*` names would overwrite the
CronJob's ClusterRole/Role and break its component-health heartbeat. Applying
this kustomization never touches the CronJob agent; it may **coexist with or
replace** it. The live agent reports `components[]` and `certificates` itself
(the CronJob's reads, ported — README "The payload"), so replacing the
CronJob loses nothing; lok8s does exactly that in operator mode
(`KUBEHZ_HEARTBEAT_OWNER=operator` silences the CronJob so one producer
beats).

Shared objects (used, never modified, by this stack):

- **Namespace `kubehz-system`** — created if absent. Carries **no**
  `pod-security.kubernetes.io/enforce` label on purpose: the namespace is
  shared, and enforcing `restricted` would block the CronJob's pods. The live
  agent's own pod spec is restricted-compliant regardless.
- **Secret `kubehz-agent`** (keys `agent-token`, `claim-code`) — the cluster's
  identity, bootstrapped by the lok8s heartbeat plumbing (create-if-absent,
  never rotated). The Deployment mounts only the `agent-token` key read-only.
  **Do not rename references to this Secret**; both agents authenticate with it.

## Image

The Deployment pins the image **by digest** (a multi-arch index — `linux/amd64`
and `linux/arm64`, because customer worker nodes are not all x86). The
committed default is the **public** package
`ghcr.io/kernpilot/kubehz-agent@sha256:…`, which anyone can pull without a
registry login. That is the ref a customer cluster resolves.

Which digest the tree holds:

- On `main`: the newest release. After each release, a commit sets the image
  to the digest in that release's `digest.txt`, so `kubectl kustomize deploy/`
  pins the same image as the release's `install.yaml`.
- At a tag `vX.Y.Z`: an older image (at v0.2.0, the v0.1.0 image) next to the
  manifests of `vX.Y.Z`. The digest of `vX.Y.Z` exists only after the tag is
  built, so the tag cannot hold it. Do not install from a tag. For exactly
  `vX.Y.Z`, apply that release's `install.yaml` or `install-managed.yaml`.

A mirror (an internal one, an air-gapped copy, or a pull-through cache) is an
**override**, not the default. A default on a private or network-restricted
registry is an `ImagePullBackOff` for anyone outside that network.

```yaml
# deploy/kustomization.yaml (or deploy/managed/kustomization.yaml)
images:
  - name: ghcr.io/kernpilot/kubehz-agent
    newName: registry.example.com/mirror/kubehz-agent
    digest: sha256:<the same digest>
```

Keep the digest and change only the registry. One build is mirrored by digest,
so the bytes are identical either way.

Never deploy a moving tag (`main`, `latest`). A digest is the only ref that
`cosign verify` and a rollback can reason about. The release artifacts hold to
the same rule: `install.yaml` and `install-managed.yaml` on each GitHub Release
are rendered from this tree with that release's digest already substituted, and
the release workflow fails if either still carries a tag.

### Verify before you run it

Every released digest is signed keyless through the GitHub Actions OIDC
identity, with an attested SPDX SBOM. There is no key to trust and no account
to hold — the certificate names the workflow, repo and ref that built the
bytes.

```bash
digest=sha256:...                       # from digest.txt on the release, or the manifest above

cosign verify \
  --certificate-identity-regexp '^https://github.com/kernpilot/kubehz-agent/\.github/workflows/release\.yaml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  "ghcr.io/kernpilot/kubehz-agent@${digest}"

cosign verify-attestation --type spdxjson \
  --certificate-identity-regexp '^https://github.com/kernpilot/kubehz-agent/\.github/workflows/release\.yaml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  "ghcr.io/kernpilot/kubehz-agent@${digest}"
```

The release workflow runs both commands against the published image before it
publishes the release, so a digest that a customer cannot verify never ships.
Images built from `main` by `ci.yaml` are signed under that workflow's identity
instead — widen the regexp to `/\.github/workflows/` if you verify one of those.

## Migrating from the pre-rename scaffold

Early scaffold manifests (before 2026-07-06) named these resources
`kubehz-agent*`, silently overwriting the CronJob agent's RBAC. If such a
cluster exists:

1. `kubectl apply -k deploy/` (creates the `kubehz-live-agent*` set; the old
   Deployment keeps running until step 2).
2. Delete the old Go-agent resources: `kubectl -n kubehz-system delete deploy
   kubehz-agent` (the SA/ClusterRole/CRB named `kubehz-agent` belong to the
   CronJob agent — leave them, but their **rules** were clobbered, so:)
3. Re-apply the bash agent's manifests (lok8s `libs/kubehz/manifests/agent/`)
   to restore its ClusterRole/Role rules, and remove the
   `kubehz-agent-secret` Role/RoleBinding drift the scaffold introduced there
   (the lok8s copy grants Secret `create` for bootstrap; the scaffold's did not).
