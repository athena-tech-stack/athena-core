# Athena Kubernetes runner

This chart installs one replaceable supervisor and its Kubernetes permissions.
The Core server chart remains separate. Set `serverUrl` to either your Core
server or Athena Hosted; both use this same runner chart. The server may be in
another cluster. Runner and worker Pods must be able to reach that URL.

The release package pins the qualified compute image. Server, runner, and SDK
must implement the same exact protocol revisions. Before deploying the initial
durable-supervision cutover, drain work and outboxes from the previous protocols.

For a source build or registry mirror, set `image` to your compute image's
`repository@sha256:…` reference. Use the same compute image for the server's
`platformImages.kubernetesMaterializer` value (or
`ATHENA_KUBERNETES_MATERIALIZER_IMAGE` for a Compose server). Tags without a
digest are rejected. The chart's defaults remain the qualified release images.

## Installation

1. Create a compute identity for the intended Athena pool using
   `athena_compute_identity` with `action: create`. Its owner receives the
   enrollment token once. The identity selects the lab and pool; it is separate
   from the Kubernetes ServiceAccount.
2. Create a namespace and store the token in a Kubernetes Secret. Supply the
   token through a private file, not Helm values or source control:

   ```sh
   kubectl create namespace athena-compute
   kubectl -n athena-compute create secret generic athena-compute-enrollment \
     --from-file=token=/private/path/enrollment-token
   ```

3. Copy `values.example.yaml`, set `serverUrl`, and set `installationId` to a
   UUID generated once with `uuidgen`. Retain that UUID across Pod replacements,
   configuration updates, and reinstallations of this installation.
4. Install the release-matched chart:

   ```sh
   helm upgrade --install compute ./runner-chart-VERSION.tgz \
     --namespace athena-compute --values ./runner-values.yaml --wait
   ```

Operators maintain Helm values. The chart renders a ConfigMap containing the
runner's canonical configuration, read by `athena runner start --config`.
The runner validates it. There is no separate capabilities file or capability
flag. A configuration update replaces the supervisor while preserving its
installation, backend, dispatches, and existing Jobs. Each dispatch captures
its placement and secret references before launch.

## Authentication and permissions

The enrollment token authenticates the runner to Athena. Enrollment issues
short-lived endpoint credentials; the runner refreshes those during transport
reconnection. A replacement Pod uses the enrollment token and installation UUID
to reclaim the same endpoint after its previous supervisor releases its lease
or the lease expires. Late reports, renewals, and releases are generation-fenced.
Worker credentials belong to each dispatch and survive that handoff.

Rotate an enrollment token with `athena_compute_identity`'s `rotate_token`
action, replace the Kubernetes Secret, then restart the Deployment so its
environment receives the new token. Keep the identity and installation UUID.
Enrollment token rotation does not itself revoke current endpoint credentials.
Identity revocation is a separate Athena operation and requires active work and
Kubernetes Job cleanup to finish first. Lab deletion also waits for cleanup;
deleting an individual terminal Run preserves pending resource ownership.

The chart's namespace Role permits Job creation/observation/deletion and reading
Pod diagnostics. A narrow ClusterRole reads only this namespace's UID, so a
different cluster cannot reuse the installation merely because its API address
looks the same. The chart grants no Secret-reading permission. Installing these
RBAC objects requires an operator with the corresponding Kubernetes authority.
Worker Pods do not mount the runner's ServiceAccount token or enrollment token.

## GPUs

`acceleratorProfiles` declares physical resource names, node labels, and
tolerations. Block authors continue to request portable CPU, memory, GPU count,
and accelerator class. Kubernetes schedules the resulting Job. An empty profile
list supports CPU-only work. Profile names and accelerator classes are unique;
at most one profile may be the default for GPU requests without a class.

## Worker environment, secrets, and files

All worker configuration lives under `workers` in Helm values. The chart renders
this typed configuration; the runner validates references, destinations, and
collisions before enrollment. These settings apply only to Kubernetes workers.
The supervisor and code-materialization container do not receive them.

- `workers.env` supplies literal defaults or required ConfigMap key references.
  Block-authored environment values override these defaults.
- `workers.blockSecrets` maps declared block secret names to Secret names/keys in
  the installation namespace. Optional `asEnv` selects a named environment
  variable; optional `mountPath` selects a read-only file. Both may be supplied.
  Without either, Athena uses an internal environment variable for value access.
- `workers.configFiles` mounts individual ConfigMap keys as read-only files.
- `workers.serviceAccountName` assigns a dedicated Kubernetes ServiceAccount to
  worker Pods and enables `automountServiceAccountToken: true` for workload
  identity (AWS IRSA / GKE Workload Identity). When omitted, worker Pods keep
  `automountServiceAccountToken: false` and never receive the runner
  supervisor's ServiceAccount token.
- `workers.imagePullSecrets` attaches registry pull secrets to worker Pods.
- `workers.nodeSelector` and `workers.tolerations` set default placement for
  CPU-only worker Jobs (GPU Jobs continue to use `acceleratorProfiles`).

See `values.example.yaml` for all three forms. Create the referenced objects in
the installation namespace before running work. Athena uses native Kubernetes
references and requires no Secret-reading permission or admission webhook.

Blocks still declare secrets and read their values through `ctx.secrets[name]`.
Only declared names are injected. File-only secret delivery is read as UTF-8 by
the harness, preserving the value (including newlines); application code does
not create the file. Applications may also open a configured path directly.
A configured Kubernetes source takes precedence over a matching server secret,
suppressing server decryption and delivery. Missing objects or keys fail
explicitly; there is no server fallback.

Secret environment destinations cannot collide with defaults or block-authored
variables. `ATHENA_` variables are reserved. File destinations must be absolute,
non-overlapping paths outside Athena's runtime/workspace and system mounts.
For example, use `/etc/application/settings.yaml`; `/athena/workspace/settings.yaml`
is rejected. Invalid configuration is rejected before a Job is created.

Each dispatch records its selected defaults, references, and destinations before
launch. Replacement supervisors recover that configuration. Helm upgrades affect
new dispatches and do not rewrite existing Jobs. Athena never snapshots resolved
Secret/ConfigMap contents. Native environment values are set at container start;
file mounts use individual-key `subPath` mounts and do not refresh in place when
the source object changes. Use a new dispatch to pick up changed values.

The former top-level `blockSecrets` Helm value and `block_secrets` runner field
are rejected. Move their mappings under `workers.blockSecrets`. Server, runner,
and SDK must be upgraded as a drained cohort using matching release artifacts.
The release's Protobuf contracts define the exact `EndpointProtocolRevision` and
`BlockWorkerProtocolRevision` required by those artifacts.
Hosted migration 0069 converts stored references once; Core's baseline contains
the canonical schema. No old configuration or protocol reader remains.

## Replacement and removal

The chart uses one replica and `Recreate`. A PodDisruptionBudget with
`minAvailable: 1` protects the supervisor against voluntary eviction; it does
not prevent node failure or Deployment replacement. Readiness follows the
admitted Athena stream. Worker Jobs have their own Pods and continue through
supervisor shutdown. The replacement adopts the same Jobs and resumes pending
cancellation and cleanup from Athena's database, without the old Pod's volume.

The runner deletes a Job only for durable cancellation or terminal cleanup,
using its exact UID. API unavailability remains unknown. Confirmed worker loss
uses Athena's infrastructure retry policy; application checkpoints are still
needed to recover worker memory after worker loss.

Before removing an installation, finish or cancel its runs and wait for Job
cleanup. Uninstalling only the runner deliberately leaves worker Jobs running.
Reinstall with the same installation UUID, server, namespace, and compute
identity to resume supervision. Moving to another namespace/cluster requires a
new installation identity.
