# Athena Core Helm release

This chart deploys the Athena Core edge and its loopback runtime worker. The
default release images, source commit, edition, and chart version are recorded
in the packaged artifact. Operator values configure the installation.

For a source build or registry mirror, set `image.reference` to your Core image
and `platformImages.kubernetesMaterializer` to your compute image. Both require
`repository@sha256:…` references. For changed source, set `sourceSha` to the
40-character source commit used to build your images. Configure the runner chart
with the same compute digest. Release defaults remain the images qualified
together by Athena; custom builds must keep the protocols aligned.

The chart expects two durable services outside the chart:

- PostgreSQL, with its hostname and database identity in `database`
- S3-compatible or native GCS object storage, selected independently for each
  store in `config`

Create those services and buckets first. Copy `values.example.yaml`, set the
public URLs and service endpoints, and create the existing Secret named by
`secretName`:

```bash
kubectl create namespace athena-core
kubectl --namespace athena-core create secret generic athena-core-runtime \
  --from-literal=POSTGRES_PASSWORD='...' \
  --from-literal=ATHENA_CONTROL_API_SECRET_KEY='at-least-32-random-characters' \
  --from-literal=ATHENA_CREDENTIAL_KEY='one-fernet-key' \
  --from-literal=ATHENA_WORKER_TOKEN='one-long-random-worker-token' \
  --from-literal=RESEND_API_KEY='...'
```

Private user-supplied worker images need their own registry credentials in
each endpoint's configured namespace, attached to its `default` ServiceAccount.
A Secret in the chart namespace alone does not cover those compute Jobs.

The generated chart defaults explicitly materialize the Core deployment-wide
team limits under `config`, using the same defaults embedded by the runtime.
Review them when upgrading and override individual values in installation
values only when different limits are needed. `ATHENA_CORE_MAX_TEAM_SEATS` accepts `"unlimited"` or a
positive integer. The other capacity limits must be positive integers, while
the storage quota may be zero or greater.

When an S3 backend does not receive credentials through workload identity,
add `MANAGED_ARTIFACT_STORE_S3_ACCESS_KEY_ID`,
`MANAGED_ARTIFACT_STORE_S3_SECRET_ACCESS_KEY`,
`CODE_BUNDLE_STORE_S3_ACCESS_KEY_ID`, and
`CODE_BUNDLE_STORE_S3_SECRET_ACCESS_KEY` to the same Secret. Provider and web
search credentials are optional Secret keys. Native GCS can use the pod's
service account through the cluster's workload-identity mechanism.

Validation, migration, edge, and worker use the same environment projection.
Chart `config` values and `database` identity take precedence over overlapping
Secret keys. `ATHENA_AUTH_OIDC_PROVIDERS_JSON` belongs exclusively in the runtime
Secret because its providers can contain client credentials; omit it for the
default empty provider list. The chart rejects that key in `config` rather than
masking a confidential declaration with a public default.

Configuration is rendered directly into Pod templates, so changing chart
settings replaces the consuming Pods. After changing the external runtime
Secret, validate the candidate again and explicitly restart the Deployment with
`kubectl rollout restart`; a Secret change alone does not update process environments.

The default Service is `ClusterIP`. Attach the cluster's HTTPS ingress to port
8000 or set `service.type: LoadBalancer`; make `CORS_ORIGINS`, `FRONTEND_URL`,
and `SERVER_PUBLIC_URL` match that HTTPS origin. Set `ATHENA_INSPECTOR_ORIGIN`
to a distinct HTTPS origin on the same registrable site, routed to the same
service; Athena exposes only inspector bundle assets on that host. Configured object-store
origins must likewise be reachable by their intended clients.

Configure request-rate abuse protection at that ingress before exposing the service publicly.
Cover all application paths, including `/mcp`, native gRPC, inspectors, and unknown URLs, with a
generous source-IP ceiling and a stricter authentication/contact ceiling. Prevent direct access
that bypasses the ingress and trust forwarded client addresses only from that ingress. These are
operator traffic controls; Athena enforces resource limits but has no application request counters
or per-plan API request quotas. Stream traffic needs separate connection/body controls at the
ingress; a request-rate ceiling counts stream establishment, not messages within a stream.

Install into an empty database with standard Helm:

```bash
helm upgrade --install athena-core ./athena-core \
  --namespace athena-core --create-namespace \
  --values ./my-core-values.yaml \
  --wait --timeout 20m
```

Core currently has an explicitly prelaunch, mutable baseline. Preserving a
database across historical Core versions is not a supported upgrade promise.
Exact-schema startup admission remains enforced: an older binary cannot restart
against a database containing newer migrations.

For an intentional schema-changing maintenance operation, use the existing
candidate validator before stopping writers. The helper is packaged in this
chart and renders its validation Job with the same values used by serving:

```bash
context="$(kubectl config current-context)"
bash ./athena-core/validate-config.sh athena-core ./athena-core \
  athena-core ./my-core-values.yaml "$context" 20m
```

After successful validation, establish and verify an operator-owned recovery
point for PostgreSQL, required object data, and keys. Stop all database writers.
For the default release/Deployment name, the serving shutdown is:

```bash
replicas=1 # Use the candidate's configured count, or autoscaling minimum.
kubectl --context "$context" --namespace athena-core delete hpa \
  athena-core-athena-core --ignore-not-found
kubectl --context "$context" --namespace athena-core scale deployment \
  athena-core-athena-core --replicas=0
kubectl --context "$context" --namespace athena-core wait --for=delete pod \
  --selector=app.kubernetes.io/instance=athena-core --timeout=20m
helm upgrade --install athena-core ./athena-core \
  --kube-context "$context" --namespace athena-core \
  --values ./my-core-values.yaml --set validation.enabled=false \
  --wait --timeout 20m
kubectl --context "$context" --namespace athena-core scale deployment \
  athena-core-athena-core --replicas="$replicas"
kubectl --context "$context" --namespace athena-core rollout status \
  deployment/athena-core-athena-core --timeout=20m
```

Use the actual Deployment name if `fullnameOverride` is configured. Restore the
configured replica count explicitly, then verify rollout and `/health/ready`.
The validation flag above avoids repeating the
already-completed validation; the migration hook still runs after shutdown.
Keep all writers stopped if migration fails. Recovery is a forward fix/retry or
an operator restore paired with its matching release, object data, and keys.

For an unchanged-schema reapplication or configuration-only rollout, disable the
migration hook with `--set migration.enabled=false`; normal validation and Pod
replacement still apply. Same-artifact reapplication proves idempotence, not a
supported historical-version transition. Recovery and retention remain
operator-owned; do not use automatic Helm rollback across schema changes.
