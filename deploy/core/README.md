# Athena Core single-machine release

The bundled `.env.core.example` is generated from the same defaults embedded by the Rust
configuration parser. Copy it to private installation values; the bundle needs no generator.


This directory is the complete, supported single-machine deployment for
Athena Core. The repository-root Compose file is development infrastructure;
it is not a release artifact. Kubernetes operators should use the
`athena-core` Helm chart instead.

The distribution runs one application replica:

```text
optional Caddy :443
       |
Rust edge :8000 + loopback runtime worker
       |
       +-- PostgreSQL named volume
       `-- Silo object storage named volume
```

## Install

Use the files from a versioned Core release archive. Its example environment
contains the immutable image digests qualified for the same Athena release.

```bash
cp .env.core.example .env.core
# Replace every CHANGE_ME value. Keep .env.core outside source control.
docker compose --env-file .env.core config --quiet
docker compose --env-file .env.core pull
docker compose --env-file .env.core up -d --wait
```

For a source build or registry mirror, set `ATHENA_CORE_IMAGE` and
`ATHENA_KUBERNETES_MATERIALIZER_IMAGE` in `.env.core` to your exact image digests.
Use matching server, daemon, and SDK protocols. The materializer image is also
the runner image; Kubernetes workers must be able to pull it. Release defaults
remain the images qualified together by Athena.

The example explicitly materializes the Core deployment-wide team limits
as `ATHENA_CORE_*` values. Treat that block as release-owned product policy:
copy it during installation, review it when upgrading, and override individual
values only when the installation needs different limits.
`ATHENA_CORE_MAX_TEAM_SEATS` accepts `unlimited` or a positive integer. The
other capacity limits must be positive integers, while the storage quota may
be zero or greater.

`validate-config` must finish before `migrate`; `migrate` must finish before
the edge starts. Serving containers never use the image's migrate-on-entrypoint
path. Readiness becomes healthy only after the replica-local runtime worker has
connected over loopback.

The bundled [Silo](https://github.com/pgsty/silo) object store has one identity:
`MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD`. Silo retains the MinIO-compatible
environment and disk format, so these established configuration names remain.
Compose projects it into both application storage roles and bucket initialization.
Rotate that pair and recreate Silo and the application containers together. The
separate storage-role credentials in Helm remain available for independent stores.

The edge is bound to host loopback by default. The example keeps each store's
internal `S3_ENDPOINT_URL` on `http://minio:9000`, while its `PUBLIC` and
`RUNNER` origins use the host-reachable `http://localhost:9000` endpoint. To
expose Core with automatic TLS, set `DOMAIN` and `INSPECTOR_DOMAIN`, set
`ATHENA_INSPECTOR_ORIGIN` to `https://<INSPECTOR_DOMAIN>`, and change both the
`S3_PUBLIC_ENDPOINT_URL` and `S3_RUNNER_ENDPOINT_URL` values for both stores to
the same `https://<DOMAIN>` origin, then enable Caddy. `INSPECTOR_DOMAIN` must
be a distinct origin on the same registrable site as `DOMAIN` (for example,
`inspectors.core.example.com` and `core.example.com`):

```bash
docker compose --env-file .env.core --profile public up -d --wait
```

Public installations also need an ingress/WAF that enforces request-rate abuse protection across
all application paths, including MCP and gRPC, with stricter limits for authentication/contact.
The bundled Caddy configuration supplies TLS and proxying; it does not supply a rate limiter.
Prevent access around the protected ingress. Athena enforces domain resource limits and does
not keep per-request counters or plan-specific request quotas in the application.

Caddy obtains certificates for both hostnames and routes them to the edge. The
edge admits inspector assets only on `INSPECTOR_DOMAIN` and applies its
inspector-specific framing and referrer policies there. Caddy routes the two
bucket paths to Silo without rewriting signed S3 URLs.
Ports 9000 and 9001 remain host-loopback-only.

## Graceful stop and restart

The edge and worker receive 120 seconds to finish the server's sequential
listener, background-task, and owned-task drain windows on normal Compose
operations.
Stop with:

```bash
docker compose --env-file .env.core stop -t 120
```

Named volumes survive `stop`, `down`, host reboots, and release-directory
replacement. Never use `docker compose down --volumes` unless intentionally
destroying the installation. After a host reboot:

```bash
docker compose --env-file .env.core up -d --wait
docker compose --env-file .env.core ps
```

## Durable data

PostgreSQL and both Silo buckets contain installation-owned durable data.
Compose preserves their named volumes, but Athena does not prescribe a backup,
restore, or retention system. Operators that need recovery guarantees should
use storage tooling appropriate to their environment and test it independently.

## Maintenance and reapply

Core is prelaunch: changing its mutable baseline does not promise an upgrade
that retains an older installation's data. Startup requires the exact schema
embedded in the candidate. Do not start an old image after a schema change.

1. Keep the old release directory and `.env.core` until acceptance completes.
2. Unpack the new release beside the old one.
3. Diff the new `.env.core.example` against the existing `.env.core`; carry
   operator values forward while taking the new release's image digests.
4. In the new directory, run
   `docker compose --env-file .env.core config --quiet`, then `pull`.
5. Run `docker compose --env-file .env.core run --rm --no-deps validate-config`
   while the current release is still serving. Validation uses the candidate's
   image and environment and does not migrate the database.
6. Establish and verify operator-owned recovery evidence for PostgreSQL, both
   object stores, and encryption keys before changing the schema.
7. Stop all application writers. For this bundle, run
   `docker compose --env-file .env.core stop -t 120 edge runtime-worker` and
   confirm both services have stopped; stop any writers outside this bundle too.
8. Run `docker compose --env-file .env.core up -d --wait`. With the old writers
   stopped, the one-shot migration finishes before the new edge is admitted.
9. Verify `/health/ready`, sign in, and exercise one Run before deleting the
   old directory.

If migration or startup fails, keep writers stopped and fix forward or restore
operator-verified data with its matching release. Restoring only an old image
cannot recover a changed schema. A same-schema application rollback may use the
previous release directory and its exact digests. Same-artifact reapply proves
idempotence; supported historical-version transitions remain deferred.
