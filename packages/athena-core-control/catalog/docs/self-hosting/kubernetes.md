# Core on Kubernetes

The Core chart runs Athena. The optional runner chart executes workflow blocks on Kubernetes.

## Download

<!-- slot:downloads -->

Download the Core chart and, if you need Kubernetes compute, the runner chart. Replace `VERSION` below with the release version shown above.

## Prepare Core

You need a Kubernetes cluster, Helm, PostgreSQL, object storage, and HTTPS ingress. Unpack the chart and copy its installation example:

```bash
tar -xzf core-chart-VERSION.tgz
cp athena-core/values.example.yaml core-values.yaml
```

Set database and storage settings, public URLs, and `secretName` in `core-values.yaml`. Create the Kubernetes Secret described in `athena-core/README.md`.

```bash
helm upgrade --install athena-core ./athena-core \
  --namespace athena-core --create-namespace \
  --values ./core-values.yaml \
  --wait --timeout 20m
```

Attach HTTPS ingress to the chart's Service and check `/health/ready` before connecting compute.

## Add Kubernetes compute

Unpack the runner chart and copy its example:

```bash
tar -xzf runner-chart-VERSION.tgz
cp athena-runner/values.example.yaml runner-values.yaml
```

Create a compute identity in your Athena lab and put its enrollment token in a Kubernetes Secret. Set `serverUrl`, the enrollment Secret reference, and an `installationId` UUID in `runner-values.yaml`. Keep that installation ID across Pod replacements. Follow `athena-runner/README.md` for enrollment, registry credentials, and worker configuration.

```bash
helm upgrade --install compute ./athena-runner \
  --namespace athena-compute --create-namespace \
  --values ./runner-values.yaml --wait
```

## Maintain the installation

Use matching Core, runner, and SDK releases. See `athena-core/README.md` for maintenance and recovery.
