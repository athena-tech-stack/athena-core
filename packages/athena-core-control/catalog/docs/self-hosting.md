# Self-hosting Athena

Athena Core runs the application, agent runtime, workflow orchestration, and web UI on your infrastructure. You operate its database, object storage, credentials, and compute. Athena Cloud manages the application for you and connects to your compute.

## Choose an installation

| Installation | Includes | You provide |
| --- | --- | --- |
| [Docker Compose](/docs/self-hosting/docker) | Core, PostgreSQL, S3-compatible storage, optional HTTPS proxy | One machine with Docker |
| [Kubernetes](/docs/self-hosting/kubernetes) | Core chart and a separate runner chart | Cluster, PostgreSQL, object storage, HTTPS ingress |

The same Python SDK and daemon work with Core and Cloud. Point `athena sync --server <url>` at your installation to connect repositories and compute.

## Releases

Each release binds the Core image, daemon binaries, SDK, Compose bundle, and Helm charts to one source revision. Deployment packages pin their image digests. Use matching release components: endpoint and worker protocols require exact agreement.
