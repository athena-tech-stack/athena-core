# Athena

Athena Core is the self-hosted Athena platform, including the server, web UI,
Python SDK, and shared daemon/runner. Athena-owned source is licensed under
[Apache-2.0](LICENSE); third-party notices remain in their owning files.

## Run Athena

- [Use Athena Cloud](https://buildathena.dev)
- [Run locally with Docker Compose](https://buildathena.dev/docs/self-hosting/docker)
- [Deploy to Kubernetes with Helm](https://buildathena.dev/docs/self-hosting/kubernetes)
- [Documentation](https://buildathena.dev/docs/self-hosting)

Release snapshots include the complete [Compose bundle](deploy/core/README.md),
the Core chart at `deploy/helm/athena-core`, and the shared runner chart at
`deploy/helm/athena-runner`. They reference the exact container images verified
for the release.

## Build from source

Install Rust, a C/C++ toolchain, CMake, OpenSSL development headers and pkg-config,
Node.js 20, Python 3.11 or newer, and uv. Docker is needed
to build server images.

```bash
# Server and UI
docker build -f docker/Dockerfile.server -t athena-core .

# Shared daemon/runner
cargo build --locked --release -p athena-daemon-runtime-service --bin athena

# Python SDK
uv build --project packages/athena-sdk/python --wheel --no-sources
```

The compute image uses the same daemon and SDK. Build its daemon on Linux for
the target architecture, with a Debian 12-compatible toolchain (the image's
base). Run these commands from the repository root on that build machine:

```bash
case "$(uname -m)" in
  x86_64) ATHENA_BUILD_ARCH=amd64 ;;
  aarch64|arm64) ATHENA_BUILD_ARCH=arm64 ;;
  *) exit 1 ;;
esac
cargo build --locked --release -p athena-daemon-runtime-service --bin athena
mkdir -p "release-binary/$ATHENA_BUILD_ARCH" release-sdk
cp target/release/athena "release-binary/$ATHENA_BUILD_ARCH/athena"
uv build --project packages/athena-sdk/python --wheel --no-sources --out-dir release-sdk
cp packages/athena-sdk/python/runtime-requirements.txt release-sdk/requirements.txt
docker build --platform "linux/$ATHENA_BUILD_ARCH" \
  -f docker/Dockerfile.compute -t athena-compute .
```

`runtime-requirements.txt` contains the SDK dependency versions and hashes from
the release lock. The image installs the locally built wheel with those
dependencies. Release CI uses this same Dockerfile with its already-qualified
daemon binaries and SDK wheel.

Both Dockerfiles accept `ATHENA_SOURCE_REVISION` and `ATHENA_SOURCE_REPOSITORY`
build arguments for your source attribution.

## Deploy your own images

Push your server and compute images to a registry reachable by the installation
and use their `repository@sha256:…` references. Keep server, daemon, and SDK on
matching protocol revisions. Configure pull credentials for private registries.

- Compose: set `ATHENA_CORE_IMAGE` and `ATHENA_KUBERNETES_MATERIALIZER_IMAGE` in
  the installation's `.env.core`.
- Core Helm: set `image.reference` and `platformImages.kubernetesMaterializer`
  in your installation values. For changed source, set `sourceSha` to the
  40-character source commit used to build your images.
- Runner Helm: set `image` to that same compute image digest.

The packaged defaults point to Athena's qualified release images. Custom image
digests use the same Compose files and charts; no chart generator is needed.

The standalone executable is `target/release/athena`. It does not self-update
outside the managed installer's versioned installation. Use `--server` to
select your Athena server. Server and daemon must use the same endpoint protocol.

## Releases and contributions

Release automation publishes complete snapshots into this repository. Each
`athena-vVERSION` tag is immutable; `products/generated/product-manifest.json`
records its source revision. The shared SDK and daemon have the same implementation
for Core and Hosted. Changes are integrated into Athena's development repository
and exported in a subsequent release. Copyright and attribution notices remain
in the exported source files.
