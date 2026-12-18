<!-- Verified against codebase: 2026-08-06 -->

# apps/web

React frontend for the Athena ML orchestration platform.

## Overview

The core browser client owns lab/workflow editing, session-backed coder drill-ins, run monitoring,
Run-scoped gates, attachment-scoped inspector overlays, and standalone inspector views. The hosted overlay adds the
marketing, pricing, and public documentation routes.
Workflow/run mutations go through the shared server control plane, and standalone inspectors use
canonical bootstrap/query plus explicit data-plane artifact reads.

## Installation

```bash
npm install
```

## Development

```bash
# Start the core app (proxies API requests to 127.0.0.1:8000)
npm run dev:core

# Start the hosted app, including marketing and /docs routes
npm run dev:hosted

# Run unit tests
npm run test

# Build core or hosted production surfaces
npm run build:core
npm run build:hosted

# Preview production build
npm run preview
```

## Agent-readable documentation index

`public/llms.txt` is generated from `packages/athena-core-control/catalog/docs/manifest.json`;
edit the manifest rather than the generated file. Run `npm run generate:llms` after manifest changes.
Both web builds regenerate the index, and `make check-docs` checks freshness without modifying
it. Run `npm run test:llms` to test the generator. Full documentation remains on the linked
pages; there is no separately maintained bundled documentation file.

## Local HTTPS Development

Install [Caddy](https://caddyserver.com/docs/install) and [mkcert](https://github.com/FiloSottile/mkcert#installation), then run
`bash scripts/dev-web-cert.sh` from the repository root (or `make dev-web-cert` in
this monorepo). This trusts the local CA and writes the localhost certificate and
private key to ignored `.cache/dev-tls/`. Run it again to renew the certificate.

`make dev-web-core` and `make dev-web-hosted` serve the app at
`https://localhost:3000` using HTTP/2, so persistent event streams across browser tabs
do not exhaust HTTP/1.1 connections. The same process serves the isolated inspector
origin at `https://localhost:3002`; its proxy preserves Host so the Rust edge enforces
the inspector-only route boundary. Object storage is served at `https://localhost:3003`, forwarding to MinIO while
preserving the signed Host, path, and query. All three listeners bind to localhost
and stop together.

Local server env files must set `FRONTEND_URL=https://localhost:3000`, include that
origin in `CORS_ORIGINS`, and set `ATHENA_INSPECTOR_ORIGIN=https://localhost:3002`.
Set `MANAGED_ARTIFACT_STORE_S3_PUBLIC_ENDPOINT_URL` and
`CODE_BUNDLE_STORE_S3_PUBLIC_ENDPOINT_URL` to `https://localhost:3003`. Internal
storage and Docker runner endpoints continue to address MinIO directly; browser
URLs are signed for the HTTPS storage origin, never rewritten after signing.
The API is served at `https://127.0.0.1:8000` through local Caddy TLS ingress.
Run `source .cache/dev-tls/trust.env` before starting clients directly; the Make
web targets load this trust bundle automatically. The HTTPS origin has separate browser
storage, so sign in again after switching from the old HTTP URL.

The dedicated `vite.dev.config.ts` owns local TLS and proxies. Production builds and
isolated frontend test harnesses use the product Vite configs without local certificates.

## Tech Stack

- **React 18** - UI framework
- **TypeScript** - Type safety
- **Vite** - Build tool
- **Tailwind CSS** - Styling
- **React Flow** - DAG visualization
- **Zustand** - State management
- **React Query** - Data fetching

## Pages

| Route | Page | Description |
|-------|------|-------------|
| `/` | Redirect | Core app redirects to `/app/labs` |
| `/login` | LoginPage | Authentication |
| `/register` | RegisterPage | Account creation |
| `/invite/:token` | InvitePage | Team invite acceptance |
| `/forgot-password` | ForgotPasswordPage | Password reset request |
| `/reset-password` | ResetPasswordPage | Password reset |
| `/verify-email` | VerifyEmailPage | Email verification |
| `/auth/cli` | CLIAuthPage | CLI auth via browser |
| `/app/labs` | LabsPage | Lab listing |
| `/app/labs/:id` | LabPage | DAG editor, shared session panel, session naming, and per-user attachment selection state |
| `/app/labs/:id/inspectors/:id` | InspectorPage | Standalone inspector backed by the canonical inspector session/query bridge |
| `/app/settings` | SettingsPage | Profile, Team, Models, Billing/Storage, Usage |

Hosted-only routes include `/`, `/waitlist`, `/pricing`, and `/docs/*`.

Creating a session accepts an optional title (trimmed and limited to 255 characters). When the
title is omitted, the server assigns a stable friendly `adjective-animal-hex` title and returns it
in the session projection; the browser uses that returned value everywhere it labels the session.

## Key Components

- **DagCanvas** - DAG visualization with React Flow
- **SessionPanel** - Session agent with coder session drill-ins
- **ConfigPanel** - YAML block config editor
- **InspectorOverlay** - Runtime overlay inspector management for attachment and run surfaces
- **InspectorDialogShell** / **InspectorBridgePanel** - Inspector iframe containers and canonical bridge-backed runtime panels
- **useInspectorBridge** - Canonical inspector bootstrap/query bridge and session state handler

## Architecture

See [knowledge-base/current/architecture/web.md](../../knowledge-base/current/architecture/web.md) for detailed component documentation.

## License

MIT
