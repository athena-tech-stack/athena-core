# HTTP API

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

Programmatic HTTP/JSON API for Athena. Authenticate with a Team API key (`ath_team_...`) or Lab API key (`ath_lab_...`) using the `Authorization: Bearer <key>` header.

## Base URL & OpenAPI Schema

| Setting | Value |
| --- | --- |
| **Hosted base URL** | `https://buildathena.dev` |
| **Self-hosted Core** | Your configured server URL (for example `http://localhost:8000`) |
| **Live OpenAPI 3.1 schema** | `GET /openapi.json` on your Athena server |
| **API version** | `0.9.3` |

## Authentication

Pass a Team API key (`ath_team_...`) or Lab API key (`ath_lab_...`) in the `Authorization` header:

```bash
export ATHENA_API_KEY="ath_lab_..."
curl -H "Authorization: Bearer $ATHENA_API_KEY" "https://buildathena.dev/api/v1/whoami"
```

## Resources

| Resource | Endpoints | Reference |
| --- | --- | --- |
| **Artifacts** | 5 | [Artifacts](/docs/api/artifacts) |
| **Compute** | 1 | [Compute](/docs/api/compute) |
| **Credentials** | 7 | [Credentials](/docs/api/credentials) |
| **Events** | 3 | [Events](/docs/api/events) |
| **Gates** | 8 | [Gates](/docs/api/gates) |
| **Identity** | 1 | [Identity](/docs/api/identity) |
| **Labs** | 7 | [Labs](/docs/api/labs) |
| **Models** | 9 | [Models](/docs/api/models) |
| **Notes** | 9 | [Notes](/docs/api/notes) |
| **Runs** | 13 | [Runs](/docs/api/runs) |
| **Sessions** | 4 | [Sessions](/docs/api/sessions) |
| **Workspaces** | 3 | [Workspaces](/docs/api/workspaces) |
