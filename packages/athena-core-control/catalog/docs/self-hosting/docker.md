# Core with Docker Compose

Run Athena Core on one machine with Docker Compose, PostgreSQL, and S3-compatible storage.

## Download

<!-- slot:downloads -->

Download the Compose archive above. Replace `VERSION` below with its release version, then unpack it:

```bash
tar -xzf core-compose-VERSION.tar.gz
cd athena-core-compose-VERSION
cp .env.core.example .env.core
```

## Configure and start

Replace every `CHANGE_ME` value in `.env.core`.

```bash
docker compose --env-file .env.core config --quiet
docker compose --env-file .env.core pull
docker compose --env-file .env.core up -d --wait
docker compose --env-file .env.core ps
```

The web UI is available at `http://localhost:8000` or your configured Core URL.

The bundled `README.md` covers HTTPS and remote access.

## Connect a repository

Connect your repository using the matching Athena CLI release:

```bash
athena sync --server http://localhost:8000
```

Use your configured HTTPS URL when Core is exposed remotely. Keep `sync` running for repository discovery and local compute.
