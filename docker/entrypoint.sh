#!/bin/bash
set -euo pipefail

# The Rust control/API edge owns the public port. The stateless Python provider
# worker services model dispatches over the edge's gRPC gateway.

if [ "$#" -gt 0 ]; then
  exec /app/bin/athena-control-api "$@"
fi

echo "Validating server configuration..."
/app/bin/athena-control-api validate-config
echo "Configuration valid."

echo "Applying database migrations (embedded sqlx migrator)..."
/app/bin/athena-control-api migrate
echo "Migrations complete."

echo "Starting Rust control/API edge (${ATHENA_EDGE_BIND_ADDR:?edge bind address is required})..."
/app/bin/athena-control-api &
CONTROL_API_PID=$!

echo "Starting runtime worker (dials the gateway)..."
python -m athena_runtime_worker &
WORKER_PID=$!

shutdown_children() {
  kill -TERM "$CONTROL_API_PID" "$WORKER_PID" 2> /dev/null || true
}

SHUTDOWN_REQUESTED=""
trap 'SHUTDOWN_REQUESTED=TERM; shutdown_children' TERM
trap 'SHUTDOWN_REQUESTED=INT; shutdown_children' INT

# Supervise both: if either dies or the container is terminated, stop and reap
# both children so no worker or edge process survives the container lifecycle.
set +e
wait -n "$CONTROL_API_PID" "$WORKER_PID"
FIRST_EXIT_CODE=$?
shutdown_children
wait "$CONTROL_API_PID" 2> /dev/null
CONTROL_API_EXIT_CODE=$?
wait "$WORKER_PID" 2> /dev/null
WORKER_EXIT_CODE=$?

if [[ -n "$SHUTDOWN_REQUESTED" ]]; then
  # Docker asked the supervisor to stop. The worker may report SIGTERM, but the
  # container is clean only when the control API completed its graceful drain.
  EXIT_CODE="$CONTROL_API_EXIT_CODE"
else
  EXIT_CODE="$FIRST_EXIT_CODE"
fi
echo "Server supervisor complete (control=${CONTROL_API_EXIT_CODE}, worker=${WORKER_EXIT_CODE}, exit=${EXIT_CODE})." >&2
exit "$EXIT_CODE"
