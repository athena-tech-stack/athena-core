#!/usr/bin/env bash
# Execute the chart's existing candidate validator before stopping any writers.
set -Eeuo pipefail

if (($# != 6)); then
  echo "usage: validate-config.sh RELEASE CHART NAMESPACE VALUES_FILE KUBE_CONTEXT TIMEOUT" >&2
  exit 2
fi
release="$1"
chart="$2"
namespace="$3"
values_file="$4"
context="$5"
timeout="$6"
if [[ -z "${context}" || ! "${timeout}" =~ ^[1-9][0-9]*[smh]$ ]]; then
  echo "an explicit Kubernetes context and positive timeout (for example 20m) are required" >&2
  exit 2
fi
duration="${timeout%?}"
case "${timeout: -1}" in
  m) duration=$((duration * 60)) ;;
  h) duration=$((duration * 3600)) ;;
esac

umask 077
work_dir="$(mktemp -d "${TMPDIR:-/tmp}/athena-validate-config.XXXXXX")"
trap 'rm -rf -- "${work_dir}"' EXIT
manifest="${work_dir}/validate.yaml"
helm template "${release}" "${chart}" --namespace "${namespace}" \
  --values "${values_file}" --set validation.enabled=true \
  --show-only templates/validate-job.yaml >"${manifest}"
job="$(sed -n 's/^  name: //p' "${manifest}")"
if [[ ! "${job}" =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]]; then
  echo "candidate validation template must render exactly one named Job" >&2
  exit 1
fi

kubectl delete job "${job}" --namespace "${namespace}" --context="${context}" \
  --ignore-not-found --wait=true >/dev/null
kubectl apply --namespace "${namespace}" --context="${context}" --filename "${manifest}" >/dev/null
deadline=$((SECONDS + duration))
while ((SECONDS < deadline)); do
  state="$(kubectl get job "${job}" --namespace "${namespace}" --context="${context}" \
    --output=json | python3 -c '
import json, sys
conditions = json.load(sys.stdin).get("status", {}).get("conditions", [])
states = {row["type"] for row in conditions if row.get("status") == "True"}
print("failed" if "Failed" in states else "complete" if "Complete" in states else "running")
')"
  case "${state}" in
    complete)
      kubectl logs "job/${job}" --container=migrations \
        --namespace "${namespace}" --context="${context}"
      kubectl delete job "${job}" --namespace "${namespace}" --context="${context}" \
        --wait=true >/dev/null
      echo "Candidate configuration and migration history validated: ${namespace}/${job}" >&2
      exit 0
      ;;
    failed)
      echo "candidate configuration validation failed; inspect Job ${namespace}/${job}" >&2
      exit 1
      ;;
  esac
  sleep 3
done
echo "candidate configuration validation timed out; inspect Job ${namespace}/${job}" >&2
exit 1
