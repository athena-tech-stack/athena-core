#!/bin/sh
# Make the bundled kubectl usable by Athena runners in a Kubernetes Pod without
# duplicating kubeconfig boilerplate across every runner Deployment. kubectl does
# not automatically adopt the service-account credentials that client-go's
# InClusterConfig uses, so synthesize a token-file kubeconfig only when no
# explicit KUBECONFIG was supplied.
set -eu

case "$0" in
    */*) wrapper_path="$0" ;;
    *) wrapper_path="$(command -v -- "$0")" ;;
esac
wrapper_dir="$(CDPATH= cd -- "$(dirname -- "${wrapper_path}")" && pwd)"
real_kubectl="${wrapper_dir}/kubectl.real"

if [ ! -x "${real_kubectl}" ]; then
    echo "Athena's bundled kubectl binary is unavailable" >&2
    exit 127
fi

if [ -n "${KUBECONFIG:-}" ]; then
    exec "${real_kubectl}" "$@"
fi

# The default is Kubernetes' projected ServiceAccount path. The override keeps
# the wrapper testable and also supports clusters that deliberately project the
# token into a different read-only path.
service_account_dir="${ATHENA_KUBECTL_SERVICE_ACCOUNT_DIR:-/var/run/secrets/kubernetes.io/serviceaccount}"
token_file="${service_account_dir}/token"
ca_file="${service_account_dir}/ca.crt"
namespace_file="${service_account_dir}/namespace"

# Outside a Pod, retain ordinary kubectl behavior. Inside a Pod, the projected
# service-account files are authoritative even when a hardened cluster disables
# Kubernetes service-link environment injection.
if [ ! -r "${token_file}" ] || [ ! -r "${ca_file}" ] || [ ! -r "${namespace_file}" ]; then
    exec "${real_kubectl}" "$@"
fi

port="${KUBERNETES_SERVICE_PORT_HTTPS:-${KUBERNETES_SERVICE_PORT:-443}}"
case "${port}" in
    *[!0-9]*|'')
        echo "Kubernetes service port is invalid" >&2
        exit 1
        ;;
esac

host="${KUBERNETES_SERVICE_HOST:-kubernetes.default.svc}"
case "${host}" in
    *:*) server="https://[${host}]:${port}" ;;
    *) server="https://${host}:${port}" ;;
esac

config_dir="${ATHENA_KUBECTL_CONFIG_DIR:-${HOME:-/tmp}/.kube}"
umask 077
mkdir -p "${config_dir}"
config_file="${config_dir}/in-cluster-config"
temporary_file="${config_file}.$$"
trap 'rm -f "${temporary_file}"' EXIT HUP INT TERM

cat >"${temporary_file}" <<EOF
apiVersion: v1
kind: Config
clusters:
- cluster:
    certificate-authority: ${ca_file}
    server: ${server}
  name: in-cluster
contexts:
- context:
    cluster: in-cluster
    namespace: $(cat "${namespace_file}")
    user: service-account
  name: in-cluster
current-context: in-cluster
users:
- name: service-account
  user:
    tokenFile: ${token_file}
EOF
chmod 600 "${temporary_file}"
mv "${temporary_file}" "${config_file}"
trap - EXIT HUP INT TERM

export KUBECONFIG="${config_file}"
exec "${real_kubectl}" "$@"
