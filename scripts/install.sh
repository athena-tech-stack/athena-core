#!/usr/bin/env bash
# Install one signed Athena Rust executable into a versioned user slot.
#
# Production release assembly replaces the embedded signer placeholder below.
# Local fixtures must provide ATHENA_RELEASE_ALLOWED_SIGNERS_FILE and set
# ATHENA_ALLOW_DEVELOPMENT_RELEASES=1; those artifacts are never production.

set -Eeuo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
NC='\033[0m'

BASE_URL="${ATHENA_RELEASE_BASE_URL:-${ATHENA_DOWNLOAD_URL:-https://buildathena.dev}/releases}"
REQUESTED_VERSION="${ATHENA_VERSION:-latest}"
VERSIONS_ROOT="${ATHENA_VERSIONS_ROOT:-${HOME}/.athena/versions}"
LINK_PATH="${ATHENA_LINK_PATH:-${ATHENA_INSTALL_DIR:-${HOME}/.local/bin}/athena}"
EMBEDDED_ALLOWED_SIGNER='__ATHENA_RELEASE_ALLOWED_SIGNER__'
EMBEDDED_SIGNER_PLACEHOLDER="__ATHENA_RELEASE_""ALLOWED_SIGNER__"
SIGNER_IDENTITY=athena-release
SIGNATURE_NAMESPACE=athena-release-manifest-v1
TRUST_STATE_ROOT="${HOME%/}/.athena"
TRUST_DIR="${TRUST_STATE_ROOT}/release-trust"
TRUST_FILE="${TRUST_DIR}/allowed_signers"
INSTALL_LOCK_FILE="${TRUST_STATE_ROOT}/install.lock"
TRUST_TEMP=""
WORK_ROOT=""
STAGE_DIR=""
PREPARED_BINARY=""
LINK_TEMP=""

cleanup() {
    status=$?
    trap - EXIT INT TERM
    if [ -n "${WORK_ROOT}" ] && [ -d "${WORK_ROOT}" ]; then
        rm -rf "${WORK_ROOT}"
    fi
    if [ -n "${STAGE_DIR}" ] && [ -d "${STAGE_DIR}" ]; then
        rm -rf "${STAGE_DIR}"
    fi
    if [ -n "${TRUST_TEMP}" ] && [ -f "${TRUST_TEMP}" ] && [ ! -L "${TRUST_TEMP}" ]; then
        rm -f "${TRUST_TEMP}"
    fi
    if [ -n "${LINK_TEMP}" ] && [ -L "${LINK_TEMP}" ]; then
        rm -f "${LINK_TEMP}"
    fi
    exit "${status}"
}
trap cleanup EXIT INT TERM

while [ "$#" -gt 0 ]; do
    case "$1" in
        --version=*) REQUESTED_VERSION="${1#*=}" ;;
        --help|-h)
            echo "Usage: install.sh [--version=X.Y.Z]"
            echo
            echo "Installs to ~/.athena/versions/<version>/<platform>/athena"
            echo "and atomically activates ~/.local/bin/athena."
            exit 0
            ;;
        *) echo "Unknown option: $1" >&2; exit 2 ;;
    esac
    shift
done

detect_platform() {
    local os arch
    os="$(uname -s | tr '[:upper:]' '[:lower:]')"
    case "$(uname -m)" in
        arm64|aarch64) arch=arm64 ;;
        x86_64|amd64) arch=x64 ;;
        *) echo -e "${RED}Unsupported architecture: $(uname -m)${NC}" >&2; exit 1 ;;
    esac
    PLATFORM_KEY="${os}-${arch}"
    # Availability comes from the selected signed manifest's binary map.
}

json_extract_string() {
    local key=$1
    tr -d '\n' <"${MANIFEST_FILE}" \
        | sed -n "s/.*\"${key}\"[[:space:]]*:[[:space:]]*\"\([^\"]*\)\".*/\1/p" \
        | head -n 1
}

json_extract_number() {
    local key=$1
    tr -d '\n' <"${MANIFEST_FILE}" \
        | sed -n "s/.*\"${key}\"[[:space:]]*:[[:space:]]*\([0-9][0-9]*\).*/\1/p" \
        | head -n 1
}

json_extract_map_value() {
    local map_name=$1
    local map_key=$2
    tr -d '\n' <"${MANIFEST_FILE}" \
        | sed -n "s/.*\"${map_name}\"[[:space:]]*:[[:space:]]*{[^}]*\"${map_key}\"[[:space:]]*:[[:space:]]*\"\([^\"]*\)\".*/\1/p" \
        | head -n 1
}

sha256_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        echo "No SHA-256 tool found (sha256sum or shasum)" >&2
        return 1
    fi
}

prepare_allowed_signers() {
    if ! command -v ssh-keygen >/dev/null 2>&1; then
        echo "ssh-keygen with Ed25519 signature support is required" >&2
        exit 1
    fi
    if [ -n "${ATHENA_RELEASE_ALLOWED_SIGNERS_FILE:-}" ]; then
        ALLOWED_SIGNERS="${ATHENA_RELEASE_ALLOWED_SIGNERS_FILE}"
    elif [ -n "${ATHENA_RELEASE_ALLOWED_SIGNER:-}" ]; then
        ALLOWED_SIGNERS="${WORK_ROOT}/allowed_signers"
        printf '%s\n' "${ATHENA_RELEASE_ALLOWED_SIGNER}" >"${ALLOWED_SIGNERS}"
    elif [ "${EMBEDDED_ALLOWED_SIGNER}" != "${EMBEDDED_SIGNER_PLACEHOLDER}" ]; then
        ALLOWED_SIGNERS="${WORK_ROOT}/allowed_signers"
        printf '%s\n' "${EMBEDDED_ALLOWED_SIGNER}" >"${ALLOWED_SIGNERS}"
    else
        echo -e "${RED}Athena production release trust is not configured.${NC}" >&2
        echo "This checkout only supports explicit development fixtures." >&2
        exit 1
    fi
    signer_count="$(
        grep -Ec "^${SIGNER_IDENTITY}[[:space:]]+ssh-ed25519[[:space:]]+" \
            "${ALLOWED_SIGNERS}" || true
    )"
    if [ "${signer_count}" != 1 ]; then
        echo "Allowed-signers must contain exactly one Athena Ed25519 trust root" >&2
        exit 1
    fi
}

validate_managed_state_layout() {
    local managed_component managed_state_dir_guard versions_root_guard
    versions_root_guard="${VERSIONS_ROOT%/}"
    case "${versions_root_guard}" in
        /*/.athena/versions|/.athena/versions) ;;
        *)
            echo "Refusing to use an unsafe versions root: ${VERSIONS_ROOT}" >&2
            exit 1
            ;;
    esac
    case "/${versions_root_guard}/" in
        */../*|*/./*)
            echo "Refusing to use a non-canonical versions root: ${VERSIONS_ROOT}" >&2
            exit 1
            ;;
    esac
    case "${TRUST_STATE_ROOT}" in
        /*/.athena|/.athena) ;;
        *)
            echo "Refusing to use an unsafe release-trust root: ${TRUST_STATE_ROOT}" >&2
            exit 1
            ;;
    esac
    case "/${TRUST_STATE_ROOT}/" in
        */../*|*/./*)
            echo "Refusing to use a non-canonical release-trust root: ${TRUST_STATE_ROOT}" >&2
            exit 1
            ;;
    esac

    managed_state_dir_guard="${versions_root_guard%/versions}"
    if [ "${managed_state_dir_guard}" != "${TRUST_STATE_ROOT}" ]; then
        echo "Versions and release trust must share one managed state root" >&2
        exit 1
    fi
    for managed_component in \
        "${managed_state_dir_guard}" \
        "${versions_root_guard}" \
        "${TRUST_STATE_ROOT}" \
        "${TRUST_DIR}"; do
        if [ -L "${managed_component}" ]; then
            echo "Refusing to use a symlinked managed state path: ${managed_component}" >&2
            exit 1
        fi
        if [ -e "${managed_component}" ] && [ ! -d "${managed_component}" ]; then
            echo "Managed state path is not a directory: ${managed_component}" >&2
            exit 1
        fi
    done
    if [ -L "${TRUST_FILE}" ]; then
        echo "Refusing to use a symlinked release-trust file: ${TRUST_FILE}" >&2
        exit 1
    fi
    if [ -e "${TRUST_FILE}" ] && [ ! -f "${TRUST_FILE}" ]; then
        echo "Release-trust path is not a regular file: ${TRUST_FILE}" >&2
        exit 1
    fi
    if [ -L "${INSTALL_LOCK_FILE}" ]; then
        echo "Refusing to use a symlinked install lock: ${INSTALL_LOCK_FILE}" >&2
        exit 1
    fi
    if [ -e "${INSTALL_LOCK_FILE}" ] && [ ! -f "${INSTALL_LOCK_FILE}" ]; then
        echo "Install lock path is not a regular file: ${INSTALL_LOCK_FILE}" >&2
        exit 1
    fi
}

validate_activation_layout() {
    local existing_parent link_dir
    case "${LINK_PATH}" in
        /*) ;;
        *)
            echo "Refusing to use a relative activation path: ${LINK_PATH}" >&2
            exit 1
            ;;
    esac
    case "/${LINK_PATH}/" in
        */../*|*/./*)
            echo "Refusing to use a non-canonical activation path: ${LINK_PATH}" >&2
            exit 1
            ;;
    esac
    if [ -d "${LINK_PATH}" ]; then
        echo "Activation path must not be a directory: ${LINK_PATH}" >&2
        exit 1
    fi
    link_dir="$(dirname "${LINK_PATH}")"
    if [ -L "${link_dir}" ]; then
        echo "Refusing to use a symlinked activation directory: ${link_dir}" >&2
        exit 1
    fi
    if [ -e "${link_dir}" ] && [ ! -d "${link_dir}" ]; then
        echo "Activation parent is not a directory: ${link_dir}" >&2
        exit 1
    fi
    existing_parent="${link_dir}"
    while [ ! -e "${existing_parent}" ] && [ ! -L "${existing_parent}" ]; do
        [ "${existing_parent}" != / ] || break
        existing_parent="$(dirname "${existing_parent}")"
    done
    if [ -L "${existing_parent}" ] || [ ! -d "${existing_parent}" ]; then
        echo "Activation path has an unsafe existing parent: ${existing_parent}" >&2
        exit 1
    fi
}

persist_release_trust() {
    # The install lock is the first managed-state write. Release trust and all
    # version state are mutated only while that process-scoped lock is held.
    validate_managed_state_layout
    mkdir -p "${TRUST_DIR}"
    if [ -f "${TRUST_FILE}" ]; then
        cmp -s "${ALLOWED_SIGNERS}" "${TRUST_FILE}" || {
            echo "Release trust root differs; automatic signing-key rotation is not supported." >&2
            exit 1
        }
    else
        TRUST_TEMP="${TRUST_DIR}/.allowed_signers.$$.${RANDOM}.new"
        if ! (set -o noclobber; command cat "${ALLOWED_SIGNERS}" >"${TRUST_TEMP}"); then
            echo "Could not create a unique release-trust file" >&2
            exit 1
        fi
        chmod 0444 "${TRUST_TEMP}"
        mv "${TRUST_TEMP}" "${TRUST_FILE}"
        TRUST_TEMP=""
        sync
    fi
}

fetch_manifest() {
    if [ "${REQUESTED_VERSION}" = latest ]; then
        MANIFEST_URL="${BASE_URL}/latest.json"
    else
        MANIFEST_URL="${BASE_URL}/${REQUESTED_VERSION}/release.json"
    fi
    SIGNATURE_URL="${MANIFEST_URL}.sig"
    MANIFEST_FILE="${WORK_ROOT}/release.json"
    SIGNATURE_FILE="${WORK_ROOT}/release.json.sig"
    curl -fsSL "${MANIFEST_URL}" -o "${MANIFEST_FILE}"
    curl -fsSL "${SIGNATURE_URL}" -o "${SIGNATURE_FILE}"
    if ! ssh-keygen -Y verify \
        -f "${ALLOWED_SIGNERS}" \
        -I "${SIGNER_IDENTITY}" \
        -n "${SIGNATURE_NAMESPACE}" \
        -s "${SIGNATURE_FILE}" <"${MANIFEST_FILE}" >/dev/null; then
        echo -e "${RED}Release manifest signature verification failed.${NC}" >&2
        exit 1
    fi
    FORMAT="$(json_extract_number format)"
    VERSION="$(json_extract_string version)"
    RELEASE_TRUST="$(json_extract_string release_trust)"
    SIGNATURE_ALGORITHM="$(json_extract_string algorithm)"
    SIGNATURE_IDENTITY="$(json_extract_string identity)"
    SIGNATURE_MANIFEST_NAMESPACE="$(json_extract_string namespace)"
    SIGNATURE_KEY_ID="$(json_extract_string key_id)"
    BINARY_NAME="$(json_extract_map_value binaries "${PLATFORM_KEY}")"
    BINARY_CHECKSUM="$(json_extract_map_value checksums "${PLATFORM_KEY}")"

    [ "${FORMAT}" = 4 ] || {
        echo "Release manifest must use format 4" >&2
        exit 1
    }
    [ "${SIGNATURE_ALGORITHM}" = ssh-ed25519 ] \
        && [ "${SIGNATURE_IDENTITY}" = "${SIGNER_IDENTITY}" ] \
        && [ "${SIGNATURE_MANIFEST_NAMESPACE}" = "${SIGNATURE_NAMESPACE}" ] || {
        echo "Release manifest signing contract differs" >&2
        exit 1
    }
    SIGNER_PUBLIC_KEY="${WORK_ROOT}/release-signer.pub"
    awk -v identity="${SIGNER_IDENTITY}" \
        '$1 == identity && $2 == "ssh-ed25519" { print $2, $3 }' \
        "${ALLOWED_SIGNERS}" >"${SIGNER_PUBLIC_KEY}"
    EXPECTED_KEY_ID="$(
        ssh-keygen -E sha256 -lf "${SIGNER_PUBLIC_KEY}" | awk '{ print $2 }'
    )"
    [ -n "${SIGNATURE_KEY_ID}" ] \
        && [ "${SIGNATURE_KEY_ID}" = "${EXPECTED_KEY_ID}" ] || {
        echo "Release manifest signing key identity differs" >&2
        exit 1
    }
    if [ "${RELEASE_TRUST}" != production ]; then
        if [ "${RELEASE_TRUST}" != development ] \
            || [ "${ATHENA_ALLOW_DEVELOPMENT_RELEASES:-0}" != 1 ]; then
            echo -e "${RED}Development-signed releases are not production artifacts.${NC}" >&2
            exit 1
        fi
        echo -e "${YELLOW}Installing an explicitly non-production development build.${NC}" >&2
    fi
    if [ -z "${VERSION}" ] || [ -z "${BINARY_NAME}" ] || [ -z "${BINARY_CHECKSUM}" ]; then
        echo "Release manifest is missing the selected binary or checksum" >&2
        exit 1
    fi
    if [ "${BINARY_NAME}" != "athena-${PLATFORM_KEY}" ]; then
        echo "Release manifest binary name differs for ${PLATFORM_KEY}" >&2
        exit 1
    fi
    if [[ ! "${BINARY_CHECKSUM}" =~ ^[0-9a-f]{64}$ ]]; then
        echo "Release manifest binary checksum is not canonical" >&2
        exit 1
    fi
    if [ "${REQUESTED_VERSION}" != latest ] && [ "${REQUESTED_VERSION}" != "${VERSION}" ]; then
        echo "Requested ${REQUESTED_VERSION}, but manifest identifies ${VERSION}" >&2
        exit 1
    fi

    # A refused signed manifest or unsafe immutable slot must leave no managed
    # state behind. The lock and trust file are created only after both
    # contracts have been accepted.
    validate_versions_layout
    validate_activation_layout
}

prepare_binary() {
    local actual
    PREPARED_BINARY="${WORK_ROOT}/${BINARY_NAME}"
    curl -fSL --progress-bar \
        "${BASE_URL}/${VERSION}/${BINARY_NAME}" \
        -o "${PREPARED_BINARY}"
    actual="$(sha256_file "${PREPARED_BINARY}")"
    if [ "${actual}" != "${BINARY_CHECKSUM}" ]; then
        echo "Checksum verification failed for ${BINARY_NAME}" >&2
        exit 1
    fi
    chmod 0755 "${PREPARED_BINARY}"
}

acquire_install_lock() {
    # Keep one persistent inode so every process locks the same object. The
    # kernel releases this advisory lock if an installer exits or is killed;
    # the file itself deliberately remains to avoid unlink/recreate races.
    validate_managed_state_layout
    mkdir -p "${TRUST_STATE_ROOT}"
    validate_managed_state_layout
    if [ ! -e "${INSTALL_LOCK_FILE}" ]; then
        (umask 077; set -o noclobber; : >"${INSTALL_LOCK_FILE}") 2>/dev/null || true
    fi
    validate_managed_state_layout
    exec 9>>"${INSTALL_LOCK_FILE}"
    if command -v flock >/dev/null 2>&1; then
        flock 9 || {
            echo "Could not acquire the Athena install lock" >&2
            exit 1
        }
    elif command -v lockf >/dev/null 2>&1; then
        lockf -s 9 || {
            echo "Could not acquire the Athena install lock" >&2
            exit 1
        }
    else
        echo "Athena installation requires flock (Linux) or lockf (macOS)" >&2
        exit 1
    fi

    # Another installer may have completed after our preflight. Re-read every
    # mutable boundary while holding the single-writer lock.
    validate_managed_state_layout
    validate_versions_layout
    validate_activation_layout
}

validate_versions_layout() {
    local actual slot_binary_guard slot_dir_guard version_dir_guard versions_root_guard
    validate_managed_state_layout
    versions_root_guard="${VERSIONS_ROOT%/}"
    case "${VERSION}" in
        ""|.|..|*/*)
            echo "Release manifest contains an invalid version slot: ${VERSION}" >&2
            exit 1
            ;;
    esac
    version_dir_guard="${versions_root_guard}/${VERSION}"
    if [ -L "${version_dir_guard}" ]; then
        echo "Immutable version directory must not be a symlink: ${version_dir_guard}" >&2
        exit 1
    fi
    if [ -e "${version_dir_guard}" ] && [ ! -d "${version_dir_guard}" ]; then
        echo "Immutable version path is not a directory: ${version_dir_guard}" >&2
        exit 1
    fi
    case "${PLATFORM_KEY}" in
        ""|.|..|*/*)
            echo "Installer selected an invalid platform slot: ${PLATFORM_KEY}" >&2
            exit 1
            ;;
    esac
    slot_dir_guard="${version_dir_guard}/${PLATFORM_KEY}"
    slot_binary_guard="${slot_dir_guard}/athena"
    if [ -L "${slot_dir_guard}" ] || [ -L "${slot_binary_guard}" ]; then
        echo "Immutable version slot must not contain symlinks: ${slot_dir_guard}" >&2
        exit 1
    fi
    if [ -e "${slot_dir_guard}" ]; then
        if [ ! -d "${slot_dir_guard}" ]; then
            echo "Existing immutable version slot is malformed: ${slot_dir_guard}" >&2
            exit 1
        fi
        if find "${slot_dir_guard}" -mindepth 1 -maxdepth 1 ! -name athena -print -quit \
            | grep -q .; then
            echo "Existing immutable version slot contains unexpected files: ${slot_dir_guard}" >&2
            exit 1
        fi
        if [ -e "${slot_binary_guard}" ]; then
            if [ ! -f "${slot_binary_guard}" ]; then
                echo "Existing immutable version slot is malformed: ${slot_binary_guard}" >&2
                exit 1
            fi
            if [ ! -x "${slot_binary_guard}" ]; then
                echo "Existing immutable version slot is not executable: ${slot_binary_guard}" >&2
                exit 1
            fi
            actual="$(sha256_file "${slot_binary_guard}")"
            if [ "${actual}" != "${BINARY_CHECKSUM}" ]; then
                echo "Existing immutable version slot has the wrong checksum: ${slot_binary_guard}" >&2
                exit 1
            fi
        fi
    fi
}

activate_slot() {
    local slot_dir slot_binary actual link_dir link_tmp
    validate_versions_layout
    validate_activation_layout
    slot_dir="${VERSIONS_ROOT}/${VERSION}/${PLATFORM_KEY}"
    slot_binary="${slot_dir}/athena"
    mkdir -p "$(dirname "${slot_dir}")"

    if [ -L "${slot_dir}" ] || [ -L "${slot_binary}" ]; then
        echo "Immutable version slot must not contain symlinks: ${slot_dir}" >&2
        exit 1
    fi
    if [ -e "${slot_binary}" ]; then
        if [ ! -f "${slot_binary}" ]; then
            echo "Existing immutable version slot is malformed: ${slot_binary}" >&2
            exit 1
        fi
        actual="$(sha256_file "${slot_binary}")"
        if [ "${actual}" != "${BINARY_CHECKSUM}" ]; then
            echo "Existing immutable version slot has the wrong checksum: ${slot_binary}" >&2
            exit 1
        fi
    else
        STAGE_DIR="$(mktemp -d "$(dirname "${slot_dir}")/.${PLATFORM_KEY}.staging.XXXXXX")"
        command cp "${PREPARED_BINARY}" "${STAGE_DIR}/athena"
        actual="$(sha256_file "${STAGE_DIR}/athena")"
        if [ "${actual}" != "${BINARY_CHECKSUM}" ]; then
            echo "Checksum verification failed for ${BINARY_NAME}" >&2
            exit 1
        fi
        chmod 0755 "${STAGE_DIR}/athena"
        sync
        if [ -e "${slot_dir}" ]; then
            if [ ! -d "${slot_dir}" ] || ! rmdir "${slot_dir}"; then
                echo "Refusing to replace a nonempty or malformed version slot: ${slot_dir}" >&2
                exit 1
            fi
        elif [ -L "${slot_dir}" ]; then
            echo "Refusing to replace a symlinked version slot: ${slot_dir}" >&2
            exit 1
        fi
        mv "${STAGE_DIR}" "${slot_dir}"
        STAGE_DIR=""
    fi

    link_dir="$(dirname "${LINK_PATH}")"
    mkdir -p "${link_dir}"
    link_tmp="${link_dir}/.athena-link.$$"
    LINK_TEMP="${link_tmp}"
    ln -s "${slot_binary}" "${link_tmp}"
    mv -f "${link_tmp}" "${LINK_PATH}"
    LINK_TEMP=""
    sync
    if [ ! -L "${LINK_PATH}" ] \
        || [ "$(readlink "${LINK_PATH}")" != "${slot_binary}" ] \
        || [ ! -x "${slot_binary}" ] \
        || [ "$(sha256_file "${slot_binary}")" != "${BINARY_CHECKSUM}" ]; then
        echo "Activated Athena slot failed its final integrity check" >&2
        exit 1
    fi
    prune_inactive_slots "${slot_dir}"

    echo -e "${GREEN}Installed Athena ${VERSION}${NC}"
    echo "  active: ${LINK_PATH} -> ${slot_binary}"
}

prune_inactive_slots() {
    local active_slot_dir=$1 candidate version_dir versions_root_guard active_slot_guard
    validate_versions_layout
    versions_root_guard="${VERSIONS_ROOT%/}"
    active_slot_guard="${active_slot_dir%/}"
    if [ "${active_slot_guard}" != "${versions_root_guard}/${VERSION}/${PLATFORM_KEY}" ]; then
        echo "Refusing to prune around an invalid active slot: ${active_slot_dir}" >&2
        exit 1
    fi
    while IFS= read -r -d '' candidate; do
        if [ ! -L "${candidate}" ] && [ "${candidate}" -ef "${active_slot_dir}" ]; then
            continue
        fi
        if [ -L "${candidate}" ]; then
            rm -f "${candidate}"
        else
            rm -rf "${candidate}"
        fi
    done < <(
        find "${VERSIONS_ROOT}" -mindepth 2 -maxdepth 2 \( -type d -o -type l \) -print0
    )
    while IFS= read -r -d '' version_dir; do
        if [ -L "${version_dir}" ]; then
            rm -f "${version_dir}"
        else
            rmdir "${version_dir}" 2>/dev/null || true
        fi
    done < <(
        find "${VERSIONS_ROOT}" -mindepth 1 -maxdepth 1 \( -type d -o -type l \) -print0
    )
}

main() {
    detect_platform
    validate_managed_state_layout
    validate_activation_layout
    WORK_ROOT="$(mktemp -d)"
    prepare_allowed_signers
    fetch_manifest
    prepare_binary
    acquire_install_lock
    persist_release_trust
    activate_slot
}

main "$@"
