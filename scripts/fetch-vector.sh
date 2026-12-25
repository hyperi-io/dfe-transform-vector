#!/usr/bin/env bash
#  Project:   dfe-transform-vector
#  File:      scripts/fetch-vector.sh
#  Purpose:   Download and cache Vector binary for integration tests
#  Language:  Bash
#
#  License:   BUSL-1.1
#  Copyright: (c) 2026 HYPERI PTY LIMITED

# Downloads the Vector binary for the current platform, caches it in .tmp/vector/,
# and prints the absolute path to stdout (last line). Idempotent -- re-running
# reuses the cache unless VECTOR_VERSION changes.
#
# Usage:
#   ./scripts/fetch-vector.sh                    # the version this image ships
#   VECTOR_VERSION=0.48.0 VECTOR_SHA256=<sum> ./scripts/fetch-vector.sh  # override
#
# The binary is cached in .tmp/vector/<version>-<arch>-<os>/vector (gitignored).
#
# SAFE TO RUN CONCURRENTLY. Tests call this from a per-process OnceLock and
# nextest runs one process per test, so N tests invoke it at once. Two things
# make that safe:
#
#   - The cache directory is keyed by version, so no run ever writes over a
#     binary another run is about to exec. Extracting straight into a shared
#     bin/ produced `ETXTBSY` ("Text file busy") when one test exec'd the binary
#     while another was still writing it.
#   - Download and extraction happen in a private temp directory, promoted with
#     one rename, so a reader sees either no directory or a complete one. A
#     mkdir lock stops N runs downloading the same tarball; losing that race
#     means waiting for the winner, not failing.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE_DIR="${REPO_ROOT}/.tmp/vector"

# Target triple, as upstream spells it in the release asset names.
#
# The arch spelling is NOT portable across their OS builds: 64-bit ARM is
# `aarch64-unknown-linux-gnu` but `arm64-apple-darwin`. Deriving one arch name
# and appending an OS -- which this did -- 404s on macOS, so the whole triple is
# chosen here.
ARCH="$(uname -m)"
OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "${OS}-${ARCH}" in
    linux-x86_64)                TRIPLE="x86_64-unknown-linux-gnu" ;;
    linux-aarch64|linux-arm64)   TRIPLE="aarch64-unknown-linux-gnu" ;;
    darwin-arm64|darwin-aarch64) TRIPLE="arm64-apple-darwin" ;;
    *)
        echo "ERROR: no Vector build known for ${OS}/${ARCH}" >&2
        exit 1
        ;;
esac

# Desired version: env override, else the version this image ships.
#
# Never `latest`: tests run against the Vector the image ships, whose CLI flags
# and config schema move between minors.
#
# The single source is the const in src/deployment.rs, which also drives the
# Dockerfile ARG and the runtime version check. Read rather than duplicated, so
# there is one place to bump and Renovate has one annotation to act on.
VERSION_SRC="${REPO_ROOT}/src/deployment.rs"
PINNED_VERSION=$(sed -n 's/^pub const VECTOR_VERSION: &str = "\(.*\)";$/\1/p' "${VERSION_SRC}")
VECTOR_VERSION="${VECTOR_VERSION:-${PINNED_VERSION}}"

if [[ -z "${VECTOR_VERSION}" ]]; then
    echo "Could not read VECTOR_VERSION from ${VERSION_SRC}" >&2
    echo "Set VECTOR_VERSION explicitly, or check the const's shape there." >&2
    exit 1
fi

# Checksums from upstream's SHA256SUMS: the image's own for Linux, this one for macOS.
DARWIN_ARM64_PIN="0.63.0 9ee68426941755b74c5033fdad27e87484d0c4da607c5f41b379660fa2e9db1f"

image_pin() {
    sed -n "/^const $1:/,/;/s/.*\"\([0-9a-f]\{64\}\)\".*/\1/p" "${VERSION_SRC}" | head -n 1
}

pinned_sha256() {
    case "${TRIPLE}" in
        arm64-apple-darwin)
            [[ "${DARWIN_ARM64_PIN% *}" == "${VECTOR_VERSION}" ]] && echo "${DARWIN_ARM64_PIN#* }" ;;
        x86_64-unknown-linux-gnu)
            [[ "${PINNED_VERSION}" == "${VECTOR_VERSION}" ]] && image_pin VECTOR_SHA256_AMD64 ;;
        aarch64-unknown-linux-gnu)
            [[ "${PINNED_VERSION}" == "${VECTOR_VERSION}" ]] && image_pin VECTOR_SHA256_ARM64 ;;
    esac
}

# Version-keyed, so a fetch for one version cannot disturb another.
VERSION_DIR="${CACHE_DIR}/${VECTOR_VERSION}-${TRIPLE}"
VECTOR_BIN="${VERSION_DIR}/vector"
LOCK_DIR="${CACHE_DIR}/.lock-${VECTOR_VERSION}-${TRIPLE}"

if [[ -x "${VECTOR_BIN}" ]]; then
    echo "${VECTOR_BIN}"
    exit 0
fi

# Before the lock, so a version with no checksum fails every run at once.
EXPECTED="${VECTOR_SHA256:-$(pinned_sha256 || true)}"
if [[ -z "${EXPECTED}" ]]; then
    echo "ERROR: no checksum pinned for Vector ${VECTOR_VERSION} on ${TRIPLE}; set VECTOR_SHA256" >&2
    exit 1
fi

mkdir -p "${CACHE_DIR}"

# mkdir is atomic on POSIX: exactly one concurrent run creates the lock and
# downloads. The rest wait for the binary to appear.
if ! mkdir "${LOCK_DIR}" 2>/dev/null; then
    echo "Another run is fetching Vector ${VECTOR_VERSION}; waiting..." >&2
    for _ in $(seq 1 300); do
        # Read before the binary, which the other run publishes first.
        held=false
        [[ -d "${LOCK_DIR}" ]] && held=true
        if [[ -x "${VECTOR_BIN}" ]]; then
            echo "${VECTOR_BIN}"
            exit 0
        fi
        if [[ "${held}" == false ]]; then
            echo "ERROR: the run fetching Vector ${VECTOR_VERSION} failed" >&2
            exit 1
        fi
        sleep 1
    done
    echo "ERROR: timed out waiting for another run to cache Vector ${VECTOR_VERSION}" >&2
    echo "If no fetch is running, remove the stale lock: ${LOCK_DIR}" >&2
    exit 1
fi

# Release the lock however we leave, so a failed download does not block every
# later run behind a lock nobody holds.
cleanup() {
    rm -rf "${LOCK_DIR}" "${WORK_DIR:-}"
}
trap cleanup EXIT

WORK_DIR="$(mktemp -d "${CACHE_DIR}/.fetch-XXXXXX")"

echo "Downloading Vector ${VECTOR_VERSION} for ${TRIPLE}..." >&2

TARBALL="vector-${VECTOR_VERSION}-${TRIPLE}.tar.gz"
# The GitHub release, because packages.timber.io publishes later: 0.61.0 was missing there 11 days after release.
URL="https://github.com/vectordotdev/vector/releases/download/v${VECTOR_VERSION}/${TARBALL}"

# Extract the whole archive rather than naming one member. Asking tar for
# `./vector-<triple>/bin/vector` matched nothing in the macOS tarball, whose
# members carry no `./` prefix -- so nothing was extracted and the failure
# surfaced later as a chmod on a missing file. The Linux tarball does carry the
# prefix, which is why this only broke off-CI.
curl -fsSL -o "${WORK_DIR}/${TARBALL}" "${URL}"
# macOS has shasum and no sha256sum.
if command -v sha256sum >/dev/null 2>&1; then
    echo "${EXPECTED}  ${WORK_DIR}/${TARBALL}" | sha256sum -c - >&2
else
    echo "${EXPECTED}  ${WORK_DIR}/${TARBALL}" | shasum -a 256 -c - >&2
fi
tar xzf "${WORK_DIR}/${TARBALL}" -C "${WORK_DIR}"

EXTRACTED_BIN="${WORK_DIR}/vector-${TRIPLE}/bin"
if [[ ! -f "${EXTRACTED_BIN}/vector" ]]; then
    echo "ERROR: no vector binary in ${TARBALL} at the expected path" >&2
    exit 1
fi
chmod +x "${EXTRACTED_BIN}/vector"

INSTALLED="$("${EXTRACTED_BIN}/vector" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || true)"
if [[ -z "${INSTALLED}" ]]; then
    echo "Failed to install Vector ${VECTOR_VERSION}" >&2
    exit 1
fi

# One rename publishes the directory. The target existing means a concurrent run
# beat us, which is a success, not a conflict.
if [[ -x "${VECTOR_BIN}" ]]; then
    echo "Vector ${VECTOR_VERSION} cached by a concurrent run" >&2
else
    mv "${EXTRACTED_BIN}" "${VERSION_DIR}"
fi

if [[ ! -x "${VECTOR_BIN}" ]]; then
    echo "ERROR: Vector binary not found at ${VECTOR_BIN} after extraction" >&2
    exit 1
fi

echo "Cached Vector ${INSTALLED} at ${VECTOR_BIN}" >&2

# Print path (last line -- this is what callers read)
echo "${VECTOR_BIN}"
