#!/usr/bin/env bash
# Push the packaged release chart to an OCI registry and check that its tag
# serves exactly that chart.
#
# helm push (oras-go) uploads the blobs, PUTs the manifest by digest, then GETs
# that manifest back by digest to tag it. GHCR can answer that GET with 404 for
# a manifest it has just accepted, and the push fails with
#   failed to perform "Tag" on destination: sha256:<hex>: not found
# (Auto Release run 47105405213, v2.423.0: a later read of that digest answered 200;
# the version tag was never written). The push is retried with a growing wait.
# Helm stamps the manifest with the archive's modification time, so every
# attempt pushes the same manifest digest, and a retry after such a partial
# push only writes the missing tag.
#
# The tag is then read back with helm pull, retried for the same reason, and
# must serve the pushed digest and an archive byte-identical to CHART.
#
# Required: CHART (the packaged .tgz), REMOTE (oci://<registry>/<namespace>)
# Optional: PUSH_ATTEMPTS (default 5), RETRY_DELAY (seconds, default 10; the
#   wait before attempt n+1 is n * RETRY_DELAY), GITHUB_OUTPUT (gets digest=
#   and ref=, the chart reference without its tag)
set -euo pipefail

fail() {
  echo "::error::$*"
  exit 1
}

[ -n "${CHART:-}" ] || fail "chart push: CHART is not set"
[ -f "${CHART}" ] || fail "chart push: ${CHART} not found"
[[ "${REMOTE:-}" == oci://* ]] || fail "chart push: REMOTE '${REMOTE:-}' is not an oci:// reference"
ATTEMPTS="${PUSH_ATTEMPTS:-5}"
DELAY="${RETRY_DELAY:-10}"
[[ "${ATTEMPTS}" =~ ^[1-9][0-9]*$ ]] || fail "chart push: PUSH_ATTEMPTS '${ATTEMPTS}' is not a positive integer"
[[ "${DELAY}" =~ ^[0-9]+$ ]] || fail "chart push: RETRY_DELAY '${DELAY}' is not a number of seconds"

PULL_DIR="$(mktemp -d)"
trap 'rm -rf "${PULL_DIR}"' EXIT

# helm prints "Pushed: <ref>:<tag>" or "Pulled: <ref>:<tag>", then
# "Digest: sha256:<hex>" (to stderr in Helm 4).
digest_of() {
  sed -n 's/^Digest: \(sha256:[0-9a-f]\{64\}\)$/\1/p' | head -n1
}

sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  else
    shasum -a 256 "$1" | awk '{print $1}'
  fi
}

retry_or_fail() {
  local attempt="$1" message="$2"
  if [ "${attempt}" -ge "${ATTEMPTS}" ]; then
    fail "chart push: ${message} (attempt ${attempt} of ${ATTEMPTS})"
  fi
  echo "::warning::chart push: ${message} (attempt ${attempt} of ${ATTEMPTS}); retrying in $((attempt * DELAY))s"
  sleep "$((attempt * DELAY))"
}

attempt=1
while ! PUSH_OUT="$(helm push "${CHART}" "${REMOTE}" 2>&1)"; do
  echo "${PUSH_OUT}"
  retry_or_fail "${attempt}" "helm push failed"
  attempt=$((attempt + 1))
done
echo "${PUSH_OUT}"

DIGEST="$(printf '%s\n' "${PUSH_OUT}" | digest_of)"
PUSHED="$(printf '%s\n' "${PUSH_OUT}" | sed -n 's/^Pushed: //p' | head -n1)"
if [ -z "${DIGEST}" ] || [ -z "${PUSHED}" ]; then
  fail "could not read the pushed chart reference and digest from helm output"
fi
REF="${PUSHED%:*}"
TAG="${PUSHED##*:}"
WANT_SHA="$(sha256_of "${CHART}")"

attempt=1
while :; do
  rm -rf "${PULL_DIR:?}"/*
  if PULL_OUT="$(helm pull "oci://${REF}" --version "${TAG}" --destination "${PULL_DIR}" 2>&1)"; then
    GOT_DIGEST="$(printf '%s\n' "${PULL_OUT}" | digest_of)"
    GOT_FILE="${PULL_DIR}/$(basename "${CHART}")"
    if [ "${GOT_DIGEST}" != "${DIGEST}" ]; then
      MESSAGE="${REF}:${TAG} serves ${GOT_DIGEST:-no digest}, expected ${DIGEST}"
    elif [ ! -f "${GOT_FILE}" ]; then
      MESSAGE="helm pull of ${REF}:${TAG} wrote no $(basename "${CHART}")"
    elif [ "$(sha256_of "${GOT_FILE}")" != "${WANT_SHA}" ]; then
      MESSAGE="${REF}:${TAG} serves an archive that differs from ${CHART}"
    else
      break
    fi
  else
    echo "${PULL_OUT}"
    MESSAGE="helm pull of ${REF}:${TAG} failed"
  fi
  retry_or_fail "${attempt}" "${MESSAGE}"
  attempt=$((attempt + 1))
done
echo "Verified ${REF}:${TAG} serves ${DIGEST}"

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  {
    echo "digest=${DIGEST}"
    echo "ref=${REF}"
  } >> "${GITHUB_OUTPUT}"
fi
