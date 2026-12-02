#!/usr/bin/env bash
#
# LOCAL-ONLY test runner for machines behind Zscaler TLS inspection.
#
# The committed Dockerfile is intentionally clean: `pip install` verifies TLS
# against the default trust store, which is correct for real CircleCI (no
# Zscaler there). On a Zscaler-inspected laptop, pip sees a Zscaler-signed cert
# for PyPI and fails with SSL: CERTIFICATE_VERIFY_FAILED.
#
# This script fixes that WITHOUT touching the committed Dockerfile: it exports
# the Zscaler root CA from your macOS keychain, derives a throwaway Dockerfile
# that mounts the CA as a build secret and points pip (PIP_CERT) at it for the
# install step only, builds --target=test, then cleans up. The CA is used solely
# by pip and is never written into an image layer. Nothing here is committed
# (see .gitignore).
#
# Usage:  ./test-local-zscaler.sh
#
set -euo pipefail

cd "$(dirname "$0")"

CA_FILE=".zscaler-root.crt"        # gitignored
TMP_DOCKERFILE=".Dockerfile.zscaler.local"  # gitignored
IMAGE_TAG="dbx-local-test:zscaler"

# Always remove the throwaway Dockerfile on exit — including when `set -e` aborts
# the script early (e.g. a failed docker build). The CA file is intentionally
# kept for the next run. Run cleanup regardless of how we exit.
cleanup() { rm -f "$TMP_DOCKERFILE"; }
trap cleanup EXIT

# 1. Export the Zscaler root CA from the macOS System keychain (once).
if [[ ! -s "$CA_FILE" ]]; then
  echo "==> Exporting Zscaler root CA from System keychain..."
  security find-certificate -a -c "Zscaler Root CA" -p \
    /Library/Keychains/System.keychain > "$CA_FILE" || true
  if [[ ! -s "$CA_FILE" ]]; then
    echo "    'Zscaler Root CA' not found by exact name; trying 'Zscaler'..."
    security find-certificate -a -c "Zscaler" -p \
      /Library/Keychains/System.keychain > "$CA_FILE" || true
  fi
  if [[ ! -s "$CA_FILE" ]]; then
    echo "ERROR: could not export a Zscaler CA from the keychain." >&2
    echo "       Open Keychain Access, find the Zscaler root, export as .pem," >&2
    echo "       and save it as $CA_FILE, then re-run." >&2
    exit 1
  fi
fi
echo "==> Using CA bundle: $CA_FILE ($(grep -c 'BEGIN CERT' "$CA_FILE") cert(s))"

# 2. Derive a throwaway Dockerfile that trusts the CA in the pip step only.
#    We replace the plain pip line with one that mounts the CA as a build secret
#    and points PIP_CERT straight at the mount. The secret lives on a tmpfs for
#    that RUN only and is never written into an image layer, so the CA does NOT
#    end up in the tagged image (unlike update-ca-certificates, which would bake
#    it into /etc/ssl/certs/ca-certificates.crt).
#
#    awk (not sed) does the rewrite: emitting the two continuation lines via
#    separate print statements is portable across BSD awk (macOS) and gawk,
#    whereas `sed` interpreting `\n` in the replacement as a newline is a
#    GNU-sed extension that BSD sed does not reliably honor.
awk '
/^RUN pip install --no-cache-dir -r requirements-test.txt$/ {
  print "RUN --mount=type=secret,id=zscaler,target=/tmp/zscaler-ca.crt \\"
  print "    PIP_CERT=/tmp/zscaler-ca.crt pip install --no-cache-dir -r requirements-test.txt"
  next
}
{ print }
' Dockerfile > "$TMP_DOCKERFILE"

if ! grep -q 'mount=type=secret,id=zscaler' "$TMP_DOCKERFILE"; then
echo "ERROR: could not find the expected pip line in Dockerfile to patch." >&2
echo "       The committed Dockerfile may have changed; update this script." >&2
exit 1
fi

# 3. Build the test stage with the CA mounted as a build secret.
#    Capture the status with `|| status=$?` so a build failure does not trip
#    `set -e` before we can report it (the EXIT trap handles cleanup either way).
echo "==> Building --target=test with Zscaler CA mounted as a build secret..."
status=0
DOCKER_BUILDKIT=1 docker build \
  -f "$TMP_DOCKERFILE" \
  --target=test \
  --secret "id=zscaler,src=$CA_FILE" \
  -t "$IMAGE_TAG" \
  "$@" \
  . || status=$?

echo "==> Done (exit $status). CA cached at $CA_FILE; delete it to re-export."
exit $status
