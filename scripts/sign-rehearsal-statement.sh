#!/usr/bin/env bash
# Ephemeral, local-only proof of signature verification. No registry write or OIDC.
set -euo pipefail
if [[ "${1:-}" != "registry-evidence" || "${GITHUB_ACTIONS:-}" != "true" ]]; then
  echo 'This rehearsal runs only in the OCI workflow.' >&2
  exit 1
fi
evidence="$1"
test -s "$evidence/statement.json"
keydir="$(mktemp -d)"
trap 'rm -rf -- "$keydir"' EXIT
umask 077
COSIGN_PASSWORD="$(openssl rand -hex 32)"
export COSIGN_PASSWORD
timeout 45 cosign generate-key-pair --output-key-prefix "$keydir/rehearsal"
timeout 45 cosign generate-key-pair --output-key-prefix "$keydir/wrong"
# Explicitly use a detached signature with a local key; never upload to Rekor.
timeout 45 cosign sign-blob --key "$keydir/rehearsal.key" --use-signing-config=false \
  --new-bundle-format=false --tlog-upload=false --yes \
  --output-signature "$evidence/statement.sig" "$evidence/statement.json"
cp "$keydir/rehearsal.pub" "$evidence/rehearsal.pub"
unset COSIGN_PASSWORD
verify() {
  timeout 45 cosign verify-blob --key "$1" --new-bundle-format=false --offline \
    --insecure-ignore-tlog=true --signature "$evidence/statement.sig" "$2"
}
verify "$evidence/rehearsal.pub" "$evidence/statement.json"
# Negative controls must be cryptographic verification failures, not timeouts.
cp "$evidence/statement.json" "$keydir/tampered.json"
printf '\n' >> "$keydir/tampered.json"
if verify "$evidence/rehearsal.pub" "$keydir/tampered.json"; then
  echo 'Tampered content unexpectedly verified' >&2; exit 1
else
  test "$?" -eq 1
fi
if verify "$keydir/wrong.pub" "$evidence/statement.json"; then
  echo 'Wrong public key unexpectedly verified' >&2; exit 1
else
  test "$?" -eq 1
fi
printf 'LOCAL_SIGNATURE_REHEARSAL_VERIFIED\n' > "$evidence/signature-status.txt"
cat "$evidence/signature-status.txt"
