#!/usr/bin/env bash
# CI only: import the Developer ID certificate into a throwaway keychain and print the signing
# identity. Reads MACOS_CERTIFICATE_P12 (base64 of the .p12) and MACOS_CERTIFICATE_PASSWORD from
# the environment; the keychain is locked with a random value that never leaves this runner.
#
#   scripts/release/ci-keychain.sh create KEYCHAIN_PATH   prints the identity
#   scripts/release/ci-keychain.sh delete KEYCHAIN_PATH
set -euo pipefail

die() { echo "error: $*" >&2; exit 1; }
[[ $# -eq 2 ]] || die "usage: $0 create|delete KEYCHAIN_PATH"
KEYCHAIN="$2"

case "$1" in
    delete)
        security delete-keychain "$KEYCHAIN" 2>/dev/null || true
        exit 0 ;;
    create) ;;
    *) die "usage: $0 create|delete KEYCHAIN_PATH" ;;
esac

[[ -n "${MACOS_CERTIFICATE_P12:-}" ]] || die "MACOS_CERTIFICATE_P12 is not set"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
umask 077
LOCK_PW="$(openssl rand -hex 32)"
P12_PATH="$WORK/certificate.p12"
printf '%s' "$MACOS_CERTIFICATE_P12" | base64 --decode > "$P12_PATH"

LOCK_PW="$LOCK_PW" P12_PATH="$P12_PATH" KEYCHAIN="$KEYCHAIN" python3 - <<'EOF'
import os
import subprocess
import sys


def esc(val, name):
    if any(ch in val for ch in ("\r", "\n", "\0")):
        print(f"error: {name} contains invalid control character", file=sys.stderr)
        sys.exit(1)
    return '"' + val.replace("\\", "\\\\").replace('"', '\\"') + '"'


lock = esc(os.environ["LOCK_PW"], "lock password")
cert_pw = esc(os.environ.get("MACOS_CERTIFICATE_PASSWORD", ""), "MACOS_CERTIFICATE_PASSWORD")
p12 = esc(os.environ["P12_PATH"], "P12_PATH")
keychain = esc(os.environ["KEYCHAIN"], "KEYCHAIN")

# Only codesign may use the key (-A would let any program on the runner).
# Run each command in its own `security -i` invocation because interactive mode
# returns only the exit status of the final command in a multi-command batch.
for cmd in [
    f"create-keychain -p {lock} {keychain}",
    f"set-keychain-settings -lut 21600 {keychain}",
    f"unlock-keychain -p {lock} {keychain}",
    f"import {p12} -P {cert_pw} -T /usr/bin/codesign -t cert -f pkcs12 -k {keychain}",
    f"set-key-partition-list -S apple-tool:,apple:,codesign: -s -k {lock} {keychain}",
]:
    res = subprocess.run(["security", "-i"], input=cmd + "\n", text=True, stdout=sys.stderr)
    if res.returncode != 0:
        sys.exit(res.returncode)
EOF
# Searched first, before the login keychain.
existing=()
while IFS= read -r line; do
    line="${line#"${line%%[![:space:]]*}"}"
    line="${line%"${line##*[![:space:]]}"}"
    line="${line#\"}"
    line="${line%\"}"
    [[ -n "$line" ]] && existing+=("$line")
done < <(security list-keychains -d user)
if ((${#existing[@]} > 0)); then
    security list-keychains -d user -s "$KEYCHAIN" "${existing[@]}"
else
    security list-keychains -d user -s "$KEYCHAIN"
fi

IDENTITIES="$(security find-identity -v -p codesigning "$KEYCHAIN")"
sed -n '/"Developer ID Application: [^"]*"/{s/.*"\(Developer ID Application: [^"]*\)".*/\1/p;q;}' <<<"$IDENTITIES"
