#!/usr/bin/env bash
# Pin a checkout's awa-bench to an awa revision, 0.6 or 0.7.
#
#   bash scripts/awa_pin.sh <full-awa-sha> <checkout> [git-url]
#
# Rewrites awa-bench/Cargo.toml and refreshes Cargo.lock for the new pin only.
# When the revision is awa 0.7 or later it also moves sqlx to 0.9 and makes
# the `awa07` feature default. awa accepts a range of opentelemetry releases,
# and Cargo picks the newest for tracing-opentelemetry; the lock is brought
# back to the adapter's own opentelemetry so the build holds one copy.
set -euo pipefail
rev="${1:?awa revision}"
root="$(cd "${2:?checkout}" && pwd)"
url="${3:-https://github.com/hardbyte/awa}"
[[ "$rev" =~ ^[0-9a-f]{40}$ ]] || { echo "awa revision must be a full SHA: $rev" >&2; exit 2; }
cd "$root/awa-bench"

sed -i -E "s#^(awa-(model|worker|macros)) = \{ git = \"[^\"]+\", rev = \"[0-9a-f]+\" \}#\1 = { git = \"$url\", rev = \"$rev\" }#" Cargo.toml
[[ $(grep -c "rev = \"$rev\"" Cargo.toml) -eq 3 ]] \
  || { echo "awa-model/worker/macros pins not rewritten in awa-bench/Cargo.toml" >&2; exit 1; }

# Versions Cargo.lock holds of a package.
locked() { awk -v p="name = \"$1\"" '$0 == p {getline; gsub(/version = |"/, ""); print}' Cargo.lock; }

cargo update -q -p awa-model -p awa-worker -p awa-macros
version=$(locked awa-model)
if [[ ! "$version" =~ ^0\.[0-6]\. ]]; then
  sed -i 's|^sqlx = { version = "0\.8"|sqlx = { version = "0.9"|' Cargo.toml
  grep -q '^default = \["awa07"\]' Cargo.toml \
    || sed -i 's|^awa07 = \[\]$|default = ["awa07"]\nawa07 = []|' Cargo.toml
  cargo metadata -q --format-version 1 > /dev/null
fi

minor=$(sed -nE 's/^opentelemetry = \{ version = "0\.([0-9]+)".*/\1/p' Cargo.toml)
own=$(locked opentelemetry | grep "^0\.$minor\." | head -1)
if [[ $(locked opentelemetry | wc -l) -gt 1 ]]; then
  # tracing-opentelemetry 0.(N+1) is the release built on opentelemetry 0.N.
  cargo update -q -p tracing-opentelemetry --precise "0.$((minor + 1)).0"
  for other in $(locked opentelemetry | grep -v "^0\.$minor\."); do
    cargo update -q -p "opentelemetry@$other" --precise "$own"
  done
fi
for package in opentelemetry sqlx; do
  [[ $(locked "$package" | wc -l) -eq 1 ]] \
    || { echo "Cargo.lock holds several $package versions: $(locked "$package" | tr '\n' ' ')" >&2; exit 1; }
done
echo "awa-bench pinned to awa $version ($rev), sqlx $(locked sqlx), opentelemetry $(locked opentelemetry)"
