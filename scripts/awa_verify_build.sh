#!/usr/bin/env bash
# Check that an awa-bench binary was built from the awa revision it claims.
#
#   bash scripts/awa_verify_build.sh <binary> <full-awa-sha>
#
# Panic locations in the binary hold the path of cargo's git checkout,
# .../checkouts/awa-<hash>/<short sha>/..., so a stale or mixed build shows
# another revision or more than one.
set -euo pipefail
binary="${1:?binary}"; rev="${2:?awa revision}"
found=$(grep -aoE 'checkouts/awa-[0-9a-f]+/[0-9a-f]{7,40}/' "$binary" | sort -u | sed -E 's|.*/([0-9a-f]+)/$|\1|')
if [[ -z "$found" || $(wc -l <<< "$found") -ne 1 || "$rev" != "$found"* ]]; then
  echo "WRONG BUILD: $binary holds awa '$(tr '\n' ' ' <<< "$found")', expected $rev" >&2
  exit 1
fi
echo "verified awa $found in $binary (sha256 $(sha256sum "$binary" | cut -c1-16))"
