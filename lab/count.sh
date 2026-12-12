#!/bin/bash
# Count tracked application code and experimental tooling, excluding generated output.
set -eu
uc=${1:?pass the Uncloud checkout}
pz=${2:?pass the Ployz checkout}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
measure() {
  local repo=$1 rev=$2 name=$3
  local tree="$tmp/$name"
  mkdir "$tree"
  git -C "$repo" archive "$rev" | tar -xf - -C "$tree"
  echo "$name"
  cloc --quiet --skip-uniqueness --include-lang='Go,Protocol Buffers,Rust,Python,Bourne Shell,Bourne Again Shell,TOML,make,Dockerfile' \
   --exclude-dir=vendor,node_modules,generated --not-match-f='([.]pb[.]go|mocks_test[.]go|[.]lock)$' "$tree" | tail -n 3
}
for rev in e8f2e378 84d7827 3845faf 534cf55 HEAD; do measure "$uc" "$rev" "uc-$rev"; done
measure "$pz" 9760cd28d2 ployz-base
measure "$pz" HEAD ployz-experiment
measure . HEAD waypost
