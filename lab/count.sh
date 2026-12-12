#!/bin/bash
# Count clean exports. Unchanged Ployz files cancel, so only export touched paths.
set -euo pipefail
uc=${1:?pass the Uncloud checkout}
pz=${2:?pass the Ployz checkout}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
measure() {
  local repo=$1 rev=$2 name=$3
  local tree="$tmp/$name"
  mkdir "$tree"
  if [[ $name == ployz-* ]]; then
    git -C "$repo" ls-tree -r --name-only "$rev" | grep -Fx -f "$tmp/touched" | \
      xargs git -C "$repo" archive "$rev" -- | tar -xf - -C "$tree"
  else
    git -C "$repo" archive "$rev" | tar -xf - -C "$tree"
  fi
  echo "$name"
  cloc --quiet --skip-uniqueness --include-lang='Go,Protocol Buffers,Rust,Python,Bourne Shell,Bourne Again Shell,TOML,make,Dockerfile,SQL' \
   --exclude-dir=vendor,node_modules,generated --not-match-f='([.]pb[.]go|mocks_test[.]go|[.]lock)$' "$tree" | grep '^SUM:'
  find "$tree" -name go.mod -exec cat {} + | awk 'NF{n++}END{print "nonblank go.mod",n+0}'
}
git -C "$pz" diff --name-only 9760cd28d2 HEAD > "$tmp/touched"
for rev in e8f2e378 84d7827 3845faf 534cf55 HEAD; do measure "$uc" "$rev" "uc-$rev"; done
measure "$pz" 9760cd28d2 ployz-base
measure "$pz" HEAD ployz-experiment
measure . HEAD waypost
