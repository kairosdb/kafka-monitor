#!/bin/bash
# Resolve the metrics4j plugins from Maven Central and stage each one, with its
# runtime dependency jars, into <outdir>/NAME/.
# Usage: build.sh <outdir>
# The version comes from metrics4j.version in the repo-root pom.xml.
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <outdir>" >&2
  exit 2
fi
out=$1

D=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$D/../..

V=$(mvn -B -q -f "$ROOT/pom.xml" help:evaluate -Dexpression=metrics4j.version -DforceStdout)
if [ -z "$V" ]; then
  echo "ERROR: could not read metrics4j.version from $ROOT/pom.xml" >&2
  exit 1
fi
echo "metrics4j.version=$V"

# Drop stale output so a previous run cannot leak jars into the staged closure
rm -rf "$D"/*/target

mvn -B -f "$D/pom.xml" -Dmetrics4j.version="$V" package

for pom in "$D"/*/pom.xml; do
  N=$(basename "$(dirname "$pom")")
  src=$D/$N/target/plugin
  jar=$src/m4j-$N-$V.jar
  if [ ! -f "$jar" ]; then
    echo "ERROR: module '$N': expected $jar was not produced" >&2
    exit 1
  fi
  bad=$(ls "$src" | grep -E '^(metrics4j|slf4j-api)-' || true)
  if [ -n "$bad" ]; then
    echo "ERROR: module '$N': $src contains core/slf4j jars (scope regression): $bad" >&2
    exit 1
  fi
  mkdir -p "$out/$N"
  cp "$src"/* "$out/$N/"
  echo "== $out/$N"
  ls -l "$out/$N"
done
