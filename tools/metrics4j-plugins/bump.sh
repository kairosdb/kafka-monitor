#!/bin/bash
# Dev-time: bump metrics4j.version, pick up new plugins, prove resolution.
# Usage: bump.sh <version>     (needs mvn and gh; never used by the image build)
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <version>" >&2
  exit 2
fi
V=$1
if ! [[ $V =~ ^[0-9]+(\.[0-9]+)*$ ]]; then
  echo "ERROR: '$V' does not look like a release version (e.g. 1.0.8)" >&2
  exit 2
fi
if ! command -v gh >/dev/null 2>&1; then
  echo "ERROR: gh (GitHub CLI) is required to discover plugins for v$V; install it and run 'gh auth login'" >&2
  exit 1
fi

D=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$D/../..
POM=$ROOT/pom.xml
AGG=$D/pom.xml

# 1. Validate everything before touching any file.
n=$(grep -c '<metrics4j\.version>[^<]*</metrics4j\.version>' "$POM" || true)
if [ "$n" -ne 1 ]; then
  echo "ERROR: expected exactly one <metrics4j.version> line in $POM, found $n" >&2
  exit 1
fi

assets=$(gh api "repos/kairosdb/metrics4j/releases/tags/v$V" --jq '.assets[].name')
vre=${V//./\\.}
found=$(printf '%s\n' "$assets" | sed -n "s/^m4j-\(.*\)-$vre-distribution\.zip\$/\1/p" | sort -u)
if [ -z "$found" ]; then
  echo "ERROR: release v$V has no m4j-NAME-$V-distribution.zip assets" >&2
  exit 1
fi

for pom in "$D"/*/pom.xml; do
  N=$(basename "$(dirname "$pom")")
  if ! printf '%s\n' "$found" | grep -qx "$N"; then
    echo "ERROR: module '$N' has no $V release (v$V has: $(echo $found)). Nothing was changed." >&2
    echo "       Remove tools/metrics4j-plugins/$N and its <module> entry by hand if it should go." >&2
    exit 1
  fi
done

# 2. Rewrite the version.
tmp=$(mktemp)
sed "s|<metrics4j\.version>[^<]*</metrics4j\.version>|<metrics4j.version>$V</metrics4j.version>|" "$POM" > "$tmp"
cat "$tmp" > "$POM"
rm -f "$tmp"

# 3. Scaffold modules for new plugins.
for N in $found; do
  [ -f "$D/$N/pom.xml" ] && continue
  echo "scaffolding module: $N"
  mkdir -p "$D/$N"
  cat > "$D/$N/pom.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.kairosdb.kafka-monitor</groupId>
    <artifactId>metrics4j-plugins</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>metrics4j-plugin-$N</artifactId>
  <packaging>pom</packaging>
  <dependencies>
    <dependency>
      <groupId>org.kairosdb</groupId>
      <artifactId>m4j-$N</artifactId>
      <version>\${metrics4j.version}</version>
    </dependency>
  </dependencies>
  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-dependency-plugin</artifactId>
      </plugin>
    </plugins>
  </build>
</project>
EOF
done

# Keep <modules> equal to the module directories, sorted, so the list is stable.
mods=$(for pom in "$D"/*/pom.xml; do basename "$(dirname "$pom")"; done | sort | tr '\n' ' ')
tmp=$(mktemp)
awk -v mods="$mods" '
  /<modules>/ { print; n = split(mods, a, " "); for (i = 1; i <= n; i++) print "    <module>" a[i] "</module>"; skip = 1; next }
  /<\/modules>/ { skip = 0 }
  !skip { print }
' "$AGG" > "$tmp"
cat "$tmp" > "$AGG"
rm -f "$tmp"

# 4. Prove it resolves; print the closure.
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
"$D/build.sh" "$stage"

# 5. Next steps.
echo
git -C "$ROOT" status --short
echo
echo "Next: review the diff, run 'mvn test', then commit."
