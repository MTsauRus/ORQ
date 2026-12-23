#!/usr/bin/env bash
# DSH-525 검증 하네스 컴파일. backend main 소스와 하네스(Java)를 JDK 21+ javac로 레포 밖 폴더에 컴파일한다.
# Gradle 빌드(JDK 25 toolchain)가 없어도 되도록 의존성 jar는 Gradle 캐시(~/.gradle/caches)에서 찾는다.
# 전제: 이 PC에서 backend 의존성을 한 번 내려받은 적이 있어야 한다(캐시에 spring · jackson · clickhouse client-v2 jar).
# 사용: harness/compile.sh [출력 폴더]   (기본 ${TMPDIR:-/tmp}/dsh525-harness-build)
set -euo pipefail
ROOT=$(git rev-parse --show-toplevel)
OUT=${1:-${TMPDIR:-/tmp}/dsh525-harness-build}
CACHE=${GRADLE_USER_HOME:-$HOME/.gradle}/caches/modules-2/files-2.1
[ -d "$CACHE" ] || { echo "Gradle 캐시가 없음: $CACHE" >&2; exit 2; }
CP=$(find "$CACHE" -name '*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' | tr '\n' ':')
mkdir -p "$OUT/backend" "$OUT/harness"
find "$ROOT/backend/src/main/java" -name '*.java' > "$OUT/sources.txt"
javac -proc:none -nowarn -d "$OUT/backend" -cp "$CP" @"$OUT/sources.txt"
cp "$ROOT/backend/src/main/resources/log-data-paths.json" "$OUT/harness/"
javac -proc:none -nowarn -d "$OUT/harness" -cp "$OUT/backend:$CP" "$ROOT"/bench/store/stats/harness/*.java
printf '%s' "$OUT/harness:$OUT/backend:$CP" > "$OUT/classpath.txt"
echo "컴파일 완료: $OUT (classpath: $OUT/classpath.txt)"
