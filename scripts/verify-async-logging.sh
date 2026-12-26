#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .runtime docs/evidence
if [[ -z "${DOCKER_HOST:-}" && -S "/run/user/$(id -u)/docker.sock" ]]; then
  export DOCKER_HOST="unix:///run/user/$(id -u)/docker.sock"
fi
cleanup_lab() {
  docker compose -p rikkei-ss17-bai04 stop -t 30 >/dev/null 2>&1 || true
}
trap cleanup_lab EXIT
java -version >docs/evidence/dependency-versions.txt 2>&1
mvn -B -f application/pom.xml clean verify >.runtime/build.txt 2>&1
mvn -B -f application/pom.xml dependency:tree >>docs/evidence/dependency-versions.txt 2>&1
python3 scripts/benchmark-logging-backpressure.py "$@"
python3 scripts/supplement-latency-distributions.py
python3 scripts/check-evidence.py
python3 scripts/capture-screenshots.py
python3 scripts/check-evidence.py --screenshots
