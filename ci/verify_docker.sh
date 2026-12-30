#!/usr/bin/env bash
set -euo pipefail

IMAGE_TAG="${1:-b6-mq-feat-22601:ci}"
PKG_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "[verify_docker.sh] Building ${IMAGE_TAG} from environment/Dockerfile"
docker build -t "${IMAGE_TAG}" "${PKG_ROOT}/environment"

echo "[verify_docker.sh] Running baseline check (expected non-zero exit for unsolved baseline)"
set +e
docker run --rm -v "${PKG_ROOT}/tests:/tests:ro" -e BROKERSTREAM_TEST_ROOT=/workspace "${IMAGE_TAG}" \
  python3 -B -m unittest discover -s /tests -v
BASE_RC=$?
set -e
echo "[verify_docker.sh] Baseline exit code: ${BASE_RC}"
test "${BASE_RC}" -ne 0

echo "[verify_docker.sh] Applying reference solution and running 40/40 tests + rubric evaluator"
docker run --rm \
  -v "${PKG_ROOT}/solution:/solution:ro" \
  -v "${PKG_ROOT}/tests:/tests:ro" \
  -v "${PKG_ROOT}/rubric:/rubric:ro" \
  -v "${PKG_ROOT}/environment:/baseline:ro" \
  -e BROKERSTREAM_TEST_ROOT=/workspace \
  "${IMAGE_TAG}" bash -lc '
    set -euo pipefail
    bash /solution/solve.sh /workspace/app
    bash /tests/test.sh /workspace
    python3 -B /rubric/evaluate.py --workspace /workspace --baseline /baseline --out /tmp/ref_grade.json
    cat /tmp/ref_grade.json
  '
echo "[verify_docker.sh] ALL DOCKER CHECKS PASSED"
