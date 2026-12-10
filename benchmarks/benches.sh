#!/usr/bin/env bash

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$SCRIPT_DIR"

GREEN='\033[0;32m'
RED='\033[0;31m'
BLUE='\033[0;34m'
NC='\033[0m'

COMPOSE_FILE="benchmarks/docker-compose.yaml"

cleanup() {
    echo ""
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo "Stopping and removing benchmark containers..."
    docker compose -f "$COMPOSE_FILE" down --volumes --remove-orphans
}
trap cleanup EXIT

echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo "Starting benchmark dependencies (kafka, postgres, otel-collector)..."
docker compose -f "$COMPOSE_FILE" up -d --wait
COMPOSE_UP_CODE=$?

if [ $COMPOSE_UP_CODE -ne 0 ]; then
    echo -e "${RED}❌ Failed to start dependencies (docker compose up), exit code: ${COMPOSE_UP_CODE}${NC}"
    exit $COMPOSE_UP_CODE
fi

docker run --rm \
  --cpus="0.5" \
  --memory="256m" \
  --log-opt max-size=10m \
  --log-opt max-file=3 \
  -v "$PWD":/faststream \
  -w /faststream \
  -e UV_PROJECT_ENVIRONMENT=/opt/venv \
  -e UV_LINK_MODE=copy \
  --network=host \
  ghcr.io/astral-sh/uv:python3.12-bookworm-slim \
  /bin/bash -c "
  set -e

  uv sync --frozen --no-default-groups --group benchmarks

  uv run --no-sync python benchmarks/bench.py
  "

EXIT_CODE=$?

echo ""
if [ $EXIT_CODE -eq 0 ]; then
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${GREEN}✅ Benchmark finished successfully${NC}"
else
    echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
    echo -e "${RED}❌ Benchmark failed (exit code: $EXIT_CODE)${NC}"
fi

exit $EXIT_CODE
