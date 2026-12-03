#!/bin/bash
# Local loop: build, start, run the first command, wait for setup complete, run
# the workload for SECONDS_TO_RUN, save the evidence, stop, then validate.
# usage: scripts/local-run.sh [seconds, default 300]
set -euo pipefail
cd "$(dirname "$0")/.."
run_seconds="${1:-300}"
# EXTRA_COMPOSE adds one more override file, such as docker-compose.arm64.yaml.
export COMPOSE_FILE=config/docker-compose.yaml:docker-compose.local.yaml${EXTRA_COMPOSE:+:$EXTRA_COMPOSE}
out="runs/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$out"

docker compose down -v
docker compose up -d --build
docker compose exec -T driver /opt/antithesis/test/v1/main/first_start_workload
for _ in $(seq 1 120); do
  docker compose exec -T driver grep -qs antithesis_setup /tmp/sdk.jsonl && break
  sleep 5
done
docker compose exec -T driver grep -qs antithesis_setup /tmp/sdk.jsonl || {
  echo "setup complete never arrived"; docker compose logs --tail 30 driver; exit 1; }
echo "setup complete; running the workload for ${run_seconds}s"
sleep "$run_seconds"

docker compose ps -a --format 'table {{.Name}}\t{{.Status}}' | tee "$out/ps.txt"
docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}' | tee "$out/mem.txt"
docker compose cp driver:/tmp/sdk.jsonl "$out/sdk.jsonl"
docker compose cp tikv1:/tmp/sdk.jsonl "$out/sdk-tikv1.jsonl" || true
docker compose logs --no-color > "$out/compose.log" 2>&1
tail -n 3 <(docker compose logs --no-color driver)
echo "log bytes per service:"
for s in $(docker compose ps -a --format '{{.Name}}'); do
  printf '  %s %s\n' "$s" "$(docker logs "$s" 2>&1 | wc -c | tr -d ' ')"
done | tee "$out/log-bytes.txt"

echo "assertions that would fail in a run (the two that need faults are expected):"
jq -rs '[.[].antithesis_assert // empty] | group_by(.message)[]
  | select(if .[0].assert_type == "sometimes" then any(.hit and .condition) | not
           else any(.hit and (.condition | not)) or (.[0].must_hit and (any(.hit) | not)) end)
  | "  \(.[0].display_type)\t\(.[0].message)"' "$out/sdk.jsonl"

docker compose down -v
unset COMPOSE_FILE
snouty validate config
echo "evidence in $out"
