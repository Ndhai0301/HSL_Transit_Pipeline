#!/usr/bin/env bash
# Start the compose stack and repair Airflow's bind mounts after a Windows reboot.
#
# Docker Desktop starts the containers (restart: unless-stopped) before the Ubuntu
# distro is up: the bind-mounted folders (dags, gtfs, common, dbt, lake) do not exist
# yet and the Airflow containers get EMPTY folders instead, for good (a restart does
# not mount again). Seen on 2026-12-22 and 2026-12-26; GTFS feeds were lost.
#
# Run at Windows logon by the task "HSL ensure stack" (Task Scheduler), or by hand:
#     scripts/ensure_stack.sh
# Safe to run any time: containers whose mounts are fine are left alone.
# Log: logs/ensure_stack.log (a timestamped line per decision, plus compose output).

set -u
cd "$(dirname "$0")/.."

AIRFLOW_SERVICES=(airflow-apiserver airflow-scheduler airflow-dag-processor)
# A file that must be visible in every Airflow container when the mounts are fine
PROBE=${PROBE:-/opt/airflow/dags/gtfs_daily.py}
LOG=logs/ensure_stack.log
mkdir -p logs

log() { echo "$(date -u +%FT%TZ) $*" | tee -a "$LOG"; }

# 1. Wait for Docker Desktop's engine (up to 5 min after logon)
for _ in $(seq 60); do
    docker info >/dev/null 2>&1 && break
    sleep 5
done
if ! docker info >/dev/null 2>&1; then
    log "ERROR docker engine not reachable after 5 min, nothing done"
    exit 1
fi

# 2. Start whatever is not running (does not touch running containers)
if ! docker compose up -d >>"$LOG" 2>&1; then
    log "ERROR docker compose up -d failed, see above"
    exit 1
fi

# 3. Recreate the Airflow containers that see empty mounts
broken=()
for s in "${AIRFLOW_SERVICES[@]}"; do
    if ! docker compose exec -T "$s" test -e "$PROBE" 2>/dev/null; then
        broken+=("$s")
    fi
done
if [ ${#broken[@]} -eq 0 ]; then
    log "OK all Airflow mounts fine, nothing recreated"
    exit 0
fi

log "mounts empty in: ${broken[*]} -> recreating"
if ! docker compose up -d --force-recreate "${broken[@]}" >>"$LOG" 2>&1; then
    log "ERROR recreate failed, see above"
    exit 1
fi
for s in "${broken[@]}"; do
    if ! docker compose exec -T "$s" test -e "$PROBE" 2>/dev/null; then
        log "ERROR $s still has empty mounts after recreate"
        exit 1
    fi
done
log "OK recreated ${broken[*]}, mounts fine"
