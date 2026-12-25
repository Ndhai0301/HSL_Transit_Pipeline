# TimescaleDB with the init scripts baked in (they run once, on an empty data volume).
#
# Copied into the image, not bind-mounted from the repo: after a reboot Docker Desktop
# restarts containers before the WSL distro is up, a missing file mount then fails the
# container for good (2026-12-22: warehouse down for 3 days). Edit init/ -> rebuild.
FROM timescale/timescaledb:2.32.1-pg16

# 101-103 so they run after the image's own 000_install_timescaledb.sh / 001_timescaledb_tune.sh
COPY init/01_roles.sh     /docker-entrypoint-initdb.d/101_roles.sh
COPY init/02_schema.sql   /docker-entrypoint-initdb.d/102_schema.sql
COPY init/03_timescale.sql /docker-entrypoint-initdb.d/103_timescale.sql
