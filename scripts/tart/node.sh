#!/usr/bin/env bash
# Runs as root on the tart VM (scripts/tart/provision.sh). The VM is the whole cluster: every node
# is a service of it on a loopback address of its own, named in /etc/hosts as <node>.tart.internal,
# so a fault still stops or cuts off one node (examples/verify/faults.rs):
#   strata-meta, strata-leaf1..3   Postgres 17 clusters meta, leaf1..3 (scripts/orb/pg-reset.sh)
#   strata-s3                      RustFS or s3dal, whichever STRATA_S3 picks (s3-reset.sh)
# The suites and the aggregator run here too, so it also gets the tools they use. $1 is the
# directory with the rustfs and s3dal binaries.
set -u
step() { echo "+ $*"; "$@" || { echo "FAILED ($?): $*"; exit 1; }; }
export DEBIAN_FRONTEND=noninteractive
BIN=$1
APT=(apt-get -q -o DPkg::Lock::Timeout=1800)
NODES=(strata-meta=127.0.2.1 strata-leaf1=127.0.2.2 strata-leaf2=127.0.2.3 strata-leaf3=127.0.2.4
  strata-s3=127.0.2.5)

# Ubuntu ships Postgres 18 alone; the docker image and the orb machines run 17.
PGDG=/usr/share/postgresql-common/pgdg
step install -d "$PGDG"
step curl -sSf -o "$PGDG/apt.postgresql.org.asc" https://www.postgresql.org/media/keys/ACCC4CF8.asc
. /etc/os-release
echo "deb [signed-by=$PGDG/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt" \
  "$VERSION_CODENAME-pgdg main" >/etc/apt/sources.list.d/pgdg.list || exit
step "${APT[@]}" update
# cmake: aws-lc-sys. procps: ps, for L5d's memory check. iptables: network faults. psql,
# psycopg2, psycopg 3 and pgjdbc on a JDK: the clients T9 drives.
step "${APT[@]}" install -y build-essential cmake pkg-config curl ca-certificates rsync ripgrep \
  procps iptables locales postgresql-17 postgresql-17-pgvector python3-psycopg2 python3-psycopg \
  openjdk-21-jdk-headless \
  libpostgresql-jdbc-java
# L5e relies on the leaves' default collation differing from byte order, as it does in docker.
step locale-gen en_US.UTF-8
# The package's own cluster; pg-reset.sh makes the nodes'.
pg_dropcluster --stop 17 main 2>/dev/null

step sed -i '/^# strata tart nodes/,/^# end strata tart nodes/d' /etc/hosts
{
  echo "# strata tart nodes"
  for node in "${NODES[@]}"; do echo "${node#*=} ${node%%=*}.tart.internal"; done
  echo "# end strata tart nodes"
} >>/etc/hosts || exit
S3=$(getent hosts strata-s3.tart.internal | awk '{print $1}')
[ -n "$S3" ] || { echo "strata-s3.tart.internal does not resolve"; exit 1; }

# Configured like the docker-compose services; neither is enabled, s3-reset.sh starts one. Both
# raise the open file limit: systemd's soft limit of 1024 ran out under T8's bursts of uploads and
# bulk deletes on orb (scripts/orb/s3-node.sh).
step install -m 755 "$BIN/rustfs" /usr/local/bin/rustfs
step install -m 755 "$BIN/s3dal" /usr/local/bin/s3dal
cat >/etc/systemd/system/rustfs.service <<EOF || exit
[Unit]
Description=RustFS for the strata tart cluster

[Service]
Environment=RUSTFS_ACCESS_KEY=strata-access RUSTFS_SECRET_KEY=strata-secret
Environment=RUSTFS_VOLUMES=/var/lib/rustfs RUSTFS_ADDRESS=$S3:9000
Environment=RUSTFS_OBS_LOGGER_LEVEL=warn RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs
LimitNOFILE=1048576
ExecStart=/usr/local/bin/rustfs
EOF
step install -d /etc/s3dal
cat >/etc/s3dal/s3dal.toml <<EOF || exit
backend = "fs"
address = "$S3:9000"

[backend-opt]
root = "/var/lib/s3dal"
EOF
cat >/etc/systemd/system/s3dal.service <<'EOF' || exit
[Unit]
Description=s3dal for the strata tart cluster

[Service]
Environment=S3DAL_CONFIG=/etc/s3dal/s3dal.toml
Environment=S3DAL_ACCESS_KEY=strata-access S3DAL_SECRET_KEY=strata-secret
LimitNOFILE=1048576
ExecStart=/usr/local/bin/s3dal serve
EOF
step systemctl daemon-reload
