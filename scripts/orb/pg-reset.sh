#!/usr/bin/env bash
# Runs as root on a Postgres node: replaces the cluster with an empty, running one, which is what
# docker-compose's fresh volumes give the docker backend. On tart every node is a cluster of one VM
# (scripts/tart/node.sh): $1 names it and $2 is the loopback address it alone listens on.
set -u
CLUSTER=${1:-main}
ADDRESS=${2:-*}
SOCKETS=/var/run/postgresql
# pg_ctlcluster refuses to start a second cluster on a port while one runs with the same socket
# directory, and every tart node is on 5432 like an orb machine's.
[ "$CLUSTER" = main ] || SOCKETS=/var/run/postgresql/$CLUSTER
pg_dropcluster --stop 17 "$CLUSTER" 2>/dev/null
# Without -p, a port still held (a postmaster the boot started, shutting down) silently moves the
# new cluster to 5433, where nothing looks for it; with it, the start below fails instead.
pg_createcluster -p 5432 --locale=en_US.UTF-8 17 "$CLUSTER" -- --auth=trust >/dev/null || exit
# Under /run: gone after a reboot, so made again by every reset.
install -d -o postgres -g postgres "$SOCKETS" || exit
# Trust from any address is acceptable only because OrbStack machines are reachable from this Mac
# alone, and a tart node listens on a loopback address.
cat >"/etc/postgresql/17/$CLUSTER/conf.d/strata.conf" <<EOF || exit
listen_addresses = '$ADDRESS'
unix_socket_directories = '$SOCKETS'
# Two-phase commit (src/txn.rs) needs prepared transactions, which are off by default, and a
# rebalance (src/rebalance.rs) logical replication.
max_prepared_transactions = 64
wal_level = logical
# The rowstore stays in shared buffers across restarts (design.md D46).
shared_preload_libraries = 'pg_prewarm'
shared_buffers = '256MB'
EOF
printf 'host all all 0.0.0.0/0 trust\nhost all all ::/0 trust\n' \
  >>"/etc/postgresql/17/$CLUSTER/pg_hba.conf" || exit
pg_ctlcluster 17 "$CLUSTER" start
