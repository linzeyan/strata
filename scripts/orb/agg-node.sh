#!/usr/bin/env bash
# Runs as the default user on strata-agg (scripts/orb/provision.sh): the toolchain and the tools
# the verify scripts use. $1 is the Rust version.
set -u
RUST=$1
step() { echo "+ $*"; "$@" || { echo "FAILED ($?): $*"; exit 1; }; }

step sudo DEBIAN_FRONTEND=noninteractive apt-get update -q
# cmake: aws-lc-sys. procps: ps, for L5d's memory check. iptables: network faults.
# postgresql-client, python3-psycopg2, python3-psycopg, libpostgresql-jdbc-java on a JDK: psql,
# psycopg2, psycopg 3 and pgjdbc, the clients T9 drives.
step sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q build-essential cmake pkg-config \
  curl ca-certificates ripgrep procps postgresql-client python3-psycopg2 python3-psycopg \
  openjdk-21-jdk-headless libpostgresql-jdbc-java iptables
if [ ! -x "$HOME/.cargo/bin/rustup" ]; then
  step curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o /tmp/rustup.sh
  step sh /tmp/rustup.sh -y --profile minimal --default-toolchain "$RUST"
fi
step "$HOME/.cargo/bin/rustup" toolchain install "$RUST" --profile minimal
step "$HOME/.cargo/bin/rustup" default "$RUST"
