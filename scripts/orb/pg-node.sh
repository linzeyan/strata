#!/usr/bin/env bash
# Runs as root on a Postgres node (scripts/orb/provision.sh): Postgres 17, the en_US.UTF-8 locale
# the docker image creates clusters with, then an empty cluster (pg-reset.sh).
set -u
step() { echo "+ $*"; "$@" || { echo "FAILED ($?): $*"; exit 1; }; }
export DEBIAN_FRONTEND=noninteractive

step apt-get update -q
step apt-get install -y -q locales
# L5e relies on the leaves' default collation differing from byte order, as it does in docker.
step sed -i 's/^# *\(en_US.UTF-8 UTF-8\)/\1/' /etc/locale.gen
step locale-gen
step apt-get install -y -q postgresql-17 postgresql-17-pgvector
step bash "$(dirname "$0")/pg-reset.sh"
