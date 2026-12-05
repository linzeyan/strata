#!/usr/bin/env bash
# Runs as root on strata-s3: restarts RustFS on an empty data directory (no buckets).
set -u
systemctl stop rustfs || exit
rm -rf /var/lib/rustfs || exit
mkdir -p /var/lib/rustfs /var/log/rustfs || exit
systemctl start rustfs
