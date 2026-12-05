#!/usr/bin/env bash
# Runs as root on the tart VM: restarts the S3 server $1 names (rustfs or s3dal, STRATA_S3) on an
# empty data directory (no buckets), and stops the other, which listens on the same address.
set -u
case $1 in
rustfs) other=s3dal ;;
s3dal) other=rustfs ;;
*)
  echo "unknown STRATA_S3: $1"
  exit 1
  ;;
esac
systemctl stop "$other" "$1" || exit
rm -rf "/var/lib/$1" || exit
mkdir -p "/var/lib/$1" /var/log/rustfs || exit
systemctl start "$1"
