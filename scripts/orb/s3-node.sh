#!/usr/bin/env bash
# Runs as root on strata-s3 (scripts/orb/provision.sh): RustFS as a systemd service, configured
# like the docker-compose service. $1 is the binary.
set -u
step() { echo "+ $*"; "$@" || { echo "FAILED ($?): $*"; exit 1; }; }

step install -m 755 "$1" /usr/local/bin/rustfs
cat >/etc/systemd/system/rustfs.service <<'EOF' || exit
[Unit]
Description=RustFS for the strata orb cluster

[Service]
Environment=RUSTFS_ACCESS_KEY=strata-access RUSTFS_SECRET_KEY=strata-secret
Environment=RUSTFS_VOLUMES=/var/lib/rustfs RUSTFS_ADDRESS=:9000
Environment=RUSTFS_OBS_LOGGER_LEVEL=warn RUSTFS_OBS_LOG_DIRECTORY=/var/log/rustfs
# systemd's soft limit of 1024 open files ran out under T8's bursts of uploads and bulk deletes
# (the docker image has 20480): RustFS failed requests with 500 and 503, then logged every failed
# accept, 1.2 GB in three minutes.
LimitNOFILE=1048576
ExecStart=/usr/local/bin/rustfs

[Install]
WantedBy=multi-user.target
EOF
step systemctl daemon-reload
step systemctl enable rustfs
step bash "$(dirname "$0")/s3-reset.sh"
