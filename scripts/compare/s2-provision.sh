#!/usr/bin/env bash
# Runs as root on the SingleStore VM (vb-ubuntu-s2, docs/testing.md T14):
# SingleStore ships amd64 only, so the VM boots with tart's Rosetta share (device-lab marks it), and
# this mounts the share and registers it with binfmt_misc for amd64 ELF files. The F flag opens the
# interpreter now, so it also runs inside containers, which do not see /media/rosetta. Then docker,
# which runs the singlestoredb-dev image. Safe to rerun; both survive a reboot.
set -u
step() { echo "+ $*"; "$@" || { echo "FAILED ($?): $*"; exit 1; }; }
export DEBIAN_FRONTEND=noninteractive

step install -d /media/rosetta
grep -q '^rosetta ' /etc/fstab || echo 'rosetta /media/rosetta virtiofs ro,nofail 0 0' >>/etc/fstab
mountpoint -q /media/rosetta || step mount /media/rosetta
step test -x /media/rosetta/rosetta
cat >/etc/binfmt.d/rosetta.conf <<'EOF' || exit
:rosetta:M::\x7fELF\x02\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x00\x3e\x00:\xff\xff\xff\xff\xff\xfe\xfe\x00\xff\xff\xff\xff\xff\xff\xff\xff\xfe\xff\xff\xff:/media/rosetta/rosetta:CF
EOF
# systemd-binfmt registers at boot after the mount; now, register by hand if it is not yet.
[ -e /proc/sys/fs/binfmt_misc/rosetta ] || step systemctl restart systemd-binfmt
step test -e /proc/sys/fs/binfmt_misc/rosetta

command -v docker >/dev/null ||
  step apt-get -q -o DPkg::Lock::Timeout=1800 install -y docker.io
step usermod -aG docker "${SUDO_USER:-ricky}"
step systemctl enable --now docker
echo "rosetta $(cat /proc/sys/fs/binfmt_misc/rosetta | head -n 1), $(docker --version)"
