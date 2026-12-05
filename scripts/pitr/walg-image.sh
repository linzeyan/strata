#!/usr/bin/env bash
# Builds strata-postgres-walg:17-pgvector, the node image for STRATA_WAL_ARCHIVE=walg (design.md
# D39), with the wal-g release below, downloaded once into target/walg and checked against its
# published sha256. Does nothing when the image exists.
set -u
cd "$(dirname "$0")/../.." || exit 1
image=strata-postgres-walg:17-pgvector
version=v3.0.9
docker image inspect "$image" >/dev/null 2>&1 && exit 0
case $(docker info -f '{{.Architecture}}') in
aarch64 | arm64) arch=aarch64 ;;
x86_64 | amd64) arch=amd64 ;;
*) echo "no wal-g release for $(docker info -f '{{.Architecture}}')"; exit 1 ;;
esac
asset=wal-g-pg-22.04-$arch.tar.gz
dir=target/walg/$version-$arch
url=https://github.com/wal-g/wal-g/releases/download/$version/$asset
mkdir -p "$dir" || exit 1
if [ ! -f "$dir/wal-g" ]; then
  curl -fsSL -o "$dir/$asset" "$url" || exit 1
  want=$(curl -fsSL "$url.sha256" | cut -d' ' -f1) || exit 1
  got=$(shasum -a 256 "$dir/$asset" 2>/dev/null || sha256sum "$dir/$asset")
  if [ "${got%% *}" != "$want" ]; then
    echo "$asset: sha256 ${got%% *}, the release says $want"
    exit 1
  fi
  tar -xzf "$dir/$asset" -C "$dir" || exit 1
  mv -f "$dir/wal-g-pg-22.04-$arch" "$dir/wal-g" || exit 1
fi
docker build -t "$image" -f scripts/pitr/walg.Dockerfile "$dir"
