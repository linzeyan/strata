# The node image when STRATA_WAL_ARCHIVE lists walg (design.md D39): the compose image, with wal-g.
# scripts/pitr/walg-image.sh builds it.
FROM pgvector/pgvector:0.8.1-pg17
COPY wal-g /usr/local/bin/wal-g
