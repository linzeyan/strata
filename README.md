<p align="center"><img src="site/strata.svg" width="96" height="96" alt=""></p>

# strata

A distributed SQL database that speaks the Postgres 17 protocol. Each table is split by a shard key
across Postgres 17 nodes (the leaves); columnstore tables move their rows into Parquet segments in an
S3-compatible bucket. Connect with psql or any Postgres driver.

Website: <https://linzeyan.github.io/strata/> · [正體中文](README.zh-TW.md)

- **Postgres clients connect as they are.** Types, text output, error codes and messages follow
  Postgres 17.
- **Rowstore and columnstore** per table (`WITH (storage = 'columnstore')`): writes go to the heap,
  a flusher moves them into segments.
- **Grow by adding leaves**: `ADD LEAF`, `REBALANCE PARTITIONS`, `SPLIT PARTITIONS`, `REMOVE LEAF`.
  Transactions across leaves commit with two-phase commit.
- **Backups**: `BACKUP` / `RESTORE`, point-in-time recovery to a milestone, synchronous standbys for
  the leaves and meta.
- **Vectors and search**: pgvector's `vector` with top-k pushdown and ivfflat indexes, `tsvector`,
  `jsonb`.

## Install

The image (Linux amd64 and arm64):

```sh
docker pull ghcr.io/linzeyan/strata:0.1.0
```

Or the binary from the [release](https://github.com/linzeyan/strata/releases/tag/v0.1.0):
`strata-0.1.0-linux-amd64.tar.gz`, `strata-0.1.0-linux-arm64.tar.gz`. `strata` runs the aggregator;
`strata worker` runs the segment reader beside a leaf.

## Run a cluster locally

1. Start meta, two leaves and RustFS (an S3-compatible store) from this repository's compose file:

   ```sh
   git clone https://github.com/linzeyan/strata.git && cd strata
   docker compose -p strata up -d --wait meta leaf1 leaf2 rustfs
   ```

2. Create the bucket for segments; strata does not start without it:

   ```sh
   curl -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
     --user strata-access:strata-secret http://127.0.0.1:5490/strata
   ```

3. Start the aggregator on the same network:

   ```sh
   docker run -d --name strata --network strata_default -p 127.0.0.1:5433:5433 \
     -e STRATA_META="host=meta user=postgres" \
     -e STRATA_LEAVES="host=leaf1 user=postgres,host=leaf2 user=postgres" \
     -e STRATA_S3_ENDPOINT=http://rustfs:9000 -e STRATA_S3_BUCKET=strata \
     -e STRATA_S3_ACCESS_KEY=strata-access -e STRATA_S3_SECRET_KEY=strata-secret \
     ghcr.io/linzeyan/strata:0.1.0
   ```

4. Connect:

   ```sh
   psql -h 127.0.0.1 -p 5433 -U postgres
   ```

   ```sql
   CREATE TABLE events (id bigint PRIMARY KEY, kind text) WITH (shard_key = 'id');
   CREATE TABLE history (id bigint NOT NULL, kind text) WITH (shard_key = 'id', storage = 'columnstore');
   ```

The compose file binds every port to 127.0.0.1 and uses trust authentication: it is for trying
strata, not for production.

## Limits

- Transactions are `REPEATABLE READ`. `READ COMMITTED` is refused, so a connection pool that sets it
  on connect must drop that setting.
- Settings strata does not implement, such as `search_path`, are fixed; setting another value
  returns `0A000` and names the values strata accepts.
- The leaves need `max_prepared_transactions` above 0 and `wal_level = logical`.
- A columnstore table's shard key must be `NOT NULL`.
- Prebuilt for Linux on amd64 and arm64 only.

## Development

`make help` lists the targets; `make check` is the CI gate.
