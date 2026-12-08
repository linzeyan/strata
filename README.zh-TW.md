<p align="center"><img src="site/strata.svg" width="96" height="96" alt=""></p>

# strata

說 Postgres 17 協定的分散式 SQL 資料庫。每張資料表依 shard key 分散到多個 Postgres 17 節點（leaf）；
columnstore 表的資料會移進 S3 相容 bucket 裡的 Parquet segment。用 psql 或任何 Postgres driver 連線。

網站：<https://linzeyan.github.io/strata/zh-tw/> · [English](README.md)

- **Postgres client 直接連**：型別、文字輸出、錯誤代碼與訊息都照 Postgres 17。
- **rowstore 與 columnstore** 每張表各自選（`WITH (storage = 'columnstore')`）：寫入先進 heap，
  再由 flusher 搬進 segment。
- **加 leaf 就能擴充**：`ADD LEAF`、`REBALANCE PARTITIONS`、`SPLIT PARTITIONS`、`REMOVE LEAF`。
  跨 leaf 的交易以兩階段提交完成。
- **備份**：`BACKUP`／`RESTORE`、還原到 milestone 的時間點復原，leaf 與 meta 都有同步 standby。
- **向量與搜尋**：pgvector 的 `vector`（top-k 下推、ivfflat 索引）、`tsvector`、`jsonb`。

## 安裝

image（Linux amd64 與 arm64）：

```sh
docker pull ghcr.io/linzeyan/strata:0.1.0
```

或從 [release](https://github.com/linzeyan/strata/releases/tag/v0.1.0) 下載執行檔：
`strata-0.1.0-linux-amd64.tar.gz`、`strata-0.1.0-linux-arm64.tar.gz`。`strata` 是 aggregator；
`strata worker` 是跑在 leaf 旁邊的 segment 讀取程式。

## 在本機跑一個叢集

1. 用這個 repo 的 compose 檔啟動 meta、兩個 leaf 與 RustFS（S3 相容儲存）：

   ```sh
   git clone https://github.com/linzeyan/strata.git && cd strata
   docker compose -p strata up -d --wait meta leaf1 leaf2 rustfs
   ```

2. 建立 segment 用的 bucket，沒有它 strata 不會啟動：

   ```sh
   curl -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
     --user strata-access:strata-secret http://127.0.0.1:5490/strata
   ```

3. 在同一個網路上啟動 aggregator：

   ```sh
   docker run -d --name strata --network strata_default -p 127.0.0.1:5433:5433 \
     -e STRATA_META="host=meta user=postgres" \
     -e STRATA_LEAVES="host=leaf1 user=postgres,host=leaf2 user=postgres" \
     -e STRATA_S3_ENDPOINT=http://rustfs:9000 -e STRATA_S3_BUCKET=strata \
     -e STRATA_S3_ACCESS_KEY=strata-access -e STRATA_S3_SECRET_KEY=strata-secret \
     ghcr.io/linzeyan/strata:0.1.0
   ```

4. 連線：

   ```sh
   psql -h 127.0.0.1 -p 5433 -U postgres
   ```

   ```sql
   CREATE TABLE events (id bigint PRIMARY KEY, kind text) WITH (shard_key = 'id');
   CREATE TABLE history (id bigint NOT NULL, kind text) WITH (shard_key = 'id', storage = 'columnstore');
   ```

compose 檔把所有 port 綁在 127.0.0.1、使用 trust 認證，只適合試用，不適合正式環境。

## 限制

- 交易一律是 `REPEATABLE READ`。`READ COMMITTED` 會被拒絕，連線時設定它的 connection pool 要拿掉
  這個設定。
- strata 沒有實作的設定（例如 `search_path`）是固定的，設成其他值會回 `0A000`，訊息列出 strata 接受的值。
- leaf 需要 `max_prepared_transactions` 大於 0、`wal_level = logical`。
- columnstore 表的 shard key 必須是 `NOT NULL`。
- 預先編好的版本只有 Linux 的 amd64 與 arm64。

## 開發

`make help` 列出所有 target；`make check` 是 CI 的關卡。
