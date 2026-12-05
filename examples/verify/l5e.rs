//! L5e: count / sum / avg / min / max run as partial aggregates on the leaves.
//!
//! Every pushed-down query is compared with the same query plus counts of two DISTINCT arguments,
//! which cannot be pushed down, so DataFusion aggregates the rows itself; the scan log tells the
//! two paths apart.

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;

const SALES: i64 = 100_000;
/// Text values whose byte order differs from en_US collation order: bytes put `B` before `a` and
/// `É` after `c`.
const REGION: &str = "CASE WHEN value % 5 = 0 THEN NULL WHEN value % 5 = 1 THEN 'apple' \
    WHEN value % 5 = 2 THEN 'Banana' WHEN value % 5 = 3 THEN 'cherry' ELSE 'Éclair' END";
const TAG: &str = "CASE WHEN value % 4 = 0 THEN NULL ELSE 't' || CAST(value % 13 AS VARCHAR) END";

pub async fn checks(log: &str) -> Result<()> {
    let agg = connect(&aggregator()?).await?;
    let leaves = connect_leaves().await?;
    for table in ["sales", "events", "events_row"] {
        exec(&agg, &format!("DROP TABLE IF EXISTS {table}")).await?;
    }
    exec(
        &agg,
        "CREATE TABLE sales (id bigint NOT NULL, region text, qty int NOT NULL, price float8) \
         WITH (shard_key = 'id')",
    )
    .await?;
    // Prices are multiples of 0.5, so float sums are exact in any order.
    exec(
        &agg,
        &format!(
            "INSERT INTO sales SELECT value, {REGION}, CAST(value % 100 AS INT), \
             (value % 50) * 0.5 FROM generate_series(1, {SALES}) AS value"
        ),
    )
    .await?;
    let check = Check { agg: &agg, log };

    // 1. A global aggregate: one partial row per partition, and the same answer as DataFusion
    //    aggregating every row, and as the leaves themselves.
    let list = "count(*), count(region), sum(qty), min(qty), max(qty), sum(price), \
                min(region), max(region), avg(qty), avg(price)";
    let (row, hot_rows) = check.same("sales", list, "sales", "qty").await?;
    ensure!(
        hot_rows == PARTITIONS,
        "global aggregate received {hot_rows} rows"
    );
    let truth = leaf_totals(&leaves).await?;
    let pushed = [&row[0][0], &row[0][2], &row[0][6], &row[0][7]];
    ensure!(
        pushed == [&truth[0], &truth[1], &truth[2], &truth[3]],
        "pushed {pushed:?}, leaves {truth:?}"
    );
    // In en_US order the minimum would be `apple`.
    ensure!(row[0][6] == "Banana", "min(region) is {}", row[0][6]);
    pass(
        "global count / sum / avg / min / max: one row per partition; matches DataFusion and the \
         leaves",
    );

    // 2. GROUP BY with filters: at most one row per partition and group.
    let (_, hot_rows) = check
        .same(
            "sales",
            "region, count(*), sum(qty), min(price), max(region), avg(price)",
            "sales WHERE qty >= 10 AND price < 20 GROUP BY region",
            "qty",
        )
        .await?;
    ensure!(
        hot_rows <= PARTITIONS * 5,
        "GROUP BY received {hot_rows} rows"
    );
    pass(&format!(
        "GROUP BY with filters received {hot_rows} rows for 5 groups"
    ));

    // 3. Partition pruning, an empty input, HAVING and DISTINCT.
    check
        .same(
            "sales",
            "count(*), sum(qty)",
            "sales WHERE id IN (3, 4)",
            "qty",
        )
        .await?;
    ensure_partitions(log, "scan", "sales", |n| n <= 2)?;
    let (empty, _) = check
        .same(
            "sales",
            "count(*), sum(qty), avg(qty)",
            "sales WHERE qty > 1000",
            "qty",
        )
        .await?;
    ensure!(
        empty == [["0", "NULL", "NULL"]],
        "empty input gave {empty:?}"
    );
    check
        .same(
            "sales",
            "region, count(*)",
            "sales GROUP BY region HAVING count(*) > 19000",
            "qty",
        )
        .await?;
    let distinct = sorted(rows(&agg, "SELECT DISTINCT region FROM sales").await?);
    ensure!(partial(log, "sales")?, "DISTINCT was not pushed down");
    let regions = check
        .fallback("region", "sales GROUP BY region", "qty")
        .await?;
    ensure!(
        distinct == regions,
        "DISTINCT {distinct:?}, fallback {regions:?}"
    );
    pass("pruned partitions, empty input (count 0, sum and avg NULL), HAVING and DISTINCT");

    // 4. Expressions and casts are computed by the leaves; two DISTINCT arguments fall back.
    let doubled = scalar(&agg, "SELECT sum(qty * 2) FROM sales").await?;
    ensure!(partial(log, "sales")?, "sum(qty * 2) was not pushed down");
    let sum: i64 = parse(&row[0][2])?;
    ensure!(
        doubled == (sum * 2).to_string(),
        "sum(qty * 2) is {doubled}"
    );
    // Half the prices end in .5: the leaves sum them cast, not as they are.
    let integral = scalar(&agg, "SELECT sum(CAST(price AS BIGINT)) FROM sales").await?;
    ensure!(
        partial(log, "sales")?,
        "sum(CAST(price AS BIGINT)) was not pushed down"
    );
    let price_sum: f64 = parse(&row[0][5])?;
    ensure!(
        parse::<f64>(&integral)? != price_sum,
        "sum(CAST(price AS BIGINT)) is {integral}, as is sum(price)"
    );
    let distinct_count = scalar(&agg, "SELECT count(DISTINCT region) FROM sales").await?;
    ensure!(
        partial(log, "sales")?,
        "count(DISTINCT) was not pushed down"
    );
    ensure!(
        distinct_count == "4",
        "count(DISTINCT region) is {distinct_count}"
    );
    let both = scalar(
        &agg,
        "SELECT count(DISTINCT region) + count(DISTINCT qty) FROM sales",
    )
    .await?;
    ensure!(
        !partial(log, "sales")?,
        "two DISTINCT arguments were pushed down"
    );
    ensure!(
        both == "104",
        "count(DISTINCT region) + count(DISTINCT qty) is {both}"
    );
    pass(
        "expressions, casts and count(DISTINCT) run on the leaves; two DISTINCT arguments fall back",
    );

    // 5. Columnstore: hot partials from the leaves plus segment rows with deletion vectors, against
    //    the same data in a rowstore table.
    for (table, storage) in [("events", "columnstore"), ("events_row", "rowstore")] {
        exec(
            &agg,
            &format!(
                "CREATE TABLE {table} (id bigint NOT NULL, device int NOT NULL, v bigint, tag text) \
                 WITH (shard_key = 'id', storage = '{storage}')"
            ),
        )
        .await?;
    }
    for lo in (1..=50_000).step_by(5000) {
        let hi = lo + 4999;
        for table in ["events", "events_row"] {
            exec(
                &agg,
                &format!(
                    "INSERT INTO {table} SELECT value, CAST(value % 10 AS INT), value AS v, {TAG} \
                     FROM generate_series({lo}, {hi}) AS value"
                ),
            )
            .await?;
        }
        wait_for_flush(&leaves, "events").await?;
    }
    for sql in [
        "DELETE FROM {t} WHERE id % 7 = 0",
        "UPDATE {t} SET v = v + 1 WHERE id % 11 = 0",
        "INSERT INTO {t} SELECT value, 3, NULL AS v, NULL AS tag FROM generate_series(50001, 50400) AS value",
    ] {
        for table in ["events", "events_row"] {
            exec(&agg, &sql.replace("{t}", table)).await?;
        }
    }
    let list = "device, count(*), count(v), count(tag), sum(v), avg(v), min(v), max(v), min(tag), \
                max(tag)";
    for rest in [
        "{t} GROUP BY device",
        "{t} WHERE id <= 5000 GROUP BY device",
    ] {
        let (columnstore, _) = check
            .same("events", list, &rest.replace("{t}", "events"), "v")
            .await?;
        let line = last_log_line(log, "scan", "events")?;
        let (segments, skipped) = (
            log_number(&line, "segments")?,
            log_number(&line, "skipped")?,
        );
        ensure!(
            segments > 0 && log_number(&line, "read")? == segments - skipped,
            "columnstore scan: {line}"
        );
        let (rowstore, _) = check
            .same("events_row", list, &rest.replace("{t}", "events_row"), "v")
            .await?;
        ensure!(
            columnstore == rowstore,
            "{rest}: columnstore {columnstore:?}, rowstore {rowstore:?}"
        );
    }
    let skipped = log_number(&last_log_line(log, "scan", "events")?, "skipped")?;
    ensure!(skipped > 0, "WHERE id <= 5000 skipped no segment");
    for table in ["events", "events_row"] {
        check.same(table, "count(*)", table, "v").await?;
    }
    pass("columnstore aggregates match DataFusion and the rowstore copy, with segments skipped");

    // 6. Inside a block, the leaves aggregate the block's own uncommitted rows.
    let before = first_row(&agg, "SELECT count(*), sum(qty) FROM sales").await?;
    exec(&agg, "BEGIN").await?;
    exec(
        &agg,
        "INSERT INTO sales SELECT value, 'apple', 1, 0.5 FROM generate_series(200001, 200010) AS value",
    )
    .await?;
    let inside = first_row(&agg, "SELECT count(*), sum(qty) FROM sales").await?;
    ensure!(
        partial(log, "sales")?,
        "the block's aggregate was not pushed down"
    );
    let other = connect(&aggregator()?).await?;
    let outside = first_row(&other, "SELECT count(*), sum(qty) FROM sales").await?;
    exec(&agg, "ROLLBACK").await?;
    let want_inside = [
        (parse::<i64>(&before[0])? + 10).to_string(),
        (parse::<i64>(&before[1])? + 10).to_string(),
    ];
    ensure!(
        inside == want_inside,
        "inside the block {inside:?}, want {want_inside:?}"
    );
    ensure!(
        outside == before,
        "outside the block {outside:?}, before {before:?}"
    );
    pass("in a block, pushed-down aggregates see the block's own rows");

    for table in ["sales", "events", "events_row"] {
        exec(&agg, &format!("DROP TABLE {table}")).await?;
    }
    Ok(())
}

struct Check<'a> {
    agg: &'a Client,
    log: &'a str,
}

impl Check<'_> {
    /// Runs `SELECT <list> FROM <rest>` pushed down and again with counts of two DISTINCT
    /// arguments added, which keep it in DataFusion. The results must match; returns them (sorted) and the hot rows the
    /// pushed-down scan received.
    async fn same(
        &self,
        table: &str,
        list: &str,
        rest: &str,
        marker: &str,
    ) -> Result<(Vec<Vec<String>>, usize)> {
        let pushed = sorted(rows(self.agg, &format!("SELECT {list} FROM {rest}")).await?);
        let line = last_log_line(self.log, "scan", table)?;
        ensure!(line.contains(" partial=true "), "not pushed down: {line}");
        let hot_rows = log_number(&line, "hot_rows")?;
        let fallback = self.fallback(list, rest, marker).await?;
        ensure!(
            pushed == fallback,
            "SELECT {list} FROM {rest}\n  pushed   {pushed:?}\n  fallback {fallback:?}"
        );
        Ok((pushed, hot_rows))
    }

    async fn fallback(&self, list: &str, rest: &str, marker: &str) -> Result<Vec<Vec<String>>> {
        let sql =
            format!("SELECT {list}, count(DISTINCT {marker}) + count(DISTINCT id) FROM {rest}");
        let mut rows = rows(self.agg, &sql).await?;
        for row in &mut rows {
            row.pop();
        }
        Ok(sorted(rows))
    }
}

fn sorted(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.sort();
    rows
}

/// Whether the most recent scan of `table` ran as a partial aggregate.
fn partial(log: &str, table: &str) -> Result<bool> {
    Ok(last_log_line(log, "scan", table)?.contains(" partial=true "))
}

/// count(*), sum(qty), min(region) and max(region) in byte order, straight from the leaves.
async fn leaf_totals(leaves: &[Client]) -> Result<[String; 4]> {
    let (mut count, mut sum) = (0_i64, 0_i64);
    let (mut min, mut max): (Option<String>, Option<String>) = (None, None);
    for p in 0..PARTITIONS {
        let sql = format!(
            "SELECT count(*), sum(qty)::int8, min(region COLLATE \"C\"), max(region COLLATE \"C\") \
             FROM p{p}.sales"
        );
        let row = first_row(leaf_of(leaves, p), &sql).await?;
        count += parse::<i64>(&row[0])?;
        sum += parse::<i64>(&row[1])?;
        let (lo, hi) = (row[2].clone(), row[3].clone());
        min = Some(min.map_or(lo.clone(), |m| m.min(lo)));
        max = Some(max.map_or(hi.clone(), |m| m.max(hi)));
    }
    Ok([
        count.to_string(),
        sum.to_string(),
        min.unwrap_or_default(),
        max.unwrap_or_default(),
    ])
}
