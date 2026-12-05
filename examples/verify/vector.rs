//! T15: pgvector's vector (design.md D47), against Postgres with pgvector on the meta node given the
//! same statements: the values clients read back, the distances and their order, the errors, both
//! protocols and COPY, from hot rows (rowstore) and from segments (columnstore, every row flushed
//! with STRATA_FLUSH_ROWS=1).

use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, BufMut, BytesMut};
use tokio_postgres::Client;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;

/// Eleven dimensions: two runs of pgvector's four lanes, then three summed in order (vector.rs).
const DIMS: usize = 11;

/// The tables each check runs on: rowstore (hot rows the leaves hold) and columnstore (segments).
const TABLES: [&str; 2] = ["vr", "vc"];

struct Ctx {
    agg: Client,
    oracle: Client,
    leaves: Vec<Client>,
}

/// A vector in pgvector's binary format, as clients bind and read it.
#[derive(Debug, Clone, PartialEq)]
struct Vector(Vec<f32>);

impl ToSql for Vector {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.put_i16(self.0.len() as i16);
        out.put_i16(0);
        for v in &self.0 {
            out.put_f32(*v);
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        ty.name() == "vector"
    }

    to_sql_checked!();
}

impl<'a> FromSql<'a> for Vector {
    fn from_sql(
        _: &Type,
        mut raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let dims = raw.get_i16();
        let unused = raw.get_i16();
        if unused != 0 || raw.len() != dims as usize * 4 {
            return Err(format!("not a vector: {dims} dimensions, {} bytes", raw.len()).into());
        }
        Ok(Self((0..dims).map(|_| raw.get_f32()).collect()))
    }

    fn accepts(ty: &Type) -> bool {
        ty.name() == "vector"
    }
}

/// Row `i`'s vector, unlike every other row's: eighths plus `i` in 4096ths, which a float holds
/// exactly, so the text of each element reads back as written.
fn generated(i: usize) -> Vec<f32> {
    (0..DIMS)
        .map(|d| (((i * 37 + d * 11) % 101) as f32 - 50.0) / 8.0 + (i * (d + 1)) as f32 / 4096.0)
        .collect()
}

fn text(v: &[f32]) -> String {
    let items: Vec<String> = v.iter().map(|x| x.to_string()).collect();
    format!("[{}]", items.join(","))
}

/// The query vectors the checks measure from.
fn query(n: usize) -> String {
    text(&generated(1000 + n))
}

/// Rows whose text has every form a float4 prints in, and a NULL.
fn edge_rows() -> String {
    let mut odd = vec!["0".to_owned(); DIMS];
    for (slot, value) in [
        "0.1",
        "-0",
        "1e-07",
        "3.4028235e+38",
        "-1.1754944e-38",
        "0.33333334",
        "123456.7",
        "1e+20",
    ]
    .iter()
    .enumerate()
    {
        odd[slot] = (*value).to_owned();
    }
    format!("(9001, '[{}]'), (9002, NULL)", odd.join(","))
}

pub async fn checks() -> Result<()> {
    let ctx = Ctx {
        agg: connect(&aggregator()?).await?,
        oracle: connect(&meta()?).await?,
        leaves: connect_leaves().await?,
    };
    exec(
        &ctx.oracle,
        "CREATE EXTENSION IF NOT EXISTS vector; \
         DROP SCHEMA IF EXISTS vector_oracle CASCADE; CREATE SCHEMA vector_oracle; \
         SET search_path = vector_oracle, public",
    )
    .await?;
    let mut report = Report::default();
    setup(&ctx).await?;
    values(&ctx, &mut report).await;
    distances(&ctx, &mut report).await;
    errors(&ctx, &mut report).await;
    protocol(&ctx, &mut report).await;
    copy(&ctx, &mut report).await;
    catalog(&ctx, &mut report).await;
    refusals(&ctx, &mut report).await;
    changes(&ctx, &mut report).await;
    top_k(&ctx, &mut report).await;
    indexes(&ctx, &mut report).await;
    segment_graphs(&ctx, &mut report).await;
    exec(&ctx.oracle, "DROP SCHEMA vector_oracle CASCADE").await?;
    report.finish()
}

async fn setup(ctx: &Ctx) -> Result<()> {
    let rows: Vec<String> = (1..=300)
        .map(|i| format!("({i}, '{}')", text(&generated(i))))
        .collect();
    let rows = format!("{}, {}", rows.join(", "), edge_rows());
    for table in TABLES {
        let columns = format!("(id int NOT NULL, v vector({DIMS}))");
        let with = match table {
            "vc" => "WITH (shard_key = 'id', storage = 'columnstore')",
            _ => "WITH (shard_key = 'id')",
        };
        exec(&ctx.agg, &format!("CREATE TABLE {table} {columns} {with}")).await?;
        exec(&ctx.oracle, &format!("CREATE TABLE {table} {columns}")).await?;
        for client in [&ctx.agg, &ctx.oracle] {
            exec(client, &format!("INSERT INTO {table} VALUES {rows}")).await?;
        }
    }
    wait_flushed(ctx, "vc", Duration::from_secs(20)).await
}

async fn wait_flushed(ctx: &Ctx, table: &str, within: Duration) -> Result<()> {
    let leaves = &ctx.leaves;
    wait_until(within, "every row flushed", || async move {
        for p in 0..PARTITIONS {
            let sql = format!("SELECT count(*) FROM p{p}.{table}");
            if scalar(leaf_of(leaves, p), &sql).await? != "0" {
                return Ok(false);
            }
        }
        Ok(true)
    })
    .await
}

/// `sql` with `{t}` for the table, on strata's tables and on Postgres': the same rows as text.
async fn same_text(ctx: &Ctx, sql: &str) -> Result<usize> {
    let want = rows(&ctx.oracle, &sql.replace("{t}", "vr")).await?;
    for table in TABLES {
        let got = rows(&ctx.agg, &sql.replace("{t}", table)).await?;
        ensure!(
            got == want,
            "{table}: {sql}\n  strata:   {got:?}\n  Postgres: {want:?}"
        );
    }
    Ok(want.len())
}

/// Two answers as numbers: equal as text, or within a relative 1e-6. Distances are pgvector's to
/// the bit (D47), but DataFusion's avg and sum add their values in another order than Postgres'.
fn close(got: &str, want: &str) -> bool {
    if got == want {
        return true;
    }
    // A vector, element by element (l2_normalize divides by a norm summed so).
    if let (Some(g), Some(w)) = (got.strip_prefix('['), want.strip_prefix('[')) {
        let (g, w): (Vec<&str>, Vec<&str>) = (
            g.trim_end_matches(']').split(',').collect(),
            w.trim_end_matches(']').split(',').collect(),
        );
        return g.len() == w.len() && g.iter().zip(&w).all(|(a, b)| close(a, b));
    }
    let (Ok(g), Ok(w)) = (got.parse::<f64>(), want.parse::<f64>()) else {
        return false;
    };
    (g - w).abs() <= 1e-6 * w.abs().max(1e-3)
}

/// `same_text` for answers that are numbers, compared with `close`.
async fn same_numbers(ctx: &Ctx, sql: &str) -> Result<usize> {
    let want = rows(&ctx.oracle, &sql.replace("{t}", "vr")).await?;
    for table in TABLES {
        let got = rows(&ctx.agg, &sql.replace("{t}", table)).await?;
        let same = got.len() == want.len()
            && got
                .iter()
                .zip(&want)
                .all(|(g, w)| g.len() == w.len() && g.iter().zip(w).all(|(a, b)| close(a, b)));
        ensure!(
            same,
            "{table}: {sql}\n  strata:   {got:?}\n  Postgres: {want:?}"
        );
    }
    Ok(want.len())
}

async fn values(ctx: &Ctx, report: &mut Report) {
    let result = async {
        let n = same_text(ctx, "SELECT id, v FROM {t} ORDER BY id").await?;
        ensure!(n == 302, "{n} rows");
        same_text(
            ctx,
            "SELECT v::text, vector_dims(v) FROM {t} WHERE id >= 9001 ORDER BY id",
        )
        .await?;
        same_text(
            ctx,
            "SELECT '[1, 2.5 ,-3e1]'::vector, '[0.1]'::vector(1), NULL::vector FROM {t} LIMIT 1",
        )
        .await?;
        same_text(
            ctx,
            "SELECT to_json(v), to_jsonb(v) FROM {t} WHERE id >= 9001 ORDER BY id",
        )
        .await?;
        Ok("302 rows as text; casts from and to text; to_json".to_owned())
    }
    .await;
    report.detail(
        "vectors read back as pgvector prints them, every float4 form included, from hot rows and \
         from segments, and to_json's string of that text",
        result,
    );
}

async fn distances(ctx: &Ctx, report: &mut Report) {
    let result = async {
        let mut count = 0;
        for q in 0..3 {
            let q = query(q);
            for expr in [
                format!("v <-> '{q}'"),
                format!("v <=> '{q}'"),
                format!("v <#> '{q}'"),
                format!("v <+> '{q}'"),
                format!("l2_distance(v, '{q}')"),
                format!("cosine_distance(v, '{q}')"),
                format!("inner_product(v, '{q}')"),
                format!("l1_distance(v, '{q}')"),
            ] {
                count +=
                    same_text(ctx, &format!("SELECT id, {expr} FROM {{t}} ORDER BY id")).await?;
            }
        }
        count += same_text(
            ctx,
            "SELECT id, vector_norm(v), l2_normalize(v) FROM {t} ORDER BY id",
        )
        .await?;
        Ok(format!("{count} values"))
    }
    .await;
    report.detail(
        "each operator and distance function gives pgvector's value in every row, NULL and the \
         float extremes included",
        result,
    );

    let result = async {
        let q = query(7);
        for op in ["<->", "<=>", "<#>", "<+>"] {
            // The common pgvector query: the k nearest, by an operator in ORDER BY.
            same_text(
                ctx,
                &format!("SELECT id FROM {{t}} WHERE id < 9000 ORDER BY v {op} '{q}', id LIMIT 10"),
            )
            .await?;
            same_text(
                ctx,
                &format!(
                    "SELECT count(*) FROM {{t}} WHERE v {op} '{q}' < (SELECT avg(v {op} '{q}') \
                     FROM {{t}})"
                ),
            )
            .await?;
        }
        same_numbers(
            ctx,
            &format!(
                "SELECT id % 3 AS g, min(v <-> '{q}'), max(v <=> '{q}'), count(*) FROM {{t}} \
                 WHERE id < 9000 GROUP BY 1 ORDER BY 1"
            ),
        )
        .await?;
        Ok(())
    }
    .await;
    report.check(
        "the nearest rows come in pgvector's order for each operator; filters and aggregates on \
         distances count and answer as in Postgres",
        result,
    );
}

/// The SQLSTATE `sql` fails with, and its message.
async fn failure(client: &Client, sql: &str) -> Result<(String, String)> {
    match client.simple_query(sql).await {
        Ok(_) => bail!("succeeded: {sql}"),
        Err(e) => {
            let db = e.as_db_error().with_context(|| format!("{sql}: {e}"))?;
            Ok((db.code().code().to_owned(), db.message().to_owned()))
        }
    }
}

async fn errors(ctx: &Ctx, report: &mut Report) {
    let result = async {
        // pgvector's own messages, which strata gives in the aggregator.
        for sql in [
            "SELECT '[1,2'::vector",
            "SELECT '1,2'::vector",
            "SELECT '[1,,2]'::vector",
            "SELECT '[]'::vector",
            "SELECT '[1,NaN]'::vector",
            "SELECT '[1,Infinity]'::vector",
            "SELECT '[1e39]'::vector",
            "SELECT '[1,2]'::vector(3)",
            "SELECT '[1,2]'::vector <-> '[1,2,3]'::vector",
            "SELECT cosine_distance('[1]'::vector, '[1,2]'::vector)",
        ] {
            let want = failure(&ctx.oracle, sql).await?;
            let got = failure(&ctx.agg, sql).await?;
            ensure!(
                got == want,
                "{sql}\n  strata:   {got:?}\n  Postgres: {want:?}"
            );
        }
        // Raised by the leaf, which prefixes its message; the code is Postgres'.
        let sql = "INSERT INTO {t} VALUES (1, '[1,2]')";
        let want = failure(&ctx.oracle, &sql.replace("{t}", "vr")).await?;
        for table in TABLES {
            let got = failure(&ctx.agg, &sql.replace("{t}", table)).await?;
            ensure!(
                got.0 == want.0 && got.1.contains(&want.1),
                "{table}: {got:?}, Postgres {want:?}"
            );
        }
        // A distance with a number: Postgres has no such operator, strata no such function.
        let sql = "SELECT v <-> 1 FROM vr";
        let want = failure(&ctx.oracle, sql).await?;
        let got = failure(&ctx.agg, sql).await?;
        ensure!(got.0 == want.0, "{got:?}, Postgres {want:?}");
        Ok(())
    }
    .await;
    report.check(
        "malformed vectors, wrong dimensions, NaN and infinity fail with pgvector's SQLSTATE and \
         message",
        result,
    );
}

async fn protocol(ctx: &Ctx, report: &mut Report) {
    let result = async {
        // Binary results, with the type tokio-postgres looks up by the column's oid: strata's
        // through its pg_catalog, Postgres' pgvector's.
        let all = "SELECT id, v FROM {t} ORDER BY id";
        let decode = |rows: Vec<tokio_postgres::Row>| -> Result<Vec<(i32, Option<Vector>)>> {
            rows.iter()
                .map(|r| Ok((r.try_get(0)?, r.try_get(1)?)))
                .collect()
        };
        let want = decode(ctx.oracle.query(&all.replace("{t}", "vr"), &[]).await?)?;
        for table in TABLES {
            let got = decode(ctx.agg.query(&all.replace("{t}", table), &[]).await?)?;
            ensure!(got == want, "{table}: binary rows differ");
        }
        // Binary parameters, as pgvector's client libraries bind them.
        let q = Vector(generated(1003));
        let nearest = "SELECT id FROM {t} WHERE id < 9000 ORDER BY v <-> $1 LIMIT 5";
        let ids = |rows: Vec<tokio_postgres::Row>| -> Vec<i32> {
            rows.iter().map(|r| r.get(0)).collect()
        };
        let want = ids(ctx
            .oracle
            .query(&nearest.replace("{t}", "vr"), &[&q])
            .await?);
        for table in TABLES {
            let got = ids(ctx.agg.query(&nearest.replace("{t}", table), &[&q]).await?);
            ensure!(got == want, "{table}: nearest {got:?}, Postgres {want:?}");
        }
        // One partition, which the fast path sends to its leaf whole, with a vector bound in it.
        let one = "SELECT v <-> $2 FROM {t} WHERE id = $1";
        let want: f64 = ctx
            .oracle
            .query_one(&one.replace("{t}", "vr"), &[&5i32, &q])
            .await?
            .get(0);
        for table in TABLES {
            let got: f64 = ctx
                .agg
                .query_one(&one.replace("{t}", table), &[&5i32, &q])
                .await?
                .get(0);
            ensure!(
                close(&got.to_string(), &want.to_string()),
                "{table}: {got}, Postgres {want}"
            );
        }
        // Text a client declares as text, then casts.
        let cast = "SELECT ($1::text)::vector(3) <=> '[1,0,0]'";
        let want: f64 = ctx.oracle.query_one(cast, &[&"[1,1,0]"]).await?.get(0);
        let got: f64 = ctx.agg.query_one(cast, &[&"[1,1,0]"]).await?.get(0);
        ensure!(
            close(&got.to_string(), &want.to_string()),
            "{got}, Postgres {want}"
        );
        // A binary vector written, then read back as text.
        let written = Vector(vec![
            0.5, -0.0, 1e-7, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 1e20,
        ]);
        for (client, table) in [(&ctx.oracle, "vr"), (&ctx.agg, "vr"), (&ctx.agg, "vc")] {
            client
                .execute(
                    &format!("INSERT INTO {table} VALUES ($1, $2)"),
                    &[&9100i32, &written],
                )
                .await?;
        }
        same_text(ctx, "SELECT v FROM {t} WHERE id = 9100").await?;
        for client in [&ctx.oracle, &ctx.agg] {
            exec(client, "DELETE FROM vr WHERE id = 9100").await?;
        }
        exec(&ctx.agg, "DELETE FROM vc WHERE id = 9100").await?;
        Ok(())
    }
    .await;
    report.check(
        "the extended protocol reads and binds vectors in pgvector's binary form, and text a client \
         casts; the fast path takes a bound vector to the leaf",
        result,
    );
}

async fn copy_out(client: &Client, sql: &str) -> Result<Vec<u8>> {
    let stream = client.copy_out(sql).await?;
    let pieces: Vec<bytes::Bytes> = futures::TryStreamExt::try_collect(stream).await?;
    Ok(pieces.concat())
}

async fn copy_in(client: &Client, sql: &str, data: &[u8]) -> Result<u64> {
    let sink = client.copy_in(sql).await?;
    futures::pin_mut!(sink);
    futures::SinkExt::send(&mut sink, bytes::Bytes::copy_from_slice(data)).await?;
    Ok(sink.finish().await?)
}

async fn copy(ctx: &Ctx, report: &mut Report) {
    let result = async {
        for format in ["text", "binary"] {
            let sql =
                format!("COPY (SELECT id, v FROM {{t}} ORDER BY id) TO STDOUT (FORMAT {format})");
            let want = copy_out(&ctx.oracle, &sql.replace("{t}", "vr")).await?;
            for table in TABLES {
                let got = copy_out(&ctx.agg, &sql.replace("{t}", table)).await?;
                ensure!(
                    got == want,
                    "{table}: COPY TO ({format}) differs from Postgres'"
                );
            }
        }
        // Each side's binary COPY read by the other, and text with spaces in it.
        exec(
            &ctx.oracle,
            &format!("CREATE TABLE vin (id int, v vector({DIMS}))"),
        )
        .await?;
        exec(
            &ctx.agg,
            &format!(
                "CREATE TABLE vin (id int NOT NULL, v vector({DIMS})) WITH (shard_key = 'id')"
            ),
        )
        .await?;
        let out =
            "COPY (SELECT id, v FROM vr WHERE id <= 20 OR id > 9000) TO STDOUT (FORMAT binary)";
        let from_strata = copy_out(&ctx.agg, out).await?;
        let from_postgres = copy_out(&ctx.oracle, out).await?;
        copy_in(
            &ctx.oracle,
            "COPY vin FROM STDIN (FORMAT binary)",
            &from_strata,
        )
        .await?;
        copy_in(
            &ctx.agg,
            "COPY vin FROM STDIN (FORMAT binary)",
            &from_postgres,
        )
        .await?;
        let spaced = format!(
            "500\t[ 1, 2 ,{} ]\n501\t\\N\n",
            ["0.5"; DIMS - 2].join(" , ")
        );
        for client in [&ctx.agg, &ctx.oracle] {
            copy_in(client, "COPY vin FROM STDIN", spaced.as_bytes()).await?;
        }
        let all = "SELECT * FROM vin ORDER BY id";
        let (got, want) = (rows(&ctx.agg, all).await?, rows(&ctx.oracle, all).await?);
        ensure!(got == want, "strata: {got:?}\n  Postgres: {want:?}");
        // Each side: the other's 22 rows, then the 2 of text.
        ensure!(want.len() == 24, "{} rows", want.len());
        // pgvector's input errors are hard: ON_ERROR ignore does not skip them in Postgres.
        let bad = format!("600\t[{}]\n", ["1"; DIMS - 1].join(","));
        let sql = "COPY vin FROM STDIN WITH (ON_ERROR ignore)";
        for client in [&ctx.agg, &ctx.oracle] {
            match copy_in(client, sql, bad.as_bytes()).await {
                Ok(n) => bail!("COPY took a vector of the wrong dimensions ({n} rows)"),
                Err(e) => {
                    let code = e
                        .downcast_ref::<tokio_postgres::Error>()
                        .and_then(|e| e.code())
                        .map(|c| c.code().to_owned());
                    ensure!(code.as_deref() == Some("22000"), "{e:#}");
                }
            }
        }
        exec(&ctx.agg, "DROP TABLE vin").await?;
        Ok(())
    }
    .await;
    report.check(
        "COPY TO writes pgvector's text and binary forms byte for byte; each side reads the \
         other's binary COPY; a bad vector fails COPY even with ON_ERROR ignore, as in Postgres",
        result,
    );
}

async fn catalog(ctx: &Ctx, report: &mut Report) {
    let result = async {
        let sql = "SELECT format_type(a.atttypid, a.atttypmod), t.typname, a.atttypmod, \
                   pg_type_is_visible(t.oid) FROM pg_catalog.pg_attribute a \
                   JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
                   JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
                   WHERE c.relname = 'vr' AND a.attname = 'v'";
        let got = rows(&ctx.agg, sql).await?;
        let want = rows(&ctx.oracle, sql).await?;
        ensure!(got == want, "strata: {got:?}, Postgres: {want:?}");
        Ok(format!("{:?}", got[0]))
    }
    .await;
    report.detail(
        "pg_attribute and pg_type describe a vector column as Postgres does (psql's \\d, \
         client type lookups), its type visible",
        result,
    );
}

async fn refusals(ctx: &Ctx, report: &mut Report) {
    let result = async {
        for (sql, expected) in [
            (
                "CREATE TABLE vbad (v vector(3) NOT NULL) WITH (shard_key = 'v')",
                "shard key v must be",
            ),
            (
                "CREATE TABLE vbad (k int NOT NULL, v vector(3)) \
                 WITH (shard_key = 'k', storage = 'columnstore', sort_key = 'v')",
                "sort key column v must not be vector(3)",
            ),
            (
                "CREATE TABLE vbad (k int NOT NULL, v vector) WITH (shard_key = 'k')",
                "give vector its dimensions",
            ),
            // DataFusion's nvl, refused as Postgres finds no function of it, with the type
            // strata leaves pgvector's calls to DataFusion for.
            (
                "SELECT nvl(v, v) FROM vr",
                "function nvl(vector, vector) does not exist",
            ),
        ] {
            refused(&ctx.agg, sql, expected).await?;
        }
        Ok(())
    }
    .await;
    report.check(
        "a vector cannot be a shard key or a sort key, and a vector column needs its dimensions; \
         DataFusion's functions of a vector do not exist",
        result,
    );
}

async fn changes(ctx: &Ctx, report: &mut Report) {
    let result = async {
        let twos = ["2"; DIMS].join(",");
        for (client, table) in [(&ctx.oracle, "vr"), (&ctx.agg, "vr"), (&ctx.agg, "vc")] {
            for sql in [
                format!("UPDATE {table} SET v = '[{twos}]' WHERE id = 3"),
                format!("UPDATE {table} SET v = l2_normalize(v) WHERE id <= 10"),
                format!("ALTER TABLE {table} ADD COLUMN w vector(2) DEFAULT '[0.5,-1]'"),
            ] {
                exec(client, &sql).await?;
            }
        }
        same_numbers(
            ctx,
            "SELECT id, v <-> '[1,1,1,1,1,1,1,1,1,1,1]', w FROM {t} ORDER BY id",
        )
        .await?;
        same_text(
            ctx,
            "SELECT id, w FROM {t} WHERE id IN (3, 50, 9002) ORDER BY id",
        )
        .await?;
        Ok(())
    }
    .await;
    report.check(
        "UPDATE writes vectors, computed ones included; ALTER TABLE ADD COLUMN gives rows already \
         there, segments too, the vector DEFAULT",
        result,
    );
}

/// The rows a top-k query reads from each leaf: its first n in the query's order, which the
/// aggregator merges (D48). The rowstore table's hot rows; the columnstore one's are in segments.
async fn top_k(ctx: &Ctx, report: &mut Report) {
    let result = async {
        let q = query(5);
        for sql in [
            format!("SELECT id FROM {{t}} ORDER BY v <-> '{q}', id LIMIT 10 OFFSET 5"),
            format!(
                "SELECT id, v <=> '{q}' AS d FROM {{t}} WHERE id < 9000 ORDER BY d, id LIMIT 7"
            ),
            // NULL first, as Postgres orders DESC.
            format!("SELECT id FROM {{t}} ORDER BY v <+> '{q}' DESC, id LIMIT 3"),
            format!(
                "SELECT id FROM {{t}} WHERE v <-> '{q}' < 30 AND id % 2 = 0 ORDER BY v <#> '{q}', \
                 id LIMIT 6"
            ),
            "SELECT id FROM {t} ORDER BY id DESC LIMIT 4".to_owned(),
        ] {
            same_text(ctx, &sql).await?;
        }
        // The leaves were asked for the first rows only, by pgvector's operator.
        let plan = rows(
            &ctx.agg,
            &format!("EXPLAIN SELECT id FROM vr ORDER BY v <-> '{q}', id LIMIT 10"),
        )
        .await?
        .concat()
        .join("\n");
        ensure!(
            plan.contains("ORDER BY (((\"v\") <-> (('[") && plan.contains("LIMIT 10, partial"),
            "not pushed to the leaves:\n{plan}"
        );
        Ok(())
    }
    .await;
    report.check(
        "ORDER BY … LIMIT runs on the leaves, each returning its first rows by pgvector's \
         operators; the merged answer is Postgres', OFFSET, DESC and NULL included",
        result,
    );
}

/// Rows whose vectors an index on the leaves finds approximately: whole numbers, so that their
/// text is the same in strata and Postgres, distinct in each row.
const INDEXED_ROWS: usize = 40_000;

fn indexed_vector() -> String {
    let elements: Vec<String> = (0..DIMS)
        .map(|d| format!("((i * {}) % 97 + (i / 97 * {}) % 89)", 7 * d + 1, d + 3))
        .collect();
    format!("('[' || {} || ']')::vector", elements.join(" || ',' || "))
}

/// A query vector among the indexed rows' (`indexed_vector`), in none of them.
fn indexed_query(n: usize) -> String {
    let elements: Vec<String> = (0..DIMS)
        .map(|d| format!("{}.5", (n * 31 + d * 17) % 180))
        .collect();
    format!("[{}]", elements.join(","))
}

/// Of the rows strata returned from `table` for `ORDER BY v {op} q LIMIT 10`, the fraction as near
/// as the tenth nearest Postgres finds in its vi without an index.
async fn recall(ctx: &Ctx, table: &str, op: &str, q: &str) -> Result<f64> {
    let distances = |rows: Vec<Vec<String>>| -> Result<Vec<f64>> {
        rows.iter().map(|r| Ok(r[0].parse::<f64>()?)).collect()
    };
    let sql = format!("SELECT v {op} '{q}' FROM {{t}} ORDER BY v {op} '{q}' LIMIT 10");
    let exact = distances(rows(&ctx.oracle, &sql.replace("{t}", "vi")).await?)?;
    let got = distances(rows(&ctx.agg, &sql.replace("{t}", table)).await?)?;
    ensure!(got.len() == 10, "{} rows: {sql}", got.len());
    let tenth = exact[9];
    Ok(got.iter().filter(|d| **d <= tenth).count() as f64 / 10.0)
}

/// How many rows a LIMIT 100 by distance `op` returns from `table` on strata.
async fn nearest_100(ctx: &Ctx, table: &str, op: &str, q: &str) -> Result<usize> {
    Ok(scalar(
        &ctx.agg,
        &format!("SELECT count(*) FROM (SELECT id FROM {table} ORDER BY v {op} '{q}' LIMIT 100) s"),
    )
    .await?
    .parse()?)
}

/// pgvector's HNSW and IVFFlat indexes on the leaves (D48), and its parameters, which the
/// aggregator sets on the leaves for the reads of the connection that set them.
async fn indexes(ctx: &Ctx, report: &mut Report) {
    let result = async {
        let columns = format!("(id int NOT NULL, v vector({DIMS}))");
        exec(
            &ctx.agg,
            &format!("CREATE TABLE vi {columns} WITH (shard_key = 'id')"),
        )
        .await?;
        exec(&ctx.oracle, &format!("CREATE TABLE vi {columns}")).await?;
        let insert = format!(
            "INSERT INTO vi SELECT i, {} FROM generate_series(1, {INDEXED_ROWS}) AS g(i)",
            indexed_vector()
        );
        for client in [&ctx.agg, &ctx.oracle] {
            exec(client, &insert).await?;
        }
        exec(
            &ctx.agg,
            "CREATE INDEX ON vi USING hnsw (v vector_l2_ops) WITH (m = 16, ef_construction = 64)",
        )
        .await?;
        let queries: Vec<String> = (0..5).map(indexed_query).collect();
        let mut worst: f64 = 1.0;
        for q in &queries {
            worst = worst.min(recall(ctx, "vi", "<->", q).await?);
        }
        ensure!(worst >= 0.9, "HNSW recall@10 {worst}");

        // ef_search 1: the index gives each partition's leaf a row or two, not 100.
        let q = &queries[0];
        ensure!(
            nearest_100(ctx, "vi", "<->", q).await? == 100,
            "LIMIT 100 short before SET"
        );
        exec(&ctx.agg, "SET hnsw.ef_search = 1").await?;
        let one_each = nearest_100(ctx, "vi", "<->", q).await?;
        ensure!(
            one_each <= 2 * PARTITIONS,
            "{one_each} rows with hnsw.ef_search = 1: the leaves did not get it"
        );
        exec(&ctx.agg, "SET hnsw.iterative_scan = relaxed_order").await?;
        let iterated = nearest_100(ctx, "vi", "<->", q).await?;
        ensure!(iterated == 100, "{iterated} rows with hnsw.iterative_scan");
        exec(&ctx.agg, "RESET hnsw.iterative_scan").await?;
        // A block's leaf transactions keep what a statement set; RESET reaches them.
        exec(&ctx.agg, "BEGIN").await?;
        let in_block = nearest_100(ctx, "vi", "<->", q).await?;
        exec(&ctx.agg, "RESET hnsw.ef_search").await?;
        let reset = nearest_100(ctx, "vi", "<->", q).await?;
        exec(&ctx.agg, "COMMIT").await?;
        ensure!(
            in_block <= 2 * PARTITIONS && reset == 100,
            "in a block: {in_block} rows with ef_search 1, {reset} after RESET"
        );

        // IVFFlat probing every list finds the exact nearest.
        exec(
            &ctx.agg,
            "CREATE INDEX ON vi USING ivfflat (v vector_cosine_ops) WITH (lists = 10)",
        )
        .await?;
        exec(&ctx.agg, "SET ivfflat.probes = 10").await?;
        for q in &queries {
            let found = recall(ctx, "vi", "<=>", q).await?;
            ensure!(
                found == 1.0,
                "IVFFlat with every list probed: recall@10 {found}"
            );
        }
        exec(&ctx.agg, "RESET ivfflat.probes").await?;

        // The parameters' values and errors, as Postgres gives them once pgvector is loaded.
        exec(&ctx.oracle, "LOAD 'vector'").await?;
        for sql in [
            "SET hnsw.ef_search = 0",
            "SET hnsw.ef_search = 'abc'",
            "SET hnsw.iterative_scan = sideways",
            "SET ivfflat.probes = 40000",
        ] {
            let want = failure(&ctx.oracle, sql).await?;
            let got = failure(&ctx.agg, sql).await?;
            ensure!(
                got == want,
                "{sql}\n  strata:   {got:?}\n  Postgres: {want:?}"
            );
        }
        for (set, show) in [
            (
                "SET hnsw.iterative_scan = Strict_Order",
                "SHOW hnsw.iterative_scan",
            ),
            (
                "SET hnsw.scan_mem_multiplier = 2.5",
                "SHOW hnsw.scan_mem_multiplier",
            ),
            ("SET ivfflat.probes = 7", "SHOW ivfflat.probes"),
            ("RESET ivfflat.probes", "SHOW ivfflat.probes"),
        ] {
            let mut answers = Vec::new();
            for client in [&ctx.oracle, &ctx.agg] {
                exec(client, set).await?;
                answers.push(scalar(client, show).await?);
            }
            ensure!(answers[0] == answers[1], "{set}; {show}: {answers:?}");
        }
        exec(&ctx.agg, "RESET ALL").await?;
        // RESET ALL resets search_path, which finds the oracle's tables.
        exec(
            &ctx.oracle,
            "RESET ALL; SET search_path = vector_oracle, public",
        )
        .await?;
        exec(&ctx.agg, "DROP TABLE vi").await
    }
    .await;
    report.check(
        "HNSW and IVFFlat indexes on the leaves answer the nearest rows; pgvector's parameters \
         reach the leaves, in blocks too, with Postgres' values and errors",
        result,
    );
}

/// Rows of strata.segments listing vg's segments on the leaves, those where `condition` holds.
async fn vg_segments(ctx: &Ctx, condition: &str) -> Result<usize> {
    let mut n = 0;
    for leaf in &ctx.leaves {
        let sql =
            format!("SELECT count(*) FROM strata.segments WHERE table_name = 'vg' AND {condition}");
        n += scalar(leaf, &sql).await?.parse::<usize>()?;
    }
    Ok(n)
}

/// Segments answer `ORDER BY v {op} q LIMIT …` from their graphs: a recall@10 of 0.9 or more, and
/// with hnsw.ef_search = 1 one vector from each segment, where a read of the segments would give
/// 100 rows. One vector, in as many rows as have it: a graph's node holds them all, as a pgvector
/// element does.
async fn graphs_answer(ctx: &Ctx, op: &str, queries: &[String], when: &str) -> Result<()> {
    for q in queries {
        let found = recall(ctx, "vg", op, q).await?;
        ensure!(found >= 0.9, "{when}: recall@10 {found} by {op}");
    }
    let segments = vg_segments(ctx, "true").await?;
    let q = &queries[0];
    let vectors = format!(
        "SELECT count(DISTINCT v::text) FROM (SELECT v FROM vg ORDER BY v {op} '{q}' LIMIT 100) s"
    );
    exec(&ctx.agg, "SET hnsw.ef_search = 1").await?;
    let one_each = scalar(&ctx.agg, &vectors).await;
    exec(&ctx.agg, "RESET hnsw.ef_search").await?;
    let one_each: usize = one_each?.parse()?;
    ensure!(
        (1..=segments).contains(&one_each),
        "{when}: {one_each} vectors by {op} with hnsw.ef_search = 1 from {segments} segments: \
         not from their graphs"
    );
    Ok(())
}

/// Segment graphs (D49): a columnstore table's segments answer the nearest rows from HNSW graphs of
/// their own, as an index answers for hot rows; built by flushes, by compaction, and in the
/// background for an index created later; used while the index exists.
async fn segment_graphs(ctx: &Ctx, report: &mut Report) {
    let result = async {
        exec(
            &ctx.agg,
            &format!(
                "CREATE TABLE vg (id int NOT NULL, v vector({DIMS})) \
                 WITH (shard_key = 'id', storage = 'columnstore')"
            ),
        )
        .await?;
        exec(
            &ctx.agg,
            "CREATE INDEX vg_l2 ON vg USING hnsw (v vector_l2_ops)",
        )
        .await?;
        exec(
            &ctx.agg,
            &format!(
                "INSERT INTO vg SELECT i, {} FROM generate_series(1, {INDEXED_ROWS}) AS g(i)",
                indexed_vector()
            ),
        )
        .await?;
        // Each partition's flush builds a graph of 5000 nodes: seconds apiece in a debug build.
        wait_flushed(ctx, "vg", Duration::from_secs(90)).await?;
        let queries: Vec<String> = (0..5).map(indexed_query).collect();
        let (all, l2) = ("true", "'2.vector_l2_ops' = ANY(ann)");
        let flushed = (vg_segments(ctx, all).await?, vg_segments(ctx, l2).await?);
        ensure!(
            flushed.0 > 0 && flushed.0 == flushed.1,
            "{} of {} flushed segments have a graph",
            flushed.1,
            flushed.0
        );
        graphs_answer(ctx, "<->", &queries, "flushed").await?;

        // An index created on segments already written.
        exec(
            &ctx.agg,
            "CREATE INDEX vg_cosine ON vg USING hnsw (v vector_cosine_ops)",
        )
        .await?;
        wait_until(Duration::from_secs(90), "graphs for vg_cosine", || async {
            Ok(vg_segments(ctx, "NOT '2.vector_cosine_ops' = ANY(ann)").await? == 0)
        })
        .await?;
        graphs_answer(ctx, "<=>", &queries, "built for a later index").await?;

        // Deleted rows stay in a graph until compaction rewrites the segment without them.
        exec(&ctx.agg, "DELETE FROM vg WHERE id % 3 = 0").await?;
        exec(&ctx.oracle, "DELETE FROM vi WHERE id % 3 = 0").await?;
        let q = &queries[0];
        let ids = column(
            &ctx.agg,
            &format!("SELECT id FROM vg ORDER BY v <-> '{q}' LIMIT 50"),
        )
        .await?;
        ensure!(
            ids.iter()
                .all(|id| id.parse::<i64>().is_ok_and(|id| id % 3 != 0)),
            "deleted rows returned: {ids:?}"
        );
        graphs_answer(ctx, "<->", &queries, "after DELETE").await?;
        wait_until(Duration::from_secs(90), "vg compacted", || async {
            Ok(vg_segments(ctx, "deleted <> ''").await? == 0)
        })
        .await?;
        let both = "ann @> '{2.vector_l2_ops,2.vector_cosine_ops}'";
        let compacted = (vg_segments(ctx, all).await?, vg_segments(ctx, both).await?);
        ensure!(
            compacted.0 == compacted.1,
            "{} of {} compacted segments have both graphs",
            compacted.1,
            compacted.0
        );
        graphs_answer(ctx, "<->", &queries, "compacted").await?;
        graphs_answer(ctx, "<=>", &queries, "compacted").await?;

        // Without its index, a graph is not used: the segments are read.
        exec(&ctx.agg, "DROP INDEX vg_l2").await?;
        exec(&ctx.agg, "SET hnsw.ef_search = 1").await?;
        let dropped = nearest_100(ctx, "vg", "<->", q).await;
        exec(&ctx.agg, "RESET hnsw.ef_search").await?;
        let dropped = dropped?;
        ensure!(dropped == 100, "{dropped} rows by <-> after DROP INDEX");
        graphs_answer(ctx, "<=>", &queries, "after DROP INDEX of the other").await?;
        exec(&ctx.agg, "DROP TABLE vg").await
    }
    .await;
    report.check(
        "columnstore segments answer the nearest rows from HNSW graphs of their own, built by \
         flushes, compaction and later for a new index, never returning deleted rows, and only \
         while the index exists",
        result,
    );
}
