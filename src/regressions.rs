//! Bugs that shipped, found by the stress run of v0.1.0, each pinned by what a client saw
//! (docs/regressions.md).

use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::arrow::array::{ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::SessionContext;

use crate::jsonb::Jsonb;
use crate::jsonpath::{JsonPath, Zone};
use crate::numeric::Num;
use crate::server::Refusal;
use crate::tsearch::Tsquery;
use crate::types::PgType;
use crate::xml::{self, Mode};

/// Runs `test` as main does a statement: on threads of 64 MiB, and main's segments past them.
fn with_stack<F: Future<Output = ()> + Send + 'static>(test: impl FnOnce() -> F + Send + 'static) {
    recursive::set_minimum_stack_size(48 << 20);
    recursive::set_stack_allocation_size(96 << 20);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_stack_size(64 << 20)
        .build()
        .unwrap();
    let done = runtime.block_on(async move { tokio::spawn(async { test().await }).await });
    done.unwrap();
}

/// The first value of `sql`'s result, or the SQLSTATE and message it fails with.
async fn value(ctx: &SessionContext, sql: &str) -> String {
    let batches = async { anyhow::Ok(ctx.sql(sql).await?.collect().await?) };
    match batches.await {
        Ok(batches) => array_value_to_string(batches[0].column(0), 0).unwrap(),
        Err(e) => {
            let info = crate::server::error_info(&e);
            format!("{} {}", info.code, info.message)
        }
    }
}

fn functions() -> SessionContext {
    let state = crate::worker_state(RuntimeEnv::default().into(), true).unwrap();
    SessionContext::new_with_state(state)
}

/// How `result` ends: a value of that text, or the SQLSTATE and message it is refused with.
fn said<T>(result: Result<T, Refusal>, text: impl Fn(&T) -> String) -> String {
    match result {
        Ok(value) => text(&value),
        Err(e) => format!("{} {e}", e.code),
    }
}

fn nested(open: &str, depth: usize, middle: impl Display, close: &str) -> String {
    format!("{}{middle}{}", open.repeat(depth), close.repeat(depth))
}

// fb20261225a: `SELECT (repeat('[', 62500) || repeat(']', 62500))::jsonb` ended the server, and
// every other client's connection with it. A document's depth is whatever a client sends.
#[test]
fn regression_fb20261225a_deep_input_refused() {
    with_stack(|| async {
        const TOO_DEEP: &str = "54001 stack depth limit exceeded";
        let json = |depth| {
            let text = nested("[", depth, "", "]");
            said(Jsonb::parse(&text), |j| j.to_text().len().to_string())
        };
        let query = |depth| said(Tsquery::parse(&nested("(", depth, "a", ")")), |q| q.text());
        let path = |open, depth, close| {
            let text = nested(open, depth, 1, close);
            said(JsonPath::parse(&text), |p| p.print())
        };
        let element = |depth| {
            let text = nested("<a>", depth, "", "</a>");
            said(xml::check(&text, Mode::Content), |_| "xml".into())
        };
        // As deep as Postgres takes them.
        assert_eq!(json(14_000), "28000");
        assert_eq!(query(8_000), "'a'");
        assert_eq!(path("(", 9_900, ")"), "1");
        assert_eq!(element(256), "xml");
        for depth in [62_500, 1_000_000] {
            assert_eq!(element(depth), "2200N invalid XML content");
            assert_eq!(json(depth), TOO_DEEP);
            assert_eq!(query(depth), TOO_DEEP);
            for (open, close) in [("(", ")"), ("-", "")] {
                assert_eq!(
                    path(open, depth, close),
                    format!("42601 memory exhausted at or near \"{open}\" of jsonpath input")
                );
            }
        }
    });
}

// fb20261225b: repeat of a megabyte over 8,000 rows dropped the connection, and format's width
// took the server's memory until the kernel ended it.
#[test]
fn regression_fb20261225b_long_strings_refused() {
    with_stack(|| async {
        let ctx = functions();
        for call in [
            "repeat(s, 1000000)",
            "lpad(s, 1000000)",
            "rpad(s, 1000000, 'ab')",
            "format('%1000000s', s)",
        ] {
            let sql = format!(
                "SELECT max(length({call})) FROM (SELECT CAST(g AS varchar) s FROM generate_series(1000, 8000) t(g)) q"
            );
            assert_eq!(value(&ctx, &sql).await, "53200 out of memory", "{call}");
        }
        for (sql, want) in [
            (
                "SELECT repeat('x', 1100000000)",
                "54000 requested length too large",
            ),
            (
                "SELECT lpad('x', 1100000000)",
                "54000 requested length too large",
            ),
            ("SELECT format('%2000000000s', 'x')", "54000 out of memory"),
            ("SELECT length(repeat('ab', 1000000))", "2000000"),
            ("SELECT repeat('ab', -1)", ""),
            ("SELECT lpad('abc', 2)", "ab"),
            ("SELECT rpad('é', 4, 'xy')", "éxyx"),
        ] {
            assert_eq!(value(&ctx, sql).await, want, "{sql}");
        }
    });
}

// fb20261225f: `SELECT max(length(replace(…)))` over long strings dropped the connection. Arrow
// panics where the strings of one batch pass 2 GiB, whichever function made them.
#[test]
fn regression_fb20261225f_long_batch_refused() {
    with_stack(|| async {
        let ctx = functions();
        for call in [
            "replace(repeat('x', 100000), 'x', 'yyyyyyyyyy' || s)",
            "repeat('x', 200000) || repeat('y', 200000) || s",
            "concat(repeat('x', 200000), repeat('y', 200000), s)",
        ] {
            let sql = format!(
                "SELECT max(length({call})) FROM (SELECT CAST(g AS varchar) s FROM generate_series(1, 8000) t(g)) q"
            );
            let state = ctx.state();
            let plan = state.create_logical_plan(&sql).await.unwrap();
            let e = crate::server::start_query(state, &plan, false, false).await;
            let info = crate::server::error_info(&e.map(|_| ()).unwrap_err());
            assert_eq!(
                format!("{} {}", info.code, info.message),
                "53200 out of memory",
                "{call}"
            );
        }
    });
}

// fb20261225c: `SELECT length('1e-100000'::numeric::text)` dropped the connection, where Postgres
// says that the value is past numeric's format.
#[test]
fn regression_fb20261225c_numeric_past_its_format() {
    let length = |text: &str| said(Num::parse(text), |n| n.to_text().len().to_string());
    for text in ["1e-100000", "1e-16384", "1e131072", "-1e500000"] {
        assert_eq!(
            length(text),
            "22003 value overflows numeric format",
            "{text}"
        );
    }
    let long = format!("1.{}", "0".repeat(20_000));
    assert_eq!(length(&long), "22003 value overflows numeric format");
    for (text, want) in [
        ("1e-16383", "16385"),
        ("1e131071", "131072"),
        ("0e200000", "1"),
        ("0001.50e2", "3"),
    ] {
        assert_eq!(length(text), want, "{text}");
    }
}

// fb20261225d: each `->` tripled the expression, so a statement reading a value 16 objects down
// never finished planning, could not be cancelled, and took the server's memory.
#[test]
fn regression_fb20261225d_nested_json_reads() {
    with_stack(|| async {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_type_planner(Arc::new(crate::types::PgTypePlanner))
            .build();
        let ctx = SessionContext::new_with_state(state);
        crate::json::install(&ctx).unwrap();
        let depth = 16;
        let document = nested("{\"a\": [", depth, 7, "]}");
        let schema = Arc::new(Schema::new(vec![PgType::Jsonb.field("j", true)]));
        let column: ArrayRef = Arc::new(StringArray::from(vec![document]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
        ctx.register_batch("t", batch).unwrap();
        let (last, every) = ("->'a'->-1", "->'a'->0".repeat(depth - 1));
        let sql = format!("SELECT CAST(j{every}{last} AS varchar) FROM t");
        assert_eq!(value(&ctx, &sql).await, "7");
    });
}

// fb20261225e: work that grew with the square of a document: an xml of 200,000 elements, an array
// of objects read with .keyvalue(), arrays printed pretty over 20,000 rows. The bound is many
// times what each takes now, and a fraction of what it took.
#[test]
fn regression_fb20261225e_large_documents() {
    with_stack(|| async {
        let within = |started: Instant, what: &str| {
            let took = started.elapsed();
            assert!(took < Duration::from_secs(30), "{took:?} for {what}");
        };
        let started = Instant::now();
        let document = format!("<r>{}</r>", "<a/>".repeat(200_000));
        assert!(xml::check(&document, Mode::Document).is_ok());
        within(started, "xml");

        let started = Instant::now();
        let objects = format!("[{}{{\"a\": 1}}]", "{\"a\": 1}, ".repeat(19_999));
        let objects = Jsonb::parse(&objects).unwrap();
        let path = JsonPath::parse("$[*].keyvalue().id").unwrap();
        let mut ids = Vec::new();
        let zone = Zone {
            zone: None,
            use_tz: false,
        };
        crate::jsonpath::execute(&path, &objects, None, true, Some(&mut ids), zone)
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(ids.len(), 20_000);
        // Where Postgres 17 puts the last of them.
        let last = ids.pop().unwrap().into_jsonb();
        assert_eq!(last.to_text(), "559980");
        within(started, "keyvalue");

        let started = Instant::now();
        let sql = "SELECT max(length(CAST(array_to_json(make_array(g, g + 1, g + 2), true) AS varchar))) \
                   FROM generate_series(1, 20000) t(g)";
        assert_eq!(value(&functions(), sql).await, "23");
        within(started, "array_to_json");
    });
}
