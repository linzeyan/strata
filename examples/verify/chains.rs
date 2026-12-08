//! Long chains of operators: as long a chain as Postgres 17 runs answers as it does, one more
//! term fails as it does (54001), and planning a chain twice as long takes about four times as
//! long, not eight: each operator's planning reads its operands' types without walking them over
//! again for every name and cast (the chains planned in O(n³) before).

use std::time::{Duration, Instant};

use anyhow::{Result, ensure};

use crate::common::*;
use crate::sql::{Ctx, typed_rows};

/// Terms of the longest chain of `+` Postgres 17 runs at its default max_stack_depth (2 MB);
/// 4225 fail with 54001.
const LONGEST: usize = 4224;

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let result = async {
        let plus = |first: &str, n: usize| format!("SELECT {first}{}", " + 1".repeat(n - 1));
        for statement in [
            plus("1", LONGEST + 1),
            format!("SELECT 'a'{}", " || 'b'".repeat(LONGEST)),
        ] {
            let strata = typed_rows(&ctx.agg, &statement).await;
            let postgres = typed_rows(&ctx.meta, &statement).await;
            ensure!(
                strata == postgres,
                "{}…: strata {strata:?}, Postgres {postgres:?}",
                &statement[..40]
            );
        }
        // Bound, a `::` and 4223 `+` (casts count against the parser's recursion limit).
        let bound = |n: usize| format!("SELECT $1::int{}", " + 1".repeat(n - 1));
        let code = |e: tokio_postgres::Error| e.code().map(|c| c.code().to_owned());
        let refused = ctx
            .agg
            .query(&bound(LONGEST + 1), &[&3])
            .await
            .err()
            .map(code);
        ensure!(
            refused == Some(Some("54001".to_owned())),
            "bound, {} terms: {refused:?}",
            LONGEST + 1
        );
        // The whole chain planned and run once, a debug build's 130 s.
        let started = Instant::now();
        let strata = tokio::time::timeout(
            Duration::from_secs(900),
            scalar(&ctx.agg, &plus("1", LONGEST)),
        )
        .await;
        ensure!(
            matches!(&strata, Ok(Ok(n)) if n == "4224"),
            "{LONGEST} terms of 1 +: {strata:?} in {:?}",
            started.elapsed()
        );
        ctx.agg.simple_query("SELECT 1").await?;
        Ok(())
    }
    .await;
    report.check(
        "a chain of 4224 terms of + answers as on Postgres 17, and one of 4225 of + or || fails \
         with 54001 as there, sent as text or bound",
        result,
    );

    let result = async {
        type Kind<'a> = (&'a str, &'a dyn Fn(usize, usize) -> String);
        let kinds: [Kind<'_>; 5] = [
            ("int +", &|n, k| {
                format!("SELECT {k}{}", " + 1".repeat(n - 1))
            }),
            ("numeric +", &|n, k| {
                format!("SELECT 0.{k}{}", " + 1".repeat(n - 1))
            }),
            ("||", &|n, k| {
                format!("SELECT '{k}'{}", " || 'b'".repeat(n - 1))
            }),
            ("::int8", &|n, k| {
                format!("SELECT {k}{}", "::int8".repeat(n))
            }),
            ("jsonb ::int8", &|n, k| {
                format!("SELECT ('{k}'::jsonb){}", "::int8".repeat(n))
            }),
        ];
        let mut k = 1;
        // The fastest of two runs, each of a statement of its own text (the plan cache's).
        let mut planned = async |chain: &dyn Fn(usize, usize) -> String, n| -> Result<Duration> {
            let mut fastest = Duration::MAX;
            for _ in 0..2 {
                k += 1;
                let started = Instant::now();
                ctx.agg.simple_query(&chain(n, k)).await?;
                fastest = fastest.min(started.elapsed());
            }
            Ok(fastest)
        };
        let mut slow = Vec::new();
        for (kind, chain) in kinds {
            let (short, long) = (planned(chain, 300).await?, planned(chain, 600).await?);
            if long > short * 6 {
                slow.push(format!("{kind}: 300 terms in {short:?}, 600 in {long:?}"));
            }
        }
        ensure!(slow.is_empty(), "{}", slow.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "a chain twice as long is planned in less than six times as long (O(n²), not O(n³)): \
         300 and 600 terms of int and numeric +, ||, ::int8 and jsonb casts",
        result,
    );
    Ok(())
}
