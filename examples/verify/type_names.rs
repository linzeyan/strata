//! Type names in expressions (6h-6b-2 …), part of T4: each statement runs on strata and on meta's
//! Postgres 17 and must answer alike, its columns' names and types too. A type's name before a
//! string is its literal (gram.y's AexprConst: `inet '1.2.3.4'`, `pg_catalog.int4 '7'`,
//! `bit(3) '101'`), never a column aliased by a string, which Postgres has no syntax for.

use anyhow::{Result, ensure};
use tokio_postgres::Client;

use crate::common::*;
use crate::sql::{Ctx, answered, explain, wait_flushed};

const COLUMNS: &str =
    "k int PRIMARY KEY, i inet, c cidr, m macaddr, y money, b bit(3), v varchar(2)";

/// A type's literal, of the types strata has, written alone, qualified, quoted and with a
/// modifier, with the names and types of their columns.
const LITERALS: &[&str] = &[
    "SELECT inet '10.0.0.1', cidr '10/8', macaddr '08:00:2b:01:02:03', \
     macaddr8 '08:00:2b:01:02:03:04:05', money '1', point '(1,2)', box '(1,1),(0,0)', \
     tsvector 'b a', tsquery 'a & b', xml '<a/>', oid '12', timetz '12:00+02'",
    "SELECT pg_typeof(inet '10.0.0.1'), pg_typeof(money '1'), pg_typeof(point '(1,2)'), \
     pg_typeof(tsvector 'a'), pg_typeof(macaddr '08:00:2b:01:02:03'), pg_typeof(bit '101')",
    // BIT and CHAR alone are of no length here (ConstBit, ConstCharacter), of length 1 in a cast.
    "SELECT bit '10101', varbit '101', bit(3) '101', bit(2) '101', bit(3) '1', char 'abc', \
     character 'abc', \"char\" 'abc', varchar(2) 'abc', bpchar(2) 'abc', numeric(5,1) '1.25', \
     '10101'::bit, 'abc'::char",
    "SELECT pg_typeof(char 'abc'), pg_typeof(bit '101'), pg_typeof(varchar(2) 'abc')",
    "SELECT pg_catalog.inet '10.0.0.1', pg_catalog.int4 '7', pg_catalog.varchar(2) 'abc', \
     pg_catalog.bpchar(2) 'abc', \"varchar\"(2) 'abc', \"numeric\"(5,1) '1.25', \
     pg_catalog.timestamp(0) '2020-01-01 01:02:03.6', pg_catalog.text 'x', \"inet\" '10.0.0.5', \
     \"bit\" '1011', pg_catalog.bit '1011'",
    "SELECT '1.25'::\"numeric\"(5,1), 'abc'::pg_catalog.varchar(2), '1011'::pg_catalog.bit(2), \
     '01:02:03.6'::pg_catalog.time(0)",
    "SELECT int4 '7', int8 '8', float8 '1.5', bool 'yes', text 'x', name 'n', \
     uuid 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', json '{\"a\":1}', jsonb '{\"a\":1}', \
     date '2020-01-02', interval '1 day', regclass 'pg_class', regtype 'int4'",
    "SELECT inet E'10.0.0.1', inet $$10.0.0.2$$, inet U&'10.0.0.3', inet '10.0.0.4' AS x, \
     inet '10.0.0.5' y",
    "SELECT int4 '7' + int4 '1', -int4 '7', text 'a' || text 'b', inet '1.2.3.4' + 1, \
     inet '1.2.3.4'::text, inet '1.2.3.4' << cidr '1.2.3.0/24', ARRAY[inet '1.2.3.4', '::1'], \
     NOT 'a' LIKE 'b', CASE WHEN true THEN 'a' ELSE 'b' END",
];

/// Refused: a literal its type's input refuses, names Postgres's grammar does not take as a type
/// there or that are no type, modifiers of types that take none, and string aliases.
const REFUSED: &[&str] = &[
    "SELECT inet 'x'",
    "SELECT money 'x'",
    "SELECT bit(3) '1012'",
    "SELECT a 'x'",
    "SELECT nosuch 'x'",
    "SELECT \"NoSuch\" 'x'",
    "SELECT left 'x'",
    "SELECT public.nosuch 'x'",
    "SELECT nosuch.inet 'x'",
    "SELECT pg_catalog.position 'x'",
    "SELECT nosuch(3) 'x'",
    "SELECT int4(3) '1'",
    "SELECT inet(3) '1.2.3.4'",
    "SELECT pg_catalog.inet(3) '1.2.3.4'",
    "SELECT name(3) 'x'",
    "SELECT 'x'::inet(3)",
    "SELECT '1'::int4(3)",
    "SELECT 1 'x'",
    "SELECT 1 AS 'x'",
    "SELECT * FROM (SELECT 1) 'x'",
    "SELECT values 'x'",
    "SELECT between 'x'",
    "SELECT \"between\" 'x'",
    // A qualified name's first part is a ColId: column-name keywords too.
    "SELECT between.x 'a'",
    "SELECT coalesce.x 'a'",
    "SELECT inet B'101'",
    "SELECT inet 'a' 'b'",
    "SELECT x.inet 'a' FROM (SELECT 1 AS inet) x",
];

/// A call of a type's name of one argument where Postgres makes it the cast to the type
/// (func_get_detail's FUNCDETAIL_COERCION: an unknown, a binary-coercible or string type), or
/// where its function of the name is the type's cast (`text(inet)`, `int4(numeric)`); a type
/// named quoted or qualified as its keyword's.
const CALLS: &[&str] = &[
    "SELECT text('1.2.3.4'), text(true), text(1), text(1.5), text(NULL), TEXT(2), \"text\"('x'), \
     pg_catalog.text(3)",
    "SELECT int4('1'), int8('2'), float8('1.5'), bool('t'), int2('3'), float4('1'), int4(1.5), \
     int4(2.5), int4(true), bool(0)",
    "SELECT inet('1.2.3.4'), cidr('10/8'), macaddr('08:00:2b:01:02:03'), money('1'), money(1.5), \
     uuid('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11')",
    "SELECT date('2020-01-02'), date(timestamp '2020-01-02 03:04'), timetz('12:00+02'), \
     \"time\"('12:00'), \"interval\"('1 day')",
    "SELECT name('abc'), bpchar('ab '), \"char\"('ab'), \"char\"(65), xml('<a/>'), \
     json('{\"a\":1}'), jsonb('{\"a\":1}')",
    "SELECT text(inet '1.2.3.4/24'), text(cidr '10/8'), cidr(inet '1.2.3.4/24'), \
     inet(cidr '10/8'), text(ARRAY[1,2]), text(B'101')",
    "SELECT point('(1,2)'), tsvector('a b'), oid('12'), bytea('abc'), regclass('pg_class'), \
     regtype('int4'), \"numeric\"('1.25'), \"bit\"('101')",
    "SELECT pg_typeof(text(1)), pg_typeof(int4(1.6)), pg_typeof(name('abc')), \
     pg_typeof(\"char\"('a')), pg_typeof(money(1)), pg_typeof(cidr(inet '1.2.3.4'))",
    "SELECT 'x'::\"text\", '1'::\"int4\", '1'::\"int8\", '1'::\"bool\", '1.5'::\"float8\", \
     '2020-01-01'::\"date\", '1 day'::\"interval\", 'x'::\"varchar\", '1.5'::\"numeric\", \
     '{}'::\"jsonb\", 'ab'::pg_catalog.char, 1::pg_catalog.char, '1'::pg_catalog.int8",
];

/// Refused: an input the type refuses, a call that is no coercion and no function, and Postgres's
/// type keywords before `(`, which its grammar takes as types only, of their modifiers then a
/// string; names of no type quoted.
const CALLS_REFUSED: &[&str] = &[
    "SELECT int4('x')",
    "SELECT inet('x')",
    "SELECT int4(1, 2)",
    "SELECT nosuch('1')",
    "SELECT inet(1)",
    "SELECT macaddr(1)",
    "SELECT text(ROW(1,2))",
    "SELECT pg_class('x')",
    "SELECT int2(70000)",
    "SELECT numeric(1)",
    "SELECT numeric(x)",
    "SELECT varchar('x')",
    "SELECT varchar(1.5)",
    "SELECT bit('101'), varbit('101')",
    "SELECT char(1)",
    "SELECT timestamp(1)",
    "SELECT int(1)",
    "SELECT boolean(1)",
    "SELECT double(1)",
    "SELECT '1'::\"float\"",
    "SELECT '1'::\"decimal\"",
    "SELECT 'x'::\"integer\"",
];

/// Literals of a type in writes and reads of a table, the rowstore's and the columnstore's.
const TABLES: &[&str] = &[
    "INSERT INTO tl VALUES (1, inet '1.2.3.4', cidr '10/8', macaddr '08:00:2b:01:02:03', \
     money '2', bit '101', varchar(2) 'ab')",
    // Each row's value is assigned to its column: a cast one beside an unknown one.
    "INSERT INTO tl VALUES (2, '1.2.3.5'::inet, '10.1/16', '08:00:2b:01:02:04', '3', '011', 'c'), \
     (3, '::1', inet '1.2.3.0/24', NULL, NULL, NULL, NULL), (4, cidr '10/8', NULL, NULL, NULL, \
     NULL, NULL)",
    "INSERT INTO tl (k, c) VALUES (5, '1.2.3.4/24'::inet)",
    "INSERT INTO tl (k, c) VALUES (6, inet '1.2.3.4/24'), (7, '1.2.3.0/24')",
    "INSERT INTO tl (k, c) VALUES (8, '1.2.3.4/24')",
    "UPDATE tl SET i = inet '::2', y = money '4' WHERE k = 3",
    "INSERT INTO tlc SELECT * FROM tl",
    "SELECT * FROM tl ORDER BY k",
    "SELECT k FROM tl WHERE i = inet '1.2.3.4' OR c = cidr '10.1/16' ORDER BY k",
    "SELECT k FROM tl WHERE i << cidr '1.2.3.0/24' OR m = macaddr '08:00:2b:01:02:04' \
     OR y > money '2.5' OR b = bit '101' ORDER BY k",
    "CREATE VIEW tlv AS SELECT k, i = inet '1.2.3.4' AS same, bit '101' AS b, char 'ab' AS c \
     FROM tl",
    "SELECT * FROM tlv ORDER BY k",
    "SELECT k, text(i), text(c), text(m), text(y), int4(text(k)), varchar(v) FROM tl ORDER BY k",
    "SELECT k FROM tl WHERE text(i) = '1.2.3.4/32' OR int4(text(k)) = 3 ORDER BY k",
];

/// The columnstore copy once its rows are in segments.
const SEGMENTS: &[&str] = &[
    "SELECT * FROM tlc ORDER BY k",
    "SELECT k FROM tlc WHERE i = inet '1.2.3.4' OR c >> inet '1.2.3.4' OR y = money '3' \
     ORDER BY k",
];

/// The rowstore's filters of literals the leaves' Postgres runs.
const PUSHED: &[&str] = &[
    "SELECT k FROM tl WHERE i << cidr '1.2.3.0/24' OR m = macaddr '08:00:2b:01:02:04' ORDER BY k",
];

/// The names and types of the columns of `statements`, as a client is told them, or the
/// statement's SQLSTATE.
async fn described(client: &Client, statements: &[&str]) -> Vec<String> {
    let mut seen = Vec::new();
    for sql in statements {
        seen.push(match client.prepare(sql).await {
            Ok(statement) => {
                let columns: Vec<String> = (statement.columns().iter())
                    .map(|c| format!("{} {}", c.name(), c.type_().name()))
                    .collect();
                format!("{sql}: {columns:?}")
            }
            Err(e) => format!("{sql}: {:?}", e.code().map(|c| c.code().to_owned())),
        });
    }
    seen
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE tl ({COLUMNS}); CREATE TABLE tlc ({COLUMNS}) WITH (storage = 'columnstore')"
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS type_names_oracle CASCADE; CREATE SCHEMA type_names_oracle; \
                 SET search_path = type_names_oracle; {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = type_names_oracle").await?;
        let mut strata = described(&strata_client, LITERALS).await;
        let mut postgres = described(&oracle, LITERALS).await;
        strata.extend(answered(&strata_client, LITERALS, true).await);
        postgres.extend(answered(&oracle, LITERALS, true).await);
        strata.extend(answered(&strata_client, REFUSED, true).await);
        postgres.extend(answered(&oracle, REFUSED, true).await);
        strata.extend(described(&strata_client, CALLS).await);
        postgres.extend(described(&oracle, CALLS).await);
        strata.extend(answered(&strata_client, CALLS, true).await);
        postgres.extend(answered(&oracle, CALLS, true).await);
        strata.extend(answered(&strata_client, CALLS_REFUSED, true).await);
        postgres.extend(answered(&oracle, CALLS_REFUSED, true).await);
        strata.extend(answered(&strata_client, TABLES, true).await);
        postgres.extend(answered(&oracle, TABLES, true).await);
        for sql in PUSHED {
            let plan = explain(ctx, sql).await?;
            ensure!(
                plan.contains("pushed= WHERE"),
                "not run on the leaves: {sql}\n{plan}"
            );
        }
        strata.extend(answered(&strata_client, PUSHED, true).await);
        postgres.extend(answered(&oracle, PUSHED, true).await);
        wait_flushed(ctx, "tlc").await?;
        strata.extend(answered(&strata_client, SEGMENTS, true).await);
        postgres.extend(answered(&oracle, SEGMENTS, true).await);
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "a type's name before a string is its literal, as Postgres's grammar reads it: alone, \
         qualified, quoted or with a modifier, BIT and CHAR of no length, the cast of the string \
         to the type in reads and writes of the rowstore and the columnstore, each VALUES row \
         assigned to its column; names Postgres refuses there refused, and no string alias; a \
         call of a type's name of one argument the cast where Postgres makes it one, type \
         keywords before `(` refused as its grammar does",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA type_names_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP VIEW tlv; DROP TABLE tl; DROP TABLE tlc").await?;
    Ok(())
}
