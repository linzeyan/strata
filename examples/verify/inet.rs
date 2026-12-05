//! inet and cidr (design.md's paragraph of them), part of T4: each statement runs on strata and on meta's
//! Postgres 17 and must answer alike: inet_in's and cidr_in's inputs and refusals, their text
//! (an inet's /32 left out, a cidr's never), their order (network_cmp's: family, network, mask
//! length, address), the casts between them and to and from the strings, arrays, COPY, binary
//! rows and parameters, the rowstore's and columnstore's reads of one table, and network.c's
//! operators (inclusion, overlap, `~ & |`, `+ -`) and functions (abbrev … set_masklen, min and
//! max) with their refusals.

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;
use crate::sql::{Ctx, answered, copy_in, copy_out, explain, wait_flushed};

const COLUMNS: &str = "k int PRIMARY KEY, i inet, c cidr, ia inet[], ca cidr[]";

/// Written to the rowstore and copied to the columnstore, then read from both. The rows hold
/// both families, every mask length's edge, the IPv4-mapped forms inet_net_ntop prints as IPv4.
const STATEMENTS: &[&str] = &[
    "INSERT INTO net VALUES \
     (1, '1.2.3.4', '10/8', '{1.2.3.4/24,::1}', '{10.1,192.168/16}'), \
     (2, '::ffff:1.2.3.4', '::ffff:0:0/96', NULL, NULL), \
     (3, '2001:0DB8:0000:0000:0000:0000:0000:0001/64', '2001:db8::/32', '{}', '{}'), \
     (4, '0.0.0.0/0', '0/0', '{NULL}', '{NULL}'), \
     (5, NULL, NULL, NULL, NULL), \
     (6, '192.168.1.255/24', '192.168.1.128/25', '{::1/0,1.2.3.4}', '{::/0}'), \
     (7, '10.0.0.1/8', '1.2.3.0/24', '{10.0.0.1/8}', '{1.2.3.0/25,1.2.3.0/24}'), \
     (8, '1.2.3.4/24', '::/0', '{1.2.3.4/24,1.2.3.4}', '{128}'), \
     (9, '1.2.3.0/24', '1.2.3.4/32', '{::1,1.2.3.0/24}', '{1.2.3.4}'), \
     (10, '::1', '1.2.3.0/25', NULL, NULL)",
    "INSERT INTO netc SELECT * FROM net",
    "SELECT * FROM net ORDER BY k",
    "SELECT k, i FROM net ORDER BY i, k",
    "SELECT k, c FROM net ORDER BY c DESC, k",
    "SELECT k FROM net ORDER BY ia, k",
    "SELECT k FROM net WHERE i = '1.2.3.4' OR i = '::ffff:1.2.3.4/128' ORDER BY k",
    "SELECT k FROM net WHERE i = '1.2.3.4/32' OR c = '10/8' OR c = '10.0.0.0/8' ORDER BY k",
    "SELECT k FROM net WHERE i > '1.2.3.4' ORDER BY k",
    "SELECT k FROM net WHERE c <= '1.2.3.0/25' ORDER BY k",
    "SELECT k, i = c, i < c, c >= i, i <> c FROM net ORDER BY k",
    "SELECT k FROM net WHERE c IN ('10/8', '0/0', '::/0') ORDER BY k",
    "SELECT k FROM net WHERE i IN ('::1', c) ORDER BY k",
    // One item is `=`'s, an inet's, so its host bits are no refusal; BETWEEN's bounds are inets.
    "SELECT k FROM net WHERE c IN ('1.2.3.4/24') OR c IN ('1.2.3.0/24') ORDER BY k",
    "SELECT '1.2.3.0/24'::cidr IN ('1.2.3.4/24'), '1.2.3.0/24'::cidr NOT IN ('1.2.3.4/24')",
    "SELECT k FROM net WHERE c BETWEEN '1.2.3.4/16' AND '10.1.2.3' ORDER BY k",
    "SELECT '1.2.3.0/24'::cidr BETWEEN '1.2.3.4/16' AND '10.1.2.3', \
     '10/8'::cidr NOT BETWEEN '1.2.3.4/16' AND '9.9.9.9'",
    "SELECT k FROM net WHERE i = 'x'",
    "SELECT k FROM net WHERE c = '1.2.3.4/24'",
    "SELECT k FROM net WHERE i = '1.2.3.4'::text",
    "SELECT k FROM net WHERE i LIKE '1%'",
    "SELECT k, pg_typeof(i), pg_typeof(c), pg_typeof(ia), pg_typeof(ca), ia[1], ca[2], \
     array_length(ia, 1), ia::text, ca::text, array_to_string(ia, ','), ia::text[], ca::inet[], \
     ia::cidr[] FROM net WHERE k IN (1, 7, 8) ORDER BY k",
    "SELECT k FROM net WHERE '1.2.3.4/24' = ANY(ia) OR '10.1/16' = ANY(ca) ORDER BY k",
    "SELECT k FROM net WHERE c = ANY(ARRAY['10/8'::cidr, '::/0']) ORDER BY k",
    "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
     WHERE attrelid = 'net'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT k, i::text, c::text, i::varchar(5), c::char(20), i::name, i::cidr, c::inet, \
     pg_typeof(c::inet), i || 'x', 'x' || c, format('%s %s', i, c), concat(i, '|', c) \
     FROM net ORDER BY k",
    "SELECT count(DISTINCT i), count(c) FROM net",
    "SELECT c, count(*) FROM net GROUP BY c ORDER BY c",
    // inet_in and cidr_in.
    "SELECT '1.2.3.4'::inet, '1.2.3.4/24'::inet, '1.2.3.4.'::inet, '1.2.3/24'::inet, \
     '01.02.03.04'::inet, '1.2.3.4/024'::inet, '1.2.3.4/0'::inet, '::1/0'::inet, \
     '1:2:3:4:5:6:1.2.3.4'::inet, '::0.0.0.1'::inet, '::ffff:1.2.3.4'::inet, \
     '2001:0DB8:0000:0000:0000:0000:0000:0001/64'::inet",
    "SELECT '10/8'::cidr, '10'::cidr, '10.1'::cidr, '10.1.2'::cidr, '192.168'::cidr, \
     '128'::cidr, '::1/128'::cidr, '0x0a0b0c0d/32'::cidr, '0xa'::cidr, '0/0'::cidr, \
     '::ffff:0:0/96'::cidr, '2001:db8::/32'::cidr",
    "SELECT '10'::inet",
    "SELECT '1.2.3.4/33'::inet",
    "SELECT ' 1.2.3.4 '::inet",
    "SELECT '1.2.3.4 '::inet",
    "SELECT ''::inet",
    "SELECT '1.2.3.4/'::inet",
    "SELECT '1.2.3'::inet",
    "SELECT '0x1.2.3.4'::inet",
    "SELECT '1.2/24'::inet",
    "SELECT ':1'::inet",
    "SELECT '1:::2'::inet",
    "SELECT '::1/01'::inet",
    "SELECT '::1/129'::inet",
    "SELECT '1:2:3:4:5:6:7:8:9'::inet",
    "SELECT '1.2.3.4/32 '::inet",
    "SELECT ''::cidr",
    "SELECT 'abc'::cidr",
    "SELECT '1.2.3.4/33'::cidr",
    "SELECT '0x0a0b0c0d0e'::cidr",
    "SELECT '1.2.3.4/24'::cidr",
    "SELECT '{1.2.3.4/24}'::cidr[]",
    // Casts.
    "SELECT '1.2.3.4/16'::inet::cidr, '1.2.3.4'::text::inet, '10.1'::varchar::cidr, \
     '::1'::inet::text, '1.2.3.4/24'::cidr::text, '1.2.3.4'::inet::varchar(5), \
     '1.2.3.4'::inet::char(20), '1.2.3.0/24'::cidr::name, '{1.2.3.4,::1/64}'::inet[]::text, \
     array_to_string('{1.2.3.4,::1/64}'::inet[], ','), '{10/8}'::cidr[]::text, \
     '{1.2.3.4,::1/64}'::inet[]::text[], '{1.2.3.4}'::inet[]::cidr[]",
    "SELECT '1.2.3.4'::inet::bytea",
    "SELECT 5::inet",
    "SELECT '1.2.3.4'::inet::int8",
    "SELECT length('1.2.3.4'::inet)",
    "SELECT upper('1.2.3.4'::cidr)",
    // Common types: inet is its category's preferred type, a cidr casts to it.
    "SELECT coalesce('10/8'::cidr, '1.2.3.4'::inet), pg_typeof(coalesce('10/8'::cidr, '1.2.3.4'::inet)), \
     coalesce('1.2.3.4'::inet, '10/8'::cidr), pg_typeof(coalesce('1.2.3.4'::inet, '10/8'::cidr))",
    "SELECT CASE WHEN true THEN '10/8'::cidr ELSE '1.2.3.4'::inet END, \
     pg_typeof(CASE WHEN true THEN '10/8'::cidr ELSE '1.2.3.4'::inet END), \
     pg_typeof(CASE WHEN true THEN '10/8'::cidr ELSE '10.1' END)",
    "SELECT ARRAY['1.2.3.4/32'::cidr, '::1'::inet], pg_typeof(ARRAY['1.2.3.4/32'::cidr, '::1'::inet])",
    "SELECT pg_typeof(x), x FROM (VALUES ('10/8'::cidr), ('1.2.3.4'::inet)) v(x) ORDER BY x",
    "SELECT x FROM (VALUES ('1.2.3.4'::inet), ('::1')) v(x) ORDER BY x",
    "SELECT nullif('1.2.3.4'::inet, '1.2.3.4/32'), nullif('1.2.3.4'::inet, '1.2.3.5')",
    "SELECT '1.2.3.4'::inet = '1.2.3.4/32'::cidr, '1.2.3.4'::inet IN ('1.2.3.4', '::1')",
    "SELECT '1.2.3.4'::inet UNION SELECT '10/8'::cidr ORDER BY 1",
    // Operators: inclusion within a family only, & | ~ of the bytes (the longer length), + and -
    // a byte at a time with int8's range, inet - inet an int8.
    "SELECT k, i << c, i <<= c, c >> i, c >>= i, i && c, c && '1.2.3.4/16', i << '1.2.3.0/24', \
     '::1' <<= i, c >> '10.1.2.3' FROM net ORDER BY k",
    "SELECT k, ~i, ~c, pg_typeof(~c), i & '255.255.0.0', c | '0.0.0.255', pg_typeof(c & c) \
     FROM net WHERE k NOT IN (2, 3, 8, 10) ORDER BY k",
    "SELECT k, i + 1, 1 + i, c + 256, i - 1, i + (-1)::int2, c + 16777216 FROM net \
     WHERE k NOT IN (3, 4) ORDER BY k",
    "SELECT k, i - '0.0.0.0', c - '0.0.0.0'::cidr, '255.255.255.255' - i FROM net \
     WHERE k NOT IN (2, 3, 8, 10) ORDER BY k",
    "SELECT '192.168.1.5'::inet << '192.168.1/24'::inet, '192.168.1/24'::inet << '192.168.1/24', \
     '192.168.1/24'::inet <<= '192.168.1/24', '192.168.1/24'::cidr >> '192.168.1.5', \
     '192.168.1/24'::inet >>= '192.168.1/24', '::1'::inet << '1.2.3.4/0', \
     '::ffff:1.2.3.4'::inet << '1.2.3/24', '1.2.3.4'::inet <<= '0/0', '::'::inet >>= '::/0'",
    "SELECT '192.168.1/24'::inet && '192.168.1.80/28', '192.168.1/24'::inet && '192.168.2.0/28', \
     '::/0'::inet && '1.2.3.4', '1.2.3.4'::inet << NULL, NULL::inet && '::1'",
    "SELECT ~'192.168.1.6'::inet, ~'::1'::inet, ~'1.2.3.4/24'::inet, ~NULL::inet, \
     '192.168.1.6'::inet & '0.0.0.255', '192.168.1.6/24'::inet | '0.0.0.255', \
     '1.2.3.4/24'::inet & '255.0.0.0/8', pg_typeof('1.2.3.4'::inet | '0.0.0.255'::cidr)",
    "SELECT '192.168.1.6'::inet + 25, 25 + '192.168.1.6/24'::inet, '192.168.1.43'::inet - 36, \
     '192.168.1.43'::inet - '192.168.1.19', '10/8'::cidr + 1, pg_typeof('10/8'::cidr + 1), \
     '1.2.3.4'::inet + '1', '1' + '1.2.3.4'::inet, 1::int2 + '1.2.3.4'::inet, \
     '1.2.3.4'::inet - 1::int4, '1.2.3.4/24'::inet + 300, '::1/64'::inet - 1, NULL::inet - 1",
    "SELECT '::1'::inet + 9223372036854775807, '::'::inet - (-1), '0.0.0.5'::inet - '0.0.0.10', \
     '::'::inet - 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff', '10.0.0.0'::inet + 2147483648, \
     pg_typeof('10.0.0.5'::inet - '10.0.0.1'), '1.2.3.4'::inet - 2 + 1, \
     ('1.2.3.4'::inet - 2) << '1.2.3.0/24', ARRAY['1.2.3.4'::inet + 1, ~'1.2.3.4'::inet]",
    "SELECT '1.2.3.4'::inet & '::1'::inet",
    "SELECT '1.2.3.4'::inet | '::1'::inet",
    "SELECT '1.2.3.4'::inet - '::1'::inet",
    "SELECT '255.255.255.255'::inet + 1",
    "SELECT '0.0.0.0'::inet - 1",
    "SELECT 'ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff'::inet + 1",
    "SELECT '8000::'::inet - '::'::inet",
    "SELECT '::'::inet - '7fff:ffff:ffff:ffff::'::inet",
    "SELECT '1.2.3.4'::inet + (-9223372036854775807 - 1)",
    "SELECT '1.2.3.4'::inet - (-9223372036854775807 - 1)",
    "SELECT '1.2.3.4'::inet - '1'",
    "SELECT '1.2.3.4'::inet + 'x'",
    "SELECT '1.2.3.4'::inet && 'x'",
    "SELECT '1.2.3.4'::inet + 1.5",
    "SELECT '1.2.3.4'::inet + 1.5::float8",
    "SELECT 1 - '1.2.3.4'::inet",
    "SELECT '1.2.3.4'::inet + '1.2.3.4'::inet",
    "SELECT '1.2.3.4'::inet << 1",
    "SELECT '1.2.3.4'::inet <<= 'x'::text",
    "SELECT '1.2.3.4' << '1.2.3/24'",
    "SELECT ~'1.2.3.4'",
    // Functions: abbrev of a cidr is pg_inet_cidr_ntop's, of an inet inet_out's; network and
    // inet_merge are cidrs, broadcast, hostmask and netmask inets; min and max inets of either.
    "SELECT k, abbrev(i), abbrev(c), broadcast(i), broadcast(c), family(i), host(i), host(c), \
     hostmask(i), masklen(c), netmask(c), network(i), text(i), text(c), pg_typeof(network(i)), \
     pg_typeof(set_masklen(c, 0)) FROM net ORDER BY k",
    "SELECT k, set_masklen(i, 16), set_masklen(c, 0), set_masklen(i, -1), set_masklen(c, -1), \
     inet_same_family(i, c), inet_merge(i, c) FROM net WHERE k IN (1, 4, 5, 6, 7, 9) ORDER BY k",
    "SELECT k FROM net WHERE family(i) = 6 OR masklen(c) > 24 ORDER BY k",
    "SELECT k FROM net WHERE network(i) = '1.2.3.0/24' OR host(c) LIKE '10.%' ORDER BY k",
    "SELECT min(i), max(i), min(c), max(c), pg_typeof(max(c)) FROM net",
    "SELECT family(i), min(i), max(c), count(*) FROM net GROUP BY family(i) ORDER BY 1",
    "SELECT abbrev('10.1.0.0/16'::inet), abbrev('10.1.0.0/16'::cidr), abbrev('1.2.3.0/24'::cidr), \
     abbrev('2001:db8::/32'::cidr), abbrev('0/0'::cidr), abbrev('1.2.3.4/32'::cidr), \
     abbrev('1.2.3.128/25'::cidr), abbrev('::ffff:1.2.3.0/120'::cidr), abbrev('::/0'::cidr), \
     abbrev('1.2.3.4'), abbrev('10/8')",
    "SELECT broadcast('192.168.1.5/24'), broadcast('::1/64'), broadcast('10/8'::cidr), \
     pg_typeof(broadcast('10/8'::cidr)), hostmask('192.168.23.20/30'), hostmask('::1/64'), \
     hostmask('1.2.3.4/0'), netmask('::1/64'), netmask('1.2.3.4/0'), netmask('1.2.3.4'), \
     pg_typeof(netmask('1.2.3.4')), host('::ffff:1.2.3.4'), pg_typeof(host('1.2.3.4'))",
    "SELECT inet_merge('192.168.1.5/24', '192.168.2.5/24'), inet_merge('10/8'::cidr, '10.1/16'), \
     pg_typeof(inet_merge('10/8', '11/8')), inet_merge('::1', '::2'), \
     inet_merge('1.2.3.4', '1.2.3.4'), inet_merge('10/8'::cidr, '1.2.3.4'::inet), \
     inet_same_family('1.2.3.4', '::1'), inet_same_family('::1', '::ffff:1.2.3.4')",
    "SELECT set_masklen('192.168.1.0/24'::cidr, 16), set_masklen('192.168.1.5/24'::inet, 16), \
     set_masklen('::1'::inet, -1), set_masklen('10/8'::cidr, -1), set_masklen('1.2.3.4', 8), \
     set_masklen('1.2.3.4'::inet, 8::int2), set_masklen('1.2.3.4'::inet, '8'), \
     set_masklen('10.1.2.0/24'::cidr, 30), pg_typeof(set_masklen('10/8'::cidr, 16))",
    "SELECT text('192.168.1.5'::inet), text('10/8'::cidr), pg_typeof(text('1.2.3.4'::inet)), \
     family('::1'), pg_typeof(masklen('::1')), abbrev(NULL::inet), broadcast(NULL), family(NULL), \
     set_masklen('1.2.3.4'::inet, NULL), inet_merge(NULL, '1.2.3.4'), \
     broadcast('10/8'::cidr)::text, host('10/8'::cidr) || 'x'",
    "SELECT min(x), max(x), pg_typeof(min(x)) FROM (VALUES ('1.2.3.4'::inet), ('10/8'), ('::1'), \
     (NULL)) v(x)",
    "SELECT min(x), max(x), pg_typeof(max(x)) FROM (VALUES ('1.2.3.0/24'::cidr), ('10/8')) v(x)",
    "SELECT inet_merge('1.2.3.4', '::1')",
    "SELECT set_masklen('1.2.3.4'::inet, 33)",
    "SELECT set_masklen('10/8'::cidr, 33)",
    "SELECT set_masklen('::1'::inet, 129)",
    "SELECT set_masklen('1.2.3.4'::inet, -2)",
    "SELECT set_masklen('1.2.3.4'::inet, 8::bigint)",
    "SELECT host('x')",
    "SELECT family(1)",
    "SELECT masklen('1.2.3.4'::text)",
    "SELECT abbrev('1.2.3.4'::inet || 'x')",
    "SELECT sum(i) FROM net",
    // Writes: an inet assigned to a cidr column is cast (cidr(inet)), a text is not.
    "INSERT INTO net (k, c) SELECT 20, '1.2.3.4/16'::inet",
    "INSERT INTO net (k, i) SELECT 21, '10/8'::cidr",
    "INSERT INTO net (k, i) SELECT 22, '1.2.3.4'::text",
    "INSERT INTO net (k, c) VALUES (23, '1.2.3.4/24')",
    "INSERT INTO net (k, i) VALUES (24, 'x')",
    "UPDATE net SET i = '::1/64', ia = '{10.0.0.1}' WHERE k = 5",
    "UPDATE net SET c = i WHERE k = 9",
    "SELECT k, i, c, ia FROM net WHERE k IN (5, 9, 20, 21) ORDER BY k",
    "DELETE FROM net WHERE i = '::1/64'",
    "SELECT k FROM net ORDER BY k",
    "SELECT k, i, c FROM netd ORDER BY k",
];

/// Rowstore filters the leaves' Postgres runs (pgtypes::for_leaves, LeafDialect): keys as their
/// inputs, operators as Postgres's, inet_out as a cast to name.
const PUSHED: &[&str] = &[
    "SELECT k FROM net WHERE i << '1.2.3.0/24' OR c >>= '10.1.2.3' OR i && '::/0' ORDER BY k",
    "SELECT k FROM net WHERE i IN ('1.2.3.4', '::1') OR c IN ('10/8', '::/0') \
     OR c BETWEEN '1.2.3.4/24' AND '1.2.3.0/25' ORDER BY k",
    "SELECT k FROM net WHERE i NOT IN ('1.2.3.4', '1.2.3.4/24', '::1') ORDER BY k",
    "SELECT k FROM net WHERE concat(i, '') = '1.2.3.4' OR format('%s', c) = '::/0' \
     OR i || '' = '1.2.3.4/24' OR i::name = '::1' OR c::text = '1.2.3.0/24' ORDER BY k",
    "SELECT k FROM net WHERE i + 1 = '1.2.3.5' OR ~c > '200.0.0.0' OR i - '1.2.3.0' = 4 \
     OR i & '255.0.0.0' = '10.0.0.0' OR c | '0.0.0.255' = '10.0.0.255/8' ORDER BY k",
    "SELECT k FROM net WHERE abbrev(c) = '10/8' OR family(i) = 6 OR masklen(c) = 25 \
     OR network(i) = '1.2.3.0/24' OR host(i) = '10.0.0.1' ORDER BY k",
    "SELECT k FROM net WHERE broadcast(c) = '1.2.3.255/24' OR set_masklen(c, 8) = '10/8' \
     OR hostmask(c) = '0.0.0.127' OR netmask(i) = '255.255.255.0' OR text(i) = '::1/128' ORDER BY k",
];

/// Reads of the columnstore copy once its rows are in segments: the leaves' inets and cidrs.
const SEGMENTS: &[&str] = &[
    "SELECT * FROM netc ORDER BY k",
    "SELECT k, i FROM netc ORDER BY i, k",
    "SELECT k FROM netc WHERE i = '1.2.3.4' OR c = '10/8' ORDER BY k",
    "SELECT k FROM netc WHERE c > '1.2.3.0/24' AND i < '::1' ORDER BY k",
    "SELECT k FROM netc WHERE '1.2.3.4/24' = ANY(ia) ORDER BY k",
    "SELECT k, i::text, c::text, ia::text, ca FROM netc ORDER BY k",
    "SELECT k FROM netc WHERE i << '1.2.3.0/24' OR c >>= '10.1.2.3' OR c && '::1' ORDER BY k",
    "SELECT k, i + 1, ~c, c | '0.0.0.255', i - '0.0.0.0' FROM netc WHERE k IN (1, 6, 7, 9) \
     ORDER BY k",
    "SELECT k, abbrev(c), network(i), set_masklen(i, 8), broadcast(c), family(i), host(i) \
     FROM netc ORDER BY k",
    "SELECT family(i), min(i), max(c), count(*) FROM netc GROUP BY family(i) ORDER BY 1",
    "SELECT k FROM netc WHERE family(i) = 4 AND masklen(i) < 32 ORDER BY k",
];

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE net ({COLUMNS}); CREATE TABLE netc ({COLUMNS}) WITH (storage = 'columnstore'); \
         CREATE TABLE netd (k int PRIMARY KEY, i inet DEFAULT '10.1.2.3/8', c cidr DEFAULT '10.1'); \
         INSERT INTO netd (k) VALUES (1)"
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS inet_oracle CASCADE; CREATE SCHEMA inet_oracle; \
                 SET search_path = inet_oracle; \
                 {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = inet_oracle").await?;
        let mut strata = answered(&strata_client, STATEMENTS, true).await;
        let mut postgres = answered(&oracle, STATEMENTS, true).await;
        strata.extend(copies(&strata_client).await?);
        postgres.extend(copies(&oracle).await?);
        for sql in PUSHED {
            let plan = explain(ctx, sql).await?;
            ensure!(
                plan.contains("pushed= WHERE"),
                "not run on the leaves: {sql}\n{plan}"
            );
        }
        strata.extend(answered(&strata_client, PUSHED, true).await);
        postgres.extend(answered(&oracle, PUSHED, true).await);
        wait_flushed(ctx, "netc").await?;
        strata.extend(answered(&strata_client, SEGMENTS, true).await);
        postgres.extend(answered(&oracle, SEGMENTS, true).await);
        strata.extend(binary(&strata_client).await?);
        postgres.extend(binary(&oracle).await?);
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "inet and cidr are read, written, cast, compared and sorted as Postgres's: inet_in's and \
         cidr_in's inputs and refusals, their text, network_cmp's order, casts to and from each \
         other and the strings, common types, arrays and ANY, COPY in and out, segment reads, \
         binary rows and parameters, the operators << <<= >> >>= && ~ & | + - and network.c's \
         functions, min and max, with their refusals, rowstore filters run on the leaves",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA inet_oracle CASCADE")
        .await;
    exec(&ctx.agg, "DROP TABLE net; DROP TABLE netc; DROP TABLE netd").await?;
    Ok(())
}

/// COPY of inet and cidr columns in and out, in text, csv and binary: their inputs' forms, and
/// the rows ON_ERROR ignore skips (a cidr's host bits among them).
async fn copies(client: &Client) -> Result<Vec<String>> {
    let text = "30\t1.2.3.4/24\t10.1\t{::1,1.2.3.4}\t\\N\n31\t\\N\t::/0\t\\N\t{10/8}\n";
    let csv = "32,::ffff:1.2.3.4,2001:db8::/32,{},\n";
    let skipped = "33,x,,,\n34,1.2.3.4,,,\n35,,1.2.3.4/24,,\n36,,,{1.2.3.4/33},\n";
    let mut seen = Vec::new();
    for (sql, data) in [
        ("COPY net FROM STDIN", text),
        ("COPY net FROM STDIN WITH (FORMAT csv)", csv),
        (
            "COPY net FROM STDIN WITH (FORMAT csv, ON_ERROR ignore)",
            skipped,
        ),
    ] {
        seen.push(format!(
            "{sql}: {}",
            copy_in(client, sql, data.as_bytes())
                .await
                .with_context(|| sql.to_owned())?
        ));
    }
    for format in ["text", "csv", "binary"] {
        let sql = format!(
            "COPY (SELECT * FROM net WHERE k >= 30 ORDER BY k) TO STDOUT (FORMAT {format})"
        );
        let out = copy_out(client, &sql).await.with_context(|| sql.clone())?;
        seen.push(format!(
            "{sql}: {}",
            String::from_utf8_lossy(&out).escape_debug()
        ));
    }
    // Binary in: the rows binary COPY TO wrote, read back as network_recv reads them.
    let binary = copy_out(
        client,
        "COPY (SELECT k + 10, i, c, ia, ca FROM net WHERE k >= 30 ORDER BY k) TO STDOUT (FORMAT binary)",
    )
    .await?;
    let sql = "COPY net FROM STDIN (FORMAT binary)";
    let copied = copy_in(client, sql, &binary).await.context(sql)?;
    seen.push(format!("{sql}: {copied}"));
    seen.push(format!(
        "{:?}",
        rows(client, "SELECT * FROM net WHERE k >= 40 ORDER BY k").await?
    ));
    Ok(seen)
}

/// An inet or cidr as clients send and read it in binary: network_send's family, bits, is_cidr,
/// length and address bytes.
#[derive(Debug, PartialEq)]
pub(crate) struct RawNet(pub(crate) Vec<u8>);

impl ToSql for RawNet {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        [Type::INET, Type::CIDR].contains(ty)
    }

    to_sql_checked!();
}

impl<'a> FromSql<'a> for RawNet {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        [Type::INET, Type::CIDR].contains(ty)
    }
}

/// The columnstore copy's rows and parameters in binary, as drivers read them, with the types
/// the client is told; and network_recv's refusals of bad values.
async fn binary(client: &Client) -> Result<Vec<String>> {
    let mut seen = Vec::new();
    for row in client
        .query("SELECT k, i, c, ia, ca FROM netc ORDER BY k", &[])
        .await
        .context("binary rows")?
    {
        let types: Vec<&str> = row.columns().iter().map(|c| c.type_().name()).collect();
        seen.push(format!(
            "{types:?} {} {:?} {:?} {:?} {:?}",
            row.try_get::<_, i32>(0)?,
            row.try_get::<_, Option<RawNet>>(1)?,
            row.try_get::<_, Option<RawNet>>(2)?,
            row.try_get::<_, Option<Vec<Option<RawNet>>>>(3)?,
            row.try_get::<_, Option<Vec<Option<RawNet>>>>(4)?,
        ));
    }
    let v4 = || RawNet(vec![2, 32, 0, 4, 1, 2, 3, 4]);
    let net = || RawNet(vec![2, 8, 1, 4, 10, 0, 0, 0]);
    let v6 = || {
        let mut raw = vec![3, 64, 0, 16, 0x20, 1, 0x0d, 0xb8];
        raw.extend([0; 11]);
        raw.push(1);
        RawNet(raw)
    };
    let row = client
        .query_one(
            "SELECT $1::inet, $2::cidr, $3::inet, $4::inet[], $5::cidr[], $1::inet::text, \
             $2::cidr::inet",
            &[&v4(), &net(), &v6(), &vec![v4(), v6()], &vec![net()]],
        )
        .await
        .context("binary parameters")?;
    seen.push(format!(
        "{:?} {:?} {:?} {:?} {:?} {:?} {:?}",
        row.try_get::<_, RawNet>(0)?,
        row.try_get::<_, RawNet>(1)?,
        row.try_get::<_, RawNet>(2)?,
        row.try_get::<_, Vec<RawNet>>(3)?,
        row.try_get::<_, Vec<RawNet>>(4)?,
        row.try_get::<_, String>(5)?,
        row.try_get::<_, RawNet>(6)?,
    ));
    let found = client
        .query(
            "SELECT k FROM netc WHERE i = $1 OR c = $2 ORDER BY k",
            &[&v4(), &net()],
        )
        .await
        .context("binary keys")?;
    let keys = (found.iter())
        .map(|r| r.try_get::<_, i32>(0))
        .collect::<Result<Vec<_>, _>>()?;
    seen.push(format!("{keys:?}"));
    // An operator's parameters are inets, as the segments' readers get them.
    let found = client
        .query(
            "SELECT k, i + $3, $2 - c FROM netc WHERE c >>= $1 OR i << $2 ORDER BY k",
            &[&v4(), &net(), &1i64],
        )
        .await
        .context("binary operator parameters")?;
    for row in found {
        seen.push(format!(
            "{} {:?} {:?}",
            row.try_get::<_, i32>(0)?,
            row.try_get::<_, Option<RawNet>>(1)?,
            row.try_get::<_, Option<i64>>(2)?,
        ));
    }
    // network_recv's refusals: an unknown family, bits past the family's, a length not the
    // family's, a cidr's host bits, a short value, and bytes past the address.
    for (sql, raw) in [
        ("SELECT $1::inet", vec![9, 32, 0, 4, 1, 2, 3, 4]),
        ("SELECT $1::inet", vec![2, 33, 0, 4, 1, 2, 3, 4]),
        ("SELECT $1::inet", vec![2, 32, 0, 16, 1, 2, 3, 4]),
        ("SELECT $1::cidr", vec![2, 8, 1, 4, 10, 0, 0, 1]),
        ("SELECT $1::inet", vec![2, 32, 0, 4, 1, 2, 3]),
        ("SELECT $1::inet", vec![2, 32, 0, 4, 1, 2, 3, 4, 5]),
        ("SELECT $1::inet", vec![2, 24, 1, 4, 1, 2, 3, 4]),
    ] {
        let shown = format!("{raw:?}");
        seen.push(match client.query_one(sql, &[&RawNet(raw)]).await {
            Ok(row) => format!("{sql} of {shown}: {:?}", row.try_get::<_, RawNet>(0)?),
            Err(e) => format!(
                "{sql} of {shown}: {}",
                e.as_db_error().map_or(e.to_string(), |d| format!(
                    "{} {} {:?}",
                    d.code().code(),
                    d.message(),
                    d.detail()
                ))
            ),
        });
    }
    Ok(seen)
}
