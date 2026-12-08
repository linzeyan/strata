//! The built-in range types (6h-6f), part of T4: each statement runs on strata and on meta's
//! Postgres 17 and must answer alike: range_in's inputs and refusals, the canonical forms of the
//! discrete ranges, range_out's text in the session's DateStyle and TimeZone, range_cmp's order,
//! casts to and from the strings, arrays, COPY, binary rows and parameters, the constructors,
//! operators and functions, and the rowstore's and columnstore's reads of one table.

use anyhow::{Context, Result, ensure};
use tokio_postgres::Client;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;
use crate::sql::{Ctx, answered, copy_in, copy_out, wait_flushed};

const COLUMNS: &str = "k int PRIMARY KEY, i int4range, b int8range, n numrange, d daterange, \
                       t tsrange, z tstzrange, ia int4range[], na numrange[], za tstzrange[]";

/// Written to the rowstore and copied to the columnstore, then read from both.
const STATEMENTS: &[&str] = &[
    "INSERT INTO rng VALUES \
     (1, '[1,5]', '(1,5)', '[1.50,2.0]', '[2020-01-01,2020-01-05]', \
      '[2020-01-01 10:00, 2020-01-02)', '[2020-01-01 10:00+02, 2020-01-02)', \
      '{\"[1,2]\",empty}', '{\"(1.5,)\"}', '{\"[2020-01-01 10:00+02,)\"}'), \
     (2, 'empty', '(,)', '(,1.5]', '(2020-01-01,infinity]', '(,)', 'empty', '{}', '{}', '{}'), \
     (3, '(,2)', '[-9223372036854775807,0)', '[NaN,NaN]', '[-infinity,2020-01-01)', \
      '[2020-01-01,)', '(,2020-06-01 12:00:00.5+00]', NULL, NULL, NULL), \
     (4, NULL, NULL, NULL, NULL, NULL, NULL, '{NULL}', '{NULL,empty}', '{empty}'), \
     (5, '[1,3)', '[1,3)', '(1,2]', '[2020-01-01,2020-01-02)', '(2020-01-01,2020-01-01 00:00:01)', \
      '[2020-01-01 00:00+00,2020-01-01 00:00+00]', '{\"(,)\"}', '{\"[1,2)\"}', NULL), \
     (6, '[1,)', '[0,1)', '[1.0,2.00]', 'empty', 'empty', '(,)', NULL, NULL, NULL), \
     (7, '[3,4)', '(,0)', '[1,2)', '[2020-01-02,)', '(,2020-01-01)', \
      '(\"2019-12-31 19:00:00-05\",)', NULL, NULL, NULL)",
    "INSERT INTO rngc SELECT * FROM rng",
    "SELECT * FROM rng ORDER BY k",
    "SELECT k, i FROM rng ORDER BY i, k",
    "SELECT k, b FROM rng ORDER BY b DESC, k",
    "SELECT k, n FROM rng ORDER BY n, k",
    "SELECT k, d FROM rng ORDER BY d NULLS FIRST, k",
    "SELECT k, t FROM rng ORDER BY t, k",
    "SELECT k, z FROM rng ORDER BY z, k",
    "SELECT k FROM rng WHERE i = '[1,6)' OR i = '[1,3]' ORDER BY k",
    "SELECT k FROM rng WHERE n = '[1,2]' ORDER BY k",
    "SELECT k FROM rng WHERE i > '[1,3)' ORDER BY k",
    "SELECT k FROM rng WHERE z <= '[2020-01-01 00:00+00,2020-01-01 00:00+00]' ORDER BY k",
    "SELECT k FROM rng WHERE i IN ('empty', '(,1]', '[3,3]') ORDER BY k",
    "SELECT k FROM rng WHERE i BETWEEN '[1,2)' AND '[2,2]' ORDER BY k",
    "SELECT k FROM rng WHERE i = 'x'",
    "SELECT k FROM rng WHERE i = '[1,3)'::text",
    "SELECT n, count(*) FROM rng GROUP BY n ORDER BY n",
    "SELECT count(DISTINCT n), count(DISTINCT i), count(z) FROM rng",
    "SELECT DISTINCT n FROM rng ORDER BY n",
    "SELECT a.k, b.k FROM rng a JOIN rng b ON a.n = b.n WHERE a.k < b.k ORDER BY 1, 2",
    "SELECT k, pg_typeof(i), pg_typeof(b), pg_typeof(n), pg_typeof(d), pg_typeof(t), \
     pg_typeof(z), pg_typeof(ia), pg_typeof(na), pg_typeof(za), ia[1], na[2], \
     array_length(ia, 1), ia::text, na::text[], array_to_string(za, ';') FROM rng \
     WHERE k IN (1, 4, 5) ORDER BY k",
    "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
     WHERE attrelid = 'rng'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT k, i::text, d::text, z::text, i::varchar(3), z || 'x', 'x' || d, \
     format('%s %s', t, n), concat(i, '|', z) FROM rng ORDER BY k",
    "SELECT * FROM rngd",
    // range_in: the discrete types' canonical forms, quotes and escapes, whitespace.
    "SELECT '[1,5]'::int4range, '(1,5)'::int4range, '(1,2)'::int4range, '[,5]'::int4range, \
     '(,)'::int4range, ' empty '::int4range, 'EMPTY'::int4range, '[ 1 , 5 ]'::int4range, \
     '[1,\"2147483647\")'::int4range, '[\"1\",\\2)'::int4range",
    "SELECT '[1.50,2.0]'::numrange, '(\"1.5\",)'::numrange, numrange(1.5, 1.5), \
     numrange(1.5, 1.5, '[]'), numrange('NaN', 'NaN', '[]'), numrange(1, 'NaN'), \
     numrange('-Infinity', 'Infinity'), '[1e3,2E-2]'::numrange",
    "SELECT '[2020-01-01,2020-01-05]'::daterange, daterange('2020-01-01', 'infinity', '(]'), \
     daterange('-infinity', '2020-01-01'), '[2020-01-01 10:00, 2020-01-02)'::tsrange, \
     '[2020-01-01 10:00+02, 2020-01-02)'::tstzrange",
    "SELECT int4range(NULL, NULL), int4range(NULL, 5, '[]'), int8range(1, 9223372036854775806, '[]'), \
     int4range(1, 5, '()'), int8range(5, 5, '[]'), tsrange('2020-01-01', '2020-01-02', '(]'), \
     tstzrange('2020-01-01', NULL)",
    "SELECT '[1.5,1.5)'::numrange, '(1.5,1.5]'::numrange, numrange(1.5, 1.5, '()'), \
     '[1.5,1.5]'::numrange, '[1,1)'::int4range, int4range(1, 1, '(]'), \
     daterange('2020-01-01', '2020-01-01'), '[2020-01-01,2020-01-01)'::tsrange, \
     '[infinity,infinity]'::daterange, daterange('-infinity', '-infinity', '[]'), \
     daterange('infinity', 'infinity'), isempty('[infinity,infinity]'::daterange)",
    "SELECT '[2,1]'::int4range",
    "SELECT 'x'::int4range",
    "SELECT '[1,2'::int4range",
    "SELECT '[1 2]'::int4range",
    "SELECT '[1,2,3]'::int4range",
    "SELECT '[1,2]x'::int4range",
    "SELECT 'emptyx'::int4range",
    "SELECT '[x,2]'::int4range",
    "SELECT '[\"a\"\"b\",)'::int4range",
    "SELECT '[1,2147483647]'::int4range",
    "SELECT int8range(1, 9223372036854775807, '[]')",
    "SELECT '[5874897-12-31,5874897-12-31]'::daterange",
    "SELECT '[2020-13-01,)'::daterange",
    "SELECT '[1.5,x)'::numrange",
    "SELECT int4range(1, 2, 'x')",
    "SELECT int4range(3, 1)",
    // Comparisons in range_cmp's order.
    "SELECT '[1,2)'::int4range < '[1,3)', '(,2)'::int4range < '[1,3)', \
     'empty'::int4range < '(,1)', numrange(1.5, 2) = numrange(1.50, 2), \
     numrange(1, 2, '[]') < numrange(1, 2, '[)'), '[1,2)'::int4range <> '[1,2]', \
     '[1,2)'::int4range IN ('[1,2)', '[1,3)'), '[1,2)'::int4range >= '[1,2)'",
    "SELECT r FROM (VALUES ('[3,4)'::int4range), ('empty'), ('(,2)'), ('[1,)'), ('[1,2)'), \
     (NULL)) v(r) ORDER BY r",
    "SELECT r FROM (VALUES (numrange(1, 2, '[]')), (numrange(1, 2, '(]')), (numrange(1, 2, '()')), \
     (numrange(1, 2)), (numrange(1, NULL)), (numrange(NULL, 1))) v(r) ORDER BY r DESC",
    "SELECT greatest('[1,2)'::int4range, '[0,5)'), least('[1,2)'::int4range, 'empty'), \
     nullif('[1,2]'::int4range, '[1,3)')",
    // The operators and functions (rangetypes.c's).
    "SELECT k, i @> 3, i @> '[2,3)', i <@ '[0,10)', 3 <@ i, i && '[4,8)', i << '[6,7)', \
     i >> '[-5,-1)', i &< '[0,5)', i &> '[1,2)', i -|- '[5,9)', n @> 1.5, d @> '2020-01-03'::date, \
     z && tstzrange('2020-01-01 12:00+00', '2020-01-01 13:00+00'), t @> '2020-01-01'::timestamp \
     FROM rng ORDER BY k",
    "SELECT k, i * '[2,4)', i - '[4,9)', n * '(1,3)', d * '[2020-01-03,2020-03-01)', \
     z - '[2020-01-01 12:00+00,)', range_merge(i, '[10,12)'), range_merge(b, '[7,8)') \
     FROM rng ORDER BY k",
    "SELECT k, lower(i), upper(i), isempty(i), lower_inc(n), upper_inc(n), lower_inf(d), \
     upper_inf(d), lower(b), upper(n), lower(d), upper(t), lower(z), pg_typeof(lower(n)), \
     pg_typeof(upper(z)) FROM rng ORDER BY k",
    "SELECT k FROM rng WHERE i @> 2 OR n && '[1.9,2]' OR z -|- '[2020-01-01 00:00+00,2020-01-01 00:00+00]' \
     ORDER BY k",
    "SELECT k + 0 FROM rng WHERE i + '[0,3)' = '[0,6)'",
    "SELECT '[1,2)' && '[1,3)'",
    "SELECT '[1,2)' -|- '[2,3)'",
    "SELECT '[1,2)' @> 1",
    "SELECT 1 <@ '[1,2)'",
    "SELECT range_merge('[1,2)', '[3,4)')",
    "SELECT '[1,5)'::int4range + '[3,7)', '[1,5)'::int4range * '[3,7)', '[1,5)'::int4range - '[3,7)', \
     '[1,5)'::int4range - 'empty', 'empty'::int4range + '[1,2)', '[1,3)'::int4range -|- '[3,5)', \
     '[1,3]'::numrange -|- '(3,5)', '[1,3)'::numrange -|- '(3,5)', '(,5)'::int4range << '[5,)', \
     '[1,5)'::int4range @> NULL, NULL::int4range && '[1,2)', 'empty'::int4range <@ '[1,2)'",
    "SELECT lower('[1,5)'::int4range), upper('(,5)'::int4range), lower('empty'::int4range), \
     isempty('empty'::int4range), lower('ABC'), upper('abc'::text), \
     range_merge('empty'::int4range, 'empty'), range_contains('[1,5)'::int4range, '[2,3)'), \
     range_contains_elem('[1,5)'::int4range, 2), range_union('[1,2)'::int4range, '[2,3)')",
    "SELECT daterange('2020-01-01', 'infinity') @> 'infinity'::date, \
     daterange('2020-01-01', 'infinity', '[]') @> 'infinity'::date, \
     tstzrange('2020-01-01', '2020-01-02') @> '2020-01-01 12:00'::timestamptz",
    "SELECT '[1,5)'::int4range + '[7,8)'",
    "SELECT '[1,10)'::int4range - '[3,4)'",
    "SELECT '[1,5)'::int4range @> '3'",
    "SELECT '[1,5)'::int4range @> 3::int8",
    "SELECT numrange(1, 5) @> 3",
    "SELECT '[1,5)'::int4range && '[1,5)'::int8range",
    "SELECT tstzrange('2020-01-01', '2020-01-02') @> '2020-01-01 12:00'::timestamp",
    "SELECT int4range(1, 5, NULL)",
    "SELECT int4range(1.5, 3)",
    "SELECT lower(5)",
    // Casts and arrays.
    "SELECT pg_typeof('[1,2)'::int4range), pg_typeof('{\"[1,2)\"}'::int4range[]), \
     '{\"[1,2]\",empty,\"(,)\"}'::int4range[], ARRAY['[1,2)'::numrange, '(1.5,3]'], \
     '[1,2)'::int4range::text, ('[1,2)'::int4range)::varchar, '[1,2)'::text::int4range, \
     '[2020-01-01,2020-01-02]'::text::daterange, '{\"[1,2]\"}'::text::int4range[]",
    "SELECT '[1,2)'::int4range::int8range",
    "SELECT 5::int4range",
    "SELECT '[1,2)'::int4range = '[1,2)'::int8range",
    "SELECT length('[1,2)'::int4range)",
    "SELECT coalesce(NULL, '[1,2]'::int4range), pg_typeof(coalesce(NULL, '[1,2]'::int4range)), \
     CASE WHEN true THEN '[1,2]'::int4range ELSE '(1,4)' END",
    "SELECT '[1,2)'::int4range UNION SELECT '[1,2]' ORDER BY 1",
    // The session's DateStyle and TimeZone read and write the dated ranges.
    "SET TimeZone = 'America/New_York'",
    "SELECT k, d, t, z, za, z::text, d::text FROM rng ORDER BY k",
    "SELECT '[2020-01-01 10:00+02, 2020-01-02)'::tstzrange, tstzrange('2020-01-01', '2020-06-01')",
    "SET DateStyle = 'SQL, DMY'",
    "SELECT k, d, t, z, za FROM rng ORDER BY k",
    "SELECT '[2020-01-01 10:00+02, 2020-01-02)'::tstzrange, '[01/02/2020,)'::daterange, \
     '[01/02/2020 01:02:03.5,)'::tsrange",
    "SELECT k FROM rng WHERE d = '[02/01/2020,)' ORDER BY k",
    "RESET DateStyle",
    // The oracle's server zone is not strata's UTC.
    "SET TimeZone = 'UTC'",
];

const MULTI_COLUMNS: &str = "k int PRIMARY KEY, m int4multirange, n nummultirange, \
                             d datemultirange, z tstzmultirange, ma int4multirange[]";

/// The multiranges: multirange_in's inputs and refusals, the canonical forms, multirange_cmp's
/// order, the operators and functions of multiranges and of a multirange and a range.
const MULTIRANGES: &[&str] = &[
    "INSERT INTO mr VALUES (1, '{[1,3), [2,5), empty, [7,8]}', '{[1.5,2.5]}', \
     '{[2020-01-01,2020-01-05], [2020-02-01,)}', '{[2020-01-01 10:00+02,2020-01-02)}', \
     '{\"{[1,2)}\", \"{}\"}'), (2, '{}', '{(,)}', '{}', '{}', '{}'), \
     (3, '{(,3]}', NULL, '{[2020-01-03,2020-01-04)}', NULL, NULL), (4, NULL, NULL, NULL, NULL, '{NULL}')",
    "INSERT INTO mrc SELECT * FROM mr",
    "SELECT * FROM mr ORDER BY k",
    "SELECT k, m FROM mr ORDER BY m, k",
    "SELECT k FROM mr WHERE m = '{[1,5),[7,9)}' OR m < '{[0,1)}' ORDER BY k",
    "SELECT k FROM mr WHERE m && '[2,3)'::int4range OR n @> 2.0 OR d -|- daterange('2020-01-06', NULL) \
     ORDER BY k",
    "SELECT k FROM mr WHERE 8 <@ m AND m &< '{[0,100)}' AND m * '{[0,2)}' <> '{}' ORDER BY k",
    "SELECT k FROM mr WHERE z << '[2030-01-01 00:00+00,)'::tstzrange AND m + '{[4,7)}' >> '{(,0)}' \
     ORDER BY k",
    "SELECT m, count(*) FROM mr GROUP BY m ORDER BY m",
    "SELECT k, pg_typeof(m), pg_typeof(ma), m::text, d::text, z || 'x', ma[1] FROM mr ORDER BY k",
    "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
     WHERE attrelid = 'mr'::regclass AND attnum > 1 ORDER BY attnum",
    "SELECT k, m @> 2, m @> '[2,3)'::int4range, m @> '{[2,3)}', m && '[4,8)'::int4range, \
     m && '{[6,7)}', m << '{[20,21)}', m >> '[-5,-1)'::int4range, m &< '{[0,5)}', \
     m &> '[1,2)'::int4range, m -|- '{[9,10)}', '[2,3)'::int4range <@ m, 3 <@ m FROM mr ORDER BY k",
    "SELECT k, m + '{[4,12)}', m * '{[2,8)}', m - '{[2,3)}', d * '{[2020-01-02,2020-01-04)}', \
     lower(m), upper(m), isempty(m), lower_inc(m), upper_inc(m), lower_inf(m), upper_inf(m), \
     range_merge(m), upper(d) FROM mr ORDER BY k",
    "SELECT '{[1,3)'::int4multirange",
    "SELECT '[1,3)'::int4multirange",
    "SELECT '{[1,3)} x'::int4multirange",
    "SELECT '{[1,3),}'::int4multirange",
    "SELECT '{\"[1,3)\"}'::int4multirange",
    "SELECT '{[1,3) [4,5)}'::int4multirange",
    "SELECT '{[x,3)}'::int4multirange",
    "SELECT '{[3,1)}'::int4multirange",
    "SELECT int4multirange(), int4multirange('[1,2)'::int4range, '[2,3)'), \
     int4multirange(VARIADIC ARRAY['[1,2)'::int4range, '[5,6)']), pg_typeof(int4multirange()), \
     nummultirange(numrange(1, 2)), multirange('[1,2)'::int4range), multirange('empty'::int4range)",
    "SELECT int4multirange(NULL::int4range)",
    "SELECT '[1,2)'::int4range::int4multirange, '{[1,3),[5,7)}'::int4multirange::text, \
     '{[1,2)}'::text::int4multirange",
    "SELECT '{[1,3)}'::int4multirange + '[5,7)'::int4range",
    "SELECT '{[1,3)}'::int4multirange @> 2::int8",
    "SELECT '{[1,3)}'::int4multirange && '{[1,3)}'::int8multirange",
    "SELECT '{[1,3),[5,7)}'::int4multirange = '{[1,3),[5,7)}', \
     '{[1,3)}'::int4multirange < '{[1,3),[5,7)}', '{}'::int4multirange < '{[1,3)}', \
     '{[1,3)}'::int4multirange < '{[1,2)}', '{[1,10)}'::int4multirange - '{[2,3),[5,6)}'",
    // range_agg and range_intersect_agg.
    "SELECT range_agg(i), range_intersect_agg(i), range_agg(n), range_intersect_agg(d), \
     range_agg(z), pg_typeof(range_agg(i)), pg_typeof(range_intersect_agg(m)) \
     FROM rng, mr WHERE rng.k = mr.k",
    "SELECT k % 2, range_agg(m), range_intersect_agg(m), range_agg(DISTINCT m) FROM mr \
     GROUP BY k % 2 ORDER BY 1",
    "SELECT k, range_agg(i) OVER (ORDER BY k) FROM rng ORDER BY k",
    "SELECT range_agg(i ORDER BY k) FILTER (WHERE k < 3), range_agg(i) FROM rng WHERE false",
    "SELECT range_agg(k) FROM rng",
    "SELECT min(i) FROM rng",
    "SELECT max(m) FROM mr",
    "SET TimeZone = 'America/New_York'",
    "SELECT range_agg(z), range_intersect_agg(z) FROM rng",
    "SELECT k, d, z, z::text FROM mr ORDER BY k",
    "SET DateStyle = 'SQL, DMY'",
    "SELECT k, d, z FROM mr ORDER BY k",
    "RESET DateStyle",
    "SET TimeZone = 'UTC'",
];

/// Read again after the columnstore copy has flushed its rows into segments.
const SEGMENTS: &[&str] = &[
    "SELECT * FROM rngc ORDER BY k",
    "SELECT k, n FROM rngc ORDER BY n, k",
    "SELECT k FROM rngc WHERE i = '[1,6)' OR z = '[2020-01-01 00:00+00,2020-01-01 00:00+00]' \
     ORDER BY k",
    "SELECT n, count(*) FROM rngc GROUP BY n ORDER BY n",
    "SELECT k, i @> 3, i && '[4,8)', n * '(1,3)', lower(d), upper_inf(z) FROM rngc ORDER BY k",
    "SELECT k FROM rngc WHERE i @> 2 OR z && '[2020-01-01 12:00+00,2020-01-01 13:00+00)' ORDER BY k",
    "SELECT * FROM mrc ORDER BY k",
    "SELECT range_agg(i), range_intersect_agg(n), range_agg(z) FROM rngc",
    "SELECT range_agg(m), range_intersect_agg(m) FROM mrc",
    "SELECT k, m @> 2, m - '{[2,3)}', lower(d) FROM mrc ORDER BY m, k",
    "SELECT k FROM mrc WHERE m && '[2,3)'::int4range OR n @> 2.0 OR 3 <@ m ORDER BY k",
    "SELECT k FROM mrc WHERE m - '{[2,3)}' &> '{[0,1)}' ORDER BY k",
];

const OPERAND_COLUMNS: &str = "k int PRIMARY KEY, r numrange, i int4range, d daterange";

/// Ranges at each other's bounds, inclusive and exclusive, empty and unbounded: every pair of
/// them tells each operator's comparisons of bounds apart.
const OPERANDS: &str = "(1, '[1,3]', '[1,3]', '[2020-01-01,2020-01-03]'), \
     (2, '[1,3)', '[1,3)', '[2020-01-01,2020-01-03)'), (3, '(1,3]', '(1,3]', '(2020-01-01,2020-01-03]'), \
     (4, '(1,3)', '(1,3)', '(2020-01-01,2020-01-03)'), (5, '[3,5]', '[3,5]', '[2020-01-03,2020-01-05]'), \
     (6, '(3,5)', '(3,5)', '(2020-01-03,2020-01-05)'), (7, '[0,1]', '[0,1]', '[2019-12-31,2020-01-01]'), \
     (8, '[1,1]', '[1,1]', '[2020-01-01,2020-01-01]'), (9, 'empty', 'empty', 'empty'), \
     (10, '(,3)', '(,3)', '(,2020-01-03)'), (11, '[3,)', '[3,)', '[2020-01-03,)'), \
     (12, '(,)', '(,)', '(,)'), (13, '[2,2.5]', '[4,6)', '[2020-01-04,infinity]'), \
     (14, '[2.5,3]', '[6,7]', '[infinity,infinity]'), (15, NULL, NULL, '(-infinity,2020-01-01]')";

/// Each operator of two ranges and of two multiranges between every pair of OPERANDS of `{t}`,
/// computed by strata (rowstore and columnstore alike); and each in a WHERE the leaves are sent.
fn operator_statements(t: &str) -> Vec<String> {
    let mut statements = Vec::new();
    for c in ["r", "i", "d"] {
        statements.push(format!(
            "SELECT a.k, b.k, a.{c} @> b.{c}, a.{c} <@ b.{c}, a.{c} && b.{c}, a.{c} << b.{c}, \
             a.{c} >> b.{c}, a.{c} &< b.{c}, a.{c} &> b.{c}, a.{c} -|- b.{c}, a.{c} * b.{c}, \
             range_merge(a.{c}, b.{c}) FROM {t} a, {t} b ORDER BY 1, 2"
        ));
        statements.push(format!(
            "SELECT a.k, b.k, multirange(a.{c}) - multirange(b.{c}), \
             multirange(a.{c}) + multirange(b.{c}), multirange(a.{c}) * multirange(b.{c}), \
             multirange(a.{c}) @> multirange(b.{c}), multirange(a.{c}) <@ multirange(b.{c}) \
             FROM {t} a, {t} b ORDER BY 1, 2"
        ));
    }
    // Containment of multiranges of several ranges: of each range of one, by some range of the
    // other.
    statements.push(format!(
        "SELECT a.k, b.k, nummultirange(a.r, '[10,11]') @> nummultirange(b.r, '[10,11)'), \
         nummultirange(a.r) @> nummultirange(b.r, '[30,31]'), \
         nummultirange(a.r, '[30,31]') <@ nummultirange(b.r), \
         nummultirange(b.r, '[20,21]') <@ nummultirange(a.r, '[20,21]'), \
         nummultirange(a.r, '[40,41]') - nummultirange(b.r) FROM {t} a, {t} b \
         WHERE a.r IS NOT NULL AND b.r IS NOT NULL ORDER BY 1, 2"
    ));
    // A NULL range is a NULL multirange of one, a member of several (22004).
    statements.push(format!(
        "SELECT k, int4multirange(i), int4multirange(i, '[1,2)') IS NULL FROM {t} WHERE k = 14"
    ));
    statements.push(format!(
        "SELECT k, int4multirange(i), int4multirange(i, '[1,2)') FROM {t} WHERE k = 15"
    ));
    for op in ["@>", "<@", "&&", "<<", ">>", "&<", "&>", "-|-"] {
        statements.push(format!(
            "SELECT k FROM {t} WHERE r {op} '[3,5]'::numrange OR i {op} '[3,5)'::int4range \
             ORDER BY k"
        ));
        statements.push(format!(
            "SELECT k FROM {t} WHERE d {op} '[2020-01-03,2020-01-05)'::daterange ORDER BY k"
        ));
    }
    statements
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    let tables = format!(
        "CREATE TABLE rng ({COLUMNS}); CREATE TABLE rngc ({COLUMNS}) WITH (storage = 'columnstore'); \
         CREATE TABLE rngd (k int PRIMARY KEY, i int4range DEFAULT '[1,5]', \
         d daterange DEFAULT '(2020-01-01,2020-02-01]'); \
         INSERT INTO rngd (k) VALUES (1); CREATE TABLE mr ({MULTI_COLUMNS}); \
         CREATE TABLE mrc ({MULTI_COLUMNS}) WITH (storage = 'columnstore'); \
         CREATE TABLE rop ({OPERAND_COLUMNS}); \
         CREATE TABLE ropc ({OPERAND_COLUMNS}) WITH (storage = 'columnstore'); \
         INSERT INTO rop VALUES {OPERANDS}; INSERT INTO ropc VALUES {OPERANDS}"
    );
    exec(&ctx.agg, &tables).await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS range_oracle CASCADE; CREATE SCHEMA range_oracle; \
                 SET search_path = range_oracle; \
                 {}; RESET search_path",
                tables.replace(" WITH (storage = 'columnstore')", "")
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(
            &oracle,
            "SET search_path = range_oracle; SET TimeZone = 'UTC'",
        )
        .await?;
        let mut strata = answered(&strata_client, STATEMENTS, true).await;
        let mut postgres = answered(&oracle, STATEMENTS, true).await;
        strata.extend(answered(&strata_client, MULTIRANGES, true).await);
        postgres.extend(answered(&oracle, MULTIRANGES, true).await);
        strata.extend(copies(&strata_client).await?);
        postgres.extend(copies(&oracle).await?);
        wait_flushed(ctx, "rngc").await?;
        wait_flushed(ctx, "mrc").await?;
        wait_flushed(ctx, "ropc").await?;
        strata.extend(answered(&strata_client, SEGMENTS, true).await);
        postgres.extend(answered(&oracle, SEGMENTS, true).await);
        for t in ["rop", "ropc"] {
            let statements = operator_statements(t);
            let statements: Vec<&str> = statements.iter().map(String::as_str).collect();
            strata.extend(answered(&strata_client, &statements, true).await);
            postgres.extend(answered(&oracle, &statements, true).await);
        }
        strata.extend(binary(&strata_client).await?);
        postgres.extend(binary(&oracle).await?);
        strata.extend(multi_wire(&strata_client).await?);
        postgres.extend(multi_wire(&oracle).await?);
        let differs: Vec<String> = (strata.iter().zip(&postgres))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
            .collect();
        ensure!(differs.is_empty(), "{}", differs.join("\n"));
        Ok(())
    }
    .await;
    report.check(
        "the built-in ranges are read, written, cast, compared and sorted as Postgres's: \
         range_in's inputs and refusals, the discrete ranges' canonical forms, range_out's text \
         in the session's DateStyle and TimeZone, range_cmp's order, casts to and from the \
         strings, arrays, COPY in and out, segment reads, binary rows and parameters; the \
         constructors, operators and functions; the multiranges likewise",
        result,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA range_oracle CASCADE")
        .await;
    exec(
        &ctx.agg,
        "DROP TABLE rng; DROP TABLE rngc; DROP TABLE rngd; DROP TABLE mr; DROP TABLE mrc; \
         DROP TABLE rop; DROP TABLE ropc",
    )
    .await?;
    Ok(())
}

/// COPY of range columns in and out, in text, csv and binary, and the rows ON_ERROR ignore skips.
async fn copies(client: &Client) -> Result<Vec<String>> {
    let text = "30\t[1,5]\t\\N\t(1.5,2]\t[2020-01-01,2020-01-03]\t\\N\t[2020-01-01 10:00+02,)\t\
                {\"[1,2]\"}\t\\N\t\\N\n31\tempty\t(,)\t\\N\t\\N\t(,2020-01-01)\t\\N\t\\N\t{}\t\\N\n";
    let csv = "32,\"[3,4]\",,,,,,,,\n";
    let skipped = "33,x,,,,,,,,\n34,\"[2,1]\",,,,,,,,\n35,,,,\"[2020-01-01,)\",,,,,\n";
    let mut seen = Vec::new();
    for (sql, data) in [
        ("COPY rng FROM STDIN", text),
        ("COPY rng FROM STDIN WITH (FORMAT csv)", csv),
        (
            "COPY rng FROM STDIN WITH (FORMAT csv, ON_ERROR ignore)",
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
            "COPY (SELECT * FROM rng WHERE k >= 30 ORDER BY k) TO STDOUT (FORMAT {format})"
        );
        let out = copy_out(client, &sql).await.with_context(|| sql.clone())?;
        seen.push(format!(
            "{sql}: {}",
            String::from_utf8_lossy(&out).escape_debug()
        ));
    }
    // Binary in: the rows binary COPY TO wrote, read back as range_recv reads them.
    let binary = copy_out(
        client,
        "COPY (SELECT k + 10, i, b, n, d, t, z, ia, na, za FROM rng WHERE k >= 30 ORDER BY k) \
         TO STDOUT (FORMAT binary)",
    )
    .await?;
    let sql = "COPY rng FROM STDIN (FORMAT binary)";
    let copied = copy_in(client, sql, &binary).await.context(sql)?;
    seen.push(format!("{sql}: {copied}"));
    seen.push(format!(
        "{:?}",
        rows(client, "SELECT * FROM rng WHERE k >= 40 ORDER BY k").await?
    ));
    Ok(seen)
}

/// The multiranges over the wire: COPY in text and binary, binary rows of the columnstore copy,
/// binary parameters, and multirange_recv's refusals.
async fn multi_wire(client: &Client) -> Result<Vec<String>> {
    let mut seen = Vec::new();
    let sql = "COPY mr FROM STDIN";
    let text = "30\t{[1,5], [3,9)}\t\\N\t{[2020-01-01,2020-01-03]}\t{[2020-01-01 10:00+02,)}\t\
                {\"{[1,2]}\"}\n31\t{}\t{(,)}\t\\N\t\\N\t\\N\n";
    seen.push(format!(
        "{sql}: {}",
        copy_in(client, sql, text.as_bytes()).await.context(sql)?
    ));
    let binary = copy_out(
        client,
        "COPY (SELECT k + 10, m, n, d, z, ma FROM mr WHERE k >= 30 ORDER BY k) \
         TO STDOUT (FORMAT binary)",
    )
    .await?;
    seen.push(format!("{binary:?}"));
    let sql = "COPY mr FROM STDIN (FORMAT binary)";
    seen.push(format!(
        "{sql}: {}",
        copy_in(client, sql, &binary).await.context(sql)?
    ));
    for format in ["text", "csv"] {
        let sql =
            format!("COPY (SELECT * FROM mr WHERE k >= 30 ORDER BY k) TO STDOUT (FORMAT {format})");
        let out = copy_out(client, &sql).await.with_context(|| sql.clone())?;
        seen.push(format!(
            "{sql}: {}",
            String::from_utf8_lossy(&out).escape_debug()
        ));
    }
    for row in client
        .query("SELECT k, m, n, d, z FROM mrc ORDER BY k", &[])
        .await
        .context("binary multirange rows")?
    {
        let types: Vec<&str> = row.columns().iter().map(|c| c.type_().name()).collect();
        let mut line = format!("{types:?} {}", row.try_get::<_, i32>(0)?);
        for i in 1..5 {
            line.push_str(&format!(" {:?}", row.try_get::<_, Option<RawRange>>(i)?));
        }
        seen.push(line);
    }
    // {[1,3),[5,7)} sent out of order and overlapping: multirange_recv canonicalizes it.
    let range = |l: u8, u: u8| {
        [vec![
            0, 0, 0, 17, 2, 0, 0, 0, 4, 0, 0, 0, l, 0, 0, 0, 4, 0, 0, 0, u,
        ]]
    };
    let mut raw = vec![0, 0, 0, 3];
    for r in [range(5, 7), range(1, 2), range(2, 3)] {
        raw.extend(r.concat());
    }
    let row = client
        .query_one(
            "SELECT $1::int4multirange, $1::int4multirange::text",
            &[&RawRange(raw)],
        )
        .await
        .context("binary multirange parameter")?;
    seen.push(format!(
        "{:?} {:?}",
        row.try_get::<_, RawRange>(0)?,
        row.try_get::<_, String>(1)?
    ));
    for raw in [vec![0, 0, 0, 1], vec![0, 0, 0, 1, 0, 0, 0, 1, 1, 0]] {
        seen.push(
            match client
                .query_one("SELECT $1::int4multirange", &[&RawRange(raw)])
                .await
            {
                Ok(row) => format!("{:?}", row.try_get::<_, RawRange>(0)?),
                Err(e) => match e.as_db_error() {
                    Some(db) => format!("{} {}", db.code().code(), db.message()),
                    None => format!("{e}"),
                },
            },
        );
    }
    Ok(seen)
}

/// A range as clients send and read it in binary: range_send's flags and bounds.
#[derive(Debug, PartialEq)]
struct RawRange(Vec<u8>);

fn is_range(ty: &Type) -> bool {
    [
        Type::INT4_RANGE,
        Type::INT8_RANGE,
        Type::NUM_RANGE,
        Type::DATE_RANGE,
        Type::TS_RANGE,
        Type::TSTZ_RANGE,
        Type::INT4MULTI_RANGE,
        Type::NUMMULTI_RANGE,
        Type::DATEMULTI_RANGE,
        Type::TSMULTI_RANGE,
        Type::TSTZMULTI_RANGE,
    ]
    .contains(ty)
}

impl ToSql for RawRange {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        is_range(ty)
    }

    to_sql_checked!();
}

impl<'a> FromSql<'a> for RawRange {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        is_range(ty)
    }
}

/// The columnstore copy's rows and parameters in binary, as drivers read them, with the types
/// the client is told; and range_recv's refusals of bad values.
async fn binary(client: &Client) -> Result<Vec<String>> {
    let mut seen = Vec::new();
    for row in client
        .query(
            "SELECT k, i, b, n, d, t, z, ia, za FROM rngc ORDER BY k",
            &[],
        )
        .await
        .context("binary rows")?
    {
        let types: Vec<&str> = row.columns().iter().map(|c| c.type_().name()).collect();
        let mut line = format!("{types:?} {}", row.try_get::<_, i32>(0)?);
        for i in 1..7 {
            line.push_str(&format!(" {:?}", row.try_get::<_, Option<RawRange>>(i)?));
        }
        for i in 7..9 {
            line.push_str(&format!(
                " {:?}",
                row.try_get::<_, Option<Vec<Option<RawRange>>>>(i)?
            ));
        }
        seen.push(line);
    }
    // [1,6): inclusive lower, both bounds of four bytes; (,6) of int8; empty.
    let int4 = || RawRange(vec![2, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 6]);
    let int8 = || RawRange(vec![0x08, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 6]);
    let empty = || RawRange(vec![1]);
    // (1,5]: canonicalized as range_recv makes it.
    let open = || RawRange(vec![4, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 5]);
    let row = client
        .query_one(
            "SELECT $1::int4range, $2::int8range, $3::int4range, $4::int4range, \
             $5::int4range[], $1::int4range::text, $4::int4range::text",
            &[&int4(), &int8(), &empty(), &open(), &vec![int4(), empty()]],
        )
        .await
        .context("binary parameters")?;
    seen.push(format!(
        "{:?} {:?} {:?} {:?} {:?} {:?} {:?}",
        row.try_get::<_, RawRange>(0)?,
        row.try_get::<_, RawRange>(1)?,
        row.try_get::<_, RawRange>(2)?,
        row.try_get::<_, RawRange>(3)?,
        row.try_get::<_, Vec<RawRange>>(4)?,
        row.try_get::<_, String>(5)?,
        row.try_get::<_, String>(6)?,
    ));
    let found = client
        .query(
            "SELECT k FROM rngc WHERE i = $1 OR i = $2 ORDER BY k",
            &[&int4(), &empty()],
        )
        .await
        .context("binary keys")?;
    let keys = (found.iter())
        .map(|r| r.try_get::<_, i32>(0))
        .collect::<Result<Vec<_>, _>>()?;
    seen.push(format!("{keys:?}"));
    // Text parameters, read as range_in reads them.
    let row = client
        .query_one("SELECT $1::text::int4range", &[&"(1,5]"])
        .await
        .context("text parameters")?;
    seen.push(format!("{:?}", row.try_get::<_, RawRange>(0)?));
    for (sql, raw) in [
        (
            "SELECT $1::int4range",
            RawRange(vec![2, 0, 0, 0, 4, 0, 0, 0]),
        ),
        (
            "SELECT $1::int4range",
            RawRange(vec![2, 0, 0, 0, 2, 0, 1, 0, 0, 0, 4, 0, 0, 0, 2]),
        ),
        (
            "SELECT $1::int4range",
            RawRange(vec![6, 0, 0, 0, 4, 0, 0, 0, 2, 0, 0, 0, 4, 0, 0, 0, 1]),
        ),
        ("SELECT $1::int4range", RawRange(vec![1, 0])),
        // A bound of five bytes, of which int4recv reads four.
        (
            "SELECT $1::int4range",
            RawRange(vec![2, 0, 0, 0, 5, 0, 0, 0, 1, 9, 0, 0, 0, 4, 0, 0, 0, 6]),
        ),
    ] {
        seen.push(match client.query_one(sql, &[&raw]).await {
            Ok(row) => format!("{:?}", row.try_get::<_, RawRange>(0)?),
            Err(e) => match e.as_db_error() {
                Some(db) => format!("{} {}", db.code().code(), db.message()),
                None => format!("{e}"),
            },
        });
    }
    Ok(seen)
}
