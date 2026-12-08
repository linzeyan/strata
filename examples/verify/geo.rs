//! The geometric types (6h-6g), part of T4: point, lseg, line, box, path, polygon and circle as
//! Postgres 17 reads, writes, stores and sends them, each statement answered alike by strata and
//! by meta's Postgres.

use anyhow::{Result, ensure};
use tokio_postgres::Client;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::common::*;
use crate::sql::{Ctx, answers, copy_fails, copy_in, copy_out, sqlstate, wait_flushed};

const COLUMNS: &str = "k int, p point DEFAULT '(7, 8)', l lseg, b box, n line, c circle, h path, \
                       y polygon, pa point[], ba box[], ca circle[], ya polygon[]";

/// geo_ops.c's input functions, each form they take and the ones they refuse (22P02, 22003, and
/// line_in's and circle_in's own 22P02s), their output, extra_float_digits, the comparisons,
/// orders and groupings Postgres lacks, casts by I/O, arrays (box's `;` delimiter), assignment,
/// CTAS, DEFAULTs and format_type.
const STATEMENTS: &[&str] = &[
    "INSERT INTO gr VALUES (1, '(1,2)', '[(1,2),(3,4)]', '(1,2),(3,4)', '{1,2,3}', '<(1,2),3>', '[(1,2),(3,4)]', '((1,2),(3,4))', '{\"(1,2)\",\"(3,4)\"}', '{(1,2),(3,4);(5,6),(7,8)}', '{\"<(0,0),1>\"}', '{\"((0,0),(1,1),(1,0))\"}')",
    "INSERT INTO gr VALUES (2, ' ( 1e300 , -0 ) ', '(0.1,0.2),(0.3,0.4)', '((0.1,0.2),(-3,-4))', '[(0,0),(1,1)]', '((0.5,1.5),0.25)', '(1,2),(3,4),(5,6)', '1,2,3,4,5,6', ARRAY['(5,6)'::point, NULL], ARRAY[box '(1,1),(0,0)'], NULL, '{}')",
    "INSERT INTO gr VALUES (3, 'NaN,Infinity', '1,2,3,4', '1,2,3,4', '{0,1,-0.5}', '1,2,3', '(1,2)', '(1,2)', '{}', '{}', '{}', NULL)",
    "INSERT INTO gr VALUES (4, '(0.30000000000000004,1.2345678901234567)', '[(0.1,0.30000000000000004),(1e-310,-inf)]', '(0.1,0.2),(0.30000000000000004,1e-310)', '{0.1,0.30000000000000004,-1e100}', '<(1,2),0.30000000000000004>', '[(0.30000000000000004,1)]', '((0.30000000000000004,1))', ARRAY['(0.30000000000000004,1)'::point], '{(0.30000000000000004,1),(0,0)}', '{\"<(1,2),0.1>\"}', NULL)",
    "INSERT INTO gr (k) VALUES (5)",
    "INSERT INTO gc SELECT * FROM gr",
    "SELECT * FROM gr ORDER BY k",
    "SELECT k, p::text, l::text, b::text, n::text, c::text, h::text, y::text, pa::text, ba::text, pa[1], ba[1], ya[1], pg_typeof(pa[1]), pg_typeof(ba), array_length(pa, 1) FROM gr ORDER BY k",
    "SELECT '(1,2)'::point, '1,2'::point, ' ( 1 , 2 ) '::point, '(1e3,-2.5e-3)'::point, '(NaN,Infinity)'::point, '(-inf,-0)'::point",
    "SELECT '(0.1,0.30000000000000004)'::point, '(1e15,1e16)'::point, '(1e-4,1e-5)'::point, '(123456789012345678,1.5)'::point",
    "SELECT '(1,2'::point",
    "SELECT '(1,2))'::point",
    "SELECT '1'::point",
    "SELECT '(1,2) x'::point",
    "SELECT '(1e400,2)'::point",
    "SELECT ''::point",
    "SELECT '(a,2)'::point",
    "SELECT point '(0x1p3, -0x.8)', box '(0x10,0x1p-2),(0,0)', circle '<(0,0),0x1p1>', line '{0x1,0x2,0x3}', '{\"(0x1p3,0X2)\"}'::point[]",
    "SELECT point '(0x1p-1075,0)'",
    "SELECT point '(0x1p99999,0)'",
    "SELECT point '(0x,1)'",
    "SELECT point '(0x1p,1)'",
    "SELECT '[(1,2),(3,4)]'::lseg, '(1,2),(3,4)'::lseg, '((1,2),(3,4))'::lseg, '1,2,3,4'::lseg",
    "SELECT '[(1,2),(3,4)'::lseg",
    "SELECT '(1,2),(3,4)'::box, '(3,4),(1,2)'::box, '(1,4),(3,2)'::box, '((1,2),(3,4))'::box, '1,2,3,4'::box",
    "SELECT '[(1,2),(3,4)]'::box",
    "SELECT '{1,2,3}'::line, '{0,1,0}'::line, '[(1,2),(3,4)]'::line, '(1,2),(3,4)'::line, '((1,2),(3,4))'::line, '[(1,2),(1,4)]'::line, '[(1,2),(3,2)]'::line",
    "SELECT '{0,0,1}'::line",
    "SELECT '[(1,2),(1,2)]'::line",
    "SELECT '{1,2}'::line",
    "SELECT '<(1,2),3>'::circle, '((1,2),3)'::circle, '(1,2),3'::circle, '1,2,3'::circle, ' < ( 1 , 2 ) , 3 > '::circle",
    "SELECT '<(1,2),-3>'::circle",
    "SELECT '<(1,2),3'::circle",
    "SELECT '(1,2),(3,4)'::path, '[(1,2),(3,4)]'::path, '((1,2),(3,4))'::path, '1,2,3,4'::path, '(1,2)'::path, '[(1,2)]'::path",
    "SELECT '[]'::path",
    "SELECT '((1,2),(3,4)),(5,6)'::path",
    "SELECT '(1,2),(3,4)'::polygon, '((1,2),(3,4))'::polygon, '1,2,3,4'::polygon, '(1,2)'::polygon, '((1,2),(3,4),(5,6))'::polygon",
    "SELECT '[(1,2),(3,4)]'::polygon",
    "SELECT ''::polygon",
    // Assigned: refused at the literal, as the planner reads it; the types Postgres does not
    // assign to a geometric column.
    "INSERT INTO gr (k, p) VALUES (9, '(1,2')",
    "INSERT INTO gr (k, b) VALUES (9, '(1,2)')",
    "INSERT INTO gr (k, n) VALUES (9, '{0,0,1}')",
    "INSERT INTO gr (k, c) VALUES (9, '<(1,2),-1>')",
    "INSERT INTO gr (k, pa) VALUES (9, '{(1,2)}')",
    "INSERT INTO gr (k, p) VALUES (9, 'abc'::text)",
    "INSERT INTO gr (k, p) VALUES (9, 'abc'::text::point)",
    "INSERT INTO gr (k, p) VALUES (9, box '(1,1),(0,0)')",
    "INSERT INTO gr (k, p) SELECT 9, b FROM gr WHERE k = 1",
    "UPDATE gr SET p = '(9,9)', c = '<(9,9),9>' WHERE k = 5",
    "UPDATE gr SET p = 'x' WHERE k = 5",
    "SELECT k, p, c FROM gr WHERE k = 5",
    "SELECT k, p::varchar(3), p::char(10), b::name, CAST(p AS text), b || 'x', 'p=' || p FROM gr WHERE k = 1",
    "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'gr'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT column_name, data_type, udt_name FROM information_schema.columns WHERE table_name = 'gr' ORDER BY ordinal_position",
    "SELECT pg_typeof(p), pg_typeof(pa), pg_typeof(b), pg_typeof(y), pg_typeof(NULL::line), pg_typeof('{}'::lseg[]) FROM gr WHERE k = 1",
    "SELECT format_type('point'::regtype, -1), format_type('polygon'::regtype, -1), format_type('box[]'::regtype, -1), 'lseg[]'::regtype::oid, '_circle'::regtype",
    "SELECT typname, typdelim, typcategory, typlen FROM pg_type WHERE typname IN ('point', 'box', 'lseg', 'line', 'circle', 'path', 'polygon') ORDER BY 1",
    // No btree or hash opclass: no equality, ordering or comparison of any of them.
    "SELECT p FROM gr GROUP BY p",
    "SELECT DISTINCT p FROM gr",
    "SELECT p FROM gr ORDER BY p",
    "SELECT b FROM gr GROUP BY b",
    "SELECT DISTINCT b FROM gr",
    "SELECT b FROM gr ORDER BY b",
    "SELECT l FROM gr ORDER BY l",
    "SELECT c FROM gr ORDER BY c",
    "SELECT h FROM gr ORDER BY h",
    "SELECT y FROM gr ORDER BY y",
    "SELECT n FROM gr ORDER BY n",
    "SELECT p FROM gr UNION SELECT p FROM gr",
    "SELECT p = p FROM gr",
    "SELECT p < p FROM gr",
    "SELECT y = y FROM gr",
    "SELECT max(p) FROM gr",
    "SELECT count(DISTINCT p) FROM gr",
    "SELECT p IN (p) FROM gr",
    "SELECT p FROM gr WHERE p = '(1,2)'",
    "SELECT p LIKE '(%' FROM gr",
    "SELECT pa FROM gr ORDER BY pa",
    "SELECT pa FROM gr GROUP BY pa",
    "SELECT pa = pa FROM gr",
    "SELECT ARRAY[p] = ARRAY[p] FROM gr",
    "SELECT '(1,2)' = ANY(pa) FROM gr",
    "SELECT k FROM gr WHERE b IS DISTINCT FROM NULL ORDER BY k",
    "SELECT k FROM gr WHERE p IS NULL",
    "SELECT count(p), count(*) FROM gr",
    "SELECT 'x'::text::point",
    "SELECT 5::point",
    "SELECT p::int FROM gr",
    "SELECT '(1,2)'::point(3)",
    "SELECT p::text::point, b::text::box, ya::text::polygon[] FROM gr WHERE k = 1",
    "SELECT p::text::box FROM gr WHERE k = 1",
    "SELECT '1,2'::point::text::point, point '(1,2)', box '(1,1),(0,0)', circle '1,2,3' IS NULL",
    // Arrays: array_out's quoting, box's `;`, more dimensions, the casts to and from text[].
    "SELECT ARRAY[p, p] FROM gr WHERE k = 1",
    "SELECT ARRAY[b, b], ARRAY[c], ARRAY[h], ARRAY[y], ARRAY[n], ARRAY[l] FROM gr WHERE k = 1",
    "SELECT '{\"(1,2)\",\"(3,4)\"}'::point[]",
    "SELECT '{(1,2),(3,4)}'::point[]",
    "SELECT '{(1,2),(3,4);(5,6),(7,8)}'::box[]",
    "SELECT '{\"(1,2),(3,4)\",\"(5,6),(7,8)\"}'::box[]",
    "SELECT '{\"(1,2)\",NULL,\"(3,4)\"}'::point[], '{{\"(1,2)\"},{\"(3,4)\"}}'::point[], '{(1,1),(0,0);(2,2),(1,1)}'::box[]",
    "SELECT '{{(1,1),(0,0)};{(2,2),(1,1)}}'::box[]",
    "SELECT ARRAY['(1,2)'::point]::text[], '{\"(1,2)\"}'::text[]::point[], ARRAY['<(1,2),3>'::circle]::text",
    "SELECT ARRAY[ARRAY['(1,2)'::point], ARRAY['(3,4)'::point]]",
    "SELECT pa || '(9,9)'::point, array_append(pa, '(8,8)'), array_length(ba, 1), cardinality(pa) FROM gr WHERE k = 1",
    "SELECT unnest(pa), unnest(ba) FROM gr WHERE k = 1",
    "SELECT string_agg(p::text, ';' ORDER BY k), array_agg(p ORDER BY k) FROM gr",
    "SELECT k, row(p, b), to_json(p), to_jsonb(b) FROM gr WHERE k = 1",
    // Common types: a literal read as the other item's type, other types refused.
    "SELECT coalesce(p, '(0,0)'), CASE WHEN k = 1 THEN p ELSE '(0,0)' END FROM gr ORDER BY k",
    "SELECT coalesce(p, '(x') FROM gr",
    "SELECT CASE WHEN true THEN p ELSE b END FROM gr",
    "SELECT p FROM gr UNION ALL SELECT b FROM gr",
    "SELECT pg_typeof(x), x FROM (SELECT p FROM gr WHERE k = 1 UNION ALL SELECT '(3,3)') s(x) ORDER BY x::text",
    "SELECT * FROM (VALUES ('(1,2)'::point), ('(3,4)')) v(x)",
    "SELECT * FROM (VALUES ('(1,2)'::point), ('(3,4')) v(x)",
    "SELECT * FROM (VALUES ('(1,2)'::point), (box '(1,1),(0,0)')) v(x)",
    "PREPARE gq(point, box) AS SELECT $1, $2, pg_typeof($1)",
    "EXECUTE gq('(1,2)', '(1,1),(2,2)')",
    "EXECUTE gq('(1,2', '(1,1),(2,2)')",
    "DEALLOCATE gq",
    "CREATE TABLE gt AS SELECT p, b, h, pa FROM gr",
    "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'gt'::regclass AND attnum > 0 ORDER BY attnum",
    "SELECT * FROM gt ORDER BY p::text",
    "DROP TABLE gt",
    // float8out's digits by extra_float_digits, in the aggregator's text, in COPY's and in the
    // leaves' (a WHERE sent to them, the fast path's select list).
    "SET extra_float_digits = 0",
    "SELECT * FROM gr ORDER BY k",
    "SELECT k FROM gr WHERE p::text = '(0.3,1)' OR l::text LIKE '[(0.1,0.3)%'",
    "SELECT k, p::text, (p[0])::text, ba::text FROM gr WHERE k = 4",
    "SELECT '(0.1,0.30000000000000004)'::point, '(0.1,0.30000000000000004)'::point::text, ARRAY['(0.1,0.30000000000000004)'::point], 0.30000000000000004::float8",
    "COPY (SELECT * FROM gr ORDER BY k) TO STDOUT",
    "SET extra_float_digits = -3",
    "SELECT * FROM gr ORDER BY k",
    "SELECT '(0.1,0.30000000000000004)'::point, '<(1.23456789012345,2),3.3333333333333>'::circle, 1.23456789012345::float8",
    "SET extra_float_digits = -15",
    "SELECT p, l, pa, ba, ya FROM gr ORDER BY k",
    "SET extra_float_digits = 3",
    "SELECT p, c, h FROM gr ORDER BY k",
    "RESET extra_float_digits",
];

/// The columnstore copy, read back from its segments.
const SEGMENTS: &[&str] = &[
    "SELECT * FROM gc ORDER BY k",
    "SELECT k, p::text, pa[2], ba[1], ya, pg_typeof(ca) FROM gc ORDER BY k",
    "SELECT k FROM gc WHERE p IS NULL",
    "SELECT k FROM gc WHERE h IS NOT NULL ORDER BY k",
    "SELECT p FROM gc ORDER BY p",
    "SET extra_float_digits = 0",
    "SELECT * FROM gc ORDER BY k",
    // The workers' filters in the session's digits.
    "SELECT k FROM gc WHERE (p[0])::text = '0.3' OR p::text = '(0.3,1)'",
    "SELECT count(*) FROM gc WHERE (b[0])::text = '(0.3,0.2)'",
    "COPY (SELECT * FROM gc ORDER BY k) TO STDOUT (FORMAT csv)",
    "RESET extra_float_digits",
];

const GO_COLUMNS: &str = "k int, p point, l lseg, n line, b box, h path, y polygon, c circle";

/// The rows the operators and functions are of, in go (a rowstore) and gs (a columnstore, read
/// from its segments).
const GO_ROWS: &[&str] = &[
    "INSERT INTO go VALUES (1, '(1,2)', '[(0,0),(3,4)]', '{1,-1,0}', '(2,2),(0,0)', '[(0,0),(1,1),(2,0)]', '((0,0),(1,1),(2,0))', '<(0,0),1>'), (2, '(0.5,0.5)', '[(1,1),(1,5)]', '{0,1,-2}', '(3,1),(1,-1)', '((0,0),(1,1),(2,0))', '((0,0),(0,3),(3,3),(3,0))', '<(2,2),1.5>'), (3, '(NaN,1)', '[(-1,2),(4,2)]', '{2,0,-3}', '(10,10),(5,6)', '[(5,5),(6,7)]', '((5,5),(6,7),(7,5))', '<(1,0),0.5>'), (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    "INSERT INTO gs SELECT * FROM go",
];

/// geo_ops.c's operators of each type, of columns and constants and of NULLs, with geo_decls.h's
/// fuzzy comparisons, NaN's and the errors float.h's checks raise; Postgres's resolution of them
/// with an unknown, NULL or parameter beside a geometric operand (the exact operator, a unique
/// candidate, not unique) and of the prefix operators; the functions by their SQL names, the
/// procs', the casts pg_cast has among the types (assignment ones in INSERT and UPDATE) and the
/// coercions of the functions named for the types. circle_poly's points under extra_float_digits
/// 0 but of 4 and 2 points: sin and cos are the platform's, which may differ from glibc's in the
/// last bit.
const OPERATIONS: &[&str] = &[
    "SELECT k, p + point '(1,1)', p - point '(1,1)', p * point '(0,1)', p / point '(2,0)', p <-> point '(0,0)', p << point '(1,1)', p >> point '(1,1)', p <^ point '(1,1)', p >^ point '(1,1)', p ?- point '(0,2)', p ?| point '(1,0)', p ~= point '(1,2.0000001)', p <> point '(1,2)' FROM go ORDER BY k",
    "SELECT k, p <-> l, p <-> n, p <-> b, p <-> h, p <-> y, p <-> c, p ## l, p ## n, p ## b, p <@ l, p <@ n, p <@ b, p <@ h, p <@ y, p <@ c FROM gs ORDER BY k",
    "SELECT k, l # lseg '[(0,4),(4,0)]', l ## lseg '[(5,5),(6,9)]', l ## b, l <-> lseg '[(5,5),(6,9)]', l <-> n, l <-> b, l <-> p, l < lseg '[(0,0),(1,1)]', l <= lseg '[(0,0),(1,1)]', l = lseg '[(0,0),(3,4)]', l <> lseg '[(0,0),(3,4)]', l > lseg '[(0,0),(1,1)]', l >= lseg '[(0,0),(1,1)]' FROM go ORDER BY k",
    "SELECT k, l <@ b, l <@ n, l ?# b, l ?# n, l ?# lseg '[(0,4),(4,0)]', l ?-| lseg '[(0,0),(-4,3)]', l ?|| lseg '[(1,1),(4,5)]', ?- l, ?| l, @-@ l, @@ l FROM gs ORDER BY k",
    "SELECT k, n # line '{1,1,-2}', n ## l, n <-> line '{1,-1,5}', n <-> l, n <-> p, n = line '{2,-2,0}', n ?# b, n ?# line '{1,1,0}', n ?-| line '{1,1,0}', n ?|| line '{2,-2,1}', ?- n, ?| n FROM go ORDER BY k",
    "SELECT k, b # box '(1,1),(0.5,0.5)', b && box '(1,1),(0.5,0.5)', b &< box '(1,1),(0,0)', b &<| box '(1,1),(0,0)', b &> box '(1,1),(0,0)', b * point '(2,1)', b + point '(1,1)', b - point '(1,1)', b / point '(2,1)', b < box '(1,1),(0,0)', b <-> box '(1,1),(0,0)', b <-> l, b <-> p FROM gs ORDER BY k",
    "SELECT k, b << box '(20,1),(15,0)', b <<| box '(1,20),(0,15)', b <= box '(1,1),(0,0)', b <@ box '(20,20),(-20,-20)', b <^ box '(1,20),(0,2)', b = box '(4,1),(0,0)', b > box '(1,1),(0,0)', b >= box '(2,2),(0,0)', b >> box '(-1,1),(-2,0)', b >^ box '(1,-1),(0,-2)', b ?# box '(1,1),(0,0)', b @> box '(1,1),(0.5,0.5)', b @> p, b |&> box '(1,1),(0,0)', b |>> box '(1,-2),(0,-3)', b ~= box '(2,2),(0,0)', @@ b FROM go ORDER BY k",
    "SELECT k, h * point '(2,0)', h + path '[(9,9)]', h + point '(1,1)', h - point '(1,1)', h / point '(2,0)', h < path '[(0,0),(1,1)]', h <-> path '[(5,5),(6,6)]', h <-> p, h <= path '[(0,0),(1,1)]', h = path '[(0,0),(1,1),(2,2)]', h > path '[(0,0),(1,1)]', h >= path '[(0,0),(1,1)]', h ?# path '[(0,1),(2,1)]', h @> point '(1,1)', # h, @-@ h FROM gs ORDER BY k",
    "SELECT k, y && polygon '((1,0),(1,5),(5,5))', y &< polygon '((0,0),(1,1),(2,0))', y &<| polygon '((0,0),(1,1),(2,0))', y &> polygon '((0,0),(1,1),(2,0))', y <-> c, y <-> p, y <-> polygon '((10,10),(11,11),(12,10))', y << polygon '((10,10),(11,11),(12,10))', y <<| polygon '((10,10),(11,11),(12,10))', y <@ polygon '((-1,-1),(-1,9),(9,9),(9,-1))', y >> polygon '((-5,0),(-4,1),(-3,0))', y @> point '(1,0.5)', y @> polygon '((0.5,0.1),(1,0.5),(1.5,0.1))', y |&> polygon '((0,0),(1,1),(2,0))', y |>> polygon '((0,-5),(1,-4),(2,-5))', y ~= polygon '((1,1),(2,0),(0,0))', # y, @@ y FROM go ORDER BY k",
    "SELECT k, c && circle '<(1,1),1>', c &< circle '<(1,1),1>', c &<| circle '<(1,1),1>', c &> circle '<(1,1),1>', c * point '(0,2)', c + point '(1,1)', c - point '(1,1)', c / point '(0,2)', c < circle '<(9,9),1>', c <-> circle '<(5,5),1>', c <-> p, c <-> y, c << circle '<(9,9),1>', c <<| circle '<(9,9),1>', c <= circle '<(9,9),1>', c <> circle '<(9,9),1>' FROM gs ORDER BY k",
    "SELECT k, c <@ circle '<(0,0),9>', c = circle '<(9,9),1>', c > circle '<(9,9),1>', c >= circle '<(9,9),1>', c >> circle '<(-9,0),1>', c @> circle '<(0,0),0.5>', c @> p, c |&> circle '<(1,1),1>', c |>> circle '<(0,-9),1>', c ~= circle '<(0,0),1>', @@ c FROM go ORDER BY k",
    "SELECT k, area(b), area(h), area(c), center(b), center(c), diameter(c), radius(c), height(b), width(b), diagonal(b), bound_box(b, box '(9,9),(8,8)'), isclosed(h), isopen(h), npoints(h), npoints(y), pclose(h), popen(h), length(l), length(h) FROM gs ORDER BY k",
    "SELECT k, ishorizontal(l), ishorizontal(n), ishorizontal(p, point '(5,2)'), isvertical(l), isvertical(n), isvertical(p, point '(1,5)'), isparallel(l, lseg '[(0,0),(6,8)]'), isparallel(n, line '{2,-2,1}'), isperp(l, lseg '[(0,0),(-4,3)]'), isperp(n, line '{1,1,0}'), slope(p, point '(0,0)') FROM go ORDER BY k",
    "SELECT k, box(p), box(p, point '(0,0)'), box(y), box(c), circle(b), circle(p, 2), circle(y), lseg(b), lseg(p, point '(0,0)'), line(p, point '(0,0)'), point(l), point(b), point(y), point(c), polygon(b), polygon(pclose(h)), path(y) FROM gs ORDER BY k",
    "SET extra_float_digits = 0",
    "SELECT k, polygon(c), polygon(3, c), c::polygon FROM go ORDER BY k",
    "RESET extra_float_digits",
    "SELECT polygon(4, circle '<(0,0),1>'), polygon(2, circle '<(1,1),2>')",
    "SELECT k, p::box, b::point, b::lseg, b::circle, b::polygon, h::polygon, y::point, y::box, y::circle, y::path, l::point, c::point, c::box FROM go WHERE k <> 1 ORDER BY k",
    "SELECT h::polygon FROM go WHERE k = 1",
    "SELECT p::lseg FROM go",
    "SELECT n::point FROM go",
    "SELECT b::path FROM go",
    "SELECT c::line FROM go",
    "INSERT INTO go (k, b) VALUES (10, point '(5,5)')",
    "INSERT INTO go (k, y) VALUES (11, path '((0,0),(1,1),(2,0))')",
    "INSERT INTO go (k, y) VALUES (12, box '(1,1),(0,0)')",
    "INSERT INTO go (k, h) VALUES (13, polygon '((0,0),(1,1),(2,0))')",
    "INSERT INTO go (k, p) VALUES (14, box '(1,1),(0,0)')",
    "INSERT INTO go (k, b) VALUES (15, circle '<(0,0),1>')",
    "INSERT INTO go (k, y) VALUES (16, path '[(0,0),(1,1)]')",
    "UPDATE go SET c = box '(1,1),(0,0)' WHERE k = 10",
    "SELECT k, b, y, h FROM go WHERE k >= 10 ORDER BY k",
    "SELECT box('(1,1),(0,0)'), point('(1,2)'), circle('<(1,1),2>'), path('[(0,0),(1,1)]'), polygon('((0,0),(1,1),(2,0))'), lseg('[(0,0),(1,1)]'), line('{1,2,3}'), point(NULL), box(NULL::box)",
    "SELECT box(b), point(p), polygon(y), box(b::text), point('(1,2)'::varchar), circle(c::text) FROM go WHERE k = 1",
    "SELECT box('(1,1)')",
    "SELECT point('x'::text)",
    "SELECT area('(1,1),(0,0)')",
    "SELECT area(NULL)",
    "SELECT point(1, 2), point(1.5, '2'), point(1::int2, 2::int8), point(NULL, 1), circle('(1,1)', 2), lseg('(0,0)', '(1,1)'), box('(0,0)', '(1,1)'), polygon(3, '<(0,0),1>') IS NOT NULL",
    "SELECT point_add(p, '(1,1)'), box_center(b), dist_pb(p, b), on_pb(p, b), pt_contained_circle(p, c), lseg_interpt(l, '[(0,4),(4,0)]'), poly_npoints(y) FROM go WHERE k = 1",
    "SELECT box_area(b) FROM go",
    "SELECT length(l), length(h), length('abc'), length(NULL::lseg), pg_typeof(length(l)), pg_typeof(length('abc')) FROM go WHERE k = 1",
    "SELECT pg_typeof(p <-> p), pg_typeof(p + p), pg_typeof(# h), pg_typeof(@@ b), pg_typeof(?- l), pg_typeof(area(b)), pg_typeof(npoints(h)), pg_typeof(box(p)), pg_typeof(b::polygon), pg_typeof(box(b)) FROM go WHERE k = 1",
    "SELECT p <-> '(1,1)', p ~= '(1,2)', b @> '(1,1)', '(0.5,0.5)' <@ b, b + '(1,1)', b * '(1,1)', '(0,0),(1,1)' <@ h, c @> '<(0,0),0.5>', y ~= '((0,0),(1,1),(2,0))', l # '[(0,4),(4,0)]', '(1,2)' ## l FROM go WHERE k = 1",
    "SELECT p <@ '(1,1),(0,0)' FROM go",
    "SELECT h <@ '(1,1),(0,0)' FROM go",
    "SELECT '(1,1),(0,0)' @> l FROM go",
    "SELECT p ## '[(0,0),(2,2)]' FROM go",
    "SELECT p <-> NULL FROM go",
    "SELECT '(1,1)' <-> '(2,2)'",
    "SELECT '(1,1)' ~= '(1,1)'",
    "SELECT b = '(1,1),(0,0)' FROM go WHERE k = 1",
    "SELECT p = '(1,1)' FROM go",
    "SELECT '(1,1)' = p FROM go",
    "SELECT p * 2 FROM go",
    "SELECT p + b FROM go",
    "SELECT 1 ~= 2",
    "SELECT 1 ~= '(1,1)'",
    "SELECT p || 'x', 'x' || b FROM go WHERE k = 1",
    "SELECT # h, # y FROM go WHERE k = 2",
    "SELECT # '((0,0),(1,1))'",
    "SELECT @@ NULL",
    "SELECT @@ 1",
    "SELECT ?- 1.5",
    "SELECT @-@ p FROM go",
    "SELECT ?| b FROM go",
    "SELECT k FROM go WHERE p <@ box '(1,1),(0,0)' ORDER BY k",
    "SELECT k FROM gs WHERE c && circle '<(0,0),0.5>' ORDER BY k",
    "SELECT k FROM go WHERE b = box '(1,2),(0,0)' ORDER BY k",
    "SELECT k FROM gs WHERE y @> point '(1,0.5)' AND p <-> point '(0,0)' < 3 ORDER BY k",
    "SELECT k, p FROM go WHERE p IS NOT NULL ORDER BY p <-> point '(0,0)' LIMIT 2",
    "SELECT count(*), sum(area(b)), max(p <-> point '(0,0)') FROM gs",
    "SELECT k, b # box '(20,20),(19,19)', l # lseg '[(9,9),(9,10)]', n # line '{2,-4,0}', p ## n FROM go WHERE k < 4 ORDER BY k",
    "SELECT polygon(1, c) FROM go WHERE k = 1",
    "SELECT polygon(3, circle '<(0,0),0>')",
    "SELECT polygon(100000000, circle '<(0,0),1>')",
    "SELECT polygon(200000000, circle '<(0,0),1>')",
    "SELECT polygon(h) FROM go WHERE k = 1",
    "SELECT p / point '(0,0)' FROM go WHERE k = 1",
    "SELECT point '(1e300,1e300)' * point '(1e300,1)'",
    "SELECT point '(1e308,1e308)' + point '(1e308,1)'",
    "SELECT point '(1e300,1e300)' <-> point '(-1e300,-1e300)'",
    "SELECT line(p, p) FROM go WHERE k = 1",
    "SELECT circle(point '(1,2)', -1), circle(point '(1,2)', 'NaN')",
    "SELECT point '(1,1)' ~= point '(1,1.000001)', point '(1,1)' ~= point '(1,1.0000011)', point '(NaN,1)' ~= point '(NaN,1)', box '(1,1),(0,0)' = box '(2,0.5),(0,0)', box '(1,1),(0,0)' ~= box '(1.0000001,1),(0,0)'",
    "SELECT point '(Infinity,1)' <-> point '(0,0)', point '(NaN,1)' <-> point '(0,0)', lseg '[(0,0),(NaN,1)]' # lseg '[(0,1),(1,0)]'",
    "SELECT point '(1,0)' << point '(1.0000001,0)', point '(1,0)' << point '(1.00001,0)', box '(1.0000001,1),(0,0)' &< box '(1,1),(0,0)', box '(1.00001,1),(0,0)' &< box '(1,1),(0,0)', circle '<(0,0),1>' <> circle '<(0,0),1.0000001>', circle '<(0,0),1>' <> circle '<(0,0),1.001>'",
    // pg_hypot's `1.0 + yx * yx` as gcc's fused multiply-add on meta's aarch64.
    "SELECT box '(10,10),(5,6)' <-> point '(0,0)'",
    // The ray of point_inside through a vertex (lseg_crossing's y of zero).
    "SELECT polygon '((0,0),(2,1),(0,2))' @> point '(1,1)', point '(1,1)' <@ polygon '((0,0),(2,1),(0,2))'",
    "SELECT path '(1,2,3,4)', path ' ( 1,2 , 3,4 ) ', path '(1,2,3,4,5,6)', path '(1,2)'",
    // path_in's own parenthesis, around what path_decode reads as an open path.
    "SELECT path '([1,2,3,4])'",
    "SELECT path '([(1,2)])'",
    "SELECT k, b::polygon @> p, p::box && b, b::box @> p FROM go ORDER BY k",
    "PREPARE gq1 AS SELECT k FROM go WHERE p ~= $1",
    "EXECUTE gq1('(1,2)')",
    "PREPARE gq2 AS SELECT $1::point <-> point '(0,0)'",
    "EXECUTE gq2('(3,4)')",
    "PREPARE gq3 AS SELECT area($1)",
    "PREPARE gq5 AS SELECT # $1",
    "DEALLOCATE gq1",
    "DEALLOCATE gq2",
    "PREPARE gq4 AS SELECT point($1, $2)",
    "EXECUTE gq4(1, 2.5)",
    "DEALLOCATE gq4",
];

/// The comparisons SQL writes as syntax, of the geometric operators Postgres resolves for them
/// (6h-6g-2): IN's `=` and NOT IN's `<>` (one item, and two or more as `= ANY` of their common
/// type), BETWEEN's `>=` and `<=` (NOT's `<` and `>`, SYMMETRIC), IS [NOT] DISTINCT FROM's,
/// NULLIF's and a simple CASE's `=`, ANY's and ALL's of arrays of any dimensions, empty and
/// NULL: box_eq compares areas, path_n_eq the numbers of points; and refused where a type lacks
/// the operator (point's `=`, box's `<>`, line's `<`) with Postgres's types and place, an
/// unknown CASE operand a text.
const COMPARISONS: &[&str] = &[
    "SELECT k, b IN (box '(4,1),(0,0)', '(1,1),(0,0)'), b IN ('(2,1),(0,-1)'), b IN (NULL, box '(9,9),(9,9)'), l IN ('[(0,0),(3,4)]', '[(3,4),(0,0)]'), l NOT IN ('[(0,0),(3,4)]', '[(1,1),(1,5)]'), l NOT IN ('[(0,0),(3,4)]'), c IN ('<(0,0),1.0000001>'), c NOT IN ('<(0,0),1>', '<(2,2),1.5>'), h IN ('[(9,9),(8,8),(7,7)]', '[(1,1),(2,2)]'), n IN ('{2,-2,0}'), '(4,1),(0,0)' IN (b, box '(9,9),(9,9)') FROM go ORDER BY k",
    "SELECT a.k, b.k FROM go a JOIN go b ON a.b IN (b.b) ORDER BY 1, 2",
    "SELECT k FROM gs WHERE b IN ('(4,1),(0,0)', '(1,1),(0,0)', '(100,0.5),(0,0)') ORDER BY k",
    "SELECT k FROM gs WHERE l NOT IN ('[(0,0),(3,4)]') ORDER BY k",
    "SELECT k, b BETWEEN '(1,1),(0,0)' AND '(3,3),(0,0)', b NOT BETWEEN '(1,1),(0,0)' AND '(3,3),(0,0)', b BETWEEN SYMMETRIC '(3,3),(0,0)' AND '(1,1),(0,0)', b NOT BETWEEN SYMMETRIC '(3,3),(0,0)' AND '(1,1),(0,0)', l BETWEEN '[(0,0),(1,1)]' AND '[(0,0),(9,9)]', c BETWEEN '<(0,0),1>' AND '<(0,0),1.5>', h BETWEEN '[(0,0)]' AND '[(0,0),(0,0),(0,0)]', '(2,2),(0,0)' BETWEEN b AND '(9,9),(0,0)' FROM go ORDER BY k",
    "SELECT k FROM gs WHERE c BETWEEN '<(0,0),1>' AND '<(0,0),1.5>' ORDER BY k",
    "SELECT k, b IS DISTINCT FROM '(4,1),(0,0)', b IS NOT DISTINCT FROM box '(2,2),(0,0)', l IS DISTINCT FROM l, n IS NOT DISTINCT FROM '{2,-2,0}', c IS DISTINCT FROM NULL::circle, '[(1,1),(1,5)]' IS NOT DISTINCT FROM l, h IS DISTINCT FROM '[(1,1),(2,2),(3,3)]' FROM go ORDER BY k",
    "SELECT a.k, b.k FROM gs a JOIN gs b ON a.l IS NOT DISTINCT FROM b.l ORDER BY 1, 2",
    "SELECT k, nullif(b, '(4,1),(0,0)'), nullif(l, '[(0,0),(3,4)]'), nullif(c, '<(2,2),1.5>'), nullif(n, '{2,-2,0}'), nullif(h, '((9,9),(9,9),(9,9))'), nullif('(4,1),(0,0)', b), pg_typeof(nullif('(4,1),(0,0)', b)), nullif(NULL, c) FROM go ORDER BY k",
    "SELECT k, CASE b WHEN '(1,1),(0,0)' THEN 'one' WHEN box '(4,1),(0,0)' THEN 'four' ELSE 'other' END, CASE l WHEN '[(0,0),(3,4)]' THEN 'l1' WHEN NULL THEN 'null' END, CASE c WHEN '<(5,5),1>' THEN 'r1' END, CASE n WHEN '{2,-2,0}' THEN 'n1' ELSE 'n' END, CASE h WHEN '[(1,1),(2,2),(3,3)]' THEN 3 END FROM gs ORDER BY k",
    "SELECT k, b = ANY (ARRAY[box '(4,1),(0,0)', '(9,9),(9,9)']), b = ANY ('{(1,1),(0,0);(1,2),(0,0)}'), c <> ALL ('{\"<(0,0),1>\"}'::circle[]) IS NULL, b < ALL (ARRAY[box '(9,9),(0,0)', NULL]), b >= ANY ('{}'::box[]), b <= ALL ('{}'::box[]), l = SOME ('{\"[(3,4),(0,0)]\"}'::lseg[]), l <> ALL ('{\"[(0,0),(3,4)]\",\"[(1,1),(1,5)]\"}'::lseg[]), c > ANY ('{\"<(0,0),0.5>\",\"<(0,0),2>\"}'::circle[]), h = ANY (ARRAY[h]), n = ANY (ARRAY['{2,-2,0}'::line]), '(4,1),(0,0)' = ANY (ARRAY[b]), b = ANY ('{{\"(4,1),(0,0)\"};{\"(2,1),(0,-1)\"}}'::box[]), b = ANY (NULL::box[]) FROM go ORDER BY k",
    "SELECT k FROM gs WHERE b = ANY ('{(1,1),(0,0);(4,1),(0,0)}') AND c <> ALL ('{\"<(0,0),9>\"}'::circle[]) ORDER BY k",
    "SELECT p IN ('(1,2)') FROM go",
    "SELECT p IN ('(1,2)', '(2,2)') FROM go",
    "SELECT '(1,2)' IN (p, '(2,2)') FROM go",
    "SELECT b NOT IN ('(1,1),(0,0)') FROM go",
    "SELECT b NOT IN ('(1,1),(0,0)', '(2,2),(0,0)') FROM go",
    "SELECT b IN (l, '(1,1),(0,0)') FROM go",
    "SELECT b IN (1, 2) FROM go",
    "SELECT y IN ('((0,0),(1,1),(2,0))') FROM go",
    "SELECT n NOT IN ('{1,1,1}') FROM go",
    // Of a subquery: the geometric operator, not the texts' equality (box = is of areas).
    "SELECT box '(1,1),(0,0)' IN (SELECT box '(2,2),(1,1)'), box '(1,1),(0,0)' NOT IN (SELECT box '(2,2),(1,1)'), circle '<(0,0),1>' = ANY (SELECT circle '<(5,5),1>'), point '(1,1)' ~= ALL (SELECT point '(1,1.00000000000001)')",
    "SELECT k, b IN (SELECT box '(4,1),(0,0)'), c = ANY (SELECT c FROM go WHERE k = 1) FROM go ORDER BY k",
    "SELECT p BETWEEN '(0,0)' AND '(2,2)' FROM go",
    "SELECT n NOT BETWEEN '{1,1,1}' AND '{2,2,2}' FROM go",
    "SELECT b BETWEEN l AND '(3,3),(0,0)' FROM go",
    "SELECT p IS DISTINCT FROM '(1,2)' FROM go",
    "SELECT y IS NOT DISTINCT FROM y FROM go",
    "SELECT b IS DISTINCT FROM l FROM go",
    "SELECT nullif(p, '(1,2)') FROM go",
    "SELECT nullif(y, y) FROM go",
    "SELECT CASE p WHEN '(1,2)' THEN 1 END FROM go",
    "SELECT CASE '(2,2),(0,0)' WHEN b THEN 1 END FROM go",
    "SELECT CASE b WHEN l THEN 1 END FROM go",
    "SELECT b <> ANY ('{\"(1,1),(0,0)\"}'::box[]) FROM go",
    "SELECT n < ALL ('{\"{1,1,1}\"}'::line[]) FROM go",
    "SELECT b = ANY (ARRAY['(1,1),(0,0)', '(2,2),(0,0)']) FROM go",
    "SELECT b = ANY ('{1,2}'::int[]) FROM go",
];

/// Subscripts of point, line, lseg and box (raw_array_subscript_handler's fixed-length arrays):
/// a point's and a line's coordinates, an lseg's and a box's points (the box's high corner
/// first) of columns of both stores and of constants, NULL past them, of NULL, of a NULL
/// subscript or of more than one; a slice refused (0A000), and path, polygon and circle, which
/// have no subscripting (42804 at the value).
const SUBSCRIPTS: &[&str] = &[
    "SELECT k, p[0], p[1], p[2], p[-1], l[0], l[1], l[2], n[0], n[1], n[2], n[3], b[0], b[1], b[2], b[1][0], p[NULL], pg_typeof(p[0]), pg_typeof(b[0]), (b[0])[1], l[1][0] FROM go ORDER BY k",
    "SELECT k, p[1] + 1, b[0] <-> point '(0,0)', l[1], (l[0])[0] FROM gs WHERE p[0] < 1 OR b[1] IS NULL ORDER BY k",
    "SELECT k FROM gs WHERE b[0] ~= point '(2,2)' ORDER BY k",
    "SELECT k, n[2] FROM gs ORDER BY n[2] NULLS FIRST, k",
    "SELECT (point '(1,2)')[0], (box '(1,2),(3,4)')[1], (lseg '[(1,2),(3,4)]')[1], (line '{1,2,3}')[2], ('(1,2)'::point)[1], (NULL::point)[0], (box '(1,2),(3,4)')[0][1], (point '(1,2)')['1']",
    "SELECT (point '(1,2)')[0:1]",
    "SELECT b[1:1] FROM go",
    "SELECT (circle '<(1,2),3>')[0]",
    "SELECT h[0] FROM go",
    "SELECT k, y[1] FROM gs",
    "SELECT k, c [0] FROM go",
];

/// COPY in and out in text, csv and binary: geo_ops.c's forms, box[]'s `;`, NULLs, the rows
/// ON_ERROR ignore skips; binary in of the rows binary out wrote, and the external forms the
/// _recv functions refuse.
async fn copies(client: &Client) -> Result<Vec<String>> {
    let text = "10\t1,2\t1,2,3,4\t1,2,3,4\t{1,2,3}\t1,2,3\t1,2,3,4\t1,2,3,4\t{\"(1,2)\"}\t{(1,2),(3,4);(5,6),(7,8)}\t{\"<(1,2),3>\"}\t{\"((1,2),(3,4))\"}\n\
                11\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t{}\t{}\t\\N\t\\N\n";
    let csv = "12,\"(0.5,1e-3)\",,\"(1,1),(0,0)\",,,\"[(1,2)]\",,\"{\"\"(1,2)\"\",NULL}\",\"{(1,1),(0,0)}\",,\n";
    let skipped = "13,x,,,,,,,,,,\n14,\"(1,2)\",,\"(1,1)\",,,,,,,,\n15,,,,\"{0,0,1}\",,,,,,,\n16,,,,,,,,\"{(1,2)}\",,,\n17,\"(6,6)\",,,,,,,,,,\n";
    let mut seen = Vec::new();
    for (sql, data) in [
        ("COPY gr FROM STDIN", text),
        ("COPY gr FROM STDIN WITH (FORMAT csv)", csv),
        (
            "COPY gr FROM STDIN WITH (FORMAT csv, ON_ERROR ignore)",
            skipped,
        ),
        ("COPY gc FROM STDIN", text),
    ] {
        seen.push(format!(
            "{sql}: {}",
            copy_in(client, sql, data.as_bytes()).await?
        ));
    }
    for format in ["text", "csv", "binary"] {
        let sql =
            format!("COPY (SELECT * FROM gr WHERE k >= 10 ORDER BY k) TO STDOUT (FORMAT {format})");
        let out = copy_out(client, &sql).await?;
        seen.push(format!(
            "{sql}: {}",
            String::from_utf8_lossy(&out).escape_debug()
        ));
    }
    let binary = copy_out(
        client,
        "COPY (SELECT k + 10, p, l, b, n, c, h, y, pa, ba, ca, ya FROM gr WHERE k >= 10 ORDER BY k) \
         TO STDOUT (FORMAT binary)",
    )
    .await?;
    let sql = "COPY gr FROM STDIN (FORMAT binary)";
    seen.push(format!("{sql}: {}", copy_in(client, sql, &binary).await?));
    seen.push(format!(
        "{:?}",
        rows(client, "SELECT * FROM gr WHERE k >= 20 ORDER BY k").await?
    ));
    // circle_recv's negative radius, line_recv's A = B = 0, a point short of its 16 bytes and one
    // past them.
    let circle = [0.0_f64, 0.0, -1.0];
    let line = [0.0_f64, 0.0, 1.0];
    for (column, value) in [
        ("c", floats(&circle)),
        ("n", floats(&line)),
        ("p", floats(&[1.0])),
        ("p", floats(&[1.0, 2.0, 3.0])),
    ] {
        let mut data = b"PGCOPY\n\xff\r\n\0".to_vec();
        data.extend(0_i32.to_be_bytes());
        data.extend(0_i32.to_be_bytes());
        data.extend(2_i16.to_be_bytes());
        data.extend(4_i32.to_be_bytes());
        data.extend(30_i32.to_be_bytes());
        data.extend(i32::try_from(value.len())?.to_be_bytes());
        data.extend(&value);
        data.extend((-1_i16).to_be_bytes());
        let sql = format!("COPY gr (k, {column}) FROM STDIN (FORMAT binary)");
        seen.push(format!(
            "{sql} {value:?}: {}",
            copy_fails(client, &sql, &data).await?
        ));
    }
    Ok(seen)
}

/// float8send's bytes of each of `values`.
fn floats(values: &[f64]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_be_bytes()).collect()
}

/// A geometric value as clients send and read it in binary: its _send function's bytes.
#[derive(Debug, PartialEq)]
struct RawGeo(Vec<u8>);

const GEO_TYPES: [Type; 7] = [
    Type::POINT,
    Type::LSEG,
    Type::LINE,
    Type::BOX,
    Type::PATH,
    Type::POLYGON,
    Type::CIRCLE,
];

impl ToSql for RawGeo {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        GEO_TYPES.contains(ty)
    }

    to_sql_checked!();
}

impl<'a> FromSql<'a> for RawGeo {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        GEO_TYPES.contains(ty)
    }
}

/// A geometric array as clients read it in binary, of any dimensions: array_send's bytes, its
/// header (dimensions, bounds, the element type's oid) included.
#[derive(Debug, PartialEq)]
struct RawGeoArray(Vec<u8>);

const GEO_ARRAY_TYPES: [Type; 7] = [
    Type::POINT_ARRAY,
    Type::LSEG_ARRAY,
    Type::LINE_ARRAY,
    Type::BOX_ARRAY,
    Type::PATH_ARRAY,
    Type::POLYGON_ARRAY,
    Type::CIRCLE_ARRAY,
];

impl<'a> FromSql<'a> for RawGeoArray {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(ty: &Type) -> bool {
        GEO_ARRAY_TYPES.contains(ty)
    }
}

/// Rows and parameters in binary, as drivers read and send them: the types the client is told,
/// each type's _send bytes and their arrays, of the rowstore (by its key too, the fast path) and
/// of the segments; parameters read as _recv reads them, and the forms it refuses.
async fn binaries(client: &Client) -> Result<Vec<String>> {
    let mut seen = Vec::new();
    for sql in [
        "SELECT k, p, l, b, n, c, h, y, pa, ba, ca, ya FROM gr ORDER BY k",
        "SELECT k, p, l, b, n, c, h, y, pa, ba, ca, ya FROM gc ORDER BY k",
    ] {
        for row in client.query(sql, &[]).await? {
            let types: Vec<&str> = row.columns().iter().map(|c| c.type_().name()).collect();
            let mut values = vec![format!("{types:?} {}", row.try_get::<_, i32>(0)?)];
            for i in 1..8 {
                values.push(format!("{:?}", row.try_get::<_, Option<RawGeo>>(i)?));
            }
            for i in 8..12 {
                values.push(format!(
                    "{:?}",
                    row.try_get::<_, Option<Vec<Option<RawGeo>>>>(i)?
                ));
            }
            seen.push(values.join(" "));
        }
    }
    // Arrays of two dimensions, a NULL among the elements, of constants and of columns. Not by
    // `k = 1`: the fast path refuses an ARRAY of arrays of any element type (an array of 2
    // dimensions where 1 are expected), which is not the binary form's.
    for sql in [
        "SELECT '{{\"(1,2)\",\"(3,4)\"},{\"(0.1,0.30000000000000004)\",NULL}}'::point[], '{{(1,1),(0,0)};{(2,2),(0,0)}}'::box[], '{{\"<(1,2),3>\"}}'::circle[], '{{\"[(1,2),(3,4)]\"}}'::path[], '{{\"{1,2,3}\"},{NULL}}'::line[], '{{\"[(0,0),(1,1)]\"}}'::lseg[], '{{\"((0,0),(1,1),(1,0))\"}}'::polygon[]",
        "SELECT ARRAY[pa, pa], ARRAY[ba, ba], ARRAY[ca], ARRAY[ya] FROM gr WHERE k <= 1",
        "SELECT ARRAY[pa, pa], ARRAY[ba, ba], ARRAY[ca], ARRAY[ya] FROM gc WHERE k <= 1",
    ] {
        for row in client.query(sql, &[]).await? {
            let values: Vec<String> = (0..row.len())
                .map(|i| Ok(format!("{:?}", row.try_get::<_, Option<RawGeoArray>>(i)?)))
                .collect::<Result<_>>()?;
            seen.push(format!("{sql}: {}", values.join(" ")));
        }
    }
    let statement = client
        .prepare("SELECT k, p, h, ba FROM gr WHERE k = $1")
        .await?;
    for row in client.query(&statement, &[&1_i32]).await? {
        seen.push(format!(
            "{:?} {:?} {:?}",
            row.try_get::<_, RawGeo>(1)?,
            row.try_get::<_, RawGeo>(2)?,
            row.try_get::<_, Vec<RawGeo>>(3)?,
        ));
    }
    let statement = client
        .prepare(
            "SELECT $1::point, $2::box, $3::path, $4::polygon, $5::circle, $6::line, $7::lseg, \
             $8::box[], $1::text, $2::text, $3::text, $4::text, $5::text, $6::text, $7::text, \
             $8::text",
        )
        .await?;
    let types: Vec<&str> = statement.params().iter().map(|t| t.name()).collect();
    let mut path = vec![1_u8];
    path.extend(2_i32.to_be_bytes());
    path.extend(floats(&[1.0, 2.0, 3.0, 4.0]));
    let mut polygon = 3_i32.to_be_bytes().to_vec();
    polygon.extend(floats(&[0.0, 0.0, 1.0, 1.0, 1.0, 0.0]));
    let boxes = vec![
        RawGeo(floats(&[0.0, 0.0, 1.0, 1.0])),
        RawGeo(floats(&[3.0, 4.0, 1.0, 2.0])),
    ];
    let params: [&(dyn ToSql + Sync); 8] = [
        &RawGeo(floats(&[0.1, 0.30000000000000004])),
        &RawGeo(floats(&[0.0, 0.0, 1.0, 1.0])),
        &RawGeo(path),
        &RawGeo(polygon),
        &RawGeo(floats(&[1.0, 2.0, 3.0])),
        &RawGeo(floats(&[1.0, -1.0, 0.0])),
        &RawGeo(floats(&[1.0, 2.0, 3.0, 4.0])),
        &boxes,
    ];
    for row in client.query(&statement, &params).await? {
        let mut values = vec![format!("{types:?}")];
        for i in 0..7 {
            values.push(format!("{:?}", row.try_get::<_, RawGeo>(i)?));
        }
        values.push(format!("{:?}", row.try_get::<_, Vec<RawGeo>>(7)?));
        for i in 8..16 {
            values.push(row.try_get::<_, String>(i)?);
        }
        seen.push(values.join(" "));
    }
    let mut short_path = vec![0_u8];
    short_path.extend(3_i32.to_be_bytes());
    short_path.extend(floats(&[1.0, 2.0]));
    let mut no_points = 0_i32.to_be_bytes().to_vec();
    no_points.extend(floats(&[]));
    for (sql, value) in [
        ("SELECT $1::circle", floats(&[0.0, 0.0, -1.0])),
        ("SELECT $1::line", floats(&[0.0, 0.0, 1.0])),
        ("SELECT $1::point", floats(&[1.0])),
        ("SELECT $1::point", floats(&[1.0, 2.0, 3.0])),
        ("SELECT $1::path", short_path),
        ("SELECT $1::path", vec![]),
        ("SELECT $1::polygon", no_points),
        ("SELECT $1::polygon", (-1_i32).to_be_bytes().to_vec()),
    ] {
        seen.push(match client.query(sql, &[&RawGeo(value.clone())]).await {
            Ok(rows) => format!("{sql} {value:?}: {} rows", rows.len()),
            Err(e) => format!(
                "{sql} {value:?}: {} {:?}",
                sqlstate(&e),
                e.as_db_error().map(|d| d.message())
            ),
        });
    }
    Ok(seen)
}

/// Each answer strata gave that Postgres did not, and their counts.
pub(crate) fn alike(strata: &[String], postgres: &[String]) -> Result<()> {
    let differs: Vec<String> = (strata.iter().zip(postgres))
        .filter(|(a, b)| a != b)
        .map(|(a, b)| format!("strata    {a}\n  postgres  {b}"))
        .collect();
    ensure!(differs.is_empty(), "{}", differs.join("\n"));
    ensure!(
        strata.len() == postgres.len(),
        "strata gave {} answers, Postgres {}",
        strata.len(),
        postgres.len()
    );
    Ok(())
}

pub(crate) async fn checks(ctx: &Ctx, report: &mut Report) -> Result<()> {
    exec(
        &ctx.agg,
        &format!(
            "CREATE TABLE gr ({COLUMNS}, PRIMARY KEY (k)); \
             CREATE TABLE gc ({COLUMNS}) WITH (storage = 'columnstore'); \
             CREATE TABLE go ({GO_COLUMNS}, PRIMARY KEY (k)); \
             CREATE TABLE gs ({GO_COLUMNS}) WITH (storage = 'columnstore')"
        ),
    )
    .await?;
    let result = async {
        ctx.meta
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS geo_oracle CASCADE; CREATE SCHEMA geo_oracle; \
                 SET search_path = geo_oracle; \
                 CREATE TABLE gr ({COLUMNS}, PRIMARY KEY (k)); CREATE TABLE gc ({COLUMNS}); \
                 CREATE TABLE go ({GO_COLUMNS}, PRIMARY KEY (k)); CREATE TABLE gs ({GO_COLUMNS}); \
                 RESET search_path"
            ))
            .await?;
        let strata_client = connect(&aggregator()?).await?;
        let oracle = connect(&meta()?).await?;
        exec(&oracle, "SET search_path = geo_oracle").await?;
        let mut strata = answers(&strata_client, STATEMENTS).await;
        let mut postgres = answers(&oracle, STATEMENTS).await;
        strata.extend(copies(&strata_client).await?);
        postgres.extend(copies(&oracle).await?);
        wait_flushed(ctx, "gc").await?;
        strata.extend(answers(&strata_client, SEGMENTS).await);
        postgres.extend(answers(&oracle, SEGMENTS).await);
        strata.extend(binaries(&strata_client).await?);
        postgres.extend(binaries(&oracle).await?);
        alike(&strata, &postgres)?;
        let mut strata = answers(&strata_client, GO_ROWS).await;
        let mut postgres = answers(&oracle, GO_ROWS).await;
        wait_flushed(ctx, "gs").await?;
        strata.extend(answers(&strata_client, OPERATIONS).await);
        postgres.extend(answers(&oracle, OPERATIONS).await);
        let comparisons = alike(
            &answers(&strata_client, COMPARISONS).await,
            &answers(&oracle, COMPARISONS).await,
        );
        let subscripts = alike(
            &answers(&strata_client, SUBSCRIPTS).await,
            &answers(&oracle, SUBSCRIPTS).await,
        );
        Ok::<_, anyhow::Error>((strata, postgres, comparisons, subscripts))
    }
    .await;
    let (result, operations, comparisons, subscripts) = match result {
        Ok((strata, postgres, comparisons, subscripts)) => {
            (Ok(()), alike(&strata, &postgres), comparisons, subscripts)
        }
        Err(e) => {
            let operations = Err(anyhow::anyhow!("not reached: {e}"));
            let comparisons = Err(anyhow::anyhow!("not reached: {e}"));
            let subscripts = Err(anyhow::anyhow!("not reached: {e}"));
            (Err(e), operations, comparisons, subscripts)
        }
    };
    report.check(
        "point, lseg, line, box, path, polygon and circle are read, written, stored and sent as \
         Postgres's: geo_ops.c's input forms and refusals, float8out's digits by \
         extra_float_digits, the comparisons, orders and groupings Postgres lacks refused, casts \
         by I/O and the others refused, arrays with box's `;`, common types, assignment, CTAS, \
         DEFAULTs, format_type, COPY in and out, segment reads, binary rows and parameters and \
         the external forms the _recv functions refuse",
        result,
    );
    report.check(
        "the geometric types' operators and functions are geo_ops.c's: each operator of each \
         type with its fuzzy comparisons, NaNs and refusals, resolved as Postgres resolves an \
         unknown, a NULL or a parameter beside a geometric operand and of the prefix operators, \
         the functions by their SQL names and their procs', the casts pg_cast has among the \
         types and the coercions of the functions named for them, of rowstore and columnstore \
         columns",
        operations,
    );
    report.check(
        "IN, BETWEEN, IS DISTINCT FROM, NULLIF, a simple CASE and ANY or ALL of an array compare \
         geometric values by the operators Postgres resolves for them (box_eq's areas, \
         path_n_eq's numbers of points), of rowstore and columnstore columns, and are refused \
         where the type lacks the operator, as Postgres refuses them",
        comparisons,
    );
    report.check(
        "point, line, lseg and box have Postgres's subscripts, a point's and a line's \
         coordinates and an lseg's and a box's points, of rowstore and columnstore columns and \
         of constants, NULL past them; a slice and the types without subscripting are refused \
         as Postgres refuses them",
        subscripts,
    );
    let _ = ctx
        .meta
        .batch_execute("DROP SCHEMA geo_oracle CASCADE")
        .await;
    exec(
        &ctx.agg,
        "DROP TABLE gr; DROP TABLE gc; DROP TABLE go; DROP TABLE gs",
    )
    .await?;
    Ok(())
}
