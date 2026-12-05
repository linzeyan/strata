"""T9: psycopg 3 against strata; examples/verify/clients.rs runs it next to clients.py.

psycopg 3 binds parameters on the server: a statement with parameters, or one asked for binary
results, goes through the extended protocol (Parse, Bind, Describe, Execute; design.md D20), its
parameters in text or binary. These checks pin down what a psycopg 3 application sees: values
round-trip in both formats, prepared statements and pipeline mode work, errors arrive as the class
of their SQLSTATE, copy() commits and rolls back with its transaction (D21), cancel_safe() stops a
statement, nested transaction() blocks roll back to their savepoints, and what strata does not have
(server-side cursors) fails with an error instead of a hang. Prints a PASS or FAIL line per check, the format of the Rust suites' Report.

Usage: python3 -I clients_psycopg.py <dsn>; the aggregator holds `big` (clients.rs creates it).
"""

import datetime
import sys
import threading
import time

import psycopg
from psycopg import errors

DSN = sys.argv[1]
# clients.rs: rows of `big`, and a self-join on its k that runs for minutes. The parameter sends
# it through the extended protocol.
BIG = 200_000
LONG = "SELECT count(*) FROM big a JOIN big b ON a.k = b.k WHERE a.id > %s"

failures = []


def check(name, f):
    try:
        detail = f()
        print(f"PASS {name}" + (f" ({detail})" if detail else ""), flush=True)
    except Exception as e:
        failures.append(name)
        print(f"FAIL {name}: {type(e).__name__}: {e}".replace("\n", " "), flush=True)


def connect(autocommit):
    # Unlike psycopg2's, psycopg 3's `with conn` closes the connection.
    return psycopg.connect(DSN, autocommit=autocommit)


def expect_error(cur, sql, params, cls):
    """Runs `sql`, which must fail with psycopg error class `cls`; returns the message."""
    try:
        cur.execute(sql, params)
    except cls as e:
        return str(e).splitlines()[0]
    except psycopg.Error as e:
        raise AssertionError(f"{type(e).__name__} ({e.sqlstate}) instead of {cls.__name__}: {e}")
    raise AssertionError(f"accepted: {sql}")


def connection_info():
    with connect(True) as conn:
        tz = conn.info.parameter_status("TimeZone")
        # design.md D22: the session runs in UTC whatever the client asks.
        assert tz == "Etc/UTC", tz
        return f"server_version {conn.info.server_version}, TimeZone {tz}"


def create_tables():
    with connect(True) as conn:
        conn.execute(
            "CREATE TABLE py3_types (id bigint PRIMARY KEY, s text, f double precision, n bigint, "
            "b boolean, d date, ts timestamp, tz timestamptz) WITH (shard_key = 'id')"
        )
        conn.execute("CREATE TABLE py3_copy (id int NOT NULL, name text) WITH (shard_key = 'id')")


UTC = datetime.timezone.utc
VALUES = [
    (1, "plain", 1.5, 42, True, datetime.date(2024, 2, 29),
     datetime.datetime(2024, 2, 29, 23, 59, 59, 123456),
     datetime.datetime(2024, 2, 29, 23, 59, 59, 123456, tzinfo=UTC)),
    (2, "it's \\ a \"quote\"; --", -2.25, -(2**63), False, datetime.date(1, 1, 1),
     datetime.datetime(1, 1, 1), datetime.datetime(1970, 1, 1, tzinfo=UTC)),
    (3, "é😀名字", float("inf"), 2**63 - 1, True, datetime.date(9999, 12, 31),
     datetime.datetime(9999, 12, 31, 23, 59, 59, 999999),
     datetime.datetime(2000, 6, 1, 12, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=8)))),
    (4, None, None, None, None, None, None, None),
    (5, "line\nbreak\ttab", 1e-300, 0, False, datetime.date(2000, 1, 1),
     datetime.datetime(2000, 1, 1, 0, 0, 0, 1), datetime.datetime(2038, 1, 19, 3, 14, 8, tzinfo=UTC)),
]


def round_trip(placeholder, binary, offset):
    # psycopg 3 picks each parameter's type from its Python value (an int becomes int2, int4 or
    # int8 by size), so the aggregator coerces declared types to the columns'. Timestamps with a
    # zone compare by instant: they come back in the session's UTC.
    marks = ", ".join([placeholder] * 8)
    rows = [(row[0] + offset,) + row[1:] for row in VALUES]
    with connect(True) as conn, conn.cursor(binary=binary) as cur:
        cur.executemany(f"INSERT INTO py3_types VALUES ({marks})", rows)
        cur.execute(
            "SELECT id, s, f, n, b, d, ts, tz FROM py3_types WHERE id BETWEEN %s AND %s ORDER BY id",
            (offset + 1, offset + len(VALUES)),
        )
        got = cur.fetchall()
        for want, row in zip(rows, got):
            assert row == want, f"\n  wrote {want!r}\n  read  {row!r}"
        assert len(got) == len(rows), got


def prepared():
    # After prepare_threshold (5) runs of one query, psycopg 3 prepares it as a named statement;
    # prepare=True does at once. strata plans every Execute again (D20), so both give the values
    # a one-off statement would.
    with connect(True) as conn:
        assert conn.prepare_threshold == 5, conn.prepare_threshold
        ids = [1, 2, 3, 5] * 3
        got = [conn.execute("SELECT n FROM py3_types WHERE id = %s", (i,)).fetchone()[0] for i in ids]
        want = [VALUES[i - 1][3] for i in ids]
        assert got == want, got
        assert conn.execute("SELECT %s::bigint + 1", (41,), prepare=True).fetchone() == (42,)
        return f"{len(ids)} runs past the threshold, and prepare=True"


def pipeline():
    with connect(True) as conn:
        with conn.pipeline():
            curs = [conn.execute("SELECT %s::bigint * 2", (i,)) for i in range(20)]
        got = [c.fetchone()[0] for c in curs]
        assert got == [2 * i for i in range(20)], got
        return "20 statements before one Sync, each with its own answer"


def pipeline_error():
    # Postgres runs the statements up to a Sync in one implicit transaction: the error rolls the
    # INSERT before it back and skips the one after it (design.md D59).
    with connect(True) as conn:
        try:
            with conn.pipeline():
                conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (200, "before"))
                conn.execute("SELECT %s::bigint / 0", (1,))
                conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (201, "after"))
            raise AssertionError("the pipeline raised nothing")
        except errors.DivisionByZero:
            pass
        ids = [r[0] for r in conn.execute("SELECT id FROM py3_types WHERE id BETWEEN %s AND %s ORDER BY id", (200, 201))]
        assert ids == [], ids
        return "neither INSERT is there"


def executemany():
    # psycopg 3 sends executemany as one pipeline.
    with connect(True) as conn, conn.cursor() as cur:
        rows = [(1000 + i, i) for i in range(1000)]
        cur.executemany("INSERT INTO py3_types (id, n) VALUES (%s, %s)", rows)
        cur.execute("SELECT count(*), sum(n) FROM py3_types WHERE id >= %s", (1000,))
        assert cur.fetchone() == (1000, sum(n for _, n in rows))


def transactions():
    with connect(False) as conn:
        conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (10, "rolled back"))
        conn.rollback()
        conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (10, "kept"))
        conn.commit()
    with connect(True) as conn:
        try:
            with conn.transaction():
                conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (11, "rolled back"))
                raise RuntimeError("leave the block with an exception")
        except RuntimeError:
            pass
        with conn.transaction():
            conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (12, "kept"))
        ids = [r[0] for r in conn.execute("SELECT id FROM py3_types WHERE id BETWEEN %s AND %s ORDER BY id", (10, 12))]
        assert ids == [10, 12], ids


def savepoints():
    # A nested transaction() is a SAVEPOINT: when its block raises, psycopg rolls back to the
    # savepoint and the outer block goes on. The nested INSERT of an existing id fails on the leaf,
    # which aborts the leaf's transaction: ROLLBACK TO must recover it there too.
    with connect(True) as conn:
        with conn.transaction():
            conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (13, "outer"))
            try:
                with conn.transaction():
                    conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (14, "nested"))
                    conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (13, "again"))
                raise AssertionError("the duplicate id was accepted")
            except errors.UniqueViolation:
                pass
            conn.execute("INSERT INTO py3_types (id, s) VALUES (%s, %s)", (15, "after"))
        ids = [r[0] for r in conn.execute("SELECT id FROM py3_types WHERE id BETWEEN %s AND %s ORDER BY id", (13, 15))]
        assert ids == [13, 15], ids
    return "the nested block's rows are rolled back, the outer block's committed"


def error_classes():
    with connect(True) as conn, conn.cursor() as cur:
        seen = [
            expect_error(cur, "INSERT INTO py3_types (id) VALUES (%s)", (1,), errors.UniqueViolation),
            expect_error(cur, "SELECT * FROM no_such_table WHERE 1 = %s", (1,), errors.UndefinedTable),
            expect_error(cur, "SELECT no_such_column FROM py3_types WHERE id = %s", (1,), errors.UndefinedColumn),
            expect_error(cur, "SELEC %s", (1,), errors.SyntaxError),
            expect_error(cur, "SELECT %s::bigint / 0", (1,), errors.DivisionByZero),
            expect_error(cur, "SELECT %s::int", ("x",), errors.InvalidTextRepresentation),
        ]
        assert cur.execute("SELECT %s::bigint", (1,)).fetchone() == (1,)
    return "; ".join(seen)


def failed_transaction():
    with connect(False) as conn, conn.cursor() as cur:
        expect_error(cur, "SELECT %s::bigint / 0", (1,), errors.DivisionByZero)
        message = expect_error(cur, "SELECT %s::bigint", (1,), errors.InFailedSqlTransaction)
        conn.rollback()
        assert cur.execute("SELECT %s::bigint", (1,)).fetchone() == (1,)
        return message


def copy_in_transaction():
    # copy() runs in the transaction psycopg 3 begins before it, and so commits and rolls back
    # with it (D21).
    rows = [(2, "a\tb"), (3, None), (4, "é😀")]
    with connect(False) as conn, conn.cursor() as cur:
        with cur.copy("COPY py3_copy (id, name) FROM STDIN") as copy:
            copy.write_row((1, "rolled back"))
        conn.rollback()
        with cur.copy("COPY py3_copy (id, name) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
        conn.commit()
        got = cur.execute("SELECT id, name FROM py3_copy ORDER BY id").fetchall()
        conn.commit()
        assert got == rows, got


def copy_binary():
    with connect(True) as conn, conn.cursor() as cur:
        with cur.copy("COPY py3_copy (id, name) FROM STDIN (FORMAT BINARY)") as copy:
            copy.set_types(["int4", "text"])
            copy.write_row((5, "binary"))
            copy.write_row((6, None))
        sql = "COPY (SELECT id, name FROM py3_copy WHERE id >= 5 ORDER BY id) TO STDOUT (FORMAT BINARY)"
        with cur.copy(sql) as copy:
            copy.set_types(["int4", "text"])
            got = list(copy.rows())
        assert got == [(5, "binary"), (6, None)], got


def stream():
    with connect(True) as conn, conn.cursor() as cur:
        start = time.monotonic()
        n = total = 0
        for id_, _ in cur.stream("SELECT id, k FROM big", binary=True):
            n += 1
            total += id_
        assert (n, total) == (BIG, BIG * (BIG + 1) // 2), (n, total)
        return f"{BIG} binary rows one at a time in {time.monotonic() - start:.1f}s"


def cancel():
    # cancel_safe() from another thread, as a request timeout in an application would do.
    with connect(True) as conn, conn.cursor() as cur:
        timer = threading.Timer(1.0, conn.cancel_safe)
        timer.start()
        start = time.monotonic()
        try:
            cur.execute(LONG, (0,))
            raise AssertionError(f"the statement ran to its end: {cur.fetchone()}")
        except errors.QueryCanceled:
            took = time.monotonic() - start
        finally:
            timer.cancel()
        assert took < 6, f"cancelled after {took:.1f}s"
        assert cur.execute("SELECT count(*) FROM big WHERE id > %s", (0,)).fetchone() == (BIG,)
        return f"QueryCanceled {took - 1:.1f}s after the cancel"


def named_cursor():
    # A server-side cursor: DECLARE with bound parameters, Describe of the cursor as a portal, then
    # FETCH FORWARD itersize at a time (design.md D62).
    with connect(False) as conn:
        named = conn.cursor(name="server_side", scrollable=True)
        named.itersize = 7000
        named.execute("SELECT id, k FROM big WHERE id > %s ORDER BY id", (10,))
        assert [c.name for c in named.description] == ["id", "k"], named.description
        rows = list(named)
        assert [r[0] for r in rows] == list(range(11, BIG + 1)), (len(rows), rows[:3])
        named.scroll(0, mode="absolute")
        assert named.fetchone() == (11, 1), "scroll back to the first row"
        named.close()
        conn.commit()
        return f"{len(rows)} rows, {named.itersize} per FETCH, then scrolled back"


def unicode_names():
    with connect(True) as conn:
        cur = conn.execute('SELECT %s::text AS "名字"', ("é😀",))
        assert cur.description[0].name == "名字", cur.description
        assert cur.fetchone() == ("é😀",)


for name, f in [
    ("psycopg 3: connects; ParameterStatus has the session's TimeZone", connection_info),
    ("psycopg 3: CREATE TABLE in autocommit", create_tables),
    ("psycopg 3: every type round-trips as text parameters and results",
     lambda: round_trip("%t", False, 0)),
    ("psycopg 3: every type round-trips as binary parameters and results",
     lambda: round_trip("%b", True, 100)),
    ("psycopg 3: prepared statements", prepared),
    ("psycopg 3: pipeline mode", pipeline),
    ("psycopg 3: an error in a pipeline rolls back the statements before it", pipeline_error),
    ("psycopg 3: executemany", executemany),
    ("psycopg 3: commit(), rollback() and transaction()", transactions),
    ("psycopg 3: a nested transaction() that fails rolls back to its savepoint", savepoints),
    ("psycopg 3: errors arrive as the class of their SQLSTATE", error_classes),
    ("psycopg 3: a failed block raises InFailedSqlTransaction until rollback()", failed_transaction),
    ("psycopg 3: copy() commits and rolls back with its transaction", copy_in_transaction),
    ("psycopg 3: binary copy() in and out", copy_binary),
    ("psycopg 3: stream() of a large result", stream),
    ("psycopg 3: cancel_safe() stops a running statement", cancel),
    ("psycopg 3: a server-side cursor reads in batches and scrolls", named_cursor),
    ("psycopg 3: Unicode in parameters and column names", unicode_names),
]:
    check(name, f)
sys.exit(1 if failures else 0)
