"""T9: psycopg2 against strata; examples/verify/clients.rs runs it on strata-agg.

psycopg2 sends everything through libpq's simple query protocol and interpolates parameters on
the client, so it needs nothing the aggregator lacks. These checks pin down what a Python
application sees: values round-trip through psycopg2's adapters and typecasters, errors arrive as
the psycopg2.errors class of their SQLSTATE, a cancel stops a running statement, and what strata
does not have fails with an error instead of a hang. Prints a PASS or FAIL line per check, the
format of the Rust suites' Report.

Usage: python3 -I clients.py <dsn>; the aggregator holds `big` (clients.rs creates it).
"""

import datetime
import io
import sys
from contextlib import closing
import threading
import time

import psycopg2
import psycopg2.errors
import psycopg2.extensions

DSN = sys.argv[1]
# clients.rs: rows of `big`, and a self-join on its k that runs for minutes.
BIG = 200_000
LONG = "SELECT count(*) FROM big a JOIN big b ON a.k = b.k"

failures = []


def check(name, f):
    try:
        detail = f()
        print(f"PASS {name}" + (f" ({detail})" if detail else ""), flush=True)
    except Exception as e:
        failures.append(name)
        print(f"FAIL {name}: {type(e).__name__}: {e}".replace("\n", " "), flush=True)


def connect(autocommit):
    """A connection that `with` closes. psycopg2's own `with conn` ends a transaction instead, and
    since 2.9 begins one even in autocommit mode."""
    conn = psycopg2.connect(DSN)
    conn.autocommit = autocommit
    return closing(conn)


def expect_error(cur, sql, cls):
    """Runs `sql`, which must fail with psycopg2 error class `cls`; returns the message."""
    try:
        cur.execute(sql)
    except cls as e:
        return e.pgerror.strip() if e.pgerror else str(e)
    except psycopg2.Error as e:
        raise AssertionError(f"{type(e).__name__} ({e.pgcode}) instead of {cls.__name__}: {e}")
    raise AssertionError(f"accepted: {sql}")


def implicit_transaction():
    # psycopg2's default: BEGIN before the first statement, and nothing commits until commit().
    with connect(False) as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 + 1")
        assert cur.fetchone() == (2,)
        status = conn.get_transaction_status()
        assert status == psycopg2.extensions.TRANSACTION_STATUS_INTRANS, status
        return f"server_version {conn.server_version}"


def ddl_in_block():
    # psycopg2 opens a block before the first statement; DDL in it commits or rolls back with the
    # block, as in Postgres (design.md D58).
    ddl = (
        "CREATE TABLE py_types (id bigint PRIMARY KEY, s text, f double precision, n bigint, "
        "b boolean, d date, ts timestamp, tz timestamptz) WITH (shard_key = 'id')"
    )
    with connect(False) as conn, conn.cursor() as cur:
        cur.execute(ddl)
        cur.execute("INSERT INTO py_types (id) VALUES (0)")
        conn.rollback()
        message = expect_error(cur, "SELECT count(*) FROM py_types", psycopg2.errors.UndefinedTable)
        conn.rollback()
        cur.execute(ddl)
        conn.commit()
    with connect(True) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM py_types")
        assert cur.fetchone() == (0,)
        return f"after rollback(): {message}"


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


def round_trip():
    # Parameters are interpolated by psycopg2's adapters (quoting, ::date / ::timestamp casts,
    # 'Infinity'::float) and read back through its typecasters, which go by the column type OIDs.
    with connect(True) as conn, conn.cursor() as cur:
        cur.executemany("INSERT INTO py_types VALUES (%s, %s, %s, %s, %s, %s, %s, %s)", VALUES)
        cur.execute("SELECT id, s, f, n, b, d, ts, tz FROM py_types ORDER BY id")
        got = cur.fetchall()
        for want, row in zip(VALUES, got):
            assert row == want, f"\n  wrote {want!r}\n  read  {row!r}"
        assert len(got) == len(VALUES), got
        cur.execute("SELECT s FROM py_types WHERE s = %s", ("it's \\ a \"quote\"; --",))
        assert cur.rowcount == 1, cur.rowcount


def transactions():
    with connect(False) as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO py_types (id, s) VALUES (10, 'rolled back'), (11, 'rolled back')")
        conn.rollback()
        cur.execute("SELECT count(*) FROM py_types WHERE id >= 10")
        assert cur.fetchone() == (0,)
        cur.execute("INSERT INTO py_types (id, s) VALUES (10, 'kept'), (11, 'kept')")
        conn.commit()
        cur.execute("SELECT count(*) FROM py_types WHERE s = 'kept'")
        assert cur.fetchone() == (2,)
        conn.commit()


def error_classes():
    # The SQLSTATE picks the psycopg2.errors class an application catches.
    with connect(True) as conn, conn.cursor() as cur:
        seen = [
            expect_error(cur, "INSERT INTO py_types (id) VALUES (1)", psycopg2.errors.UniqueViolation),
            expect_error(cur, "SELECT * FROM no_such_table", psycopg2.errors.UndefinedTable),
            expect_error(cur, "SELECT no_such_column FROM py_types", psycopg2.errors.UndefinedColumn),
            expect_error(cur, "SELEC 1", psycopg2.errors.SyntaxError),
            expect_error(cur, "SELECT 1 / 0", psycopg2.errors.DivisionByZero),
            expect_error(
                cur,
                "SET search_path = myschema",
                psycopg2.errors.FeatureNotSupported,
            ),
        ]
        cur.execute("SELECT 1")
        assert cur.fetchone() == (1,)
    return "; ".join(m.splitlines()[0] for m in seen)


def failed_transaction():
    # After an error the block refuses everything until rollback(). InFailedSqlTransaction is
    # what applications (and ORMs) take as the cue to roll back.
    with connect(False) as conn, conn.cursor() as cur:
        expect_error(cur, "SELECT 1 / 0", psycopg2.errors.DivisionByZero)
        message = expect_error(cur, "SELECT 1", psycopg2.errors.InFailedSqlTransaction)
        conn.rollback()
        cur.execute("SELECT 1")
        assert cur.fetchone() == (1,)
        return message


def named_cursor():
    # A named cursor is DECLARE, then FETCH FORWARD itersize at a time (design.md D62).
    with connect(False) as conn:
        named = conn.cursor(name="server_side")
        named.itersize = 7000
        named.execute("SELECT id FROM big ORDER BY id")
        first = [r[0] for r in named.fetchmany(10)]
        assert first == list(range(1, 11)), first
        rest = [r[0] for r in named]
        assert rest == list(range(11, BIG + 1)), (len(rest), rest[:3])
        named.close()
        conn.commit()
        return f"{BIG} rows, {named.itersize} per FETCH"


def copy():
    # copy_expert speaks the simple protocol. psycopg2's commit() does nothing when the server
    # reports no block, as pgwire 0.40.7 did after every such COPY FROM (design.md D21).
    rows = '1,"a, b"\n2,\n3,é😀\n'
    with connect(True) as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS py_copy")
        cur.execute("CREATE TABLE py_copy (id int NOT NULL, name text) WITH (shard_key = 'id')")
        cur.copy_expert("COPY py_copy FROM STDIN (FORMAT csv)", io.StringIO(rows))
        out = io.StringIO()
        cur.copy_expert("COPY (SELECT * FROM py_copy ORDER BY id) TO STDOUT (FORMAT csv)", out)
        assert out.getvalue() == rows, out.getvalue()
    with connect(False) as conn, conn.cursor() as cur:
        out = io.StringIO()
        cur.copy_expert("COPY py_copy TO STDOUT", out)
        assert len(out.getvalue().splitlines()) == 3, out.getvalue()
        cur.copy_expert("COPY py_copy FROM STDIN", io.StringIO("4\trolled back\n"))
        conn.rollback()
        cur.copy_expert("COPY py_copy FROM STDIN", io.StringIO("5\tcommitted\n"))
        conn.commit()
    with connect(True) as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM py_copy ORDER BY id")
        ids = [row[0] for row in cur.fetchall()]
        assert ids == [1, 2, 3, 5], ids
        return "COPY FROM in the implicit transaction rolls back and commits with it"


def large_result():
    with connect(True) as conn, conn.cursor() as cur:
        start = time.monotonic()
        cur.execute("SELECT id, k FROM big")
        rows = cur.fetchall()
        assert len(rows) == BIG, len(rows)
        assert sum(r[0] for r in rows) == BIG * (BIG + 1) // 2
        return f"{BIG} rows in {time.monotonic() - start:.1f}s"


def cancel():
    # conn.cancel() from another thread, as a request timeout in an application would do.
    with connect(True) as conn, conn.cursor() as cur:
        timer = threading.Timer(1.0, conn.cancel)
        timer.start()
        start = time.monotonic()
        try:
            cur.execute(LONG)
            raise AssertionError(f"the statement ran to its end: {cur.fetchone()}")
        except psycopg2.errors.QueryCanceled as e:
            took = time.monotonic() - start
        finally:
            timer.cancel()
        assert took < 6, f"cancelled after {took:.1f}s"
        cur.execute("SELECT count(*) FROM big")
        assert cur.fetchone() == (BIG,)
        return f"QueryCanceled {took - 1:.1f}s after the cancel"


def unicode_names():
    with connect(True) as conn, conn.cursor() as cur:
        cur.execute('SELECT \'é😀\' AS "名字"')
        assert cur.description[0].name == "名字", cur.description
        assert cur.fetchone() == ("é😀",)


for name, f in [
    ("psycopg2: a SELECT in psycopg2's implicit transaction", implicit_transaction),
    ("psycopg2: DDL rolls back and commits with the implicit transaction", ddl_in_block),
    ("psycopg2: every type round-trips through adapters and typecasters", round_trip),
    ("psycopg2: commit() and rollback()", transactions),
    ("psycopg2: errors arrive as the class of their SQLSTATE", error_classes),
    ("psycopg2: a failed block raises InFailedSqlTransaction until rollback()", failed_transaction),
    ("psycopg2: a named cursor reads a large result in batches", named_cursor),
    ("psycopg2: copy_expert in autocommit and in the implicit transaction", copy),
    ("psycopg2: fetchall of a large result", large_result),
    ("psycopg2: conn.cancel() stops a running statement", cancel),
    ("psycopg2: Unicode in values and column names", unicode_names),
]:
    check(name, f)
sys.exit(1 if failures else 0)
