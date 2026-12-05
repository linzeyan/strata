// T9: pgjdbc against strata; examples/verify/clients.rs runs it with the JDK's source launcher:
// java -cp /usr/share/java/postgresql.jar Clients.java <jdbc url>. The aggregator holds `big`
// (clients.rs creates it). Prints a PASS or FAIL line per check, the format of the Rust suites'
// Report.
//
// pgjdbc speaks only the extended protocol (design.md D20): a statement is Parse, Bind, Execute,
// each parameter typed by the setter that bound it; from its fifth run a PreparedStatement is
// prepared by name and asks for binary results. These checks pin down what a Java application
// sees: values round-trip both ways, batches, transactions, SQLStates, CopyManager in a
// transaction (D21), fetchSize, cancel and query timeouts, and DatabaseMetaData (D22).

import java.io.StringReader;
import java.io.StringWriter;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.postgresql.PGConnection;
import org.postgresql.PGStatement;
import org.postgresql.copy.CopyManager;

public class Clients {
    // clients.rs: rows of `big`, and a self-join on its k that runs for minutes.
    static final int BIG = 200_000;
    static final String LONG = "SELECT count(*) FROM big a JOIN big b ON a.k = b.k";

    static String url;
    static int failures = 0;

    interface Check {
        String run() throws Exception;
    }

    static void check(String name, Check f) {
        try {
            String detail = f.run();
            boolean none = detail == null || detail.isEmpty();
            System.out.println("PASS " + name + (none ? "" : " (" + detail + ")"));
        } catch (Throwable e) {
            failures++;
            System.out.println(("FAIL " + name + ": " + e).replace("\n", " "));
        }
        System.out.flush();
    }

    static Connection connect() throws SQLException {
        return DriverManager.getConnection(url);
    }

    static void ensure(boolean ok, String what) {
        if (!ok) {
            throw new AssertionError(what);
        }
    }

    /** Runs `sql`, which must fail with SQLState `state`; returns the message. */
    static String expectState(Statement st, String sql, String state) {
        try {
            st.execute(sql);
        } catch (SQLException e) {
            ensure(state.equals(e.getSQLState()), e.getSQLState() + " instead of " + state + ": " + e.getMessage());
            return e.getMessage().lines().findFirst().orElse("");
        }
        throw new AssertionError("accepted: " + sql);
    }

    static List<Long> ids(Connection c, long low, long high) throws SQLException {
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT id FROM jdbc_types WHERE id BETWEEN ? AND ? ORDER BY id")) {
            ps.setLong(1, low);
            ps.setLong(2, high);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
            }
        }
        return ids;
    }

    static String connection() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SHOW TimeZone")) {
            rs.next();
            String tz = rs.getString(1);
            // pgjdbc sends the JVM's zone (clients.rs runs it in Asia/Taipei), which the session
            // takes, as in Postgres (design.md D60, D61).
            ensure(tz.equals("Asia/Taipei"), "TimeZone " + tz);
            DatabaseMetaData md = c.getMetaData();
            return "server " + md.getDatabaseProductVersion() + ", pgjdbc " + md.getDriverVersion() + ", TimeZone " + tz;
        }
    }

    static String createTables() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.execute("CREATE TABLE jdbc_types (id bigint PRIMARY KEY, s text, f double precision, n bigint, "
                    + "b boolean, d date, ts timestamp, tz timestamptz) WITH (shard_key = 'id')");
            st.execute("CREATE TABLE jdbc_copy (id int NOT NULL, name text) WITH (shard_key = 'id')");
        }
        return "";
    }

    static final Object[][] VALUES = {
        {1L, "plain", 1.5, 42L, true, LocalDate.of(2024, 2, 29), LocalDateTime.of(2024, 2, 29, 23, 59, 59, 123456000),
            OffsetDateTime.of(2024, 2, 29, 23, 59, 59, 123456000, ZoneOffset.UTC)},
        {2L, "it's \\ a \"quote\"; --", -2.25, Long.MIN_VALUE, false, LocalDate.of(1, 1, 1),
            LocalDateTime.of(1, 1, 1, 0, 0), OffsetDateTime.of(1970, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC)},
        {3L, "é😀名字", Double.POSITIVE_INFINITY, Long.MAX_VALUE, true, LocalDate.of(9999, 12, 31),
            LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999000),
            OffsetDateTime.of(2000, 6, 1, 12, 0, 0, 0, ZoneOffset.ofHours(8))},
        {4L, null, null, null, null, null, null, null},
        {5L, "line\nbreak\ttab", 1e-300, 0L, false, LocalDate.of(2000, 1, 1), LocalDateTime.of(2000, 1, 1, 0, 0, 0, 1000),
            OffsetDateTime.of(2038, 1, 19, 3, 14, 8, 0, ZoneOffset.UTC)},
    };
    static final int[] SQL_TYPES = {
        Types.BIGINT, Types.VARCHAR, Types.DOUBLE, Types.BIGINT, Types.BOOLEAN, Types.DATE, Types.TIMESTAMP,
        Types.TIMESTAMP_WITH_TIMEZONE,
    };

    static Object[] read(ResultSet rs) throws SQLException {
        return new Object[] {
            rs.getObject(1, Long.class), rs.getString(2), rs.getObject(3, Double.class), rs.getObject(4, Long.class),
            rs.getObject(5, Boolean.class), rs.getObject(6, LocalDate.class), rs.getObject(7, LocalDateTime.class),
            rs.getObject(8, OffsetDateTime.class),
        };
    }

    /** Timestamps with a zone compare by instant: they come back in the session's zone. */
    static boolean same(Object[] want, Object[] got) {
        for (int i = 0; i < want.length; i++) {
            if (want[i] instanceof OffsetDateTime w && got[i] instanceof OffsetDateTime g) {
                if (!w.isEqual(g)) {
                    return false;
                }
            } else if (!Objects.equals(want[i], got[i])) {
                return false;
            }
        }
        return true;
    }

    // Each row is bound with the setter of its column's Java type; the fifth INSERT and the reads
    // from the fifth on run as a named statement, whose results pgjdbc asks for in binary.
    static String roundTrip() throws Exception {
        try (Connection c = connect();
                PreparedStatement insert = c.prepareStatement("INSERT INTO jdbc_types VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
                PreparedStatement select = c.prepareStatement(
                        "SELECT id, s, f, n, b, d, ts, tz FROM jdbc_types WHERE id BETWEEN 1 AND 5 ORDER BY id")) {
            for (Object[] row : VALUES) {
                for (int i = 0; i < row.length; i++) {
                    if (row[i] == null) {
                        insert.setNull(i + 1, SQL_TYPES[i]);
                    } else {
                        insert.setObject(i + 1, row[i]);
                    }
                }
                ensure(insert.executeUpdate() == 1, "INSERT did not report 1 row");
            }
            for (int run = 1; run <= 6; run++) {
                try (ResultSet rs = select.executeQuery()) {
                    for (Object[] want : VALUES) {
                        ensure(rs.next(), "run " + run + ": too few rows");
                        Object[] got = read(rs);
                        ensure(same(want, got), "run " + run + ": wrote " + Arrays.toString(want) + ", read " + Arrays.toString(got));
                    }
                    ensure(!rs.next(), "run " + run + ": too many rows");
                }
            }
            ensure(select.unwrap(PGStatement.class).isUseServerPrepare(), "the SELECT was never prepared by name");
            return "6 reads, the last ones as a named statement";
        }
    }

    static String prepareThreshold() throws Exception {
        try (Connection c = connect(); PreparedStatement ps = c.prepareStatement("SELECT n FROM jdbc_types WHERE id = ?")) {
            long[] ids = {1, 2, 3, 5, 1, 2, 3, 5, 1, 2};
            for (long id : ids) {
                ps.setLong(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    ensure(rs.next(), "no row for id " + id);
                    Object want = VALUES[(int) id - 1][3];
                    Object got = rs.getObject(1, Long.class);
                    ensure(Objects.equals(want, got), "id " + id + ": " + got + ", want " + want);
                }
            }
            PGStatement pg = ps.unwrap(PGStatement.class);
            ensure(pg.isUseServerPrepare(), "never prepared by name");
            return ids.length + " runs, prepared by name from run " + pg.getPrepareThreshold();
        }
    }

    static String batch() throws Exception {
        try (Connection c = connect(); PreparedStatement ps = c.prepareStatement("INSERT INTO jdbc_types (id, n) VALUES (?, ?)")) {
            for (int i = 0; i < 1000; i++) {
                ps.setLong(1, 1000 + i);
                ps.setLong(2, i);
                ps.addBatch();
            }
            int[] counts = ps.executeBatch();
            ensure(counts.length == 1000 && Arrays.stream(counts).allMatch(n -> n == 1),
                    counts.length + " counts: " + Arrays.toString(Arrays.copyOf(counts, Math.min(5, counts.length))));
            try (Statement st = c.createStatement();
                    ResultSet rs = st.executeQuery("SELECT count(*), sum(n) FROM jdbc_types WHERE id BETWEEN 1000 AND 1999")) {
                rs.next();
                ensure(rs.getLong(1) == 1000 && rs.getLong(2) == 499500, rs.getLong(1) + " rows, sum " + rs.getLong(2));
            }
            return "1000 INSERTs before one Sync";
        }
    }

    // Postgres runs a batch up to its Sync in one implicit transaction and rolls the first INSERT
    // back with it (design.md D59).
    static String batchError() throws Exception {
        try (Connection c = connect(); PreparedStatement ps = c.prepareStatement("INSERT INTO jdbc_types (id) VALUES (?)")) {
            for (long id : new long[] {2000, 1, 2002}) {
                ps.setLong(1, id);
                ps.addBatch();
            }
            String state;
            try {
                ps.executeBatch();
                throw new AssertionError("a batch with a duplicate key succeeded");
            } catch (BatchUpdateException e) {
                SQLException cause = e.getNextException() != null ? e.getNextException() : e;
                state = cause.getSQLState();
            }
            ensure("23505".equals(state), "SQLState " + state);
            List<Long> ids = ids(c, 2000, 2002);
            ensure(ids.isEmpty(), "ids " + ids);
            return "23505; neither the INSERT before the error nor the one after it is there";
        }
    }

    static String transactions() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            c.setAutoCommit(false);
            st.executeUpdate("INSERT INTO jdbc_types (id, s) VALUES (10, 'rolled back')");
            c.rollback();
            ensure(ids(c, 10, 10).isEmpty(), "the rolled back row is there");
            st.executeUpdate("INSERT INTO jdbc_types (id, s) VALUES (10, 'kept')");
            c.commit();
            c.setAutoCommit(true);
            ensure(ids(c, 10, 10).equals(List.of(10L)), "the committed row is not there");
        }
        return "";
    }

    static String sqlStates() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            List<String> seen = new ArrayList<>();
            seen.add(expectState(st, "INSERT INTO jdbc_types (id) VALUES (1)", "23505"));
            seen.add(expectState(st, "SELECT * FROM no_such_table", "42P01"));
            seen.add(expectState(st, "SELECT no_such_column FROM jdbc_types", "42703"));
            seen.add(expectState(st, "SELEC 1", "42601"));
            seen.add(expectState(st, "SELECT 1 / 0", "22012"));
            try (PreparedStatement ps = c.prepareStatement("SELECT ?::int")) {
                ps.setString(1, "x");
                ps.executeQuery();
                throw new AssertionError("'x' read as an int");
            } catch (SQLException e) {
                ensure("22P02".equals(e.getSQLState()), e.getSQLState() + ": " + e.getMessage());
            }
            try (ResultSet rs = st.executeQuery("SELECT 1")) {
                rs.next();
                ensure(rs.getInt(1) == 1, "SELECT 1 after the errors");
            }
            return String.join("; ", seen);
        }
    }

    static String failedTransaction() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            c.setAutoCommit(false);
            expectState(st, "SELECT 1 / 0", "22012");
            String message = expectState(st, "SELECT 1", "25P02");
            c.rollback();
            try (ResultSet rs = st.executeQuery("SELECT 1")) {
                rs.next();
                ensure(rs.getInt(1) == 1, "SELECT 1 after rollback");
            }
            c.commit();
            return message;
        }
    }

    static String copy() throws Exception {
        String rows = "2,\"a, b\"\n3,\n4,é😀\n";
        try (Connection c = connect()) {
            CopyManager copy = c.unwrap(PGConnection.class).getCopyAPI();
            c.setAutoCommit(false);
            copy.copyIn("COPY jdbc_copy (id, name) FROM STDIN", new StringReader("1\trolled back\n"));
            c.rollback();
            long n = copy.copyIn("COPY jdbc_copy (id, name) FROM STDIN (FORMAT csv)", new StringReader(rows));
            c.commit();
            ensure(n == 3, "copyIn reported " + n + " rows");
            StringWriter out = new StringWriter();
            copy.copyOut("COPY (SELECT id, name FROM jdbc_copy ORDER BY id) TO STDOUT (FORMAT csv)", out);
            c.commit();
            ensure(out.toString().equals(rows), "read back " + out);
            return "copyIn rolls back and commits with the transaction";
        }
    }

    // With autocommit off, pgjdbc reads a result fetchSize rows at a time from a portal.
    static String fetchSize() throws Exception {
        try (Connection c = connect()) {
            c.setAutoCommit(false);
            long n = 0;
            long sum = 0;
            long start = System.nanoTime();
            try (Statement st = c.createStatement()) {
                st.setFetchSize(1000);
                try (ResultSet rs = st.executeQuery("SELECT id, k FROM big")) {
                    while (rs.next()) {
                        n++;
                        sum += rs.getLong(1);
                    }
                }
            }
            c.commit();
            ensure(n == BIG && sum == (long) BIG * (BIG + 1) / 2, n + " rows, sum " + sum);
            return String.format("%d rows, 1000 per fetch, in %.1fs", n, (System.nanoTime() - start) / 1e9);
        }
    }

    static String cancel() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            Thread canceller = new Thread(() -> {
                try {
                    Thread.sleep(1000);
                    st.cancel();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            canceller.start();
            long start = System.nanoTime();
            try {
                st.executeQuery(LONG);
                throw new AssertionError("the statement ran to its end");
            } catch (SQLException e) {
                ensure("57014".equals(e.getSQLState()), e.getSQLState() + ": " + e.getMessage());
            }
            double took = (System.nanoTime() - start) / 1e9;
            canceller.join();
            ensure(took < 6, String.format("cancelled after %.1fs", took));
            try (ResultSet rs = st.executeQuery("SELECT count(*) FROM big")) {
                rs.next();
                ensure(rs.getLong(1) == BIG, "count " + rs.getLong(1));
            }
            return String.format("57014 %.1fs after the cancel", took - 1);
        }
    }

    static String queryTimeout() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.setQueryTimeout(1);
            long start = System.nanoTime();
            try {
                st.executeQuery(LONG);
                throw new AssertionError("the statement ran to its end");
            } catch (SQLException e) {
                ensure("57014".equals(e.getSQLState()), e.getSQLState() + ": " + e.getMessage());
            }
            double took = (System.nanoTime() - start) / 1e9;
            ensure(took < 6, String.format("timed out after %.1fs", took));
            return String.format("57014 after %.1fs", took);
        }
    }

    static String metadata() throws Exception {
        try (Connection c = connect()) {
            DatabaseMetaData md = c.getMetaData();
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = md.getTables(null, null, "big", new String[] {"TABLE"})) {
                while (rs.next()) {
                    tables.add(rs.getString("TABLE_NAME"));
                }
            }
            ensure(tables.equals(List.of("big")), "getTables: " + tables);
            List<String> columns = new ArrayList<>();
            try (ResultSet rs = md.getColumns(null, null, "big", null)) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME") + " " + rs.getString("TYPE_NAME"));
                }
            }
            ensure(columns.equals(List.of("id int8", "k int8")), "getColumns: " + columns);
            return "getTables and getColumns find big";
        }
    }

    static String unicode() throws Exception {
        try (Connection c = connect(); PreparedStatement ps = c.prepareStatement("SELECT ?::text AS \"名字\"")) {
            ps.setString(1, "é😀");
            try (ResultSet rs = ps.executeQuery()) {
                ensure(rs.getMetaData().getColumnLabel(1).equals("名字"), "label " + rs.getMetaData().getColumnLabel(1));
                rs.next();
                ensure(rs.getString(1).equals("é😀"), "value " + rs.getString(1));
            }
        }
        return "";
    }

    public static void main(String[] args) {
        url = args[0];
        check("pgjdbc: connects; SHOW TimeZone is the JVM's zone", Clients::connection);
        check("pgjdbc: CREATE TABLE", Clients::createTables);
        check("pgjdbc: every type round-trips through setObject and getObject", Clients::roundTrip);
        check("pgjdbc: a PreparedStatement past prepareThreshold", Clients::prepareThreshold);
        check("pgjdbc: executeBatch", Clients::batch);
        check("pgjdbc: an error in a batch rolls back the statements before it", Clients::batchError);
        check("pgjdbc: commit() and rollback()", Clients::transactions);
        check("pgjdbc: errors carry the SQLState of their cause", Clients::sqlStates);
        check("pgjdbc: a failed block refuses statements (25P02) until rollback()", Clients::failedTransaction);
        check("pgjdbc: CopyManager in a transaction", Clients::copy);
        check("pgjdbc: setFetchSize reads a large result in portal fetches", Clients::fetchSize);
        check("pgjdbc: Statement.cancel() stops a running statement", Clients::cancel);
        check("pgjdbc: setQueryTimeout cancels a long statement", Clients::queryTimeout);
        check("pgjdbc: DatabaseMetaData lists tables and columns", Clients::metadata);
        check("pgjdbc: Unicode in parameters and column labels", Clients::unicode);
        System.exit(failures > 0 ? 1 : 0);
    }
}
