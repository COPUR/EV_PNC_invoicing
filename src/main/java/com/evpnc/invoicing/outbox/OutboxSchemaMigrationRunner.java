package com.evpnc.invoicing.outbox;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DataSourceUtils;
/** Executes versioned SQL migrations and Spring-transaction-aware JDBC statements via {@link DataSourceUtils}. */
public final class OutboxSchemaMigrationRunner {
    @FunctionalInterface public interface PsAction<T> { T run(PreparedStatement ps) throws SQLException; }
    @FunctionalInterface public interface RsMap<T> { T map(ResultSet rs) throws SQLException; }
    static final String V1_SCRIPT = "/db/migration/V1__invoicing_outbox.sql";
    private OutboxSchemaMigrationRunner() { } public static void migrate(DataSource ds) { migrate(ds, V1_SCRIPT); }
    static void migrate(DataSource ds, String script) { List<String> stmts = loadStatements(script);
        Connection c = DataSourceUtils.getConnection(Objects.requireNonNull(ds));
        boolean tx = !DataSourceUtils.isConnectionTransactional(c, ds); boolean prev = true; try {
            if (tx) { prev = c.getAutoCommit(); if (prev) { c.setAutoCommit(false); } }
            try (Statement st = c.createStatement()) { for (String sql : stmts) { st.execute(sql); }
                if (tx) { c.commit(); } } catch (SQLException ex) { if (tx) { c.rollback(); } throw ex; }
        } catch (SQLException ex) { throw new IllegalStateException("Failed migration " + script, ex); } finally {
            if (tx) { try { if (c.getAutoCommit() != prev) { c.setAutoCommit(prev); } }
                catch (SQLException e) { /* ig */ } } DataSourceUtils.releaseConnection(c, ds); } }
    static List<String> loadStatements(String script) {
        try (InputStream in = OutboxSchemaMigrationRunner.class.getResourceAsStream(script)) {
            if (in == null) { throw new IllegalStateException("Missing SQL migration: " + script); }
            return Arrays.stream(new String(in.readAllBytes(), StandardCharsets.UTF_8).split(";"))
                .map(String::trim).filter(s -> !s.isEmpty()).toList();
        } catch (IOException ex) { throw new IllegalStateException("Failed reading " + script, ex); } }
    public static <T> T withStmt(DataSource ds, String sql, String err, List<Object> params, PsAction<T> action) {
        List<Array> arrays = new ArrayList<>(); Connection conn = DataSourceUtils.getConnection(ds);
        try (PreparedStatement ps = conn.prepareStatement(sql)) { for (int i = 0; i < params.size(); i++) {
                Object v = params.get(i); if (v instanceof String[] arr) {
                    Array a = conn.createArrayOf("varchar", arr); arrays.add(a); ps.setArray(i + 1, a);
                } else { ps.setObject(i + 1, v); } } return action.run(ps);
        } catch (SQLException ex) { throw new IllegalStateException(err, ex); } finally {
            for (Array a : arrays) { try { a.free(); } catch (SQLException ignored) { /* best-effort */ } }
            DataSourceUtils.releaseConnection(conn, ds); } } }
