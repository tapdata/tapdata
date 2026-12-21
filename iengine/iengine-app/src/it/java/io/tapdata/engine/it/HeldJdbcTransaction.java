package io.tapdata.engine.it;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * 独立可控 JDBC 事务会话兼容包装（底层统一委托给 {@code tapdata-baseit} 的
 * {@link io.tapdata.testsupport.db.HeldJdbcTransaction}，保留原包路径兼容开源/闭源存量 IT）。
 */
public final class HeldJdbcTransaction implements AutoCloseable {

    private final io.tapdata.testsupport.db.HeldJdbcTransaction delegate;

    HeldJdbcTransaction(Connection connection) throws SQLException {
        this.delegate = new io.tapdata.testsupport.db.HeldJdbcTransaction(connection);
    }

    public HeldJdbcTransaction execute(String sql) throws SQLException {
        delegate.execute(sql);
        return this;
    }

    public int executeUpdate(String sql, Object... params) throws SQLException {
        return delegate.executeUpdate(sql, params);
    }

    public HeldJdbcTransaction savepoint(String name) throws SQLException {
        delegate.savepoint(name);
        return this;
    }

    public HeldJdbcTransaction rollbackTo(String name) throws SQLException {
        delegate.rollbackTo(name);
        return this;
    }

    public void commit() throws SQLException {
        delegate.commit();
    }

    public void rollback() throws SQLException {
        delegate.rollback();
    }

    @Override
    public void close() {
        delegate.close();
    }
}
