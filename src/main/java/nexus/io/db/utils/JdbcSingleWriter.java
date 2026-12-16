package nexus.io.db.utils;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Serializes writes on one lazily opened JDBC connection, without a pool or worker thread.
 * The factory must supply a dedicated auto-commit connection. Callbacks own their statements,
 * must return in auto-commit mode and must not retain the connection or change session settings.
 * Failed work is never replayed: discard the connection even if the commit outcome is unknown.
 */
public final class JdbcSingleWriter implements AutoCloseable {
  @FunctionalInterface
  public interface Work {
    void run(Connection connection) throws Exception;
  }

  private final Callable<Connection> factory;
  private final ReentrantLock lock = new ReentrantLock(true);
  private Connection connection;
  private boolean closed;

  public JdbcSingleWriter(Callable<Connection> factory) {
    this.factory = factory;
  }

  public void execute(Work work) throws Exception {
    if (lock.isHeldByCurrentThread()) throw new IllegalStateException("Nested writer operation");
    lock.lock();
    try {
      if (closed) throw new IllegalStateException("Writer is closed");
      if (connection == null) {
        connection = factory.call();
        if (!connection.getAutoCommit()) throw new SQLException("Writer requires auto-commit");
      }
      work.run(connection);
      if (!connection.getAutoCommit()) throw new SQLException("Unfinished writer transaction");
    } catch (Exception | Error failure) {
      Connection failed = connection;
      connection = null;
      if (failed != null) {
        try (Connection discarded = failed) {
          if (!discarded.getAutoCommit()) discarded.rollback();
        } catch (Exception cleanup) {
          failure.addSuppressed(cleanup);
        }
      }
      throw failure;
    } finally {
      lock.unlock();
    }
  }

  /** Wait for any current operation and reject subsequent writes. */
  @Override public void close() throws SQLException {
    if (lock.isHeldByCurrentThread()) throw new IllegalStateException("Cannot close inside writer operation");
    lock.lock();
    try {
      closed = true;
      Connection current = connection;
      connection = null;
      if (current != null) current.close();
    } finally {
      lock.unlock();
    }
  }
}
