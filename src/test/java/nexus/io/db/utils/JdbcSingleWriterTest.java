package nexus.io.db.utils;

import static org.junit.Assert.*;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class JdbcSingleWriterTest {
  @Rule public TemporaryFolder folder = new TemporaryFolder();
  private final List<Connection> opened = new ArrayList<>();
  private String url;

  @Before public void setup() throws Exception {
    Class.forName("org.sqlite.JDBC");
    url = "jdbc:sqlite:" + folder.newFile("writer.db") + "?busy_timeout=50";
    try (Connection connection = DriverManager.getConnection(url)) {
      update(connection, "CREATE TABLE entries (value INTEGER)");
    }
  }

  private Connection open() throws SQLException {
    Connection connection = DriverManager.getConnection(url);
    opened.add(connection);
    return connection;
  }

  private static void update(Connection connection, String sql) throws SQLException {
    try (Statement statement = connection.createStatement()) {
      statement.executeUpdate(sql);
    }
  }

  private int count() throws SQLException {
    try (Connection connection = DriverManager.getConnection(url); Statement statement = connection.createStatement();
        java.sql.ResultSet result = statement.executeQuery("SELECT count(*) FROM entries")) {
      assertTrue(result.next());
      return result.getInt(1);
    }
  }

  @Test public void serializesTransactionsAndOwnsTheConnection() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(4);
    JdbcSingleWriter writer = new JdbcSingleWriter(this::open);
    try (JdbcSingleWriter active = writer) {
      assertTrue(opened.isEmpty());
      List<Future<?>> writes = new ArrayList<>();
      for (int i = 0; i < 40; i++) {
        writes.add(pool.submit(() -> {
          active.execute(c -> {
            assertTrue(c.getAutoCommit());
            c.setAutoCommit(false);
            update(c, "INSERT INTO entries VALUES (1)");
            c.commit();
            c.setAutoCommit(true);
          });
          return null;
        }));
      }
      for (Future<?> write : writes) write.get(10, TimeUnit.SECONDS);
      assertEquals(40, count());
      assertEquals(1, opened.size());
    } finally {
      pool.shutdownNow();
    }
    assertTrue(opened.get(0).isClosed());
    writer.close();
    try { writer.execute(c -> fail()); fail(); } catch (IllegalStateException expected) { }
    assertEquals(1, opened.size());
  }

  @Test public void rollsBackFailuresAndUnfinishedTransactionsWithoutRetryingCommittedWork() throws Exception {
    try (JdbcSingleWriter writer = new JdbcSingleWriter(this::open)) {
      SQLException cause = new SQLException("after commit");
      try {
        writer.execute(c -> {
          update(c, "INSERT INTO entries VALUES (1)");
          c.setAutoCommit(false);
          update(c, "INSERT INTO entries VALUES (2)");
          throw cause;
        });
        fail();
      } catch (SQLException expected) { assertSame(cause, expected); }
      assertTrue(opened.get(0).isClosed());
      try {
        writer.execute(c -> {
          c.setAutoCommit(false);
          update(c, "INSERT INTO entries VALUES (3)");
        });
        fail();
      } catch (SQLException expected) { assertTrue(expected.getMessage().contains("Unfinished")); }
      assertTrue(opened.get(1).isClosed());
      writer.execute(c -> update(c, "INSERT INTO entries VALUES (4)"));
      assertEquals(3, opened.size());
      assertEquals(2, count());
    }
  }

  @Test public void lockedDatabaseFailsOnceAndNextCallReopens() throws Exception {
    try (JdbcSingleWriter writer = new JdbcSingleWriter(this::open); Connection other = DriverManager.getConnection(url)) {
      other.setAutoCommit(false);
      update(other, "INSERT INTO entries VALUES (1)");
      try {
        writer.execute(c -> update(c, "INSERT INTO entries VALUES (2)"));
        fail();
      } catch (SQLException expected) { assertEquals(5, expected.getErrorCode()); }
      other.rollback();
      assertTrue(opened.get(0).isClosed());
      writer.execute(c -> update(c, "INSERT INTO entries VALUES (3)"));
      assertEquals(2, opened.size());
      assertEquals(1, count());
    }
  }

  @Test public void closeWaitsForActiveWorkAndRejectsReentry() throws Exception {
    ExecutorService pool = Executors.newFixedThreadPool(2);
    CountDownLatch entered = new CountDownLatch(1), closing = new CountDownLatch(1);
    try (JdbcSingleWriter writer = new JdbcSingleWriter(this::open)) {
      Future<?> write = pool.submit(() -> {
        writer.execute(c -> {
          try { writer.execute(nested -> fail()); fail(); } catch (IllegalStateException expected) { }
          try { writer.close(); fail(); } catch (IllegalStateException expected) { }
          entered.countDown();
          assertTrue(closing.await(5, TimeUnit.SECONDS));
          update(c, "INSERT INTO entries VALUES (1)");
        });
        return null;
      });
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      Future<?> close = pool.submit(() -> { closing.countDown(); writer.close(); return null; });
      write.get(10, TimeUnit.SECONDS);
      close.get(10, TimeUnit.SECONDS);
      assertTrue(opened.get(0).isClosed());
      assertEquals(1, count());
    } finally {
      pool.shutdownNow();
    }
  }
}
