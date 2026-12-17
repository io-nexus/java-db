package nexus.io.db.utils;

import static org.junit.Assert.*;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Random;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class JdbcZlibChunksTest {
  private Connection db;
  private Statement sql;

  @Before public void open() throws Exception {
    Class.forName("org.sqlite.JDBC");
    db = DriverManager.getConnection("jdbc:sqlite::memory:");
    sql = db.createStatement();
    sql.execute("CREATE TABLE parts(id TEXT, seq INTEGER, data BLOB, PRIMARY KEY(id,seq))");
  }

  @After public void close() throws Exception {
    if (db != null) db.close();
  }

  private byte[] read(InputStream in) throws IOException {
    ByteArrayOutputStream result = new ByteArrayOutputStream();
    int first = in.read();
    if (first >= 0) result.write(first);
    byte[] bytes = new byte[257];
    int n;
    while ((n = in.read(bytes, 1, 256)) != -1) result.write(bytes, 1, n);
    assertEquals(-1, in.read());
    assertEquals(0, in.read(bytes, 0, 0));
    return result.toByteArray();
  }

  @Test public void roundTripsEmptyAndMultiRowValuesWithOneReusedStatementAndBuffer() throws Exception {
    byte[] input = new byte[92013];
    new Random(37).nextBytes(input);
    byte[] buffer = new byte[4096];
    try (PreparedStatement insert = db.prepareStatement("INSERT INTO parts VALUES (?,?,?)")) {
      for (byte[] value : new byte[][] { new byte[0], input }) {
        insert.setString(1, String.valueOf(value.length));
        try (OutputStream out = JdbcZlibChunks.deflate(JdbcZlibChunks.inserts(insert, 2, 3), buffer)) {
          out.write(value);
        }
        Arrays.fill(buffer, (byte) 0);
        String query = "SELECT seq,data FROM parts WHERE id='" + value.length + "' ORDER BY seq";
        try (ResultSet rows = sql.executeQuery(query); InputStream in = JdbcZlibChunks.inflate(rows)) {
          assertArrayEquals(value, read(in));
        }
        ByteArrayOutputStream packed = new ByteArrayOutputStream();
        try (ResultSet rows = sql.executeQuery(query)) {
          while (rows.next()) {
            assertEquals(0, packed.size() % buffer.length);
            packed.write(rows.getBytes(2));
          }
        }
        try (InputStream legacy = new InflaterInputStream(new ByteArrayInputStream(packed.toByteArray()))) {
          assertArrayEquals(value, read(legacy));
        }
      }
    }
  }

  @Test public void readsExistingZlibAndRejectsMissingCorruptOrTrailingData() throws Exception {
    ByteArrayOutputStream packed = new ByteArrayOutputStream();
    try (DeflaterOutputStream out = new DeflaterOutputStream(packed)) { out.write(255); }
    byte[] bytes = packed.toByteArray();
    try (PreparedStatement insert = db.prepareStatement("INSERT INTO parts VALUES ('a',?,?)")) {
      OutputStream sink = JdbcZlibChunks.inserts(insert, 1, 2);
      sink.write(bytes, 0, 3);
      sink.write(bytes, 3, bytes.length - 3);
      try (ResultSet rows = sql.executeQuery("SELECT seq,data FROM parts ORDER BY seq");
           InputStream in = JdbcZlibChunks.inflate(rows)) {
        assertArrayEquals(new byte[] { -1 }, read(in));
      }
      sink.write(1);
      reject();
      sql.executeUpdate("DELETE FROM parts WHERE seq=2");
      sql.executeUpdate("UPDATE parts SET seq=3 WHERE seq=1");
      reject();
      sql.executeUpdate("UPDATE parts SET seq=1, data=x'FFFF' WHERE seq=3");
      reject();
      sql.executeUpdate("DELETE FROM parts WHERE seq=1");
      reject();
      sql.executeUpdate("UPDATE parts SET data=NULL");
      reject();
      sql.executeUpdate("DELETE FROM parts");
      reject();
    }
  }

  private void reject() throws Exception {
    try (ResultSet rows = sql.executeQuery("SELECT seq,data FROM parts ORDER BY seq");
         InputStream in = JdbcZlibChunks.inflate(rows)) {
      read(in);
      fail("Invalid chunk stream accepted");
    } catch (IOException expected) { assertNotNull(expected.getMessage()); }
  }

  @Test public void sqliteStoresOnlyTheValidPrefixEvenAfterFullAndOffsetWrites() throws Exception {
    byte[] block = new byte[65536];
    new Random(23).nextBytes(block);
    try (PreparedStatement insert = db.prepareStatement("INSERT INTO parts VALUES ('a',?1,"
        + "CASE WHEN length(?2)=?3 THEN ?2 ELSE substr(?2,1,?3) END)")) {
      OutputStream sink = JdbcZlibChunks.inserts(insert, 1, 2, 3);
      sink.write(block);
      sink.write(block, 0, 8192);
      sink.write(block, 0, 1);
      sink.write(block, 0, 0);
      sink.write(block, 5, 23000);
      sink.write(block, 0, block.length - 1);
    }
    try (ResultSet rows = sql.executeQuery("SELECT seq, data FROM parts ORDER BY seq")) {
      int seq = 0;
      for (int length : new int[]{65536, 8192, 1, 23000, 65535}) {
        int offset = length == 23000 ? 5 : 0;
        assertTrue(rows.next());
        assertEquals(seq++, rows.getInt(1));
        assertArrayEquals(Arrays.copyOfRange(block, offset, offset + length), rows.getBytes(2));
      }
      assertFalse(rows.next());
    }
  }

  @Test public void stagedBlocksBorrowOnlyTheTailAndRoundTripAfterTheSourceChanges() throws Exception {
    byte[] buffer = new byte[4096];
    for (int size : new int[]{0, 1234, 19000}) {
      byte[] input = new byte[size];
      new Random(17).nextBytes(input);
      byte[] expected = input.clone();
      JdbcZlibChunks.Writer staged = JdbcZlibChunks.stage(buffer, out -> out.write(input));
      Arrays.fill(input, (byte) 0);
      staged.writeTo(new OutputStream() {
        @Override public void write(int b) { fail(); }
        @Override public void write(byte[] bytes, int offset, int length) {
          if (length == buffer.length) assertNotSame(buffer, bytes);
          else assertSame(buffer, bytes);
        }
      });
      try (PreparedStatement insert = db.prepareStatement("INSERT INTO parts VALUES (?,?,?)")) {
        insert.setString(1, String.valueOf(size));
        staged.writeTo(JdbcZlibChunks.inserts(insert, 2, 3));
      }
      Arrays.fill(buffer, (byte) 0);
      try (ResultSet rows = sql.executeQuery("SELECT seq,data FROM parts WHERE id='" + size + "' ORDER BY seq");
          InputStream in = JdbcZlibChunks.inflate(rows)) {
        assertArrayEquals(expected, read(in));
      }
    }
  }

  @Test public void stagingPropagatesSourceFailuresBeforeAnyInsert() throws Exception {
    IOException failure = new IOException("source");
    try {
      JdbcZlibChunks.stage(new byte[32], out -> { out.write(42); throw failure; });
      fail();
    } catch (IOException expected) { assertSame(failure, expected); }
  }

  @Test public void failedInsertLeavesRollbackToCaller() throws Exception {
    db.setAutoCommit(false);
    try (PreparedStatement insert = db.prepareStatement("INSERT INTO parts VALUES ('a',?,?)")) {
      JdbcZlibChunks.inserts(insert, 1, 2).write(1);
      try {
        JdbcZlibChunks.inserts(insert, 1, 2).write(2);
        fail("Duplicate sequence");
      } catch (IOException e) { assertTrue(e.getCause() instanceof SQLException); }
      assertFalse(insert.isClosed());
      assertFalse(db.getAutoCommit());
      db.rollback();
      assertFalse(sql.executeQuery("SELECT 1 FROM parts").next());
    }
  }
}
