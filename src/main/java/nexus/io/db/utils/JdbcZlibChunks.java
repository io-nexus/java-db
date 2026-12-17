package nexus.io.db.utils;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.zip.DataFormatException;
import java.util.zip.Deflater;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.Inflater;
import java.util.zip.ZipException;

/** One zlib stream per ordered group of BLOB rows. The caller owns all JDBC resources and the transaction. */
public final class JdbcZlibChunks {
  private JdbcZlibChunks() {}

  /** Each nonempty write inserts one row, numbered from zero. Bind the other parameters first. */
  public static OutputStream inserts(PreparedStatement insert, int sequenceIndex, int dataIndex) {
    return inserts(insert, sequenceIndex, dataIndex, 0);
  }

  /**
   * Also bind the valid byte count. The SQL must store only that prefix, e.g. SQLite
   * substr(?3,1,?4) for dataIndex=3 and lengthIndex=4. For large prefixes the driver
   * sees the entire scratch array; use only with a trusted local database and private buffers.
   * A zero lengthIndex selects the exact-array binding of the three-argument overload.
   */
  public static OutputStream inserts(PreparedStatement insert, int sequenceIndex, int dataIndex, int lengthIndex) {
    return new OutputStream() {
      private int sequence;

      @Override public void write(int value) throws IOException {
        write(new byte[] { (byte) value });
      }

      @Override public void write(byte[] bytes, int offset, int length) throws IOException {
        if (offset < 0 || length < 0 || offset > bytes.length - length) throw new IndexOutOfBoundsException();
        if (length == 0) return;
        try {
          insert.setInt(sequenceIndex, sequence);
          // Small tails are cheaper to copy than to pass a mostly empty buffer through JDBC.
          boolean prefix = lengthIndex != 0 && offset == 0 && length >= 8192 && length >= bytes.length / 8;
          insert.setBytes(dataIndex, length == bytes.length || prefix ? bytes : Arrays.copyOfRange(bytes, offset, offset + length));
          if (lengthIndex != 0) insert.setInt(lengthIndex, length);
          if (insert.executeUpdate() != 1) throw new IOException("Expected one inserted chunk");
          sequence++;
        } catch (SQLException e) {
          throw new IOException(e);
        }
      }
    };
  }

  /** Borrow the buffer until close. Each write to chunks is a full block except possibly the last. */
  public static OutputStream deflate(OutputStream chunks, byte[] buffer) {
    if (buffer.length == 0) throw new IllegalArgumentException("Empty chunk buffer");
    return new DeflaterOutputStream(chunks, new Deflater(Deflater.BEST_SPEED), 1) {
      private int used;
      {
        buf = buffer; // DeflaterOutputStream has no constructor taking a preallocated buffer.
      }

      @Override protected void deflate() throws IOException {
        used += def.deflate(buf, used, buf.length - used);
        if (used == buf.length || (def.finished() && used > 0)) {
          int length = used;
          used = 0;
          out.write(buf, 0, length);
        }
      }

      @Override public void close() throws IOException {
        try {
          super.close();
        } finally {
          def.end();
        }
      }
    };
  }

  @FunctionalInterface
  public interface Writer {
    void writeTo(OutputStream out) throws IOException;
  }

  /**
   * Compress bounded input now, before acquiring a writer or starting a transaction.
   * The result owns copies of full blocks but borrows buffer for the final partial block.
   * Do not reuse buffer until the result has been written. For unbounded inputs use deflate directly.
   */
  public static Writer stage(byte[] buffer, Writer source) throws IOException {
    class Blocks extends OutputStream implements Writer {
      private final ArrayList<byte[]> full = new ArrayList<>();
      private int tail;

      @Override public void write(int b) { throw new UnsupportedOperationException(); }

      @Override public void write(byte[] bytes, int offset, int length) {
        // deflate emits the borrowed buffer from offset zero; only full blocks can be overwritten.
        if (length == buffer.length) full.add(buffer.clone());
        else tail = length;
      }

      @Override public void writeTo(OutputStream out) throws IOException {
        for (byte[] block : full) out.write(block);
        if (tail > 0) out.write(buffer, 0, tail);
      }
    }
    Blocks blocks = new Blocks();
    try (OutputStream out = deflate(blocks, buffer)) {
      source.writeTo(out);
    }
    return blocks;
  }

  /** Read a fresh SELECT sequence, data ... ORDER BY sequence. Read to EOF for integrity checks. */
  public static InputStream inflate(ResultSet rows) {
    return new InputStream() {
      private final Inflater inflater = new Inflater();
      private final byte[] single = new byte[1];
      private long sequence;
      private boolean eof;
      private boolean closed;

      @Override public int read() throws IOException {
        return read(single, 0, 1) < 0 ? -1 : single[0] & 255;
      }

      @Override public int read(byte[] bytes, int offset, int length) throws IOException {
        if (closed) throw new IOException("Stream closed");
        if (offset < 0 || length < 0 || offset > bytes.length - length) throw new IndexOutOfBoundsException();
        if (length == 0) return 0;
        if (eof) return -1;
        try {
          while (!inflater.finished()) {
            if (inflater.needsDictionary()) throw new ZipException("Unexpected zlib dictionary");
            if (inflater.needsInput()) {
              if (!rows.next()) throw new EOFException("Incomplete zlib stream");
              if (rows.getLong(1) != sequence || rows.wasNull()) throw new IOException("Expected chunk " + sequence);
              byte[] data = rows.getBytes(2);
              if (data == null || data.length == 0) throw new IOException("Empty chunk " + sequence);
              inflater.setInput(data);
              sequence++;
            }
            int count = inflater.inflate(bytes, offset, length);
            if (count > 0) return count;
          }
          if (inflater.getRemaining() != 0 || rows.next()) throw new ZipException("Trailing zlib data");
          eof = true;
          return -1;
        } catch (SQLException | DataFormatException e) {
          throw new IOException(e);
        }
      }

      @Override public void close() {
        closed = true;
        inflater.end();
      }
    };
  }
}
