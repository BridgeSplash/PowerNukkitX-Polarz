package org.powernukkitx.level.format.leveldb;

import org.iq80.leveldb.*;
import org.iq80.leveldb.impl.WriteBatchImpl;
import org.iq80.leveldb.util.Slice;
import org.powernukkitx.config.category.ChunkSettings.PolarCompression;
import org.powernukkitx.polarz.PolarStore;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Map;

final class PolarDatabase extends PolarStore implements DB {
    static final String FILE_NAME = "world.polar";

    @FunctionalInterface
    interface SnapshotWriter { void beforePublish() throws IOException; }
    private final SnapshotWriter writer;

    PolarDatabase(Path file) throws IOException { this(file, () -> {}); }

    PolarDatabase(Path file, SnapshotWriter writer) throws IOException {
        this(file, writer, PolarCompression.ZSTD);
    }

    PolarDatabase(Path file, SnapshotWriter writer, PolarCompression compression) throws IOException {
        super(file, Compression.valueOf(compression.name()));
        this.writer = writer;
    }

    @Override protected void beforePublish() throws IOException { writer.beforePublish(); }

    static void create(Path file) throws IOException { initializeEmpty(file); }

    @Override public byte[] get(byte[] key, ReadOptions options) {
        if (options.snapshot() != null) throw new UnsupportedOperationException("Polar snapshots");
        return get(key);
    }

    @Override public WriteBatchImpl createWriteBatch() { return new WriteBatchImpl(); }

    @Override public void write(WriteBatch batch) { apply(convert(batch)); }

    private static Batch convert(WriteBatch source) {
        var batch = new Batch();
        ((WriteBatchImpl) source).forEach(new WriteBatchImpl.Handler() {
            public void put(Slice key, Slice value) { batch.put(key.getBytes(), value.getBytes()); }
            public void delete(Slice key) { batch.delete(key.getBytes()); }
        });
        return batch;
    }

    @Override public Snapshot write(WriteBatch batch, WriteOptions options) {
        if (options.snapshot()) throw new UnsupportedOperationException("Polar snapshots");
        var save = apply(convert(batch), options.sync());
        if (save != null) {
            try { await(save); } catch (IOException e) { throw new UncheckedIOException(e); }
        }
        return null;
    }

    @Override public Snapshot put(byte[] key, byte[] value, WriteOptions options) {
        try (var batch = createWriteBatch()) { return write(batch.put(key, value), options); }
    }

    @Override public Snapshot delete(byte[] key, WriteOptions options) {
        try (var batch = createWriteBatch()) { return write(batch.delete(key), options); }
    }

    @Override public DBIterator iterator() { return new Adapter(entries()); }

    DBIterator prefixIterator(byte[] prefix) { return new Adapter(entries(prefix)); }

    @Override public DBIterator iterator(ReadOptions options) {
        if (options.snapshot() != null) throw new UnsupportedOperationException("Polar snapshots");
        return iterator();
    }

    private record Adapter(Cursor cursor) implements DBIterator {
        public boolean hasNext() { return cursor.hasNext(); }
        public boolean hasPrev() { return cursor.hasPrev(); }
        public Map.Entry<byte[],byte[]> next() { return cursor.next(); }
        public Map.Entry<byte[],byte[]> prev() { return cursor.prev(); }
        public Map.Entry<byte[],byte[]> peekNext() { return cursor.peekNext(); }
        public Map.Entry<byte[],byte[]> peekPrev() { return cursor.peekPrev(); }
        public void seek(byte[] key) { cursor.seek(key); }
        public void seekToFirst() { cursor.seekToFirst(); }
        public void seekToLast() { cursor.seekToLast(); }
        public void close() { cursor.close(); }
    }

    @Override public Snapshot getSnapshot() { throw new UnsupportedOperationException("Polar snapshots"); }
    @Override public long[] getApproximateSizes(Range... ranges) { throw new UnsupportedOperationException("Polar range estimates"); }
    @Override public String getProperty(String name) { return null; }
    @Override public void suspendCompactions() {}
    @Override public void resumeCompactions() {}
    @Override public void compactRange(byte[] start, byte[] limit) {}
}
