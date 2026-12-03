package org.powernukkitx.level.format.leveldb;

import org.powernukkitx.config.category.ChunkSettings.PolarCompression;
import org.iq80.leveldb.DB;
import org.iq80.leveldb.DBIterator;
import org.iq80.leveldb.Range;
import org.iq80.leveldb.ReadOptions;
import org.iq80.leveldb.Snapshot;
import org.iq80.leveldb.WriteBatch;
import org.iq80.leveldb.WriteOptions;
import org.iq80.leveldb.impl.WriteBatchImpl;
import org.iq80.leveldb.util.Slice;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import com.google.common.io.ByteStreams;
import io.airlift.compress.zstd.ZstdInputStream;
import io.airlift.compress.zstd.ZstdOutputStream;
import java.util.zip.InflaterInputStream;

final class PolarDatabase implements DB {
    static final String FILE_NAME = "world.polar";
    private static final int POLAR_MAGIC = 0x506f6c72;
    private static final int LEGACY_MAGIC = 0x504e5831;
    private static final int EXTENSION_MAGIC = 0x504e5832;
    private static final int MAX_RECORD_BYTES = 32 * 1024 * 1024;
    private static final int MAX_RECORD_KEY_BYTES = 4096;
    private static final int ATOMIC_REPLACE_ATTEMPTS = 6;


    @FunctionalInterface
    interface SnapshotWriter {
        void beforePublish() throws IOException;
    }

    private final PolarCompression compression;
    private final SnapshotWriter writer;
    private final Path file;
    private final Map<ByteBuffer, byte[]> changes = new HashMap<>();
    private IndexedPolarFile index;
    private boolean detach = true;
    private static final ExecutorService WRITERS = Executors.newFixedThreadPool(2,
            Thread.ofPlatform().daemon().name("Polar snapshot writer-", 0).factory());
    private static final System.Logger LOG = System.getLogger(PolarDatabase.class.getName());
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private CompletableFuture<Void> pending;
    private boolean requested;
    private boolean closing;
    private boolean dirty;
    private boolean closed;

    PolarDatabase(Path file) throws IOException {
        this(file, () -> {});
    }

    PolarDatabase(Path file, SnapshotWriter writer) throws IOException {
        this(file, writer, PolarCompression.ZSTD);
    }

    PolarDatabase(Path file, SnapshotWriter writer, PolarCompression compression) throws IOException {
        this.compression = Objects.requireNonNull(compression);
        this.writer = writer;
        this.file = file;
        index = IndexedPolarFile.open(file);
        if (index != null) return;
        try (var channel = FileChannel.open(file, StandardOpenOption.READ);
             var in = new DataInputStream(new BufferedInputStream(Channels.newInputStream(channel)))) {
            if (in.readInt() != POLAR_MAGIC || in.readUnsignedShort() != 7
                    || readVarInt(in) != 0 || in.readUnsignedByte() != 0) {
                throw new IOException("Unsupported PowerNukkitX Polar header");
            }
            int size = readVarInt(in);
            long fileSize = channel.size();
            if (size != fileSize - 8 - varIntSize(size) || in.readByte() != -4 || in.readByte() != 19) {
                throw new IOException("Invalid PowerNukkitX Polar payload");
            }
            int extensionSize = readVarInt(in);
            int magic = in.readInt();
            if (extensionSize < 4 || extensionSize + (long) varIntSize(extensionSize) + 3 != size || !isNativeMagic(magic)) {
                throw new IOException("Missing PowerNukkitX Polar extension");
            }
            var footer = ByteBuffer.allocate(1);
            if (channel.read(footer, fileSize - 1) != 1 || footer.get(0) != 0) {
                throw new IOException("Invalid Polar chunk count footer");
            }
            var compressed = ByteStreams.limit(in, extensionSize - 4L);
            InputStream decoded = magic == LEGACY_MAGIC ? new InflaterInputStream(compressed) : new ZstdInputStream(compressed);
            try (var extension = new DataInputStream(new BufferedInputStream(decoded))) {
                int count = extension.readInt();
                if (count < 0) throw new IOException("Invalid Polar record count");
                for (int i = 0; i < count; i++) {
                    byte[] record = readPackedRecord(extension, magic == LEGACY_MAGIC);
                    if (changes.put(recordKey(record), record) != null) {
                        throw new IOException("Duplicate Polar record");
                    }
                }
                if (extension.read() != -1) throw new IOException("Unexpected Polar extension data");
            }
        }
    }

    private static ByteBuffer recordKey(byte[] record) {
        return ByteBuffer.wrap(Arrays.copyOfRange(record, 2, PolarRecords.valueOffset(record)));
    }

    private byte[] lookup(ByteBuffer key) {
        if (changes.containsKey(key)) return changes.get(key);
        try {
            return index == null ? null : index.load(file, key);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read indexed Polar record in " + file, e);
        }
    }

    private static boolean isNativeMagic(int magic) {
        return magic == LEGACY_MAGIC || magic == EXTENSION_MAGIC;
    }

    static boolean hasNativeHeader(Path file) {
        if (!Files.isRegularFile(file)) return false;
        try (var in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            in.mark(8);
            if (in.readLong() == IndexedPolarFile.MAGIC) return true;
            in.reset();
            if (in.readInt() != POLAR_MAGIC || in.readUnsignedShort() != 7
                    || readVarInt(in) != 0 || in.readUnsignedByte() != 0) return false;
            readVarInt(in);
            in.skipNBytes(2);
            readVarInt(in);
            return isNativeMagic(in.readInt());
        } catch (IOException e) {
            return false;
        }
    }

    static void create(Path file) throws IOException {
        try (var publication = IndexedPolarFile.prepare(file, null, Map.of(), false, PolarCompression.ZSTD)) {
            publication.install(file);
        }
    }

    static void replaceSnapshot(Path pending, Path destination) throws IOException {
        long delayMillis = 10;
        for (int attempt = 1; ; attempt++) {
            try {
                Files.move(pending, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (AccessDeniedException denied) {
                if (attempt == ATOMIC_REPLACE_ATTEMPTS) throw denied;

                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    denied.addSuppressed(interrupted);
                    throw denied;
                }
                delayMillis *= 2;
            }
        }
    }

    void ensureIndexed() throws IOException {
        lock.writeLock().lock();
        try {
            if (index != null) return;
            dirty = true;
        } finally {
            lock.writeLock().unlock();
        }
        flush();
    }

    void flush() throws IOException {
        await(flushAsync());
    }

    CompletableFuture<Void> flushAsync() {
        lock.writeLock().lock();
        try {
            requireOpen();
            return requestSave();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private CompletableFuture<Void> requestSave() {
        if (dirty) {
            requested = true;
            if (pending == null) {
                pending = new CompletableFuture<>();
                WRITERS.execute(this::drainSaves);
            }
        }
        return pending == null ? CompletableFuture.completedFuture(null) : pending;
    }

    private void drainSaves() {
        CompletableFuture<Void> completion;
        try {
            while (true) {
                Map<ByteBuffer, byte[]> snapshot;
                IndexedPolarFile base;
                lock.writeLock().lock();
                try {
                    if (!requested) {
                        completion = pending;
                        pending = null;
                        break;
                    }
                    snapshot = new HashMap<>(changes);
                    base = index;
                    requested = false;
                    dirty = false;
                } finally {
                    lock.writeLock().unlock();
                }
                writer.beforePublish();
                try (var publication = IndexedPolarFile.prepare(file, base, snapshot, detach, compression)) {
                    lock.writeLock().lock();
                    try {
                        publication.install(file);
                        index = publication.index();
                        detach = false;
                        snapshot.forEach((key, value) -> changes.remove(key, value));
                    } finally {
                        lock.writeLock().unlock();
                    }
                }
            }
            completion.complete(null);
        } catch (Throwable failure) {
            lock.writeLock().lock();
            try {
                dirty = true;
                completion = pending;
                pending = null;
                requested = false;
            } finally {
                lock.writeLock().unlock();
            }
            completion.completeExceptionally(failure);
            LOG.log(System.Logger.Level.ERROR, "Failed to save Polar snapshot " + file, failure);
            if (failure instanceof Error error) throw error;
        }
    }

    private static void await(CompletableFuture<Void> save) throws IOException {
        try {
            save.join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof IOException failure) throw failure;
            throw e;
        }
    }

    private static byte[] readPackedRecord(DataInputStream in, boolean legacy) throws IOException {
        int keyLength = legacy ? in.readInt() : readVarInt(in);
        if (keyLength < 0 || keyLength > MAX_RECORD_KEY_BYTES) throw new IOException("Invalid Polar key length");
        byte[] key = null;
        if (legacy) {
            key = new byte[keyLength];
            in.readFully(key);
        }
        int valueLength = legacy ? in.readInt() : readVarInt(in);
        if (valueLength < 0 || valueLength > MAX_RECORD_BYTES) throw new IOException("Invalid Polar value length");
        if (legacy) {
            byte[] value = new byte[valueLength];
            in.readFully(value);
            return PolarRecords.pack(key, value);
        }
        int storedLength = readVarInt(in);
        if (storedLength > valueLength) throw new IOException("Invalid packed Polar value length");
        byte[] record = PolarRecords.allocate(keyLength, valueLength, storedLength);
        in.readFully(record, 2, keyLength);
        in.readFully(record, PolarRecords.payloadOffset(record), storedLength);
        if (!PolarRecords.validPayload(record)) throw new IOException("Invalid sparse Polar value");
        return record;
    }

    private static int readVarInt(DataInputStream in) throws IOException {
        int value = 0;
        for (int shift = 0; shift <= 28; shift += 7) {
            int next = in.readUnsignedByte();
            if (shift == 28 && next > 7) throw new IOException("Invalid Polar length");
            value |= (next & 127) << shift;
            if ((next & 128) == 0) return value;
        }
        throw new IOException("Invalid Polar VarInt");
    }

    private static int varIntSize(int value) {
        return Math.max(1, Math.ceilDiv(Integer.SIZE - Integer.numberOfLeadingZeros(value), 7));
    }

    private void requireOpen() {
        if (closed || closing) throw new IllegalStateException("Polar store is closed");
    }

    @Override
    public byte[] get(byte[] key) {
        byte[] record;
        lock.readLock().lock();
        try {
            requireOpen();
            record = lookup(ByteBuffer.wrap(key));
        } finally {
            lock.readLock().unlock();
        }
        return record == null ? null : PolarRecords.unpack(record);
    }

    @Override
    public byte[] get(byte[] key, ReadOptions options) {
        if (options.snapshot() != null) throw new UnsupportedOperationException("Polar snapshots");
        return get(key);
    }

    @Override
    public void put(byte[] key, byte[] value) {
        try (var batch = createWriteBatch()) {
            write(batch.put(key, value));
        }
    }

    @Override
    public void delete(byte[] key) {
        try (var batch = createWriteBatch()) {
            write(batch.delete(key));
        }
    }

    @Override
    public void write(WriteBatch batch) {
        lock.writeLock().lock();
        try {
            applyBatch(batch);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void applyBatch(WriteBatch batch) {
        requireOpen();
        var staged = new HashMap<ByteBuffer, byte[]>();
        ((WriteBatchImpl) batch).forEach(new WriteBatchImpl.Handler() {
            public void put(Slice key, Slice value) {
                validateRecord(key, value);
                byte[] bytes = key.getBytes();
                staged.put(ByteBuffer.wrap(bytes), PolarRecords.pack(bytes, value.getBytes()));
            }

            public void delete(Slice key) {
                staged.put(ByteBuffer.wrap(key.getBytes()), null);
            }
        });
        staged.entrySet().removeIf(edit -> {
            var key = edit.getKey();
            if (edit.getValue() == null) {
                return changes.containsKey(key) ? changes.get(key) == null : index == null || !index.keys().contains(key);
            }
            return Arrays.equals(lookup(key), edit.getValue());
        });
        if (!staged.isEmpty()) {
            changes.putAll(staged);
            dirty = true;
        }
    }

    private static void validateRecord(Slice key, Slice value) {
        if (key.length() > MAX_RECORD_KEY_BYTES || value.length() > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("Bedrock record exceeds Polar storage limits");
        }
    }

    @Override
    public WriteBatchImpl createWriteBatch() {
        return new WriteBatchImpl();
    }

    @Override
    public Snapshot put(byte[] key, byte[] value, WriteOptions options) {
        try (var batch = createWriteBatch()) {
            return write(batch.put(key, value), options);
        }
    }

    @Override
    public Snapshot delete(byte[] key, WriteOptions options) {
        try (var batch = createWriteBatch()) {
            return write(batch.delete(key), options);
        }
    }

    @Override
    public Snapshot write(WriteBatch batch, WriteOptions options) {
        if (options.snapshot()) throw new UnsupportedOperationException("Polar snapshots");
        CompletableFuture<Void> save;
        lock.writeLock().lock();
        try {
            applyBatch(batch);
            save = options.sync() ? requestSave() : null;
        } finally {
            lock.writeLock().unlock();
        }
        if (save != null) {
            try {
                await(save);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return null;
    }

    @Override
    public DBIterator iterator() {
        return iterator((ByteBuffer) null);
    }

    DBIterator prefixIterator(byte[] prefix) {
        return iterator(ByteBuffer.wrap(prefix));
    }

    private DBIterator iterator(ByteBuffer prefix) {
        byte[][] snapshot;
        lock.readLock().lock();
        try {
            requireOpen();
            var keys = new HashSet<ByteBuffer>();
            if (index != null) keys.addAll(index.candidates(prefix));
            keys.addAll(changes.keySet());
            var found = new ArrayList<byte[]>();
            for (var key : keys) {
                if (prefix != null && (key.remaining() < prefix.remaining()
                        || !key.slice(0, prefix.remaining()).equals(prefix))) continue;
                var record = lookup(key);
                if (record != null) found.add(record);
            }
            snapshot = found.toArray(byte[][]::new);
        } finally {
            lock.readLock().unlock();
        }
        Arrays.sort(snapshot, PolarRecords::compare);
        return new RecordIterator(snapshot);
    }

    @Override
    public DBIterator iterator(ReadOptions options) {
        if (options.snapshot() != null) throw new UnsupportedOperationException("Polar snapshots");
        return iterator();
    }

    @Override
    public Snapshot getSnapshot() {
        throw new UnsupportedOperationException("Polar snapshots");
    }

    @Override
    public long[] getApproximateSizes(Range... ranges) {
        throw new UnsupportedOperationException("Polar range estimates");
    }

    @Override
    public String getProperty(String name) { return null; }

    @Override
    public void suspendCompactions() { }

    @Override
    public void resumeCompactions() { }

    @Override
    public void compactRange(byte[] start, byte[] limit) { }

    @Override
    public synchronized void close() throws IOException {
        CompletableFuture<Void> save;
        lock.writeLock().lock();
        try {
            if (closed) return;
            closing = true;
            save = requestSave();
        } finally {
            lock.writeLock().unlock();
        }
        boolean success = false;
        try {
            await(save);
            success = true;
        } finally {
            lock.writeLock().lock();
            try {
                if (success) {
                    changes.clear();
                    index = null;
                    closed = true;
                }
                closing = false;
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    private static final class RecordIterator implements DBIterator {
        private final byte[][] entries;
        private int cursor;

        private RecordIterator(byte[][] entries) { this.entries = entries; }

        @Override
        public void seek(byte[] key) {
            int low = 0, high = entries.length;
            while (low < high) {
                int mid = (low + high) >>> 1;
                byte[] record = entries[mid];
                if (Arrays.compareUnsigned(record, 2, PolarRecords.valueOffset(record), key, 0, key.length) < 0) low = mid + 1;
                else high = mid;
            }
            cursor = low;
        }

        @Override
        public void seekToFirst() { cursor = 0; }

        @Override
        public void seekToLast() { cursor = Math.max(0, entries.length - 1); }

        @Override
        public boolean hasNext() { return cursor < entries.length; }

        @Override
        public boolean hasPrev() { return cursor > 0; }

        @Override
        public Map.Entry<byte[], byte[]> peekNext() {
            if (!hasNext()) throw new NoSuchElementException();
            return copy(cursor);
        }

        @Override
        public Map.Entry<byte[], byte[]> next() {
            var entry = peekNext();
            cursor++;
            return entry;
        }

        @Override
        public Map.Entry<byte[], byte[]> peekPrev() {
            if (!hasPrev()) throw new NoSuchElementException();
            return copy(cursor - 1);
        }

        @Override
        public Map.Entry<byte[], byte[]> prev() {
            var entry = peekPrev();
            cursor--;
            return entry;
        }

        private Map.Entry<byte[], byte[]> copy(int index) {
            return PolarRecords.copyEntry(entries[index]);
        }

        @Override
        public void close() { }
    }
}
