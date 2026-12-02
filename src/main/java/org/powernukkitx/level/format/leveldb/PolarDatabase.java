package org.powernukkitx.level.format.leveldb;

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


    private final Path file;
    private final PolarRecords records = new PolarRecords();
    private boolean dirty;
    private boolean closed;

    PolarDatabase(Path file) throws IOException {
        this.file = file;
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
                    if (!records.add(record)) {
                        throw new IOException("Duplicate Polar record");
                    }
                }
                if (extension.read() != -1) throw new IOException("Unexpected Polar extension data");
            }
        }
    }

    private static boolean isNativeMagic(int magic) {
        return magic == LEGACY_MAGIC || magic == EXTENSION_MAGIC;
    }

    static boolean hasNativeHeader(Path file) {
        if (!Files.isRegularFile(file)) return false;
        try (var in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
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
        writeFile(file, new byte[0][]);
    }

    private static void writeFile(Path file, byte[][] records) throws IOException {
        Path extension = Files.createTempFile(file.getParent(), ".polar-records-", ".tmp");
        try {
            try (var data = new DataOutputStream(new BufferedOutputStream(new ZstdOutputStream(Files.newOutputStream(extension))))) {
                data.writeInt(records.length);
                for (byte[] record : records) {
                    int offset = PolarRecords.valueOffset(record);
                    writeVarInt(data, offset - 2);
                    writeVarInt(data, PolarRecords.rawLength(record));
                    writeVarInt(data, record.length - PolarRecords.payloadOffset(record));
                    data.write(record, 2, offset - 2);
                    int start = PolarRecords.payloadOffset(record);
                    data.write(record, start, record.length - start);
                }
            }
            long packedSize = Files.size(extension) + 4;
            if (packedSize > Integer.MAX_VALUE - 8L) throw new IOException("Polar world exceeds the format size limit");
            Path pending = Files.createTempFile(file.getParent(), ".polar-world-", ".tmp");
            try {
                try (var channel = FileChannel.open(pending, StandardOpenOption.WRITE);
                     var out = new DataOutputStream(new BufferedOutputStream(Channels.newOutputStream(channel)))) {
                    int length = (int) packedSize;
                    out.writeInt(POLAR_MAGIC);
                    out.writeShort(7);
                    out.writeByte(0);
                    out.writeByte(0);
                    writeVarInt(out, 3 + varIntSize(length) + length);
                    out.writeByte(-4);
                    out.writeByte(19);
                    writeVarInt(out, length);
                    out.writeInt(EXTENSION_MAGIC);
                    Files.copy(extension, out);
                    out.writeByte(0);
                    out.flush();
                    channel.force(true);
                }
                replaceSnapshot(pending, file);
            } finally {
                Files.deleteIfExists(pending);
            }
        } finally {
            Files.deleteIfExists(extension);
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

    synchronized void flush() throws IOException {
        if (!dirty) return;
        writeFile(file, records.sorted());
        dirty = false;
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

    private static void writeVarInt(DataOutputStream out, int value) throws IOException {
        while (value >= 128) {
            out.writeByte((value & 127) | 128);
            value >>>= 7;
        }
        out.writeByte(value);
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("Polar store is closed");
    }

    @Override
    public synchronized byte[] get(byte[] key) {
        requireOpen();
        return records.get(key);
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
    public synchronized void write(WriteBatch batch) {
        requireOpen();
        var changes = (WriteBatchImpl) batch;
        changes.forEach(new WriteBatchImpl.Handler() {
            @Override
            public void put(Slice key, Slice value) {
                validateRecord(key, value);
            }

            @Override
            public void delete(Slice key) {
            }
        });
        changes.forEach(new WriteBatchImpl.Handler() {
            @Override
            public void put(Slice key, Slice value) {
                dirty |= records.put(key.getBytes(), value.getBytes());
            }

            @Override
            public void delete(Slice key) {
                dirty |= records.remove(key.getBytes());
            }
        });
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
    public synchronized Snapshot write(WriteBatch batch, WriteOptions options) {
        if (options.snapshot()) throw new UnsupportedOperationException("Polar snapshots");
        write(batch);
        if (options.sync()) {
            try {
                flush();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return null;
    }

    @Override
    public synchronized DBIterator iterator() {
        requireOpen();
        return new RecordIterator(records.sorted());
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
        if (closed) return;
        flush();
        closed = true;
        records.clear();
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
