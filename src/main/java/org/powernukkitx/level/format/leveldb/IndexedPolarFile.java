package org.powernukkitx.level.format.leveldb;

import io.airlift.compress.zstd.ZstdCompressor;
import io.airlift.compress.zstd.ZstdDecompressor;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;

import org.powernukkitx.config.category.ChunkSettings.PolarCompression;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.*;

final class IndexedPolarFile {
    static final long MAGIC = 0x506f6c72504e5833L;
    private static final int SLOT = 28;
    private static final int HEADER = 8 + 2 * SLOT;
    private static final int MAX_INDEX = 256 * 1024 * 1024;
    private static final int MAX_RECORD = (32 << 20) + 4096 + 6;
    private static final int CHUNK_KEY = 0x5043484b;
    private final Map<ByteBuffer, Region> entries;
    private final Map<Integer, Long2ObjectOpenHashMap<Region>> chunks = new HashMap<>();
    private final List<ByteBuffer> nonChunkKeys = new ArrayList<>();
    private final long generation;
    private final long end;

    private record Region(long offset, int compressed, int packed, int checksum) {}
    private record Commit(long generation, long offset, int length, int checksum) {}

    private IndexedPolarFile(long generation, long end, Map<ByteBuffer, Region> entries) {
        this.generation = generation;
        this.end = end;
        this.entries = entries;
        entries.forEach((key, region) -> {
            if (isChunk(key)) chunks.computeIfAbsent(key.getInt(4), ignored -> new Long2ObjectOpenHashMap<>())
                    .put(key.getLong(8), region);
            else nonChunkKeys.add(key);
        });
    }

    static boolean isChunk(ByteBuffer key) {
        return key.remaining() == 16 && key.getInt(0) == CHUNK_KEY;
    }

    Set<ByteBuffer> keys() { return entries.keySet(); }

    Collection<ByteBuffer> candidates(ByteBuffer prefix) {
        if (prefix != null && prefix.hasRemaining() && prefix.get(0) != (byte) (CHUNK_KEY >>> 24)) {
            return nonChunkKeys;
        }
        return entries.keySet();
    }

    static IndexedPolarFile open(Path file) throws IOException {
        try (var ch = FileChannel.open(file, READ)) {
            if (read(ch, 0, 8).getLong() != MAGIC) return null;
            ByteBuffer slots = read(ch, 8, SLOT * 2);
            Commit a = slot(slots.slice(0, SLOT));
            Commit b = slot(slots.slice(SLOT, SLOT));
            Commit current = a == null || (b != null && b.generation > a.generation) ? b : a;
            if (current == null) throw new IOException("No valid Polar commit");
            if (current.offset < HEADER || current.length < 4 || current.length > MAX_INDEX
                    || current.offset > ch.size() - current.length) throw new IOException("Invalid Polar index extent");
            ByteBuffer index = read(ch, current.offset, current.length);
            if (crc(index.array()) != current.checksum) throw new IOException("Polar index checksum mismatch");
            int count = index.getInt();
            if (count < 0 || count > index.remaining() / 22) throw new IOException("Invalid Polar index count");
            var entries = new HashMap<ByteBuffer, Region>();
            for (int i = 0; i < count; i++) {
                int length = Short.toUnsignedInt(index.getShort());
                if (length > 4096 || length > index.remaining() - 20) throw new IOException("Invalid Polar index key");
                byte[] key = new byte[length];
                index.get(key);
                var region = new Region(index.getLong(), index.getInt(), index.getInt(), index.getInt());
                if (region.packed < length + 6 || region.packed > MAX_RECORD || region.compressed < 1
                        || region.compressed > MAX_RECORD + (1 << 20) || region.offset < HEADER
                        || region.offset > current.offset - region.compressed
                        || entries.put(ByteBuffer.wrap(key), region) != null) throw new IOException("Invalid Polar record extent");
            }
            if (index.hasRemaining()) throw new IOException("Trailing Polar index bytes");
            return new IndexedPolarFile(current.generation, current.offset + current.length, entries);
        } catch (java.nio.BufferUnderflowException e) {
            throw new IOException("Truncated Polar index", e);
        }
    }

    private static Commit slot(ByteBuffer slot) {
        byte[] bytes = new byte[SLOT - 4];
        slot.get(bytes);
        if (slot.getInt() != crc(bytes)) return null;
        var fields = ByteBuffer.wrap(bytes);
        var commit = new Commit(fields.getLong(), fields.getLong(), fields.getInt(), fields.getInt());
        return commit.generation > 0 ? commit : null;
    }

    byte[] load(Path file, ByteBuffer key) throws IOException {
        Region region;
        if (isChunk(key)) {
            var dimension = chunks.get(key.getInt(4));
            region = dimension == null ? null : dimension.get(key.getLong(8));
        } else region = entries.get(key);
        if (region == null) return null;
        try (var ch = FileChannel.open(file, READ)) {
            byte[] bytes = read(ch, region.offset, region.compressed).array();
            if (crc(bytes) != region.checksum) throw new IOException("Polar record checksum mismatch");
            byte[] packed = new byte[region.packed];
            int n = new ZstdDecompressor().decompress(bytes, 0, bytes.length, packed, 0, packed.length);
            int keyEnd = PolarRecords.valueOffset(packed);
            if (n != packed.length || keyEnd + 4 > n || keyEnd - 2 != key.remaining()
                    || !ByteBuffer.wrap(packed, 2, keyEnd - 2).equals(key)
                    || PolarRecords.rawLength(packed) < 0 || PolarRecords.rawLength(packed) > (32 << 20)
                    || !PolarRecords.validPayload(packed)) throw new IOException("Invalid indexed Polar payload");
            return packed;
        } catch (RuntimeException e) {
            throw new IOException("Invalid compressed Polar record", e);
        }
    }

    record Publication(IndexedPolarFile index, Path replacement) implements AutoCloseable {
        void install(Path file) throws IOException {
            if (replacement != null) PolarDatabase.replaceSnapshot(replacement, file);
        }
        public void close() throws IOException {
            if (replacement != null) Files.deleteIfExists(replacement);
        }
    }

    private boolean needsCompaction() {
        if (end < 16L * 1024 * 1024) return false;
        long live = HEADER + 4;
        for (var e : entries.entrySet()) live += 22L + e.getKey().remaining() + e.getValue().compressed;
        return end / 2 > live;
    }

    static Publication prepare(Path file, IndexedPolarFile base, Map<ByteBuffer, byte[]> edits,
                               boolean detach, PolarCompression compression) throws IOException {
        boolean compact = base != null && base.needsCompaction();
        if (base != null && !detach && !compact) {
            return new Publication(append(file, base, edits, null, compression), null);
        }
        Path temp = Files.createTempFile(file.getParent(), ".polar-index-", ".tmp");
        try {
            if (base != null && !compact) Files.copy(file, temp, StandardCopyOption.REPLACE_EXISTING);
            return new Publication(append(temp, base, edits, compact ? file : null, compression), temp);
        } catch (Throwable failure) {
            Files.deleteIfExists(temp);
            throw failure;
        }
    }

    private static IndexedPolarFile append(Path file, IndexedPolarFile base, Map<ByteBuffer, byte[]> edits,
                                           Path compactSource, PolarCompression compression) throws IOException {
        try (var ch = FileChannel.open(file, READ, WRITE)) {
            if (base == null || compactSource != null) {
                var header = ByteBuffer.allocate(HEADER);
                header.putLong(MAGIC).position(HEADER).flip();
                write(ch, header);
            } else {
                ch.truncate(base.end);
                ch.position(base.end);
            }
            var entries = base == null ? new HashMap<ByteBuffer, Region>() : new HashMap<>(base.entries);
            if (compactSource != null) {
                try (var source = FileChannel.open(compactSource, READ)) {
                    for (var entry : entries.entrySet()) {
                        if (edits.containsKey(entry.getKey())) continue;
                        Region old = entry.getValue();
                        ByteBuffer block = read(source, old.offset, old.compressed);
                        if (crc(block.array()) != old.checksum) throw new IOException("Damaged Polar record during compaction");
                        entry.setValue(new Region(ch.position(), old.compressed, old.packed, old.checksum));
                        write(ch, block);
                    }
                }
            }
            var compressor = compression == PolarCompression.ZSTD ? new ZstdCompressor() : null;
            for (var edit : edits.entrySet()) {
                byte[] packed = edit.getValue();
                if (packed == null) { entries.remove(edit.getKey()); continue; }
                ByteBuffer frame;
                if (compressor == null) {
                    frame = storedFrame(packed);
                } else {
                    byte[] bytes = new byte[compressor.maxCompressedLength(packed.length)];
                    int length = compressor.compress(packed, 0, packed.length, bytes, 0, bytes.length);
                    frame = ByteBuffer.wrap(bytes, 0, length);
                }
                CRC32C checksum = new CRC32C();
                checksum.update(frame.duplicate());
                entries.put(edit.getKey(), new Region(ch.position(), frame.remaining(), packed.length, (int) checksum.getValue()));
                write(ch, frame);
            }
            long size = 4;
            for (var key : entries.keySet()) size += 22L + key.remaining();
            if (size > MAX_INDEX) throw new IOException("Polar index exceeds its size limit");
            ByteBuffer index = ByteBuffer.allocate((int) size);
            index.putInt(entries.size());
            entries.forEach((key, r) -> index.putShort((short)key.remaining()).put(key.duplicate())
                    .putLong(r.offset).putInt(r.compressed).putInt(r.packed).putInt(r.checksum));
            long offset = ch.position();
            write(ch, index.flip());
            ch.force(true);
            long generation = base == null ? 1 : Math.incrementExact(base.generation);
            ByteBuffer slot = ByteBuffer.allocate(SLOT);
            slot.putLong(generation).putLong(offset).putInt(index.capacity()).putInt(crc(index.array()));
            CRC32C check = new CRC32C();
            check.update(slot.array(), 0, SLOT - 4);
            slot.putInt((int) check.getValue());
            ch.position(8 + ((generation - 1) & 1) * SLOT);
            write(ch, slot.flip());
            ch.force(true);
            return new IndexedPolarFile(generation, offset + size, entries);
        }
    }

    private static ByteBuffer storedFrame(byte[] packed) {
        final int blockBytes = 128 * 1024;
        int blocks = Math.ceilDiv(packed.length, blockBytes);
        ByteBuffer frame = ByteBuffer.allocate(10 + blocks * 3 + packed.length).order(java.nio.ByteOrder.LITTLE_ENDIAN);
        frame.putInt(0xfd2fb528).put((byte) 0x80).put((byte) 0x38).putInt(packed.length);
        for (int offset = 0; offset < packed.length; offset += blockBytes) {
            int length = Math.min(blockBytes, packed.length - offset);
            int header = length << 3;
            if (offset + length == packed.length) header |= 1;
            frame.putShort((short) header).put((byte) (header >>> 16)).put(packed, offset, length);
        }
        return frame.flip();
    }

    private static ByteBuffer read(FileChannel ch, long offset, int length) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(length);
        while (bytes.hasRemaining()) {
            if (ch.read(bytes, offset + bytes.position()) < 0) throw new EOFException("Truncated indexed Polar file");
        }
        return bytes.flip();
    }

    private static void write(FileChannel ch, ByteBuffer bytes) throws IOException {
        while (bytes.hasRemaining()) ch.write(bytes);
    }

    private static int crc(byte[] data) {
        var crc = new CRC32C();
        crc.update(data, 0, data.length);
        return (int) crc.getValue();
    }
}

