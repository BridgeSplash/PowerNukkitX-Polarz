package org.powernukkitx.level.format.leveldb;

import it.unimi.dsi.fastutil.Hash;
import it.unimi.dsi.fastutil.objects.ObjectOpenCustomHashSet;

import java.util.Arrays;
import java.util.Map;

final class PolarRecords {
    private static final byte[] ZERO_BLOCK = new byte[32];
    private static final int HEADER = 2;
    private static final Hash.Strategy<byte[]> KEYS = new Hash.Strategy<>() {
        public int hashCode(byte[] record) {
            if (record == null) return 0;
            int hash = 1;
            for (int i = HEADER, end = valueOffset(record); i < end; i++) hash = 31 * hash + record[i];
            return hash;
        }

        public boolean equals(byte[] left, byte[] right) {
            return left == right || (left != null && right != null && compare(left, right) == 0);
        }
    };

    private final ObjectOpenCustomHashSet<byte[]> index = new ObjectOpenCustomHashSet<>(KEYS);

    static byte[] allocate(int keyLength, int rawLength, int storedLength) {
        byte[] record = new byte[HEADER + keyLength + Integer.BYTES + storedLength];
        record[0] = (byte) (keyLength >>> 8);
        record[1] = (byte) keyLength;
        java.nio.ByteBuffer.wrap(record).putInt(HEADER + keyLength, rawLength);
        return record;
    }

    static int rawLength(byte[] record) {
        return java.nio.ByteBuffer.wrap(record).getInt(valueOffset(record));
    }

    static int payloadOffset(byte[] record) {
        return valueOffset(record) + Integer.BYTES;
    }

    static byte[] pack(byte[] key, byte[] value) {
        int blocks = Math.ceilDiv(value.length, ZERO_BLOCK.length);
        byte[] bitmap = new byte[Math.ceilDiv(blocks, 8)];
        int sparseSize = bitmap.length;
        for (int block = 0; block < blocks; block++) {
            int pos = block * ZERO_BLOCK.length;
            int size = Math.min(ZERO_BLOCK.length, value.length - pos);
            if (!Arrays.equals(value, pos, pos + size, ZERO_BLOCK, 0, size)) {
                bitmap[block >>> 3] |= (byte) (1 << (block & 7));
                sparseSize += size;
            }
        }
        byte[] record = allocate(key.length, value.length, Math.min(sparseSize, value.length));
        System.arraycopy(key, 0, record, HEADER, key.length);
        int dest = payloadOffset(record);
        if (sparseSize >= value.length) {
            System.arraycopy(value, 0, record, dest, value.length);
        } else {
            System.arraycopy(bitmap, 0, record, dest, bitmap.length);
            dest += bitmap.length;
            for (int block = 0; block < blocks; block++) {
                if ((bitmap[block >>> 3] & (1 << (block & 7))) == 0) continue;
                int pos = block * ZERO_BLOCK.length;
                int size = Math.min(ZERO_BLOCK.length, value.length - pos);
                System.arraycopy(value, pos, record, dest, size);
                dest += size;
            }
        }
        return record;
    }

    static boolean validPayload(byte[] record) {
        int raw = rawLength(record);
        int start = payloadOffset(record);
        if (record.length - start == raw) return true;
        int blocks = Math.ceilDiv(raw, ZERO_BLOCK.length);
        int expected = start + Math.ceilDiv(blocks, 8);
        if (expected > record.length) return false;
        for (int block = 0; block < blocks; block++) {
            if ((record[start + (block >>> 3)] & (1 << (block & 7))) != 0) {
                expected += Math.min(ZERO_BLOCK.length, raw - block * ZERO_BLOCK.length);
            }
        }
        return expected == record.length;
    }

    private static byte[] unpack(byte[] record) {
        int raw = rawLength(record);
        int start = payloadOffset(record);
        if (record.length - start == raw) return Arrays.copyOfRange(record, start, record.length);
        byte[] value = new byte[raw];
        int blocks = Math.ceilDiv(raw, ZERO_BLOCK.length);
        int src = start + Math.ceilDiv(blocks, 8);
        for (int block = 0; block < blocks; block++) {
            if ((record[start + (block >>> 3)] & (1 << (block & 7))) == 0) continue;
            int pos = block * ZERO_BLOCK.length;
            int size = Math.min(ZERO_BLOCK.length, raw - pos);
            System.arraycopy(record, src, value, pos, size);
            src += size;
        }
        return value;
    }

    static int valueOffset(byte[] record) {
        return HEADER + ((record[0] & 255) << 8) + (record[1] & 255);
    }

    static int compare(byte[] left, byte[] right) {
        return Arrays.compareUnsigned(left, HEADER, valueOffset(left), right, HEADER, valueOffset(right));
    }

    static byte[] probe(byte[] key) {
        byte[] record = allocate(key.length, 0, 0);
        System.arraycopy(key, 0, record, HEADER, key.length);
        return record;
    }

    static Map.Entry<byte[], byte[]> copyEntry(byte[] record) {
        int offset = valueOffset(record);
        return Map.entry(Arrays.copyOfRange(record, HEADER, offset), unpack(record));
    }

    boolean add(byte[] record) {
        return index.add(record);
    }

    boolean put(byte[] key, byte[] value) {
        byte[] record = pack(key, value);
        byte[] previous = index.addOrGet(record);
        if (previous == record) return true;
        if (Arrays.equals(previous, record)) return false;
        index.remove(previous);
        index.add(record);
        return true;
    }

    boolean remove(byte[] key) {
        return key.length <= 65535 && index.remove(probe(key));
    }

    byte[] get(byte[] key) {
        byte[] record = key.length > 65535 ? null : index.get(probe(key));
        return record == null ? null : unpack(record);
    }

    byte[][] sorted() {
        byte[][] snapshot = index.toArray(new byte[index.size()][]);
        Arrays.sort(snapshot, PolarRecords::compare);
        return snapshot;
    }

    void clear() {
        index.clear();
        index.trim();
    }
}
