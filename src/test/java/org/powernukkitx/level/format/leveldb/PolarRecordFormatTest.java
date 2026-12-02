package org.powernukkitx.level.format.leveldb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.*;
import java.nio.file.*;
import java.util.Arrays;
import java.util.zip.DeflaterOutputStream;

import static org.junit.jupiter.api.Assertions.*;

class PolarRecordFormatTest {
    @TempDir Path directory;

    @Test
    void upgradesLegacyDataOnDirtyFlush() throws IOException {
        Path file = directory.resolve("world.polar");
        var compressed = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(new DeflaterOutputStream(compressed))) {
            out.writeInt(1);
            out.writeInt(1);
            out.writeByte(9);
            out.writeInt(1);
            out.writeByte(42);
        }
        try (var out = new DataOutputStream(Files.newOutputStream(file))) {
            out.writeInt(0x506f6c72);
            out.writeShort(7);
            out.writeShort(0);
            out.writeByte(compressed.size() + 8);
            out.writeByte(-4);
            out.writeByte(19);
            out.writeByte(compressed.size() + 4);
            out.writeInt(0x504e5831);
            compressed.writeTo(out);
            out.writeByte(0);
        }
        assertTrue(PolarDatabase.hasNativeHeader(file));
        byte[] key = {9};
        byte[] large = new byte[17000];
        new java.util.Random(42).nextBytes(large);
        try (var store = new PolarDatabase(file)) {
            assertArrayEquals(new byte[]{42}, store.get(key));
            store.put(new byte[0], large);
        }
        assertTrue(PolarDatabase.hasNativeHeader(file));
        try (var in = new DataInputStream(Files.newInputStream(file))) {
            in.skipNBytes(8);
            while ((in.readUnsignedByte() & 128) != 0) {}
            in.skipNBytes(2);
            while ((in.readUnsignedByte() & 128) != 0) {}
            assertEquals(0x504e5832, in.readInt());
            assertEquals(0x28b52ffd, in.readInt());
        }
        try (var store = new PolarDatabase(file)) {
            assertArrayEquals(large, store.get(new byte[0]));
            assertArrayEquals(new byte[]{42}, store.get(key));
        }
    }

    @Test
    void keepsUnsignedSeekOrderAndSnapshotIsolationAcrossEdits() throws IOException {
        Path file = directory.resolve("world.polar");
        PolarDatabase.create(file);
        try (var store = new PolarDatabase(file)) {
            byte[] first = {0}, last = {-1}, value = {1};
            store.put(last, value);
            store.put(first, value);
            try (var it = store.iterator()) {
                store.delete(last);
                store.put(first, new byte[]{2});
                it.seekToFirst();
                var entry = it.next();
                assertArrayEquals(first, entry.getKey());
                assertArrayEquals(value, entry.getValue());
                Arrays.fill(entry.getKey(), (byte) 7);
                it.seek(new byte[]{1});
                assertArrayEquals(last, it.next().getKey());
                it.seek(new byte[70000]);
                assertArrayEquals(last, it.next().getKey());
                assertNull(store.get(last));
                assertArrayEquals(new byte[]{2}, store.get(first));
            }
        }
    }
}
