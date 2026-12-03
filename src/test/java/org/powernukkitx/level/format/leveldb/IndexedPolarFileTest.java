package org.powernukkitx.level.format.leveldb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class IndexedPolarFileTest {
    @TempDir Path dir;

    @Test
    void untouchedChunkIsNotReadAndItsOffsetSurvivesIncrementalSaves() throws Exception {
        Path file = dir.resolve("world.polar");
        PolarDatabase.create(file);
        byte[] a = PolarChunkSerializer.key(0, -4, 7), b = PolarChunkSerializer.key(1, -4, 7);
        byte[] payload = new byte[65536];
        new Random(7).nextBytes(payload);
        long offset;
        try (var db = new PolarDatabase(file)) {
            db.put("VILLAGE_test".getBytes(java.nio.charset.StandardCharsets.US_ASCII), new byte[]{9});
            db.put(a, payload);
            db.put(b, new byte[]{2});
            db.flush();
            offset = locate(file, a);
            long before = Files.size(file);
            db.put(b, new byte[]{3});
            db.flush();
            assertEquals(offset, locate(file, a));
            assertTrue(Files.size(file) - before < 1024);
        }
        try (var raw = new RandomAccessFile(file.toFile(), "rw")) {
            raw.seek(offset);
            int original = raw.read();
            raw.seek(offset);
            raw.write(original ^ 1);
        }
        try (var db = new PolarDatabase(file)) {
            assertArrayEquals(new byte[]{3}, db.get(b));
            try (var metadata = db.prefixIterator("VILLAGE_".getBytes(java.nio.charset.StandardCharsets.US_ASCII))) {
                assertArrayEquals(new byte[]{9}, metadata.next().getValue());
                assertFalse(metadata.hasNext());
            }
            assertThrows(UncheckedIOException.class, () -> db.get(a));
        }
    }

    @Test
    void detectsIndexDamageAndIgnoresUncommittedTail() throws Exception {
        Path file = dir.resolve("world.polar");
        PolarDatabase.create(file);
        byte[] key = {9};
        try (var db = new PolarDatabase(file)) {
            db.put(key, key);
            db.flush();
        }
        long end = Files.size(file);
        Files.write(file, new byte[8192], StandardOpenOption.APPEND);
        try (var db = new PolarDatabase(file)) {
            assertArrayEquals(key, db.get(key));
            db.put(key, new byte[]{3});
        }
        assertTrue(Files.size(file) < end + 8192);
        try (var raw = new RandomAccessFile(file.toFile(), "rw")) {
            raw.seek(raw.length() - 1);
            int v = raw.read();
            raw.seek(raw.length() - 1);
            raw.write(v ^ 1);
        }
        assertThrows(IOException.class, () -> new PolarDatabase(file));
    }

    @Test
    void instancesShareAnInodeUntilFirstSaveAndReopenIndependently() throws Exception {
        Path original = dir.resolve("base.polar");
        byte[] key = {1};
        PolarDatabase.create(original);
        try (var db = new PolarDatabase(original)) { db.put(key, new byte[]{2}); }
        Path instance = dir.resolve("instance.polar");
        Files.createLink(instance, original);
        try (var db = new PolarDatabase(instance)) {
            db.put(key, new byte[]{3});
            assertTrue(Files.isSameFile(instance, original));
            db.flush();
            assertFalse(Files.isSameFile(instance, original));
        }
        try (var a = new PolarDatabase(instance); var b = new PolarDatabase(original)) {
            assertArrayEquals(new byte[]{3}, a.get(key));
            assertArrayEquals(new byte[]{2}, b.get(key));
        }
    }

    @Test
    void compactsObsoleteRevisionsWithoutLosingAnUntouchedChunk() throws Exception {
        Path file = dir.resolve("world.polar");
        PolarDatabase.create(file);
        byte[] stable = {42}, hot = {7}, value = new byte[1024 * 1024];
        var random = new Random(11);
        boolean compacted = false;
        try (var db = new PolarDatabase(file)) {
            db.put(stable, stable);
            long size = Files.size(file);
            for (int i = 0; i < 20; i++) {
                random.nextBytes(value);
                db.put(hot, value);
                db.flush();
                long next = Files.size(file);
                if (next < size) compacted = true;
                size = next;
            }
        }
        assertTrue(compacted);
        try (var db = new PolarDatabase(file)) {
            assertArrayEquals(stable, db.get(stable));
            assertArrayEquals(value, db.get(hot));
        }
    }

    @Test
    void storedAndCompressedRecordsCoexistAcrossReopens() throws Exception {
        Path file = dir.resolve("world.polar");
        PolarDatabase.create(file);
        byte[] value = new byte[300_000];
        Arrays.fill(value, (byte) 7);
        byte[] stored = {1}, compressed = {2};
        try (var db = new PolarDatabase(file, () -> {}, org.powernukkitx.config.category.ChunkSettings.PolarCompression.STORED)) {
            db.put(stored, value);
        }
        long firstSize = Files.size(file);
        assertTrue(firstSize > value.length);
        try (var db = new PolarDatabase(file)) {
            db.put(compressed, value);
        }
        assertTrue(Files.size(file) - firstSize < 2048);
        try (var db = new PolarDatabase(file)) {
            assertArrayEquals(value, db.get(stored));
            assertArrayEquals(value, db.get(compressed));
        }
    }

    private static long locate(Path file, byte[] key) throws IOException {
        var data = ByteBuffer.wrap(Files.readAllBytes(file));
        int slot = data.getLong(8) > data.getLong(36) ? 8 : 36;
        data.position(Math.toIntExact(data.getLong(slot + 8)));
        int count = data.getInt();
        for (int i = 0; i < count; i++) {
            byte[] candidate = new byte[Short.toUnsignedInt(data.getShort())];
            data.get(candidate);
            long offset = data.getLong();
            if (Arrays.equals(key, candidate)) return offset;
            data.position(data.position() + 12);
        }
        throw new AssertionError("missing chunk");
    }
}

