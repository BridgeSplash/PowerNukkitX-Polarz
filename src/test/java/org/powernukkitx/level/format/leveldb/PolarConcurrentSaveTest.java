package org.powernukkitx.level.format.leveldb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class PolarConcurrentSaveTest {
    @TempDir Path directory;

    @Test
    void readsAndWritesProceedWhilePublicationIsPaused() throws Exception {
        Path file = directory.resolve("world.polar");
        PolarDatabase.create(file);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var db = new PolarDatabase(file, () -> {
            entered.countDown();
            try {
                if (!release.await(10, TimeUnit.SECONDS)) throw new java.io.IOException("writer timed out");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new java.io.IOException(e);
            }

        })) {
            byte[] key = {1};
            db.put(key, new byte[]{2});
            var first = db.flushAsync();
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertFalse(first.isDone());
                try (var iterator = db.iterator()) {
                    db.put(key, new byte[]{3});
                    assertArrayEquals(new byte[]{2}, iterator.next().getValue());
                    assertArrayEquals(new byte[]{3}, db.get(key));
                }
                db.flushAsync();
            } finally {
                release.countDown();
            }
            first.get(10, TimeUnit.SECONDS);
        }
        try (var db = new PolarDatabase(file)) {
            assertArrayEquals(new byte[]{3}, db.get(new byte[]{1}));
        }
    }

    @Test
    void drainsOverlappingRequestsAndPersistsLastBatchOnClose() throws Exception {
        Path file = directory.resolve("world.polar");
        PolarDatabase.create(file);
        try (var db = new PolarDatabase(file); var threads = Executors.newFixedThreadPool(4)) {
            var tasks = new java.util.ArrayList<Future<?>>();
            for (int lane = 0; lane < 4; lane++) {
                byte[] key = {(byte) lane};
                tasks.add(threads.submit(() -> {
                    for (int i = 0; i < 64; i++) {
                        byte[] value = {(byte) i};
                        db.put(key, value);
                        assertArrayEquals(value, db.get(key));
                        if (i % 4 == 0) db.flushAsync();
                    }
                }));
            }
            for (var task : tasks) task.get(20, TimeUnit.SECONDS);
        }
        try (var db = new PolarDatabase(file)) {
            for (int i = 0; i < 4; i++) assertArrayEquals(new byte[]{63}, db.get(new byte[]{(byte) i}));
        }
    }

    @Test
    void failedSaveCanRetryWithLatestChanges() throws Exception {
        Path file = directory.resolve("world.polar");
        PolarDatabase.create(file);
        try (var db = new PolarDatabase(file)) {
            byte[] original = Files.readAllBytes(file);
            db.put(new byte[]{1}, new byte[]{2});
            Files.delete(file);
            Files.createDirectory(file);
            Files.createFile(file.resolve("occupied"));
            assertThrows(ExecutionException.class, () -> db.flushAsync().get(10, TimeUnit.SECONDS));
            Files.delete(file.resolve("occupied"));
            Files.delete(file);
            Files.write(file, original);
            db.put(new byte[]{3}, new byte[]{4});
            db.flush();
        }
        try (var db = new PolarDatabase(file)) {
            assertArrayEquals(new byte[]{2}, db.get(new byte[]{1}));
            assertArrayEquals(new byte[]{4}, db.get(new byte[]{3}));
        }
    }
}

