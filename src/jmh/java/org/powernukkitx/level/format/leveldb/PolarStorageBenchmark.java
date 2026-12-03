package org.powernukkitx.level.format.leveldb;

import org.openjdk.jmh.annotations.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@Fork(value = 2, jvmArgsAppend = {"-Xms256m", "-Xmx512m"})
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.AverageTime)
public class PolarStorageBenchmark {
    @State(Scope.Benchmark)
    public static class Store {
        @Param({"1024"}) public int recordCount;
        PolarDatabase database;
        byte[][] keys;
        byte[][] values;
        Path file;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            file = Files.createTempFile("polar-jmh-", ".polar");
            PolarDatabase.create(file);
            database = new PolarDatabase(file);
            keys = new byte[recordCount][];
            values = new byte[2][4096];
            var random = new Random(42);
            for (var value : values) {
                for (int i = 0; i < 1024; i++) value[i] = (byte) random.nextInt();
            }
            for (int i = 0; i < recordCount; i++) {
                keys[i] = ByteBuffer.allocate(4).putInt(i).array();
                database.put(keys[i], values[0]);
            }
            database.flush();
        }

        @TearDown(Level.Trial)
        public void close() throws IOException {
            try {
                database.close();
            } finally {
                Files.deleteIfExists(file);
            }
        }
    }

    @State(Scope.Thread)
    public static class Cursor {
        int index;
        int value;
        int next(int count) {
            int result = index;
            if (++index == count) {
                index = 0;
                value ^= 1;
            }
            return result;
        }
    }

    @Benchmark
    public byte[] lookup(Store store, Cursor cursor) {
        return store.database.get(store.keys[cursor.next(store.recordCount)]);
    }

    @State(Scope.Thread)
    public static class SaveRequest {
        int version;
        java.util.concurrent.CompletableFuture<Void> completion;

        @Setup(Level.Invocation)
        public void changeRecord(Store store) {
            version ^= 1;
            store.database.put(store.keys[0], store.values[version]);
        }

        @TearDown(Level.Invocation)
        public void waitForDisk() {
            completion.join();
        }
    }

    @Benchmark
    public void enqueueSnapshot(Store store, SaveRequest request) {
        request.completion = store.database.flushAsync();
    }

    @Benchmark @Group("mixed") @GroupThreads(3)
    public byte[] reader(Store store, Cursor cursor) {
        return lookup(store, cursor);
    }

    @Benchmark @Group("mixed") @GroupThreads(1)
    public void writer(Store store, Cursor cursor) {
        int version = cursor.value ^ 1;
        store.database.put(store.keys[cursor.next(store.recordCount)], store.values[version]);
    }

    @Benchmark
    public void durableSnapshot(Store store, Cursor cursor) throws IOException {
        cursor.value ^= 1;
        store.database.put(store.keys[0], store.values[cursor.value]);
        store.database.flush();
    }
}

