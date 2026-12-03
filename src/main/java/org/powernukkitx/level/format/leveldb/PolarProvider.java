package org.powernukkitx.level.format.leveldb;

import org.iq80.leveldb.DB;
import org.powernukkitx.level.DimensionData;
import org.powernukkitx.level.Level;
import org.powernukkitx.utils.JSONUtils;
import org.powernukkitx.level.format.LevelConfig;
import org.powernukkitx.api.UsedByReflection;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

public final class PolarProvider extends LevelDBProvider {
    static final String IMPORTED_FILE_NAME = "world.bedrock.polar";

    private static final byte[] CONFIG_KEY = "PNX_POLAR_CONFIG".getBytes(StandardCharsets.UTF_8);

    static PolarDatabase openStore(Path file) throws IOException {
        var server = org.powernukkitx.Server.getInstance();
        if (server == null || server.getSettings() == null) return new PolarDatabase(file);
        return new PolarDatabase(file, () -> {}, server.getSettings().chunkSettings().polarCompression());
    }

    static byte[] metadataKey(DimensionData dimension) {
        return ("PNX_POLAR_METADATA_" + dimension.getDimensionId()).getBytes(StandardCharsets.UTF_8);
    }

    static void writeMetadata(DB store, DimensionData dimension, LevelDat data) throws IOException {
        store.put(metadataKey(dimension), encodeLevelDat(data));
    }

    public static boolean withOpenSnapshot(Path directory, java.util.function.BooleanSupplier load) throws IOException {
        String path = directory.toString();
        LevelDBStorage storage;
        synchronized (CACHE) {
            storage = CACHE.get(path);
            if (storage == null) {
                storage = new LevelDBStorage(path, openStore(snapshotPath(directory)));
                CACHE.put(path, storage);
            }
            storage.incrementRefCount();
        }
        try {
            if (storage.getDb() instanceof PolarDatabase database) database.ensureIndexed();
            return load.getAsBoolean();
        } finally {
            storage.close();
        }
    }

    public static LevelConfig readConfig(Path directory) throws IOException {
        String path = directory.toString();
        synchronized (CACHE) {
            var loaded = CACHE.get(path);
            if (loaded != null) return decodeConfig(loaded.getDb().get(CONFIG_KEY));
            try (var store = openStore(snapshotPath(directory))) {
                return decodeConfig(store.get(CONFIG_KEY));
            }
        }
    }

    private static LevelConfig decodeConfig(byte[] data) {
        return data == null ? null : JSONUtils.from(
                new StringReader(new String(data, StandardCharsets.UTF_8)), LevelConfig.class);
    }

    public static void ensureConfig(Path directory, LevelConfig config) throws IOException {
        Files.createDirectories(directory);
        if (Files.exists(directory.resolve("db"))) {
            throw new IOException("Existing LevelDB world requires migration: " + directory);
        }
        synchronized (CACHE) {
            var loaded = CACHE.get(directory.toString());
            byte[] bytes = JSONUtils.toPretty(config).getBytes(StandardCharsets.UTF_8);
            if (loaded != null) {
                if (loaded.getDb().get(CONFIG_KEY) == null) {
                    loaded.getDb().put(CONFIG_KEY, bytes);
                    loaded.flush();
                }
                return;
            }
            Path snapshot = snapshotPath(directory);
            if (Files.notExists(snapshot)) PolarDatabase.create(snapshot);
            try (var store = openStore(snapshot)) {
                if (store.get(CONFIG_KEY) == null) store.put(CONFIG_KEY, bytes);
            }
        }
    }
    /**
     * @throws IOException if its snapshot cannot be read
     */
    public PolarProvider(Level level, String path) throws IOException {
        super(level, path, true);
    }

    /**
     * @throws IOException if the world already contains LevelDB data or creation fails
     */
    @UsedByReflection
    public static void generate(String path, String name, LevelConfig.GeneratorConfig generator) throws IOException {
        Path directory = Files.createDirectories(Path.of(path));
        if (Files.exists(directory.resolve("db"))) {
            throw new IOException("Existing LevelDB world requires migration: " + path);
        }
        Path snapshot = snapshotPath(directory);
        if (Files.notExists(snapshot)) PolarDatabase.create(snapshot);
        if (Files.exists(directory.resolve(levelDatName(generator.dimensionData())))) return;
        synchronized (CACHE) {
            var loaded = CACHE.get(directory.toString());
            if (loaded != null) {
                initializeMetadata(loaded.getDb(), generator, name);
                loaded.flush();
            } else {
                try (var store = openStore(snapshot)) {
                    initializeMetadata(store, generator, name);
                }
            }
        }
    }

    private static void initializeMetadata(DB store, LevelConfig.GeneratorConfig generator, String name) throws IOException {
        var dimension = generator.dimensionData();
        if (store.get(metadataKey(dimension)) != null) return;
        var data = LevelDat.builder().randomSeed(generator.seed()).name(name)
                .lastPlayed(System.currentTimeMillis() / 1000).build();
        writeMetadata(store, dimension, data);
    }

    @UsedByReflection
    public static boolean isValid(String path) {
        Path directory = Path.of(path);
        return PolarDatabase.hasNativeHeader(snapshotPath(directory));
    }

    static Path snapshotPath(Path directory) {
        Path regular = directory.resolve(PolarDatabase.FILE_NAME);
        Path imported = directory.resolve(IMPORTED_FILE_NAME);
        if (!Files.isRegularFile(imported) || PolarDatabase.hasNativeHeader(regular)) return regular;
        return imported;
    }
}
