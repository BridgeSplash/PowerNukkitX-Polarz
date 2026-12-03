package org.powernukkitx.level.format.leveldb;

import org.cloudburstmc.nbt.NbtMap;
import org.cloudburstmc.nbt.NbtType;
import org.powernukkitx.Server;
import org.powernukkitx.blockentity.BlockEntityBanner;
import org.powernukkitx.level.DimensionEnum;
import org.powernukkitx.level.Level;
import org.powernukkitx.level.format.ChunkState;
import org.powernukkitx.level.format.IChunk;
import org.powernukkitx.level.format.LevelConfig;
import org.powernukkitx.math.Vector3;
import org.powernukkitx.nbt.tag.CompoundTag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

public final class JavaPolarImporter {
    private static final String AIR = "minecraft:air";
    private static final Set<String> PLAIN_BANNER_TAGS = Set.of("components", "id", "x", "y", "z");

    private JavaPolarImporter() {}

    public static Path findUpload(Path directory) throws IOException {
        if (!Files.isDirectory(directory) || Files.exists(directory.resolve("db"), LinkOption.NOFOLLOW_LINKS)
                || PolarProvider.isValid(directory.toString())) {
            return null;
        }

        try (var paths = Files.list(directory)) {
            List<Path> uploads = paths
                    .filter(path -> path.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".polar"))
                    .filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                    .limit(2)
                    .toList();
            if (uploads.size() > 1) throw new IOException("Put only one Java .polar upload in each world folder");
            return uploads.isEmpty() ? null : uploads.getFirst();
        }
    }

    public static synchronized void importWorld(Server server, Path upload, String worldName) throws IOException {
        Path directory = upload.getParent();
        if (PolarProvider.isValid(directory.toString())) return;
        if (Files.exists(directory.resolve("db"), LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("An existing LevelDB world occupies this folder");
        }

        var source = JavaPolarReader.read(upload);
        var palette = resolvePalettes(source);
        int skippedSigns = validateBlockEntities(source.blockEntities());
        Path target = upload.getFileName().toString().equalsIgnoreCase(PolarDatabase.FILE_NAME)
                ? directory.resolve(PolarProvider.IMPORTED_FILE_NAME)
                : directory.resolve(PolarDatabase.FILE_NAME);
        Path staging = Files.createTempDirectory(directory, ".polar-import-");
        Path snapshot = staging.resolve(PolarDatabase.FILE_NAME);
        int stored;
        try {
            stored = writeWorld(server, staging, worldName, source, palette);
            if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("A snapshot already occupies " + target.getFileName());
            }
            PolarDatabase.replaceSnapshot(snapshot, target);
        } finally {
            Files.deleteIfExists(snapshot);
            Files.deleteIfExists(staging);
        }

        server.getLogger().info("Imported " + source.chunks().size() + " Java Polar chunks from "
                + upload.getFileName() + " into " + worldName + " (" + stored + " stored, "
                + (source.chunks().size() - stored) + " implicit void)");
        if (skippedSigns > 0) {
            server.getLogger().warning("Skipped " + skippedSigns + " blank Java sign records in " + worldName);
        }
    }

    private record Palette(Map<String, JavaPolarBlockMapping.Block> blocks, Map<String, Integer> biomes) {}

    private static Palette resolvePalettes(JavaPolarReader.World world) throws IOException {
        var blocks = new HashMap<String, JavaPolarBlockMapping.Block>();
        var biomes = new HashMap<String, Integer>();
        var missing = new TreeSet<String>();
        for (var chunk : world.chunks()) {
            for (var section : chunk.sections()) {
                for (String id : section.blocks().names()) {
                    if (blocks.computeIfAbsent(id, JavaPolarBlockMapping::resolve) == null) {
                        missing.add("block " + id);
                    }
                }
                for (String id : section.biomes().names()) {
                    if (biomes.computeIfAbsent(id, JavaPolarBlockMapping::resolveBiome) == null) {
                        missing.add("biome " + id);
                    }
                }
            }
        }
        if (!missing.isEmpty()) {
            throw new IOException(missing.size() + " unsupported Java palette entries: "
                    + String.join(", ", missing.stream().limit(12).toList()));
        }
        return new Palette(blocks, biomes);
    }

    private static int validateBlockEntities(List<JavaPolarReader.BlockEntity> entities) throws IOException {
        int blankSigns = 0;
        for (var entity : entities) {
            NbtMap data = entity.data();
            String id = entity.id().isBlank() ? data.getString("id", "").toLowerCase(Locale.ROOT) : entity.id();
            if ((id.isEmpty() || id.equals("minecraft:banner") || id.equals("banner"))
                    && PLAIN_BANNER_TAGS.containsAll(data.keySet()) && data.getCompound("components").isEmpty()) {
                continue;
            }
            if ((id.isEmpty() || id.equals("minecraft:sign") || id.equals("sign"))
                    && data.containsKey("front_text") && data.containsKey("back_text")
                    && isBlankSignFace(data.getCompound("front_text")) && isBlankSignFace(data.getCompound("back_text"))) {
                blankSigns++;
                continue;
            }
            throw new IOException("Unsupported Java block entity " + (id.isEmpty() ? data.keySet() : id));
        }
        return blankSigns;
    }

    private static boolean isBlankSignFace(NbtMap face) {
        return face.getList("messages", NbtType.STRING).stream()
                .allMatch(message -> message.isBlank() || message.equals("\"\""));
    }

    private static int writeWorld(Server server, Path staging, String worldName,
                                   JavaPolarReader.World source, Palette palette) throws IOException {
        var generator = new LevelConfig.GeneratorConfig().name("void")
                .dimensionData(DimensionEnum.OVERWORLD.getDimensionData()).preset(Map.of());
        PolarProvider.ensureConfig(staging, new LevelConfig("polar", true, Map.of(0, generator)));
        PolarProvider.generate(staging.toString(), worldName, generator);
        var level = new Level(server, worldName, staging.toString(), 1, PolarProvider.class, generator);
        level.setAutoSave(false);
        try {
            int stored = 0;
            for (var sourceChunk : source.chunks()) {
                if (!sourceChunk.hasExtraData() && sourceChunk.sections().stream().allMatch(JavaPolarImporter::defaultVoid)) continue;
                stored++;
                writeChunk(level, sourceChunk, palette);
            }
            var provider = level.getProvider();
            provider.setSpawn(findSpawn(level, source.chunks()));
            provider.saveChunks();
            provider.saveLevelData();
            return stored;
        } finally {
            level.close();
        }
    }

    private static boolean defaultVoid(JavaPolarReader.Section section) {
        return section.blocks().names().stream().allMatch(name -> name.equals(AIR) || name.equals("air"))
                && section.biomes().names().stream().allMatch(name -> name.equals("minecraft:plains") || name.equals("plains"));
    }

    private static void writeChunk(Level level, JavaPolarReader.Chunk source, Palette palette) {
        IChunk chunk = level.getProvider().getChunk(source.x(), source.z(), true);
        for (var section : source.sections()) {
            if (!defaultVoid(section)) writeSection(chunk, section, palette);
        }
        chunk.recalculateHeightMap();
        chunk.populateSkyLight();
        chunk.setChunkState(ChunkState.FINISHED);
        chunk.setChanged();
    }

    private static void writeSection(IChunk chunk, JavaPolarReader.Section section, Palette palette) {
        var blocks = section.blocks().names().stream().map(palette.blocks()::get)
                .toArray(JavaPolarBlockMapping.Block[]::new);
        int[] biomes = section.biomes().names().stream().mapToInt(palette.biomes()::get).toArray();
        int yBase = section.y() * 16;
        for (int y = 0; y < 16; y++) {
            for (int z = 0; z < 16; z++) {
                for (int x = 0; x < 16; x++) {
                    int index = x + z * 16 + y * 256;
                    var block = blocks[section.blocks().index(index)];
                    if (!block.state().getIdentifier().equals(AIR)) {
                        chunk.setBlockState(x, yBase + y, z, block.state());
                        if (block.bannerColor() != null) {
                            var tag = new CompoundTag().putString("id", "Banner")
                                    .putInt("x", chunk.getX() * 16 + x).putInt("y", yBase + y)
                                    .putInt("z", chunk.getZ() * 16 + z).putInt("Base", block.bannerColor().getDyeData());
                            new BlockEntityBanner(chunk, tag);
                        }
                    }
                    int biomeIndex = x / 4 + (z / 4) * 4 + (y / 4) * 16;
                    chunk.setBiomeId(x, yBase + y, z, biomes[section.biomes().index(biomeIndex)]);
                }
            }
        }
    }

    private static Vector3 findSpawn(Level level, List<JavaPolarReader.Chunk> chunks) throws IOException {
        int centerX = (chunks.stream().mapToInt(JavaPolarReader.Chunk::x).min().orElseThrow()
                + chunks.stream().mapToInt(JavaPolarReader.Chunk::x).max().orElseThrow()) * 8 + 8;
        int centerZ = (chunks.stream().mapToInt(JavaPolarReader.Chunk::z).min().orElseThrow()
                + chunks.stream().mapToInt(JavaPolarReader.Chunk::z).max().orElseThrow()) * 8 + 8;
        Vector3 spawn = null;
        long closest = Long.MAX_VALUE;
        for (var source : chunks) {
            if (source.sections().isEmpty()) continue;
            IChunk chunk = level.getProvider().getChunk(source.x(), source.z(), false);
            if (chunk == null) continue;
            for (int z = 0; z < 16; z++) {
                for (int x = 0; x < 16; x++) {
                    int wx = source.x() * 16 + x;
                    int wz = source.z() * 16 + z;
                    long dx = (long) wx - centerX;
                    long dz = (long) wz - centerZ;
                    long distance = dx * dx + dz * dz;
                    if (distance >= closest) continue;
                    int y = Math.min(319, chunk.getHeightMap(x, z));
                    while (y >= -64 && chunk.getBlockState(x, y, z).getIdentifier().equals(AIR)) y--;
                    if (y < -64 || y >= 318 || !chunk.getBlockState(x, y, z).toBlock().isSolid()) continue;
                    spawn = new Vector3(wx, y + 1, wz);
                    closest = distance;
                }
            }
        }
        if (spawn == null) throw new IOException("No solid spawn location found in the Java map");
        return spawn;
    }
}

