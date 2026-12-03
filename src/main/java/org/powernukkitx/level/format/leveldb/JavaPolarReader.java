package org.powernukkitx.level.format.leveldb;

import io.airlift.compress.zstd.ZstdInputStream;
import org.cloudburstmc.nbt.NBTInputStream;
import org.cloudburstmc.nbt.NbtType;
import org.cloudburstmc.nbt.NbtMap;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

final class JavaPolarReader {
    private static final int MAX_BYTES = 32 * 1024 * 1024;
    private static final int MAX_CHUNKS = 1024;
    record Palette(List<String> names, short[] indices) {
        int index(int cell) { return indices == null ? 0 : indices[cell]; }
    }
    record Section(int y, Palette blocks, Palette biomes) {}
    record Chunk(int x, int z, List<Section> sections, boolean hasExtraData) {}
    record BlockEntity(String id, NbtMap data) {}
    record World(List<Chunk> chunks, List<BlockEntity> blockEntities) {}

    static World read(Path path) throws IOException {
        if (Files.size(path) > MAX_BYTES) throw new IOException("Polar file exceeds 32 MiB");
        try (var file = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)))) {
            if (file.readInt() != 0x506f6c72) throw new IOException("Invalid Polar magic");
            int version = file.readUnsignedShort();
            if (version < 1 || version > 7) throw new IOException("Unsupported Polar version " + version);
            if (version >= 6) varInt(file);
            int compression = file.readUnsignedByte();
            int length = count(file, MAX_BYTES);
            InputStream payload = switch (compression) {
                case 0 -> file;
                case 1 -> new ZstdInputStream(file);
                default -> throw new IOException("Unsupported compression " + compression);
            };
            try (payload) {
                byte[] bytes = payload.readNBytes(length);
                if (bytes.length != length || payload.read() != -1) {
                    throw new IOException("Polar payload length mismatch");
                }
                return readWorld(new DataInputStream(new ByteArrayInputStream(bytes)), version);
            }
        }
    }

    private static World readWorld(DataInputStream in, int version) throws IOException {
        int min = in.readByte();
        int max = in.readByte();
        if (min < -4 || max > 19 || max < min) throw new IOException("Outside Bedrock Overworld height");
        if (version > 4) skipBlob(in);
        int chunkCount = count(in, MAX_CHUNKS);
        if (chunkCount == 0) throw new IOException("World contains no chunks");
        var chunks = new ArrayList<Chunk>(chunkCount);
        var positions = new HashSet<Long>();
        var blockEntities = new ArrayList<BlockEntity>();
        for (int i = 0; i < chunkCount; i++) {
            int x = varInt(in);
            int z = varInt(in);
            if (Math.abs((long) x) > 1_875_000 || Math.abs((long) z) > 1_875_000) {
                throw new IOException("Chunk outside the world border");
            }
            if (!positions.add(((long) x << 32) | Integer.toUnsignedLong(z))) {
                throw new IOException("Duplicate chunk " + x + ", " + z);
            }
            var sections = new ArrayList<Section>();
            for (int y = min; y <= max; y++) {
                if (in.readBoolean()) continue;
                Palette blocks = palette(in, 4096, 4096);
                if (version <= 5) {
                    blocks.names().replaceAll(name ->
                        name.equals("grass") || name.equals("minecraft:grass") ? "minecraft:short_grass" : name);
                }
                Palette biomes = palette(in, 64, 512);
                sections.add(new Section(y, blocks, biomes));
                if (version == 1) {
                    if (in.readBoolean()) in.skipNBytes(4096);
                } else {
                    skipLight(in, version);
                    skipLight(in, version);
                }
            }
            int entities = count(in, 131072);
            for (int j = 0; j < entities; j++) {
                in.readInt();
                String id = in.readBoolean() ? string(in) : "";
                NbtMap data = NbtMap.EMPTY;
                if (version <= 2 || in.readBoolean()) {
                    var nbt = new NBTInputStream(in, false, false, 2 * 1024 * 1024);
                    if (version <= 3) {
                        if (!(nbt.readTag() instanceof NbtMap compound)) throw new IOException("Invalid block entity NBT");
                        data = compound;
                    } else {
                        if (in.readUnsignedByte() != 10) throw new IOException("Invalid block entity NBT");
                        data = nbt.readValue(NbtType.COMPOUND);
                    }
                }
                blockEntities.add(new BlockEntity(id, data));
            }
            int heightmaps = Integer.bitCount(in.readInt());
            for (int j = 0; j < heightmaps; j++) in.skipNBytes(8L * count(in, 4096));
            int customBytes = version > 2 ? count(in, MAX_BYTES) : 0;
            in.skipNBytes(customBytes);
            chunks.add(new Chunk(x, z, sections, entities != 0 || customBytes != 0));
        }
        if (in.read() != -1) throw new IOException("Unexpected trailing Polar data");
        return new World(chunks, blockEntities);
    }

    private static Palette palette(DataInputStream in, int cells, int max) throws IOException {
        int size = count(in, max);
        if (size == 0) throw new IOException("Empty palette");
        var names = new ArrayList<String>(size);
        for (int i = 0; i < size; i++) names.add(string(in));
        if (size == 1) return new Palette(names, null);

        int bits = Integer.SIZE - Integer.numberOfLeadingZeros(size - 1);
        int perWord = Long.SIZE / bits;
        int words = count(in, cells);
        if (words != Math.ceilDiv(cells, perWord)) throw new IOException("Invalid palette data length");
        int mask = (1 << bits) - 1;
        var indices = new short[cells];
        for (int offset = 0; offset < cells; offset += perWord) {
            long word = in.readLong();
            for (int j = 0; j < perWord && offset + j < cells; j++) {
                int index = (int) (word >>> (bits * j)) & mask;
                if (index >= size) throw new IOException("Invalid palette index");
                indices[offset + j] = (short) index;
            }
        }
        return new Palette(names, indices);
    }

    private static void skipLight(DataInputStream in, int version) throws IOException {
        if (version < 7) {
            if (in.readBoolean()) in.skipNBytes(2048);
            return;
        }
        int mode = in.readUnsignedByte();
        if (mode == 3) in.skipNBytes(2048);
        if (mode > 3) throw new IOException("Invalid lighting mode");
    }

    private static void skipBlob(DataInputStream in) throws IOException {
        in.skipNBytes(count(in, MAX_BYTES));
    }

    private static String string(DataInputStream in) throws IOException {
        int size = count(in, 32767);
        byte[] bytes = in.readNBytes(size);
        if (bytes.length != size) throw new EOFException("Truncated Polar string");
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static int count(DataInputStream in, int max) throws IOException {
        int value = varInt(in);
        if (value < 0 || value > max) throw new IOException("Polar length outside range: " + value);
        return value;
    }

    private static int varInt(DataInputStream in) throws IOException {
        int result = 0;
        for (int shift = 0; shift <= 28; shift += 7) {
            int part = in.readUnsignedByte();
            if (shift == 28 && part > 15) throw new IOException("Invalid Polar VarInt");
            result |= (part & 127) << shift;
            if ((part & 128) == 0) return result;
        }
        throw new IOException("Invalid Polar VarInt");
    }
}
