package org.powernukkitx.level.format.leveldb;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.ByteBufOutputStream;
import io.netty.buffer.Unpooled;
import org.cloudburstmc.nbt.NbtMap;
import org.cloudburstmc.nbt.NbtUtils;
import org.iq80.leveldb.WriteBatch;
import org.powernukkitx.Player;
import org.powernukkitx.block.BlockAir;
import org.powernukkitx.block.BlockState;
import org.powernukkitx.block.BlockUnknown;
import org.powernukkitx.level.format.*;
import org.powernukkitx.level.format.palette.BlockPalette;
import org.powernukkitx.level.format.bitarray.BitArrayVersion;
import it.unimi.dsi.fastutil.objects.ReferenceArrayList;
import org.powernukkitx.level.util.NibbleArray;
import org.powernukkitx.nbt.tag.CompoundTag;
import org.powernukkitx.registry.Registries;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

final class PolarChunkSerializer {
    private static final int VERSION = 1;
    private static final int KEY_PREFIX = 0x5043484b;

    static byte[] key(int dimension, int x, int z) {
        return ByteBuffer.allocate(16).putInt(KEY_PREFIX).putInt(dimension).putInt(x).putInt(z).array();
    }

    static void write(WriteBatch batch, IChunk chunk) {
        ByteBuf out = Unpooled.buffer(8192, 32 * 1024 * 1024);
        try {
            out.writeByte(VERSION);
            var tiles = new ArrayList<>(chunk.getBlockEntities().values());
            out.writeInt(tiles.size());
            for (var tile : tiles) {
                var tag = tile.serializationSnapshot;
                if (tag == null) {
                    tile.saveNBT();
                    tag = tile.getNbt();
                }
                writeTag(out, tag);
                tile.serializationSnapshot = null;
            }
            var entities = new ArrayList<>(chunk.getEntities().values());
            entities.removeIf(e -> e instanceof Player || e.closed || !e.canBeSavedWithChunk());
            out.writeInt(entities.size());
            for (var entity : entities) {
                var tag = entity.serializationSnapshot;
                if (tag == null) {
                    entity.saveNBT();
                    tag = entity.getNbt();
                }
                writeTag(out, tag);
                entity.serializationSnapshot = null;
            }
            chunk.batchProcess(data -> {
                out.writeByte(data.getChunkState().ordinal());
                for (short height : data.getHeightMapArray()) out.writeShort(height);
                out.writeInt(data.getDimensionData().getMinSectionY()).writeInt(data.getSections().length);
                for (var section : data.getSections()) {
                    if (section == null) {
                        out.writeByte(0);
                        continue;
                    }
                    out.writeByte(section.blockLayer().length);
                    for (var layer : section.blockLayer()) {
                        layer.writeToStoragePersistent(out, BlockState::getBlockStateTag);
                    }
                    section.biomes().writeToStorageRuntime(out, Integer::intValue, null);
                    writeLight(out, section.blockLights());
                    writeLight(out, section.skyLights());
                }
                ChunkTickSerializer.serializeBlockTicks(data);
                writeTag(out, data.getExtraData());
            });
            byte[] bytes = new byte[out.readableBytes()];
            out.readBytes(bytes);
            batch.put(key(chunk.getProvider().getDimensionData().getDimensionId(), chunk.getX(), chunk.getZ()), bytes);
        } finally {
            out.release();
        }
    }

    static void read(byte[] bytes, IChunkBuilder builder) throws IOException {
        ByteBuf in = Unpooled.wrappedBuffer(bytes);
        try {
            if (in.readUnsignedByte() != VERSION) throw new IOException("Unsupported native Polar chunk version");
            builder.blockEntities(readTags(in));
            builder.entities(readTags(in));
            int state = in.readUnsignedByte();
            if (state >= ChunkState.values().length) throw new IOException("Invalid native Polar chunk state");
            builder.state(ChunkState.values()[state]);
            short[] heights = new short[256];
            for (int i = 0; i < heights.length; i++) heights[i] = in.readShort();
            builder.heightMap(heights);
            var dimension = builder.getDimensionData();
            if (in.readInt() != dimension.getMinSectionY() || in.readInt() != dimension.getChunkSectionCount()) {
                throw new IOException("Native Polar chunk dimension does not match the world");
            }
            var sections = new ChunkSection[dimension.getChunkSectionCount()];
            for (int i = 0; i < sections.length; i++) {
                int layers = in.readUnsignedByte();
                if (layers == 0) continue;
                byte y = (byte) (dimension.getMinSectionY() + i);
                BlockPalette[] palettes = new BlockPalette[layers];
                for (int layer = 0; layer < layers; layer++) {
                    var palette = new BlockPalette(BlockAir.STATE, new ReferenceArrayList<>(16), BitArrayVersion.V2);
                    palette.readFromStoragePersistent(in, hash -> {
                        var block = Registries.BLOCKSTATE.get(hash);
                        return block == null ? BlockUnknown.PROPERTIES.getDefaultState() : block;
                    });
                    palettes[layer] = palette;
                }
                var section = new ChunkSection(y, palettes);
                section.biomes().readFromStorageRuntime(in, Integer::valueOf, null);
                readLight(in, section.blockLights());
                readLight(in, section.skyLights());
                sections[i] = section;
            }
            builder.sections(sections);
            var extra = readTag(in);
            if (in.isReadable()) throw new IOException("Trailing native Polar chunk data");
            builder.extraData(extra);
            ChunkTickSerializer.deserializeBlockTicks(extra, builder);
        } catch (IndexOutOfBoundsException | IllegalArgumentException e) {
            throw new IOException("Invalid native Polar chunk", e);
        } finally {
            in.release();
        }
    }

    private static void writeLight(ByteBuf out, NibbleArray light) {
        byte[] bytes = light.getData();
        byte first = bytes[0];
        for (byte value : bytes) {
            if (value != first) {
                out.writeByte(1).writeBytes(bytes);
                return;
            }
        }
        out.writeByte(0).writeByte(first);
    }

    private static void readLight(ByteBuf in, NibbleArray light) throws IOException {
        byte[] bytes = new byte[ChunkSection.SIZE / 2];
        switch (in.readUnsignedByte()) {
            case 0 -> java.util.Arrays.fill(bytes, in.readByte());
            case 1 -> in.readBytes(bytes);
            default -> throw new IOException("Unknown native Polar lighting format");
        }
        light.copyFrom(bytes);
    }

    private static void writeTag(ByteBuf out, CompoundTag tag) {
        try (var writer = NbtUtils.createWriterLE(new ByteBufOutputStream(out))) {
            writer.writeTag(tag.toNetwork());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static CompoundTag readTag(ByteBuf in) throws IOException {
        try (var reader = NbtUtils.createReaderLE(new ByteBufInputStream(in))) {
            if (reader.readTag() instanceof NbtMap tag) return CompoundTag.fromNetwork(tag);
            throw new IOException("Expected a native Polar compound tag");
        }
    }

    private static List<CompoundTag> readTags(ByteBuf in) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > in.readableBytes() / 4) throw new IOException("Invalid native Polar entity count");
        var tags = new ArrayList<CompoundTag>();
        for (int i = 0; i < count; i++) tags.add(readTag(in));
        return tags;
    }
}
