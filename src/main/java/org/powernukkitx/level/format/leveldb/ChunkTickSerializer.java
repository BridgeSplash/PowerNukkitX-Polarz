package org.powernukkitx.level.format.leveldb;

import org.powernukkitx.block.Block;
import org.powernukkitx.level.Level;
import org.powernukkitx.level.format.Chunk;
import org.powernukkitx.level.format.IChunkBuilder;
import org.powernukkitx.level.format.UnsafeChunk;
import org.powernukkitx.level.format.leveldb.LevelDBChunkSerializer.NormalTickInfo;
import org.powernukkitx.level.format.leveldb.LevelDBChunkSerializer.ScheduledTickInfo;
import org.powernukkitx.nbt.tag.CompoundTag;
import org.powernukkitx.nbt.tag.ListTag;
import org.powernukkitx.utils.BlockUpdateEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

final class ChunkTickSerializer {
    static void serializeBlockTicks(UnsafeChunk unsafe) {
        ListTag<CompoundTag> scheduledTicks = new ListTag<>();
        ListTag<CompoundTag> normalTickBlocks = new ListTag<>();

        Chunk chunk = unsafe.getChunk();
        long currentTick = chunk.getLevel().getCurrentTick();
        Set<BlockUpdateEntry> pending = chunk.getBlockUpdateScheduler().getPendingBlockUpdates();
        for (BlockUpdateEntry blockUpdateEntry : pending) {
            Block block = blockUpdateEntry.block;
            int x = blockUpdateEntry.pos.getFloorX();
            int y = blockUpdateEntry.pos.getFloorY();
            int z = blockUpdateEntry.pos.getFloorZ();
            int delay = (int) Math.max(1, blockUpdateEntry.delay - currentTick);

            CompoundTag tag = new CompoundTag()
                    .putInt("x", x)
                    .putInt("y", y)
                    .putInt("z", z)
                    .putString("id", block.getId())
                    .putInt("layer", block.layer)
                    .putInt("delay", delay)
                    .putInt("priority", blockUpdateEntry.priority)
                    .putBoolean("checkBlockWhenUpdate", blockUpdateEntry.checkBlockWhenUpdate);
            scheduledTicks.add(tag);
        }

        for (Level.QueuedUpdate queuedUpdate : chunk.getLevel().getNormalUpdateQueue()) {
            Block block = queuedUpdate.getBlock();
            if ((block.getFloorX() >> 4) != chunk.getX() || (block.getFloorZ() >> 4) != chunk.getZ()) {
                continue;
            }

            CompoundTag tag = new CompoundTag()
                    .putInt("x", block.getFloorX())
                    .putInt("y", block.getFloorY())
                    .putInt("z", block.getFloorZ())
                    .putString("id", block.getId())
                    .putInt("layer", block.layer);
            if (queuedUpdate.getNeighbor() != null) {
                tag.putInt("neighbor", queuedUpdate.getNeighbor().getIndex());
            }
            normalTickBlocks.add(tag);
        }

        CompoundTag extraData = unsafe.getExtraData();
        extraData.putList("pendingScheduledTicks", scheduledTicks);
        extraData.putList("pendingNormalTickBlocks", normalTickBlocks);
    }

    static void deserializeBlockTicks(CompoundTag extraData, IChunkBuilder builder) {
        if (extraData == null) return;
        long chunkKey = ((long) builder.getChunkX() & 0xffffffffL) << 32 | ((long) builder.getChunkZ() & 0xffffffffL);

        LevelDBProvider provider = null;
        if (builder.getLevelProvider() instanceof LevelDBProvider p) {
            provider = p;
        }

        if (provider == null) return;

        if (extraData.contains("pendingScheduledTicks")) {
            ListTag<CompoundTag> scheduledTicks = extraData.getList("pendingScheduledTicks", CompoundTag.class);
            List<ScheduledTickInfo> scheduledList = new ArrayList<>();
            for (CompoundTag tag : scheduledTicks.getAll()) {
                ScheduledTickInfo info = new ScheduledTickInfo();
                info.x = tag.getInt("x");
                info.y = tag.getInt("y");
                info.z = tag.getInt("z");
                info.id = tag.getString("id");
                info.layer = tag.getInt("layer");
                info.delay = tag.getInt("delay");
                info.priority = tag.getInt("priority");
                info.checkBlockWhenUpdate = tag.getBoolean("checkBlockWhenUpdate");
                scheduledList.add(info);
            }
            if (!scheduledList.isEmpty()) {
                provider.getScheduledTicksMap().put(chunkKey, scheduledList);
            }
        }

        if (extraData.contains("pendingNormalTickBlocks")) {
            ListTag<CompoundTag> normalTicks = extraData.getList("pendingNormalTickBlocks", CompoundTag.class);
            List<NormalTickInfo> normalList = new ArrayList<>();
            for (CompoundTag tag : normalTicks.getAll()) {
                NormalTickInfo info = new NormalTickInfo();
                info.x = tag.getInt("x");
                info.y = tag.getInt("y");
                info.z = tag.getInt("z");
                info.id = tag.getString("id");
                info.layer = tag.getInt("layer");
                if (tag.contains("neighbor")) {
                    info.neighbor = tag.getInt("neighbor");
                }
                normalList.add(info);
            }
            if (!normalList.isEmpty()) {
                provider.getNormalTicksMap().put(chunkKey, normalList);
            }
        }
    }

}
