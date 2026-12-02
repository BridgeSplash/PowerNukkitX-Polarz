package org.powernukkitx.level.format.leveldb;

import org.junit.jupiter.api.Test;
import org.powernukkitx.level.DimensionData;
import org.powernukkitx.level.format.ChunkState;
import org.powernukkitx.level.format.IChunkBuilder;
import java.io.IOException;
import java.nio.ByteBuffer;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PolarChunkSerializerTest {
    @Test
    void readsEmptySectionsAndChecksDimensionAndTrailingBytes() throws IOException {
        var builder = mock(IChunkBuilder.class);
        when(builder.getDimensionData()).thenReturn(new DimensionData(0, -64, 319));
        var record = ByteBuffer.allocate(1 + 8 + 1 + 512 + 8 + 24 + 4);
        record.put((byte) 1).putInt(0).putInt(0).put((byte) ChunkState.FINISHED.ordinal());
        record.position(522);
        record.putInt(-4).putInt(24);
        record.position(record.capacity() - 4);
        record.putInt(0x0a000000);
        PolarChunkSerializer.read(record.array(), builder);
        verify(builder).state(ChunkState.FINISHED);
        assertThrows(IOException.class, () -> PolarChunkSerializer.read(
                java.util.Arrays.copyOf(record.array(), record.capacity() + 1), builder));
        record.putInt(522, 0);
        assertThrows(IOException.class, () -> PolarChunkSerializer.read(record.array(), builder));
    }
}
