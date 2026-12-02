package org.powernukkitx.level.format.leveldb;

import org.cloudburstmc.nbt.NbtMap;
import org.powernukkitx.block.BlockState;
import org.powernukkitx.math.BlockFace;
import org.powernukkitx.registry.Registries;
import org.powernukkitx.utils.DyeColor;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class JavaPolarBlockMapping {
    private static final Set<String> SIDES = Set.of("east", "south", "west", "north");

    record Block(BlockState state, DyeColor bannerColor) {}

    private JavaPolarBlockMapping() {}

    static Block resolve(String source) {
        int bracket = source.indexOf('[');
        String id = namespaced(bracket < 0 ? source : source.substring(0, bracket));
        if (id.equals("minecraft:cave_air") || id.equals("minecraft:void_air")) id = "minecraft:air";
        if (bracket < 0) return find(id, Map.of(), null);
        if (!source.endsWith("]")) return null;

        Map<String, String> java = new HashMap<>();
        for (String entry : source.substring(bracket + 1, source.length() - 1).split(",")) {
            String[] pair = entry.split("=", 2);
            if (pair.length != 2 || java.putIfAbsent(pair[0], pair[1]) != null) return null;
        }
        if ("true".equals(java.get("waterlogged"))) return null;

        if (id.endsWith("_stairs") && java.keySet().equals(Set.of("waterlogged", "facing", "half", "shape"))) {
            String facing = direction(java.get("facing"));
            String half = half(java.get("half"));
            if (facing == null || half == null) return null;
            String corner = java.get("shape");
            return find(id, Map.of("weirdo_direction", facing, "upside_down_bit", half,
                    "minecraft:corner", corner.equals("straight") ? "none" : corner), null);
        }
        if (id.endsWith("_slab") && java.keySet().equals(Set.of("waterlogged", "type"))) {
            String type = java.get("type");
            if (type.equals("double")) {
                return find(id.substring(0, id.length() - "_slab".length()) + "_double_slab", Map.of(), null);
            }
            return find(id, Map.of("minecraft:vertical_half", type), null);
        }
        if (id.endsWith("_fence") && java.keySet().equals(Set.of("waterlogged", "east", "south", "west", "north"))) {
            Map<String, String> bedrock = new HashMap<>();
            for (String side : SIDES) bedrock.put("minecraft:connection_" + side, bit(java.get(side)));
            return find(id, bedrock, null);
        }
        if (id.endsWith("_trapdoor")
                && java.keySet().equals(Set.of("waterlogged", "facing", "half", "open", "powered"))) {
            String facing = direction(java.get("facing"));
            String half = half(java.get("half"));
            if (facing == null || half == null || !"false".equals(java.get("powered"))) return null;
            String blockId = id.equals("minecraft:oak_trapdoor") ? "minecraft:trapdoor" : id;
            return find(blockId, Map.of("direction", facing, "upside_down_bit", half,
                    "open_bit", bit(java.get("open"))), null);
        }
        if (id.endsWith("_wall_banner") && java.keySet().equals(Set.of("facing"))) {
            String facing = java.get("facing");
            if (!SIDES.contains(facing)) return null;
            DyeColor color = bannerColor(id, "_wall_banner");
            return color == null ? null : find("minecraft:wall_banner",
                    Map.of("facing_direction", Integer.toString(BlockFace.valueOf(facing.toUpperCase(Locale.ROOT)).getIndex())), color);
        }
        if (id.endsWith("_banner") && java.keySet().equals(Set.of("rotation"))) {
            DyeColor color = bannerColor(id, "_banner");
            return color == null ? null : find("minecraft:standing_banner",
                    Map.of("ground_sign_direction", java.get("rotation")), color);
        }
        if (id.equals("minecraft:grass_block") && java.equals(Map.of("snowy", "false"))) return find(id, Map.of(), null);
        if (java.keySet().equals(Set.of("axis"))) return find(id, Map.of("pillar_axis", java.get("axis")), null);
        if (java.keySet().equals(Set.of("facing"))) return find(id, Map.of("minecraft:cardinal_direction", java.get("facing")), null);
        return null;
    }

    static Integer resolveBiome(String source) {
        String id = namespaced(source);
        if (!id.startsWith("minecraft:")) return null;
        int number = Registries.BIOME.getBiomeId(id);
        String registered = Registries.BIOME.getBiomeName(number);
        return registered != null && namespaced(registered).equals(id) ? number : null;
    }

    private static Block find(String id, Map<String, String> expected, DyeColor color) {
        if (!Registries.BLOCK.getKeySet().contains(id)) return null;
        var properties = Registries.BLOCK.getBlockProperties(id);
        if (expected.isEmpty()) return new Block(properties.getDefaultState(), color);
        BlockState result = null;
        for (BlockState candidate : properties.getSpecialValueMap().values()) {
            NbtMap values = candidate.getBlockStateTag().getCompound("states");
            boolean matches = expected.entrySet().stream().allMatch(entry ->
                    entry.getValue().equals(Objects.toString(values.get(entry.getKey()), null)));
            if (!matches) continue;
            if (result != null) return null;
            result = candidate;
        }
        return result == null ? null : new Block(result, color);
    }

    private static DyeColor bannerColor(String id, String suffix) {
        if (!id.startsWith("minecraft:")) return null;
        String name = id.substring("minecraft:".length(), id.length() - suffix.length());
        try {
            return DyeColor.valueOf(name.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static String namespaced(String id) {
        return id.indexOf(':') < 0 ? "minecraft:" + id : id;
    }

    private static String bit(String value) {
        return switch (value) {
            case "true" -> "1";
            case "false" -> "0";
            default -> value;
        };
    }

    private static String half(String half) {
        return switch (half) {
            case "top" -> "1";
            case "bottom" -> "0";
            default -> null;
        };
    }

    private static String direction(String facing) {
        return switch (facing) {
            case "east" -> "0";
            case "west" -> "1";
            case "south" -> "2";
            case "north" -> "3";
            default -> null;
        };
    }
}

