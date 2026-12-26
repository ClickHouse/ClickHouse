#!/usr/bin/env bash

# Reads Compact parts whose columns of a granule share one compressed block, so the marks of all columns but the
# first point inside it, from object storage with a read buffer per column (`MultiBuffer`). The parts in
# `data_compact_part_shared_block` are committed because they have the layout written before stripes, which the writer
# no longer produces: all columns of a granule share one block (`compress_per_column_in_compact_parts = 0`).
# Each has 5 granules of 8 rows: `all_1_1_0` with marks for substreams, `all_2_2_0` with marks per column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

workdir="${CLICKHOUSE_TMP}/05441_${CLICKHOUSE_DATABASE}"
rm -rf "${workdir}"
mkdir -p "${workdir}"

local_args=(--path "${workdir}" --max_threads 1 --merge_tree_compact_parts_min_granules_to_multibuffer_read 1)
config_args=(-- --custom_local_disks_base_directory="${workdir}/")

data_path=$(${CLICKHOUSE_LOCAL} "${local_args[@]}" -q "
    CREATE TABLE t_local (key UInt64, n Nullable(UInt64), a Array(UInt32), u UInt64) ENGINE = MergeTree ORDER BY key
    SETTINGS min_bytes_for_wide_part = '10G', index_granularity = 8;
    SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 't_local';
")

cp -r "${CUR_DIR}/data_compact_part_shared_block/all_1_1_0" "${CUR_DIR}/data_compact_part_shared_block/all_2_2_0" "${data_path}/detached/"

# `ATTACH PARTITION FROM` copies the parts to the object storage disk as they are.
${CLICKHOUSE_LOCAL} "${local_args[@]}" -q "
    ALTER TABLE t_local ATTACH PART 'all_1_1_0';
    ALTER TABLE t_local ATTACH PART 'all_2_2_0';

    CREATE TABLE t_object_storage AS t_local ENGINE = MergeTree ORDER BY key
    SETTINGS disk = disk(type = 'local_blob_storage', path = '${workdir}/blob/'), min_bytes_for_wide_part = '10G', index_granularity = 8;

    ALTER TABLE t_object_storage ATTACH PARTITION tuple() FROM t_local;
    SELECT name, part_type, marks FROM system.parts WHERE database = currentDatabase() AND table = 't_object_storage' AND active ORDER BY name;
" "${config_args[@]}"

# Each column alone, a range that starts in the middle of a part, and all columns together.
${CLICKHOUSE_LOCAL} "${local_args[@]}" -q "
    SELECT 'key', sum(key) FROM t_object_storage;
    SELECT 'n', sum(n), countIf(n IS NULL) FROM t_object_storage;
    SELECT 'a', sum(length(a)), sum(arraySum(a)) FROM t_object_storage;
    SELECT 'u', sum(u) FROM t_object_storage;
    SELECT 'range', count(), sum(key), sum(n), sum(length(a)), sum(u) FROM t_object_storage WHERE key >= 20;
    SELECT 'all', count(), sum(cityHash64(key, n, a, u)) FROM t_object_storage;
" "${config_args[@]}"

rm -rf "${workdir}"
