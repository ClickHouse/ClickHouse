#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$dir"
mkdir -p "$dir"

# `object_shared_data_serialization_version_for_zero_level_parts` and `object_shared_data_serialization_version_for_small_parts`
# are two names of one setting. Older versions accepted a definition stating it under both names, and the last one is in effect.
# Writing the setting then leaves one entry behind, and resetting it leaves none.
for table in t_modify t_reset
do
    $CLICKHOUSE_LOCAL --path "$dir" -q "CREATE TABLE $table (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS object_shared_data_serialization_version_for_small_parts = 'map'"
    metadata="$dir/metadata/default/$table.sql"
    sed -i "s/object_shared_data_serialization_version_for_small_parts = 'map'/object_shared_data_serialization_version_for_zero_level_parts = 'advanced', object_shared_data_serialization_version_for_small_parts = 'map'/" "$metadata"
    grep -qF "object_shared_data_serialization_version_for_zero_level_parts = 'advanced'" "$metadata" || exit 1
done

$CLICKHOUSE_LOCAL --path "$dir" <<'SQL'
CREATE VIEW v_stored_setting AS
SELECT name, extractAll(engine_full, 'object_shared_data_serialization_version_for_(?:zero_level|small)_parts = .\\w+.')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_%' ORDER BY name;

SELECT * FROM v_stored_setting;
ALTER TABLE t_modify MODIFY SETTING object_shared_data_serialization_version_for_small_parts = 'advanced';
ALTER TABLE t_reset RESET SETTING object_shared_data_serialization_version_for_zero_level_parts;
SELECT * FROM v_stored_setting;

DROP VIEW v_stored_setting;
DROP TABLE t_modify;
DROP TABLE t_reset;
SQL

rm -rf "$dir"
