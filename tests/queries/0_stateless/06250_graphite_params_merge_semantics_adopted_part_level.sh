#!/usr/bin/env bash
# ALTER TABLE ... ATTACH PARTITION ... FROM keeps the source part's merge level only when both
# tables would merge that part with identical semantics (MergeTreeData::getLevelForAdoptedPart ->
# MergingParams::hasSameMergeSemantics, issue #106798); otherwise the level is reset to 0, so that
# FINAL and OPTIMIZE re-merge the adopted part instead of trusting it as already-merged. For
# GraphiteMergeTree, "identical semantics" is the whole rollup configuration, compared field by
# field by operator==(const Graphite::Params &, const Graphite::Params &).
#
# 04001_attach_clone_part_level_reset covers the mode, columns_to_sum and is_deleted_column cases.
# The rollup column names and the typed-pattern flag stay untested there, because every
# <graphite_rollup*> section in tests/config uses the default column names and no rule_type.
#
# Configuration elements and their defaults (path_column_name = Path, time_column_name = Time,
# value_column_name = Value, version_column_name = Timestamp, rule_type = all):
# docs/reference/engines/table-engines/mergetree-family/graphitemergetree.mdx.
# A rollup section can only come from the server configuration, so the test drives
# clickhouse-local with a configuration file of its own.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CONFIG_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_graphite_rollup.yaml"
RETENTION="retention: {age: 0, precision: 600}"

# cg_base keeps every default. Each of the other sections differs from cg_base in exactly one
# compared field: one of the four column names, or an extra rule whose rule_type is not the
# default `all`, which is what sets patterns_typed.
{
    echo "cg_base: {default: {function: max, ${RETENTION}}}"
    echo "cg_path: {path_column_name: Path2, default: {function: max, ${RETENTION}}}"
    echo "cg_time: {time_column_name: Time2, default: {function: max, ${RETENTION}}}"
    echo "cg_value: {value_column_name: Value2, default: {function: max, ${RETENTION}}}"
    echo "cg_version: {version_column_name: Version2, default: {function: max, ${RETENTION}}}"
    echo "cg_typed: {pattern: {rule_type: plain, regexp: sum, function: sum, ${RETENTION}}," \
         "default: {function: max, ${RETENTION}}}"
} > "${CONFIG_FILE}"

# Every column that any of the sections names: ATTACH PARTITION FROM requires one structure for all
# the tables, and the rollup of cg_base has to find its own columns in it.
COLUMNS="Path String, Time DateTime, Value Float64, Timestamp UInt32,
         Path2 String, Time2 DateTime, Value2 Float64, Version2 UInt32"

# Two parts merged into one, so the source part carries a merge level above 0.
QUERIES="CREATE TABLE src (${COLUMNS}) ENGINE = GraphiteMergeTree('cg_base') ORDER BY (Path, Time);
INSERT INTO src VALUES ('metric.a', 1, 1, 1, 'metric.a', 1, 1, 1);
INSERT INTO src VALUES ('metric.b', 2, 2, 2, 'metric.b', 2, 2, 2);
OPTIMIZE TABLE src FINAL;
SELECT 'source', count(), max(level) > 0 FROM system.parts
    WHERE database = currentDatabase() AND table = 'src' AND active;"

# dst_base rolls up exactly like src, so the adopted part keeps its level. Every other destination
# differs from src in one rollup field, so its adopted part is reset to level 0.
for section in base path time value version typed
do
    QUERIES="${QUERIES}
CREATE TABLE dst_${section} (${COLUMNS})
    ENGINE = GraphiteMergeTree('cg_${section}') ORDER BY (Path, Time);
ALTER TABLE dst_${section} ATTACH PARTITION tuple() FROM src;
SELECT '${section}', count(), max(level) > 0 FROM system.parts
    WHERE database = currentDatabase() AND table = 'dst_${section}' AND active;"
done

$CLICKHOUSE_LOCAL --config-file "${CONFIG_FILE}" --multiquery "${QUERIES}"

rm "${CONFIG_FILE}"
