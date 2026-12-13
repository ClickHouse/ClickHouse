#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: Iceberg needs Avro for its metadata
# Tag no-parallel: `SYSTEM DROP ICEBERG METADATA CACHE` clears a server-wide cache

# An external writer drops an Iceberg table and recreates it at the same storage root. The new table has a new
# `table-uuid` and restarts the numbering of its metadata files, so a reused `IcebergMetadata` object must not keep
# serving the previous table's `metadata.json` out of the metadata files cache, which is keyed by the table UUID.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "$BASE"
mkdir -p "$BASE"

query()
{
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "$1"
}

# Recreate the table under `$BASE/incarnation_one` with the content of the independent table under `$BASE/incarnation_two`,
# the way an external writer replacing the table in place would leave it. The data files of the first table are left
# behind and only its metadata is replaced, so the stale metadata still resolves and returns the previous rows instead
# of raising. Both directory names have the same length, because the Avro manifests survive only a length-preserving rename.
replace_in_place()
{
    local first="$BASE/incarnation_one" second="$BASE/incarnation_two"
    mv "$second"/data/* "$first"/data/
    rm -rf "$first/metadata"
    mv "$second/metadata" "$first/metadata"
    rm -rf "$second"
    LC_ALL=C grep -rla -- incarnation_two "$first" | xargs -r sed -i 's/incarnation_two/incarnation_one/g'
}

# $1: extra settings of the first table.
create_tables()
{
    rm -rf "${BASE:?}"/*
    query "CREATE TABLE t_one (x String, y Int64) ENGINE = IcebergLocal('$BASE/incarnation_one/') $1"
    query "INSERT INTO t_one VALUES ('old', 1)"
}

create_second_and_replace()
{
    query "CREATE TABLE t_two (x String, y Int64) ENGINE = IcebergLocal('$BASE/incarnation_two/')"
    query "INSERT INTO t_two VALUES ('new', 2), ('new', 3)"
    query "DROP TABLE t_two"
    replace_in_place
}

echo "plain"
create_tables ""
# Fills the metadata files cache under the UUID of the first table.
query "SELECT x, y FROM t_one ORDER BY y"
create_second_and_replace
query "SELECT x, y FROM t_one ORDER BY y"
# Control: without the metadata files cache the stale entry cannot be hit at all.
query "SELECT x, y FROM t_one ORDER BY y SETTINGS use_iceberg_metadata_files_cache = 0"
query "DROP TABLE t_one"

# The latest metadata file is chosen by `last-updated-ms`. Ranking the candidates reads every metadata file through the
# cache under the UUID of the previous table, so a file cached for it supplies a stale `last-updated-ms` and can make an
# older file of the new table win. Only `v2` of the previous table is cached, so `v2` of the replacement is ranked with
# the old timestamp, and its empty `v1` would be served.
echo "selected by last-updated-ms"
create_tables "SETTINGS iceberg_recent_metadata_file_by_last_updated_ms_field = 1"
# Model the cleanup of previous metadata versions, so that only `v2` of the first table gets into the cache.
rm -f "$BASE"/incarnation_one/metadata/v1.metadata.json "$BASE"/incarnation_one/metadata/v1-*.metadata.json
query "DETACH TABLE t_one SYNC"
query "ATTACH TABLE t_one"
query "SYSTEM DROP ICEBERG METADATA CACHE"
query "SELECT x, y FROM t_one ORDER BY y"
create_second_and_replace
query "SELECT x, y FROM t_one ORDER BY y"
query "DROP TABLE t_one"

rm -rf "$BASE"
