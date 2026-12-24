#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro.

# `use_iceberg_manifest_list_partition_pruning` is documented as an optimization: it skips whole manifest
# files whose partition summaries in the manifest list cannot match the query filter. The partition values
# of a data file are the ones its own manifest records, under the partition spec that the manifest list
# entry names, so a partition spec that `ManifestListPruner` cannot turn into a partition key must leave
# the result of the query alone: it can only disable the skipping. Covered here with a spec that names a
# source column the schema of the snapshot does not have, a spec without fields, and no specs at all.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg.lib
. "$CUR_DIR"/iceberg.lib

ROOT="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${ROOT:?}"
trap 'rm -rf "${ROOT:?}"' EXIT

client()
{
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 \
        --use_iceberg_partition_pruning=1 --use_iceberg_manifest_list_partition_pruning=1 --query "$1"
}

# One manifest file per partition, each with the partition summaries that the pruning reads.
client "CREATE TABLE t (id Int32, p Int32) ENGINE = IcebergLocal('${ROOT}/t/') PARTITION BY p;
        INSERT INTO t VALUES (1, 10), (2, 20), (3, 10), (4, 20)"

# The rows of partition 20 are the answer of every step: 2 rows, ids 2 and 4. A manifest that the pruning
# drops although it holds matching rows, or a partition key built from a spec that does not describe the
# partition values of the manifest, loses rows here.
# Every step runs this same query text against a different metadata version, and the query cache key does
# not carry the Iceberg metadata version, so with the cache on an earlier step's result would be served
# without reading the edited metadata at all. `use_query_cache` is pinned off in the query, which beats an
# inherited client option; pinning it on the command line instead would clash with such an option.
answer()
{
    printf '%-15s%s\n' "$1" \
        "$(client "SELECT count(), sum(id) FROM t WHERE p = 20 SETTINGS use_query_cache = 0")"
}

# Commits the edited metadata as the next version. An edit that fails would leave the metadata of the step
# before in place, and every step has the same answer, so it must be reported instead of passing silently.
edit()
{
    iceberg_edit_metadata "${ROOT}/t/metadata" "$@" > /dev/null || echo 'failed to edit the metadata'
}

answer identity_spec

# An old spec may name a source column that the schema of the snapshot does not have (a dropped column).
# Such a field has no type to build a key column from, so the spec describes fewer columns than it has
# fields and cannot be used for pruning.
edit '."partition-specs"[0].fields +=
        [{"source-id": 999, "field-id": 1001, "name": "dropped", "transform": "identity"}]
    | ."last-partition-id" = 1001'
answer unknown_source

# A spec without partition fields describes no partition values at all.
edit '."partition-specs"[0].fields = []'
answer no_fields

# A format version 1 snapshot may name its manifest files in `manifests` instead of pointing to a manifest
# list file, and a format version upgrade keeps such a snapshot as it is (05570_iceberg_v1_embedded_manifests).
# These entries carry no partition summaries, so there is nothing to prune by. With the spec restored, this
# must still read the rows that the manifest list above read.
MANIFESTS=$(client "SELECT toJSONString(groupArray(manifest_path))
    FROM file('${CLICKHOUSE_TEST_UNIQUE_NAME}/t/metadata/snap-*.avro', Avro)
    SETTINGS output_format_json_escape_forward_slashes = 0")
edit '."partition-specs"[0].fields =
        [{"source-id": 2, "field-id": 1000, "name": "p", "transform": "identity"}]
    | ."current-snapshot-id" as $cur
    | (.snapshots[] | select(."snapshot-id" == $cur)) |= (del(."manifest-list") | .manifests = $ml)' \
    --argjson ml "${MANIFESTS}"
answer embedded

# `partition-specs` may be an empty array. A manifest list entry would have to name one of the specs
# (05570_iceberg_manifest_list_unknown_partition_spec), an embedded manifest file names none.
edit '."partition-specs" = []'
answer no_specs
