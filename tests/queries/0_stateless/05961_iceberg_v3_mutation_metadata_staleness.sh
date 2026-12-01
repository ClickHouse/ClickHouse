#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Iceberg writes.

# `DELETE` and `UPDATE` of an Iceberg table must invalidate the cached metadata of the table on commit, so a read with
# a nonzero `iceberg_metadata_staleness_ms` on the same server sees the mutated rows, not the snapshot before them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_mutation_staleness"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

SETTINGS="--allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=1 --iceberg_metadata_staleness_ms=600000"

for version in 2 3
do
    ${CLICKHOUSE_CLIENT} ${SETTINGS} --multiquery --query "
        DROP TABLE IF EXISTS t${version};
        CREATE TABLE t${version} (k Int32) ENGINE = IcebergLocal('${LAKE}/t${version}') SETTINGS iceberg_format_version = ${version};
        INSERT INTO t${version} SELECT number FROM numbers(10);
        SELECT ${version}, count(), sum(k) FROM t${version};
        DELETE FROM t${version} WHERE k < 3;
        SELECT ${version}, count(), sum(k) FROM t${version};
        ALTER TABLE t${version} UPDATE k = k * 10 WHERE k = 9 SETTINGS mutations_sync = 1;
        SELECT ${version}, count(), sum(k) FROM t${version};
        DROP TABLE t${version};
    "
done

rm -rf "${LAKE}"
