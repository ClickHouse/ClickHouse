#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# `ALTER TABLE ... DROP PARTITION` of an Iceberg table identity-partitioned by a `uuid` column converts a `UUID2`
# value with its type: the same bits of a `UUID` and of a `UUID2` value name different identifiers, so the absent
# `UUID2` value below used to drop the existing partition `00000000-0000-0000-0000-000000000001`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-local` allows the paths inside its current directory.
cd "${CLICKHOUSE_TMP}" || exit 1
TABLE_PATH="uuid_identity_partition_${CLICKHOUSE_DATABASE}_${RANDOM}"
cp -r "$CUR_DIR/data_iceberg/uuid_identity_partition" "$TABLE_PATH"

$CLICKHOUSE_LOCAL --allow_insert_into_iceberg 1 -q "
CREATE TABLE t ENGINE = IcebergLocal('$TABLE_PATH');
SELECT u, s FROM t;

SELECT 'absent UUID2';
ALTER TABLE t DROP PARTITION tuple(toUUID2('00000000-0000-0001-0000-000000000000'));
SELECT count() FROM t;

SELECT 'absent UUID';
ALTER TABLE t DROP PARTITION tuple(toUUID('00000000-0000-0001-0000-000000000000'));
SELECT count() FROM t;

SELECT 'present UUID2';
ALTER TABLE t DROP PARTITION tuple(toUUID2('00000000-0000-0000-0000-000000000001'));
SELECT count() FROM t;
"

rm -rf "$TABLE_PATH"
