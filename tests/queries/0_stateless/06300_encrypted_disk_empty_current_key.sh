#!/usr/bin/env bash
# Tags: no-fasttest
# An empty current_key or current_key_hex of an encrypted disk does not match any key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS t_encrypted_disk_empty_current_key;

CREATE TABLE t_encrypted_disk_empty_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, key = '1234567812345678', key = '8765432187654321', current_key = '',
    disk = disk(type = local,
        path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_DATABASE}_empty_current_key/')); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_encrypted_disk_empty_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, key_hex = '31323334353637383132333435363738', key_hex = '38373635343332313837363534333231',
    current_key_hex = '',
    disk = disk(type = local,
        path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_DATABASE}_empty_current_key/')); -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_encrypted_disk_empty_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, key = '1234567812345678', key = '8765432187654321', current_key = '8765432187654321',
    disk = disk(type = local, path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_DATABASE}_empty_current_key/'));

INSERT INTO t_encrypted_disk_empty_current_key VALUES (7);
SELECT sum(x) FROM t_encrypted_disk_empty_current_key;
DROP TABLE t_encrypted_disk_empty_current_key SYNC;
"
