#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: an `encrypted` disk needs OpenSSL, and custom disks are not configured in fasttest
# Tag no-replicated-database, no-shared-merge-tree: custom disk

# How an encrypted disk chooses the key that encrypts new data:
# docs/concepts/features/configuration/server-config/storing-data.mdx, "Optional parameters" of an
# encrypted disk: `current_key_id` selects the key, and it defaults to the id 0 only when the sole
# key has that id. docs/concepts/features/configuration/server-config/named-collections.mdx, "Key
# rotation": `current_key_hex` selects the key by its value instead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

root="${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
key="key = '1234567812345678'"
other="'8765432187654321'"
# The hex of the 16 bytes of $key.
key_hex="'31323334353637383132333435363738'"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS t_current_key;

-- The current key is named twice, once by its value and once by its id.
CREATE TABLE t_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, ${key}, current_key = '1234567812345678', current_key_id = 0,
    disk = disk(type = local, path = '${root}/one/')); -- { serverError BAD_ARGUMENTS }

-- The current key is not one of the keys of the disk.
CREATE TABLE t_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, ${key}, current_key = ${other},
    disk = disk(type = local, path = '${root}/one/')); -- { serverError BAD_ARGUMENTS }

-- No key carries the current id.
CREATE TABLE t_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, ${key}, current_key_id = 5,
    disk = disk(type = local, path = '${root}/one/')); -- { serverError BAD_ARGUMENTS }

-- Two keys without an id: neither of them becomes the current key by default.
CREATE TABLE t_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, ${key}, key = ${other},
    disk = disk(type = local, path = '${root}/one/')); -- { serverError BAD_ARGUMENTS }

-- current_key_hex selects the key by its value, here the hex of the only key.
CREATE TABLE t_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, ${key}, current_key_hex = ${key_hex},
    disk = disk(type = local, path = '${root}/one/'));
INSERT INTO t_current_key VALUES (1), (2);
SELECT sum(x) FROM t_current_key;
DROP TABLE t_current_key SYNC;

-- The sole key is the key with the id 0, so current_key_id = 0 selects it.
CREATE TABLE t_current_key (x UInt8) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = encrypted, ${key}, current_key_id = 0,
    disk = disk(type = local, path = '${root}/one/'));
INSERT INTO t_current_key VALUES (3);
SELECT count() FROM t_current_key;
DROP TABLE t_current_key SYNC;
"
