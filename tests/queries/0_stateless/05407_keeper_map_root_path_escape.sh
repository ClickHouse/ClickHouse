#!/usr/bin/env bash
# Tags: no-ordinary-database, no-fasttest

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m <<EOF_SQL
DROP TABLE IF EXISTS 05407_test SYNC;

-- A root path that starts with \`//\` must not create nodes outside of \`keeper_map_path_prefix\`: Keeper rejects the empty component,
-- and with \`keeper_path_of_another_object_requires_alter_grant\` the check of the path refuses it before that.
CREATE TABLE 05407_test (key UInt64, value UInt64) Engine=KeeperMap('//' || currentDatabase() || '_05407/x') PRIMARY KEY(key); -- { serverError KEEPER_EXCEPTION, BAD_ARGUMENTS }
SELECT count() FROM system.zookeeper WHERE path = '/' AND name = currentDatabase() || '_05407';

-- \`..\` is a plain node name inside of the prefix, it is not resolved.
CREATE TABLE 05407_test (key UInt64, value UInt64) Engine=KeeperMap('/' || currentDatabase() || '/../x05407') PRIMARY KEY(key);
INSERT INTO 05407_test VALUES (1, 11);
SELECT * FROM 05407_test ORDER BY key;
SELECT count() FROM system.zookeeper WHERE path = '/test_keeper_map/' || currentDatabase() || '/..' AND name = 'x05407';
DROP TABLE 05407_test SYNC;

-- A normal path works.
CREATE TABLE 05407_test (key UInt64, value UInt64) Engine=KeeperMap('/' || currentDatabase() || '/test05407') PRIMARY KEY(key);
INSERT INTO 05407_test VALUES (2, 22);
SELECT * FROM 05407_test ORDER BY key;
DROP TABLE 05407_test SYNC;
EOF_SQL
