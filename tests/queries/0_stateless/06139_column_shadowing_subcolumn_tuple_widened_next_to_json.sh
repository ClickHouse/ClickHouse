#!/usr/bin/env bash
# A part may hold a `Tuple` column `a.x` with fewer elements than the table, next to a `JSON` column `a` with a typed
# path `x.y` (an older version allowed widening `a.x` by a metadata-only `ALTER`; here the full `ATTACH` emulates it).
# The new element `a.x.y` is the default for such a part, not the typed path `x.y` of `a`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The full `ATTACH` runs in clickhouse-local.
$CLICKHOUSE_LOCAL --param_CLICKHOUSE_DATABASE_1=db1 <<'EOF'
SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'error'; -- The full `ATTACH` logs a warning
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary; -- Full ATTACH requires UUID with Atomic

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `a.x` Tuple(z UInt64), a JSON(x.y UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1, tuple(1), '{"x":{"y":7}}');
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `a.x` Tuple(z UInt64, y UInt64), a JSON(x.y UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SELECT `a.x.y`, `a.x`.y, `a.x`, toJSONString(a) FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
SELECT id FROM {CLICKHOUSE_DATABASE_1:Identifier}.t WHERE `a.x.y` = 7;

DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;

-- The same for a compact part.
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `a.x` Tuple(z UInt64), a JSON(x.y UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1, tuple(1), '{"x":{"y":7}}');
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, `a.x` Tuple(z UInt64, y UInt64), a JSON(x.y UInt64)) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '1G', min_rows_for_wide_part = 1000000;

SELECT `a.x.y`, `a.x`.y, `a.x`, toJSONString(a) FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
SELECT id FROM {CLICKHOUSE_DATABASE_1:Identifier}.t WHERE `a.x.y` = 7;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
EOF
