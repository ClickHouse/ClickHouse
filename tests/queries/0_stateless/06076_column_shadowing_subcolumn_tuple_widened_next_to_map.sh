#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A part may hold a `Tuple` column `a.key_x` with fewer elements than the table, next to a `Map` column `a`
# (an older version allowed widening `a.key_x` by a metadata-only `ALTER`; here the full `ATTACH` emulates it).
# The new element `a.key_x.y` is the default for such a part, not the key `x.y` of `a`.
# The full `ATTACH` runs in clickhouse-local.

$CLICKHOUSE_LOCAL -m <<'EOF'
SET allow_deprecated_database_ordinary = 1;
CREATE DATABASE d ENGINE = Ordinary; -- Full ATTACH requires UUID with Atomic

CREATE TABLE d.t (id UInt64, a Map(String, UInt64), `a.key_x` Tuple(z UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO d.t VALUES (1, map('x.y', 7), tuple(1));
DETACH TABLE d.t;
ATTACH TABLE d.t (id UInt64, a Map(String, UInt64), `a.key_x` Tuple(z UInt64, y UInt64)) ENGINE = MergeTree ORDER BY id;

SELECT `a.key_x.y`, `a.key_x`.y, `a.key_x`, a['x.y'] FROM d.t;
SELECT id FROM d.t WHERE `a.key_x.y` = 7;

DROP DATABASE d;
EOF
