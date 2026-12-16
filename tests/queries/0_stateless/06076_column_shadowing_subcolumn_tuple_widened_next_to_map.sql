-- A part may hold a `Tuple` column `a.key_x` with fewer elements than the table, next to a `Map` column `a`
-- (an older version allowed widening `a.key_x` by a metadata-only `ALTER`; here the full `ATTACH` emulates it).
-- The new element `a.key_x.y` is the default for such a part, not the key `x.y` of `a`.

SET allow_deprecated_database_ordinary = 1;
SET send_logs_level = 'error'; -- The full `ATTACH` logs a warning
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary; -- Full ATTACH requires UUID with Atomic

CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, a Map(String, UInt64), `a.key_x` Tuple(z UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.t VALUES (1, map('x.y', 7), tuple(1));
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t (id UInt64, a Map(String, UInt64), `a.key_x` Tuple(z UInt64, y UInt64)) ENGINE = MergeTree ORDER BY id;

SELECT `a.key_x.y`, `a.key_x`.y, `a.key_x`, a['x.y'] FROM {CLICKHOUSE_DATABASE_1:Identifier}.t;
SELECT id FROM {CLICKHOUSE_DATABASE_1:Identifier}.t WHERE `a.key_x.y` = 7;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
