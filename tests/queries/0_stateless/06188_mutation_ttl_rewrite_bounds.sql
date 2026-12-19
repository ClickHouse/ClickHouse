DROP TABLE IF EXISTS ttl_full_column;
DROP TABLE IF EXISTS ttl_full_rows;
DROP TABLE IF EXISTS ttl_partial_alias;

-- Force a full rewrite of a wide part and extend the TTL of only the first value.
CREATE TABLE ttl_full_column (d DateTime('UTC'), w String TTL d + INTERVAL 1 SECOND)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP TTL MERGES ttl_full_column;
INSERT INTO ttl_full_column VALUES ('2020-01-01', 'keep'), ('2020-01-02', 'expire');
ALTER TABLE ttl_full_column UPDATE d = toDateTime('2090-01-01', 'UTC') WHERE w = 'keep' SETTINGS mutations_sync = 2;
SELECT count(), countIf(w = 'keep'), countIf(empty(w)) FROM ttl_full_column;

-- The maximum of the original part cannot decide whether to discard the whole block.
CREATE TABLE ttl_full_rows (d DateTime('UTC')) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 SECOND
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP TTL MERGES ttl_full_rows;
INSERT INTO ttl_full_rows VALUES ('2020-01-01'), ('2020-01-02');
ALTER TABLE ttl_full_rows UPDATE d = toDateTime('2090-01-01', 'UTC') WHERE d = toDateTime('2020-01-01', 'UTC') SETTINGS mutations_sync = 2;
SELECT count(), countIf(toYear(d) = 2090) FROM ttl_full_rows;

-- A partial rewrite needs the physical input of an alias in the default.
CREATE TABLE ttl_partial_alias (id UInt64, base String, a String ALIAS upper(base), d DateTime('UTC'), w String DEFAULT a TTL d + INTERVAL 1 SECOND)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP TTL MERGES ttl_partial_alias;
INSERT INTO ttl_partial_alias (id, base, d, w) VALUES (1, 'reset', '2090-01-01', 'before'), (2, 'unused', '2090-01-01', 'keep');
ALTER TABLE ttl_partial_alias UPDATE d = toDateTime('2020-01-01', 'UTC') WHERE id = 1 SETTINGS mutations_sync = 2;
SELECT id, w FROM ttl_partial_alias ORDER BY id;

DROP TABLE ttl_full_column;
DROP TABLE ttl_full_rows;
DROP TABLE ttl_partial_alias;
