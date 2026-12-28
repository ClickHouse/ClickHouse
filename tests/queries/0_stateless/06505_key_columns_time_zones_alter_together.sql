-- Several time zones changed by one `ALTER` are checked together: the values of a key can depend on all of them.

DROP TABLE IF EXISTS t_both;
DROP TABLE IF EXISTS t_both_sorting;
DROP TABLE IF EXISTS t_other_first;
DROP TABLE IF EXISTS t_same_zone;
DROP TABLE IF EXISTS t_plain;
DROP TABLE IF EXISTS t_src;
DROP TABLE IF EXISTS t_dst;
DROP TABLE IF EXISTS t_same_zone_src;
DROP TABLE IF EXISTS t_same_zone_dst;

-- The key has other values only after both changes: partition pruning would drop the row.
CREATE TABLE t_both (id UInt64, a DateTime('UTC'), b DateTime('UTC'))
ENGINE = MergeTree PARTITION BY id + (timezoneOf(a) = 'Asia/Tokyo' AND timezoneOf(b) = 'Asia/Tokyo') ORDER BY id;
INSERT INTO t_both VALUES (0, '2026-01-01 00:00:00', '2026-01-01 00:00:00');
ALTER TABLE t_both MODIFY COLUMN a DateTime('Asia/Tokyo'), MODIFY COLUMN b DateTime('Asia/Tokyo'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'both', name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_both' ORDER BY position;

-- The first change alone keeps the values. The second one does not after it.
ALTER TABLE t_both MODIFY COLUMN a DateTime('Asia/Tokyo');
ALTER TABLE t_both MODIFY COLUMN b DateTime('Asia/Tokyo'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT 'one by one', name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_both' ORDER BY position;
SELECT count() FROM t_both WHERE id + (timezoneOf(a) = 'Asia/Tokyo' AND timezoneOf(b) = 'Asia/Tokyo') = 0;

CREATE TABLE t_both_sorting (id UInt64, a DateTime('UTC'), b DateTime('UTC'))
ENGINE = MergeTree ORDER BY id + (timezoneOf(a) = 'Asia/Tokyo' AND timezoneOf(b) = 'Asia/Tokyo');
ALTER TABLE t_both_sorting MODIFY COLUMN a DateTime('Asia/Tokyo'), MODIFY COLUMN b DateTime('Asia/Tokyo'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A column that the key does not use changes too.
CREATE TABLE t_other_first (id UInt64, other DateTime('UTC'), dt DateTime('UTC')) ENGINE = MergeTree PARTITION BY toHour(dt) ORDER BY id;
ALTER TABLE t_other_first MODIFY COLUMN other DateTime('Asia/Tokyo'), MODIFY COLUMN dt DateTime('Asia/Tokyo'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The key has other values after either change alone, but the same ones after both.
CREATE TABLE t_same_zone (id UInt64, a DateTime('UTC'), b DateTime('UTC'))
ENGINE = MergeTree PARTITION BY id + (timezoneOf(a) = timezoneOf(b)) ORDER BY id;
INSERT INTO t_same_zone VALUES (0, '2026-01-01 00:00:00', '2026-01-01 00:00:00');
ALTER TABLE t_same_zone MODIFY COLUMN a DateTime('Asia/Tokyo'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_same_zone MODIFY COLUMN b DateTime('Asia/Tokyo'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_same_zone MODIFY COLUMN a DateTime('Asia/Tokyo'), MODIFY COLUMN b DateTime('Asia/Tokyo');
INSERT INTO t_same_zone VALUES (0, '2026-01-01 09:00:00', '2026-01-01 09:00:00');
SELECT 'same zone', count(), countIf(a = b) FROM t_same_zone WHERE id + (timezoneOf(a) = timezoneOf(b)) = 1;
SELECT 'partitions', groupUniqArray(partition_id) FROM system.parts WHERE database = currentDatabase() AND table = 't_same_zone' AND active;

-- Columns used in the key as is may change together.
CREATE TABLE t_plain (a DateTime('UTC'), b DateTime('UTC')) ENGINE = MergeTree PARTITION BY a ORDER BY (a, b);
INSERT INTO t_plain VALUES ('2026-01-01 00:00:00', '2026-01-01 00:00:00');
ALTER TABLE t_plain MODIFY COLUMN a DateTime('Asia/Tokyo'), MODIFY COLUMN b DateTime('Asia/Tokyo');
SELECT 'plain', count() FROM t_plain WHERE a = '2026-01-01 09:00:00' AND b = '2026-01-01 09:00:00';

-- The same check for a transfer of a partition between tables.
CREATE TABLE t_src (id UInt64, a DateTime('Asia/Tokyo'), b DateTime('Asia/Tokyo'))
ENGINE = MergeTree PARTITION BY id + (timezoneOf(a) = 'Asia/Tokyo' AND timezoneOf(b) = 'Asia/Tokyo') ORDER BY id;
CREATE TABLE t_dst (id UInt64, a DateTime('UTC'), b DateTime('UTC'))
ENGINE = MergeTree PARTITION BY id + (timezoneOf(a) = 'Asia/Tokyo' AND timezoneOf(b) = 'Asia/Tokyo') ORDER BY id;
INSERT INTO t_src VALUES (0, '2026-01-01 00:00:00', '2026-01-01 00:00:00');
ALTER TABLE t_dst ATTACH PARTITION 1 FROM t_src; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT 'transfer', count() FROM t_dst;

CREATE TABLE t_same_zone_src (id UInt64, a DateTime('Asia/Tokyo'), b DateTime('Asia/Tokyo'))
ENGINE = MergeTree PARTITION BY id + (timezoneOf(a) = timezoneOf(b)) ORDER BY id;
CREATE TABLE t_same_zone_dst (id UInt64, a DateTime('UTC'), b DateTime('UTC'))
ENGINE = MergeTree PARTITION BY id + (timezoneOf(a) = timezoneOf(b)) ORDER BY id;
INSERT INTO t_same_zone_src VALUES (0, '2026-01-01 00:00:00', '2026-01-01 00:00:00');
ALTER TABLE t_same_zone_dst ATTACH PARTITION 1 FROM t_same_zone_src;
SELECT 'same zone transfer', count() FROM t_same_zone_dst WHERE id + (timezoneOf(a) = timezoneOf(b)) = 1;

DROP TABLE t_both;
DROP TABLE t_both_sorting;
DROP TABLE t_other_first;
DROP TABLE t_same_zone;
DROP TABLE t_plain;
DROP TABLE t_src;
DROP TABLE t_dst;
DROP TABLE t_same_zone_src;
DROP TABLE t_same_zone_dst;
