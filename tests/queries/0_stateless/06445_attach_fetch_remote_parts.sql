-- Exact part selection, staging in `detached`, and subsequent local attachment.
DROP TABLE IF EXISTS remote_parts_src;
DROP TABLE IF EXISTS remote_parts_dst;
CREATE TABLE remote_parts_src (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE remote_parts_dst (k UInt64) ENGINE = MergeTree ORDER BY k;
SYSTEM STOP MERGES remote_parts_src;
INSERT INTO remote_parts_src VALUES (11);
INSERT INTO remote_parts_src VALUES (22);

ALTER TABLE remote_parts_dst ATTACH PART 'all_2_2_0' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src);
SELECT k FROM remote_parts_dst;
ALTER TABLE remote_parts_dst FETCH PART 'all_1_1_0' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src);
SELECT k FROM remote_parts_dst;
SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'remote_parts_dst';

-- A duplicate must leave the existing part intact, even when it is one of several requested parts.
ALTER TABLE remote_parts_dst FETCH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), remote_parts_src); -- { serverError DUPLICATE_DATA_PART }
SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'remote_parts_dst';
ALTER TABLE remote_parts_dst ATTACH PART 'all_1_1_0';
SELECT k FROM remote_parts_dst ORDER BY k;

TRUNCATE TABLE remote_parts_dst;
ALTER TABLE remote_parts_dst FETCH PARTITION ID 'all' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src);
SELECT count() FROM remote_parts_dst;
SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'remote_parts_dst' ORDER BY name;
ALTER TABLE remote_parts_dst ATTACH PARTITION ALL;
SELECT k FROM remote_parts_dst ORDER BY k;

-- A merge invalidates both original names. Its result must not hide an already staged part.
ALTER TABLE remote_parts_dst FETCH PART 'all_1_1_0' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src);
SYSTEM START MERGES remote_parts_src;
OPTIMIZE TABLE remote_parts_src FINAL;
ALTER TABLE remote_parts_dst ATTACH PART 'all_1_1_0' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src); -- { serverError NO_SUCH_DATA_PART }
ALTER TABLE remote_parts_dst FETCH PART 'all_2_2_0' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src); -- { serverError NO_SUCH_DATA_PART }
ALTER TABLE remote_parts_dst ATTACH PART '' FROM remote('127.0.0.1', currentDatabase(), remote_parts_src); -- { serverError BAD_DATA_PART_NAME }
ALTER TABLE remote_parts_dst FETCH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), remote_parts_src); -- { serverError DUPLICATE_DATA_PART }
SELECT count() FROM remote_parts_dst;
SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'remote_parts_dst';

DROP TABLE remote_parts_src;
DROP TABLE remote_parts_dst;
