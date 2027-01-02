-- ALTER TABLE ... ATTACH PARTITION ... FROM remote(...) refuses the data parts of a table with another value of
-- `share_nested_offsets`, as ATTACH PARTITION ... FROM does: the setting names the streams with the sizes of the arrays
-- of a Nested, so the data parts of one table do not have the streams that the other table reads.

DROP TABLE IF EXISTS fetch_offsets_shared;
DROP TABLE IF EXISTS fetch_offsets_separate;
DROP TABLE IF EXISTS fetch_offsets_dst_shared;
DROP TABLE IF EXISTS fetch_offsets_dst_separate;

CREATE TABLE fetch_offsets_shared (id UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
    ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 1;
CREATE TABLE fetch_offsets_separate (id UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
    ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
CREATE TABLE fetch_offsets_dst_shared (id UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
    ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 1;
CREATE TABLE fetch_offsets_dst_separate (id UInt64, `n.a` Array(UInt64), `n.b` Array(UInt64))
    ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;

INSERT INTO fetch_offsets_shared VALUES (1, [10, 20], [30, 40]);
INSERT INTO fetch_offsets_separate VALUES (2, [50], [60, 70, 80]);

SELECT 'different values of the setting';
ALTER TABLE fetch_offsets_dst_separate ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_offsets_shared); -- { serverError BAD_ARGUMENTS }
ALTER TABLE fetch_offsets_dst_shared ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_offsets_separate); -- { serverError BAD_ARGUMENTS }
SELECT count() FROM fetch_offsets_dst_separate;
SELECT count() FROM fetch_offsets_dst_shared;

SELECT 'the same value of the setting';
ALTER TABLE fetch_offsets_dst_shared ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_offsets_shared);
ALTER TABLE fetch_offsets_dst_separate ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_offsets_separate);
SELECT * FROM fetch_offsets_dst_shared ORDER BY id;
SELECT * FROM fetch_offsets_dst_separate ORDER BY id;

DROP TABLE fetch_offsets_shared;
DROP TABLE fetch_offsets_separate;
DROP TABLE fetch_offsets_dst_shared;
DROP TABLE fetch_offsets_dst_separate;
