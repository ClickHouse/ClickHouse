-- Parts are not moved or attached between tables with different `share_nested_offsets`: the setting decides the names
-- of the offsets streams of `Nested` columns, and the other table would not find them.

DROP TABLE IF EXISTS t_unshared_06198;
DROP TABLE IF EXISTS t_shared_06198;

CREATE TABLE t_unshared_06198 (id UInt64, `n.a` Array(UInt64), `n.c` Array(String)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
CREATE TABLE t_shared_06198 (id UInt64, `n.a` Array(UInt64), `n.c` Array(String)) ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_unshared_06198 VALUES (0, [1, 2], ['p', 'q']), (1, [3], ['r']);
INSERT INTO t_shared_06198 VALUES (2, [4], ['s']);

ALTER TABLE t_unshared_06198 MOVE PARTITION tuple() TO TABLE t_shared_06198; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_shared_06198 ATTACH PARTITION tuple() FROM t_unshared_06198; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_shared_06198 REPLACE PARTITION tuple() FROM t_unshared_06198; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_unshared_06198 ATTACH PARTITION tuple() FROM t_shared_06198; -- { serverError BAD_ARGUMENTS }

SELECT id, n.a, n.c FROM t_unshared_06198 ORDER BY id;
SELECT id, n.a, n.c FROM t_shared_06198 ORDER BY id;

DROP TABLE t_unshared_06198;
DROP TABLE t_shared_06198;
