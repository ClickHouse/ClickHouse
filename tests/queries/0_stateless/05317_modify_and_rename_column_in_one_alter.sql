-- A wide part keeps the data of a column that is renamed by the same ALTER that changes the type of another column.

DROP TABLE IF EXISTS t_modify_rename;

CREATE TABLE t_modify_rename (id UInt64, c String, m UInt8, n Nested(a UInt8, b UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_modify_rename VALUES (1, '5', 7, [1, 2], [3, 4]);

ALTER TABLE t_modify_rename
    MODIFY COLUMN c UInt32, RENAME COLUMN m TO mm, RENAME COLUMN n.a TO n.z
    SETTINGS mutations_sync = 2;

SELECT id, c, mm, n.z, n.b FROM t_modify_rename;
CHECK TABLE t_modify_rename SETTINGS check_query_single_value_result = 1;

DROP TABLE t_modify_rename;
