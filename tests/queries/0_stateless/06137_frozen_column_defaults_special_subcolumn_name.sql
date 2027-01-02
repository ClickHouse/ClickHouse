-- A `Tuple` field or a typed `JSON` path named like the distinct-paths subcolumn of `JSON` keeps its frozen default in every row.

SET alter_sync = 2, mutations_sync = 2;
SET enable_json_type = 1;

DROP TABLE IF EXISTS t_frozen_special_name;
CREATE TABLE t_frozen_special_name (id UInt8) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_special_name VALUES (1), (2), (3);

ALTER TABLE t_frozen_special_name ADD COLUMN y Tuple(__special_subcolumn_name_for_distinct_paths_calculation UInt8) DEFAULT tuple(7);
ALTER TABLE t_frozen_special_name ADD COLUMN j JSON(__special_subcolumn_name_for_distinct_paths_calculation UInt8) DEFAULT '{"__special_subcolumn_name_for_distinct_paths_calculation" : 5}';
ALTER TABLE t_frozen_special_name MODIFY COLUMN y DEFAULT tuple(9);
ALTER TABLE t_frozen_special_name MODIFY COLUMN j DEFAULT '{"__special_subcolumn_name_for_distinct_paths_calculation" : 6}';

SELECT id, y FROM t_frozen_special_name ORDER BY id;
SELECT id, y.__special_subcolumn_name_for_distinct_paths_calculation FROM t_frozen_special_name ORDER BY id;
SELECT count() FROM t_frozen_special_name WHERE y.__special_subcolumn_name_for_distinct_paths_calculation = 7;
SELECT id, j.__special_subcolumn_name_for_distinct_paths_calculation FROM t_frozen_special_name ORDER BY id;

DROP TABLE t_frozen_special_name;

-- A dotted `Tuple` field whose prefix names a sibling `JSON` field is the field, not the distinct-paths subcolumn of the `JSON`.
DROP TABLE IF EXISTS t_frozen_special_name_dotted;
CREATE TABLE t_frozen_special_name_dotted (id UInt8, v UInt8) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_frozen_special_name_dotted VALUES (1, 0), (2, 0), (3, 0);

ALTER TABLE t_frozen_special_name_dotted ADD COLUMN y Tuple(a JSON, `a.__special_subcolumn_name_for_distinct_paths_calculation` UInt8) DEFAULT tuple('{}', 7);
ALTER TABLE t_frozen_special_name_dotted ADD COLUMN j JSON(a JSON, `a.__special_subcolumn_name_for_distinct_paths_calculation` UInt8) DEFAULT '{"a" : {}, "a.__special_subcolumn_name_for_distinct_paths_calculation" : 5}';
ALTER TABLE t_frozen_special_name_dotted MODIFY COLUMN y DEFAULT tuple('{}', 9);
ALTER TABLE t_frozen_special_name_dotted MODIFY COLUMN j DEFAULT '{"a" : {}, "a.__special_subcolumn_name_for_distinct_paths_calculation" : 6}';

SELECT id, y.`a.__special_subcolumn_name_for_distinct_paths_calculation` FROM t_frozen_special_name_dotted ORDER BY id;
SELECT id, j.`a.__special_subcolumn_name_for_distinct_paths_calculation` FROM t_frozen_special_name_dotted ORDER BY id;
ALTER TABLE t_frozen_special_name_dotted UPDATE v = y.`a.__special_subcolumn_name_for_distinct_paths_calculation` WHERE 1;
SELECT id, v FROM t_frozen_special_name_dotted ORDER BY id;

DROP TABLE t_frozen_special_name_dotted;
