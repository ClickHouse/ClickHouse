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
