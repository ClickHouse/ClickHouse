-- A row policy or `additional_table_filters` on an `ALIAS` column that the query reads too. The query reads `arr.size0` for `length(arr)`
-- and the filter reads `arr`: both have to be read from the table. It was `NOT_FOUND_COLUMN_IN_BLOCK`.

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt32, arr Array(UInt32), len UInt64 ALIAS length(arr)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t (id, arr) VALUES (1, [1, 2]), (2, []);

SET optimize_functions_to_subcolumns = 1;

SELECT 'additional_table_filters', len FROM t SETTINGS additional_table_filters = {'t' : 'len > 0'};

CREATE ROW POLICY 06526_p ON t USING len > 0 AS permissive TO ALL;
SELECT 'row policy', len FROM t;
DROP ROW POLICY 06526_p ON t;

DROP TABLE t;
