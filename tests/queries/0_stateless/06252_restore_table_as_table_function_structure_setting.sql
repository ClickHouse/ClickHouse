-- `RESTORE` does not check the columns of a table `AS` a table function against the structure of the function, which may
-- need a setting of the query that created the table.
-- https://github.com/ClickHouse/ClickHouse/issues/129062

DROP TABLE IF EXISTS t_format;
DROP TABLE IF EXISTS t_null;

SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_format (a UInt8) AS format('CSV', 'a LowCardinality(UInt8)', '7\n');
CREATE TABLE t_null (a UInt8) AS null('a LowCardinality(UInt8)');
BACKUP TABLE t_format, TABLE t_null TO Memory('b1') SETTINGS structure_only = 1 FORMAT Null;
DROP TABLE t_format;
DROP TABLE t_null;

SET allow_suspicious_low_cardinality_types = 0;
RESTORE TABLE t_format, TABLE t_null FROM Memory('b1') SETTINGS structure_only = 1 FORMAT Null;
SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;

-- A new definition is still checked.
CREATE TABLE t_missing (b UInt8) AS format('CSV', 'a UInt8', '7\n'); -- { serverError THERE_IS_NO_COLUMN }

DROP TABLE t_format;
DROP TABLE t_null;
