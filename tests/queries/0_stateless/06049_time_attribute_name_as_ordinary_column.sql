-- A query that reads no stream may have a column named `__time_attribute`: it is read as any other column.

SELECT * FROM (SELECT 111 AS __time_attribute);

CREATE TABLE t_time_attribute_name (__time_attribute UInt8) ENGINE = Memory;
INSERT INTO t_time_attribute_name VALUES (222);
SELECT __time_attribute FROM t_time_attribute_name;
