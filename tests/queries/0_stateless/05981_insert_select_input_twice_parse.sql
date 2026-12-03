-- The parser must accept `input` used twice in INSERT ... SELECT (formatting tools only parse).
-- The rule that `input` can be used only once is checked when the query runs.
SELECT formatQuerySingleLine('INSERT INTO t SELECT * FROM input(''a UInt8'') AS a, input(''b UInt8'') AS b FORMAT CSV');
SELECT formatQuerySingleLine('INSERT INTO t COMPRESSION ''gzip'' SELECT * FROM input(''a UInt8'') AS a, input(''b UInt8'') AS b FORMAT CSV');

DROP TABLE IF EXISTS t_input_twice;
CREATE TABLE t_input_twice (a UInt8) ENGINE = Memory;
INSERT INTO t_input_twice SELECT * FROM input('a UInt8') AS a, input('b UInt8') AS b SETTINGS input_format = 'CSV' -- { clientError INVALID_USAGE_OF_INPUT }
;
DROP TABLE t_input_twice;
