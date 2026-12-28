SET engine_file_truncate_on_insert = 1;
SET param_p = 5;
SET param_label = 'blue';

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY {p:UInt8} VALUES (1), (2);

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY {label:String} VALUES (3);

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY ({p:UInt8} + 1) VALUES (4);

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY 7 VALUES (5);

-- A `param_` binding in the `SETTINGS` of the `INSERT` overrides the session one, and works alone,
-- for `PARTITION BY` and the `VALUES` data alike; the last of repeated bindings wins for both.
INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY {p:UInt8} SETTINGS param_p = 7, param_p = 9 VALUES ({p:UInt8});

INSERT INTO FUNCTION file(currentDatabase() || '/06321_{_partition_id}.csv', 'CSV', 'a UInt8')
PARTITION BY {q:UInt8} SETTINGS param_q = 8 VALUES ({q:UInt8});

SELECT _file, a FROM file(currentDatabase() || '/06321_*.csv', 'CSV', 'a UInt8') ORDER BY a;

DROP TABLE IF EXISTS t_06321;
CREATE TABLE t_06321 (a UInt8) ENGINE = Memory;
INSERT INTO t_06321 SETTINGS param_p = 9 SELECT {p:UInt8};
INSERT INTO t_06321 SETTINGS param_q = 8 SELECT {q:UInt8};
-- The `param_` of an explained `INSERT` does not stay for the next queries of the client.
EXPLAIN AST INSERT INTO t_06321 SETTINGS param_p = 7 SELECT 1;
INSERT INTO t_06321 VALUES ({p:UInt8});
SELECT a FROM t_06321 ORDER BY a;
DROP TABLE t_06321;

-- A `param_` binding in the `SETTINGS` of a `SELECT` binds only that `SELECT`, not the target table.
DROP TABLE IF EXISTS a_06321;
DROP TABLE IF EXISTS b_06321;
CREATE TABLE a_06321 (x UInt8) ENGINE = Memory;
CREATE TABLE b_06321 (x UInt8) ENGINE = Memory;
SET param_dest = 'a_06321';
INSERT INTO {dest:Identifier} SELECT 1 SETTINGS param_dest = 'b_06321' UNION ALL SELECT 2;
SELECT 'a', x FROM a_06321 ORDER BY x;
SELECT 'b', count() FROM b_06321;
DROP TABLE a_06321;
DROP TABLE b_06321;

-- Resolve input settings with INSERT parameters before parsing VALUES on the client.
DROP TABLE IF EXISTS dates_06321;
CREATE TABLE dates_06321 (d DateTime('UTC')) ENGINE = Memory;
INSERT INTO dates_06321 SETTINGS param_style = 'best_effort_us', date_time_input_format = {style:String} VALUES ('03/04/2020');
SET param_style = 'best_effort';
INSERT INTO dates_06321 SETTINGS param_style = 'best_effort_us', date_time_input_format = {style:String} VALUES ('03/04/2020');
INSERT INTO dates_06321 SETTINGS date_time_input_format = {style:String} VALUES ('03/04/2020');
SELECT toString(d, 'UTC') FROM dates_06321 ORDER BY d;
DROP TABLE dates_06321;
