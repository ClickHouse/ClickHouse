DROP TABLE IF EXISTS logs_06571;
CREATE TABLE logs_06571 (_time DateTime, _msg String, city String, tag String) ENGINE = MergeTree ORDER BY _time;
INSERT INTO logs_06571 VALUES (0, 'café', '東京', '');

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_06571';
SET dialect = 'logsql';

* | split "" | fields _msg;
* | split "" from city as chars | fields chars;
* | split "" from tag as chars | fields chars;
* | split "é" as parts | fields parts;

SET dialect = 'clickhouse';
DROP TABLE logs_06571;
