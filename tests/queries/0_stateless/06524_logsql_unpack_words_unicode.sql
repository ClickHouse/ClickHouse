DROP TABLE IF EXISTS logs_06524;
CREATE TABLE logs_06524 (_time DateTime, _msg String) ENGINE = Memory;
INSERT INTO logs_06524 VALUES (0, '東京 café_１２,東京 api_42');

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_06524';
SET dialect = 'logsql';

* | unpack_words as words | fields words;
* | unpack_words as words drop_duplicates | fields words;

SET dialect = 'clickhouse';
DROP TABLE logs_06524;
