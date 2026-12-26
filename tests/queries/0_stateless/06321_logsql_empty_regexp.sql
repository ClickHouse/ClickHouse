DROP TABLE IF EXISTS logs_empty_regexp;
CREATE TABLE logs_empty_regexp (_time DateTime, _msg String, tag String) ENGINE = Memory;
INSERT INTO logs_empty_regexp VALUES (1, 'abc', 'first'), (2, 'é中🙂', 'second'), (3, '', 'third');

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_empty_regexp';
SET dialect = 'logsql';

* | replace_regexp('', '_') | fields _msg | sort by (_msg);
tag:=first | replace_regexp('', '_') limit 1 | fields _msg;
tag:=first | replace_regexp('', '') | fields _msg;
tag:=first | replace_regexp('b', '_') | fields _msg;
tag:=first | replace_regexp('', `\1`) | fields _msg;

SET dialect = 'clickhouse';
SELECT replaceRegexpAll(_msg, '', '_') FROM logs_empty_regexp WHERE _msg = 'abc';
DROP TABLE logs_empty_regexp;
