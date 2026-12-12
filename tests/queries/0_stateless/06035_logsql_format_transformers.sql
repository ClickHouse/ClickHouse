-- Tags: no-fasttest
-- no-fasttest: the base64encode and base64decode format options need the simdutf library.

-- The `format` pipe of the logsql dialect builds one output field from a pattern of literal text and
-- `<field>` placeholders, where a placeholder may carry a transformer option as `<option:field>`.
-- Expected behaviour: the `format` pipe of the VictoriaLogs LogsQL specification
-- (https://docs.victoriametrics.com/victorialogs/logsql/#format-pipe), the language this dialect
-- implements (src/Parsers/LogsQL/LogsQLParser.h), together with the comments at
-- src/Parsers/LogsQL/LogsQLTextPipes.cpp:434 and :440 for the two fallbacks.

SET session_timezone = 'UTC';

DROP TABLE IF EXISTS logs_06035;
CREATE TABLE logs_06035
(
    `_time` DateTime,
    `_msg` String,
    `level` String,
    `num` String,
    `enc` String,
    `b64` String,
    `hx` String,
    `blank` String
)
ENGINE = MergeTree ORDER BY _time;

INSERT INTO logs_06035 VALUES ('2024-01-01 10:00:00', 'hello', 'warn', '3232235777', 'a%2Bb+c', 'aGk=', '4869', '');

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_06035';
SET dialect = 'logsql';

-- A pattern that is not quoted is read as one compound token.
* | format static-text as out | fields out;

-- `<_>` discards: it contributes nothing, so a pattern of only `<_>` produces an empty field.
* | format "a<_>b" as out | fields out;
* | format "<_>" as out | format "[<out>]" as checked | fields checked;

-- An empty result overwrites the field; with `skip_empty_results` the old value is kept instead.
* | format "<blank>" as _msg | format "[<_msg>]" as checked | fields checked;
* | format "<blank>" as _msg skip_empty_results | fields _msg;
* | format "<level>" as _msg skip_empty_results | fields _msg;

-- One case per transformer option; `uc:` and `lc:` are covered by 04757_logsql_format_case.
* | format "<q:level>" as out | fields out;
* | format "<urlencode:enc>" as out | fields out;
* | format "<urldecode:enc>" as out | fields out;
* | format "<hexencode:level>" as out | fields out;
* | format "<hexdecode:hx>" as out | fields out;
* | format "<base64encode:level>" as out | fields out;
* | format "<plain:level>" as out | fields out;

-- base64decode: and ipv4: keep the raw value when the input does not fit the transformer.
* | format "<base64decode:b64>" as out | fields out;
* | format "<base64decode:enc>" as out | fields out;
* | format "<ipv4:num>" as out | fields out;
* | format "<ipv4:enc>" as out | fields out;

-- An unknown transformer option is rejected while the query is parsed.
* | format "<nope:level>" as out | fields out; -- { error NOT_IMPLEMENTED }

SET dialect = 'clickhouse';
DROP TABLE logs_06035;
