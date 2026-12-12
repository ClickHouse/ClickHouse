-- A watermark `IDLE TIMEOUT` is stored as `Int64` milliseconds. A value out of that range used to wrap
-- around silently, so the clause was dropped or changed when the query was formatted. It is rejected now.

SELECT parseQueryToJSON('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 9223372036854775808 MILLISECOND'); -- { serverError BAD_ARGUMENTS }
SELECT parseQueryToJSON('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 9223372036854775807 SECOND'); -- { serverError BAD_ARGUMENTS }
SELECT parseQueryToJSON('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 18446744073709552 SECOND'); -- { serverError BAD_ARGUMENTS }

SELECT formatQuerySingleLine('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT INTERVAL 9223372036854775 SECOND ORDER BY ts');
