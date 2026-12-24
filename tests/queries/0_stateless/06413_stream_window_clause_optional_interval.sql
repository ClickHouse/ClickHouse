-- The INTERVAL keyword of a window and of an idle timeout is optional.
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts TUMBLE 1 MINUTE');
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT 1 SECOND HOP 1 DAY EVERY 6 HOUR');
SELECT formatQuerySingleLine('SELECT * FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT 1 SECOND');

-- One interval of a HOP may have the keyword while the other does not.
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts HOP INTERVAL 10 SECOND EVERY 4 SECOND');
