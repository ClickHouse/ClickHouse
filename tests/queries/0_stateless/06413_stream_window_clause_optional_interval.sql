-- The INTERVAL keyword of a window and of an idle timeout is optional.
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts TUMBLE 1 MINUTE');
SELECT formatQuerySingleLine('SELECT x FROM t STREAM WATERMARK FOR ts AS ts IDLE TIMEOUT 1 SECOND HOP 1 DAY EVERY 6 HOUR');
