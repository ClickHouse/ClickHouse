-- A materialized view hidden behind an `Alias` writes into a `Buffer` that passes the block directly to the destination
-- table (`max_rows` = 0). The `BufferSink` of the view is created by the nested INSERT only during the execution,
-- possibly after a sibling branch with looser limits has made the `Too many parts` decision of the destination. With
-- `materialized_views_ignore_errors` the limit of the destination, which the buffer writes with, must still reject the
-- hidden view: whichever branch starts first, it does not write, and the sibling branch does. The same through an
-- `Alias` of the buffer.

SET send_logs_level = 'fatal';

CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1;
SYSTEM STOP MERGES dst;
INSERT INTO dst VALUES (100);

CREATE TABLE buf (n UInt64) ENGINE = Buffer(currentDatabase(), dst, 1, 1000000, 1000000, 1000000, 0, 1000000000, 1000000000);
CREATE TABLE buf_alias ENGINE = Alias('buf');

CREATE TABLE hidden (n UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_hidden_buf TO buf AS SELECT n + 1000 AS n FROM hidden;
CREATE MATERIALIZED VIEW mv_hidden_buf_alias TO buf_alias AS SELECT n + 2000 AS n FROM hidden;
CREATE TABLE alias ENGINE = Alias('hidden');

CREATE TABLE src (n UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW zz_direct TO dst AS SELECT n FROM src;
CREATE MATERIALIZED VIEW aa_alias TO alias AS SELECT n FROM src;

INSERT INTO src SETTINGS parts_to_throw_insert = 1000, materialized_views_ignore_errors = 1, parallel_view_processing = 0,
    max_insert_threads = 1 VALUES (1);
INSERT INTO src SETTINGS parts_to_throw_insert = 1000, materialized_views_ignore_errors = 1, parallel_view_processing = 1,
    max_insert_threads = 1 VALUES (2);

SELECT n FROM dst ORDER BY n;

-- Within the limit of the destination the hidden views write.
ALTER TABLE dst MODIFY SETTING parts_to_throw_insert = 1000;
INSERT INTO src SETTINGS materialized_views_ignore_errors = 1, parallel_view_processing = 1, max_insert_threads = 1 VALUES (3);
SELECT n FROM dst WHERE n % 1000 = 3 ORDER BY n;

DROP TABLE aa_alias;
DROP TABLE zz_direct;
DROP TABLE src;
DROP TABLE alias;
DROP TABLE mv_hidden_buf_alias;
DROP TABLE mv_hidden_buf;
DROP TABLE hidden;
DROP TABLE buf_alias;
DROP TABLE buf;
DROP TABLE dst;
