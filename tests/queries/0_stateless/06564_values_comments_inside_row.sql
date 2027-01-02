-- https://github.com/ClickHouse/ClickHouse/pull/148276#issuecomment-8215657340

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS s;
CREATE TABLE t (x Int64) ENGINE = Memory;
CREATE TABLE s (x String) ENGINE = Memory;

-- Quotes and brackets in comments. The client must find the end of the data, or the next query does not run.
INSERT INTO t VALUES (1 /* it's */);
INSERT INTO t VALUES (2 /* ( */), (3 /* ) /* ( */ ) */), (4 -- it's )
), (5 // it's )
), (6 # it's )
), (7 #! it's )
), (1234567890 + 1234567890 - 1234567890 -- it's )
), (1234567890 + 1234567890 - 1234567889 /* ) */);
SELECT x FROM t ORDER BY x;

-- Strings and names that look like comments, and comments next to them.
INSERT INTO s VALUES ('a -- b'), ('/* ('), ('it''s //'), ('it\'s /*'),
    ($$http://a$$), ($t$a /* b$t$), ($t$/* it's */ )'$t$), (‘http://b’),
    (arrayMap(`a--b` -> `a--b` + 1, [1])::String), (('q1' AS "a//b")), (('q2' AS a$$b$)), (('q3' AS “c//d”)),
    (−1 /* ) */), ($$ it's ) $$ /* it's */), ($t$x$t$ /* it's */), ($t$) ' ($t$), (‘it's’);
SELECT x FROM s ORDER BY x;

-- The same in a file: `count()` looks only for the ends of the rows. With a read buffer of 1 byte everything is split between buffers.
-- The rows with a long number are for the vectorized search.
INSERT INTO FUNCTION file(currentDatabase() || '_values_comments_inside_row.txt', 'RawBLOB')
SELECT $doc$('1' /* ( */), ('2' /* ) */), ('3' -- it's )
), ('4' # it's )
), (1234567890 -- it's )
), ('5' || 1234567890 || ‘it's’), ('a -- b'), ($$http://a$$), ($t$a /* b$t$), ($t$)$t$), (‘http://b’), (('q' AS "a//b")), (('q2' AS a$$b$)), (('q3' AS a$b$)), ($$ it's ) $$ /* it's */), (‘it's’)$doc$
SETTINGS engine_file_truncate_on_insert = 1;

SET storage_file_read_method = 'pread', use_cache_for_count_from_files = 0, optimize_count_from_files = 1, optimize_trivial_count_query = 1;
-- Counting does not need expressions. If the rows were parsed, these settings would make it fail.
SELECT count() FROM file(currentDatabase() || '_values_comments_inside_row.txt', 'Values', 'x String') SETTINGS input_format_values_interpret_expressions = 0, input_format_values_deduce_templates_of_expressions = 0;
SELECT count() FROM file(currentDatabase() || '_values_comments_inside_row.txt', 'Values', 'x String') SETTINGS max_read_buffer_size = 1, input_format_values_interpret_expressions = 0, input_format_values_deduce_templates_of_expressions = 0;
SELECT groupArray(x) FROM file(currentDatabase() || '_values_comments_inside_row.txt', 'Values', 'x String');
SELECT groupArray(x) FROM file(currentDatabase() || '_values_comments_inside_row.txt', 'Values', 'x String') SETTINGS max_read_buffer_size = 1;

-- `MySQLDump` looks for the ends of the rows with the same function.
INSERT INTO FUNCTION file(currentDatabase() || '_values_comments_inside_row.sql', 'RawBLOB')
SELECT $doc$INSERT INTO `t` VALUES (1,'-- it\'s ('),(-2,'/* # // $$ "`'),(3,NULL);
$doc$ SETTINGS engine_file_truncate_on_insert = 1;
SELECT count() FROM file(currentDatabase() || '_values_comments_inside_row.sql', 'MySQLDump', 'x Int64, y Nullable(String)');
SELECT * FROM file(currentDatabase() || '_values_comments_inside_row.sql', 'MySQLDump', 'x Int64, y Nullable(String)');

-- `MySQLDump` cannot read comments, but it must not count them as rows.
INSERT INTO FUNCTION file(currentDatabase() || '_values_comments_before_row.sql', 'RawBLOB')
SELECT $doc$INSERT INTO `t` VALUES /* ( */ (1), -- it's )
(2), #first
(3 /* ( */), (4);
$doc$ SETTINGS engine_file_truncate_on_insert = 1;
SELECT count() FROM file(currentDatabase() || '_values_comments_before_row.sql', 'MySQLDump', 'x Int64');

DROP TABLE t;
DROP TABLE s;
