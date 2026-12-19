-- In a dump whose SET NAMES is big5, cp932, gbk, gb18030 or sjis, a 0x5C that is the second byte of a character is not an escape.

SELECT hex(b) FROM format(MySQLDump, 'b String', concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES ('$$, unhex('815C6E'), $$');$$));

SELECT id, hex(s), hex(n), hex(l), hex(f) FROM format(MySQLDump, 'id Int32, s String, n Nullable(String), l LowCardinality(String), f FixedString(4)', concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES (1,'$$, unhex('955C'), $$','$$, unhex('955C'), $$','$$, unhex('955C'), $$','$$, unhex('955C'), $$'),(2,'$$, unhex('955C5C6E'), $$','$$, unhex('955C5C6E'), $$','$$, unhex('955C5C6E'), $$','$$, unhex('955C5C6E'), $$');
$$)) ORDER BY id;

-- A lead byte followed by a byte that cannot be the second one does not change the next escape.
SELECT hex(s) FROM format(MySQLDump, 's String', concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES ('$$, unhex('81205C6E'), $$'),('$$, unhex('955C955C'), $$'),('a''b\\c');$$)) ORDER BY s;

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$SET NAMES cp932;
INSERT INTO `t` VALUES (1,'$$, unhex('955C6E'), $$');
/*!40101 SET NAMES big5 */;
INSERT INTO `t` VALUES (2,'$$, unhex('B35C6E'), $$');
/*!40101 SET NAMES gbk */;
INSERT INTO `t` VALUES (3,'$$, unhex('815C6E'), $$');
/*!40101 SET NAMES gb18030 */;
INSERT INTO `t` VALUES (4,'$$, unhex('815C6E'), $$');
/*!40101 SET NAMES utf8mb4 */;
INSERT INTO `t` VALUES (5,'$$, unhex('955C6E'), $$');
$$)) ORDER BY id;

SELECT b FROM format(MySQLDump, concat($$/*!50503 SET NAMES sjis */;
CREATE TABLE `t` (`b` BIT(16) NOT NULL);
INSERT INTO `t` VALUES (_binary '$$, unhex('955C'), $$'),(_binary '\0\Z');$$));

-- A skipped field.
SELECT id FROM format(MySQLDump, 'id Int32', concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` (`s`, `id`) VALUES ('$$, unhex('955C'), $$',1),('$$, unhex('955C'), $$',2);$$)) ORDER BY id
SETTINGS input_format_skip_unknown_fields = 1, input_format_mysql_dump_map_column_names = 1;

-- Another table's INSERT is skipped.
SELECT x FROM format(MySQLDump, 'x String', concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t1` VALUES ('$$, unhex('955C'), $$'),('a;b');
INSERT INTO `t2` VALUES ('ok');
$$)) SETTINGS input_format_mysql_dump_table_name = 't2';

-- Schema inference without CREATE TABLE.
SELECT hex(c1), c2 FROM format(MySQLDump, concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES ('$$, unhex('955C'), $$',1),('x',2);$$)) ORDER BY c2;

-- count(), and both readers across 1-byte buffer refills.
INSERT INTO FUNCTION file(currentDatabase() || '_mysqldump_set_names_multibyte.sql', 'RawBLOB') SELECT concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES ('$$, unhex('955C'), $$'),('x');
INSERT INTO `t` VALUES ('$$, unhex('815C6E'), $$');
$$) SETTINGS engine_file_truncate_on_insert = 1;
SELECT count() FROM file(currentDatabase() || '_mysqldump_set_names_multibyte.sql', 'MySQLDump', 's String') SETTINGS optimize_trivial_count_query = 1, optimize_count_from_files = 1, use_cache_for_count_from_files = 0;
SELECT count() FROM file(currentDatabase() || '_mysqldump_set_names_multibyte.sql', 'MySQLDump', 's String') SETTINGS optimize_trivial_count_query = 1, optimize_count_from_files = 1, use_cache_for_count_from_files = 0, max_read_buffer_size = 1;
SELECT hex(s) FROM file(currentDatabase() || '_mysqldump_set_names_multibyte.sql', 'MySQLDump', 's String') SETTINGS max_read_buffer_size = 1;

-- count() next to a `mysqldump --hex-blob` literal.
INSERT INTO FUNCTION file(currentDatabase() || '_mysqldump_set_names_multibyte_hex.sql', 'RawBLOB') SELECT concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES ('$$, unhex('955C'), $$',0x41),('x',0x4243);
$$) SETTINGS engine_file_truncate_on_insert = 1;
SELECT count() FROM file(currentDatabase() || '_mysqldump_set_names_multibyte_hex.sql', 'MySQLDump', 's String, b String') SETTINGS optimize_trivial_count_query = 1, optimize_count_from_files = 1, use_cache_for_count_from_files = 0;
