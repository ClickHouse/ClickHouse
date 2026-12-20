-- mysqldump writes BLOB, VARBINARY and BINARY values with the _binary charset introducer.

SELECT toTypeName(b), toTypeName(v), toTypeName(f), hex(b), if(v IS NULL, 'NULL', hex(v)), hex(f) FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BLOB NOT NULL, `v` VARBINARY(4) DEFAULT NULL, `f` BINARY(3) NOT NULL);
INSERT INTO `t` VALUES (_binary 'A\0B',_binary '',_binary 'XYZ'),(_binary 'Q',NULL,_binary 'P\0R');
$$) ORDER BY hex(b);

SELECT hex(b) FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BLOB NOT NULL);
INSERT INTO `t` VALUES (_binary '');
$$);

SELECT id, hex(b) FROM format(MySQLDump, 'id Int32, b String', $$INSERT INTO `t` VALUES (1,_binary'A\0B'),(2,_binary  'C');
$$) ORDER BY id;

SELECT id FROM format(MySQLDump, 'id Int32', $$INSERT INTO `t` (`id`, `b`) VALUES (1,_binary 'A\0B'),(2,_binary 'C');
$$) ORDER BY id SETTINGS input_format_skip_unknown_fields = 1;

DESC format(MySQLDump, $$INSERT INTO `t` VALUES (1,_binary 'A\0B');
$$);
SELECT c1, hex(c2) FROM format(MySQLDump, $$INSERT INTO `t` VALUES (1,_binary 'A\0B');
$$);

-- The introducer is case-insensitive, and the quote can follow it with no space.
SELECT id, hex(b) FROM format(MySQLDump, 'id Int32, b String', $$INSERT INTO `t` VALUES (1,_BINARY 'A\0B'),(2,_Binary'C');
$$) ORDER BY id;

-- mysqldump writes the byte 0x1A as \Z; a backslash followed by Z is \\Z.
SELECT id, hex(s), hex(n), hex(l), hex(ln) FROM format(MySQLDump, 'id Int32, s String, n Nullable(String), l LowCardinality(String), ln LowCardinality(Nullable(String))', $$INSERT INTO `t` VALUES (1,_binary 'A\ZB',_binary 'A\ZB',_binary 'A\ZB',_binary 'A\ZB'),(2,'A\ZB','A\ZB','A\ZB','A\ZB'),(3,'A\\ZB','A\\ZB','A\\ZB','A\\ZB');
$$) ORDER BY id;

SELECT id, hex(f), hex(nf), hex(lf), hex(lnf) FROM format(MySQLDump, 'id Int32, f FixedString(3), nf Nullable(FixedString(3)), lf LowCardinality(FixedString(3)), lnf LowCardinality(Nullable(FixedString(3)))', $$INSERT INTO `t` VALUES (1,_binary 'A\ZB',_binary 'A\ZB',_binary 'A\ZB',_binary 'A\ZB'),(2,'\Z\Z','\Z\Z','\Z\Z','\Z\Z'),(3,'','','','');
$$) ORDER BY id;

SELECT id, hex(nf), hex(lnf) FROM format(MySQLDump, 'id Int32, nf Nullable(FixedString(3)), lnf LowCardinality(Nullable(FixedString(3)))', $$INSERT INTO `t` VALUES (1,NULL,NULL),(2,'',''),(3,'\Z','\Z');
$$) ORDER BY id;

SELECT toTypeName(b), toTypeName(f), hex(b), hex(f) FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BLOB NOT NULL, `f` BINARY(3) NOT NULL);
INSERT INTO `t` VALUES (_binary 'A\Z',_binary '\Z\0\Z');
$$);

SELECT c1, hex(c2) FROM format(MySQLDump, $$INSERT INTO `t` VALUES (1,_binary 'A\ZB');
$$);

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$INSERT INTO `t` VALUES (1,'\0\n\r\t\b\f\\\'\"'),(2,'100\%\_'),(3,'''');
$$) ORDER BY id;

SELECT n IS NULL, n FROM format(MySQLDump, 'n Nullable(String)', $$INSERT INTO `t` VALUES ('NULL');
$$);

-- The other escapes read as in ClickHouse's quoted strings.
SELECT hex(s) FROM format(MySQLDump, 's String', $$INSERT INTO `t` VALUES ('\x41\N\q');
$$);

-- In a Shift-JIS or Big5 dump, 0x5C can be the second byte of a character; a backslash before a byte that is not an escape is kept.
SELECT hex(s) FROM format(MySQLDump, 's String', concat($$INSERT INTO `t` VALUES ('$$, unhex('955C8EA6'), $$'),('$$, unhex('B35CA569'), $$');
$$)) ORDER BY s;

-- With SET NAMES sjis, cp932, big5, gbk or gb18030, a 0x5C that is the second byte of a character does not start \Z.
SELECT hex(b) FROM format(MySQLDump, 'b String', concat(
    $$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES ('$$, unhex('955C5A'), $$');$$));

SELECT id, hex(s), hex(l) FROM format(MySQLDump, 'id Int32, s String, l LowCardinality(String)', concat($$/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES (1,'$$, unhex('955C5A'), $$','$$, unhex('955C5A'), $$'),(2,'A\ZB','A\ZB'),(3,'$$, unhex('81955C5A'), $$','$$, unhex('81955C5A'), $$');
$$)) ORDER BY id;

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$SET NAMES cp932;
INSERT INTO `t` VALUES (1,'$$, unhex('955C5A'), $$');
/*!40101 SET NAMES big5 */;
INSERT INTO `t` VALUES (2,'$$, unhex('A45C5A'), $$');
/*!40101 SET NAMES gb18030 */;
INSERT INTO `t` VALUES (3,'$$, unhex('815C5A'), $$');
/*!40101 SET NAMES utf8mb4 */;
INSERT INTO `t` VALUES (4,'$$, unhex('955C5A'), $$');
$$)) ORDER BY id;

-- The byte after a 0x5C second byte starts a character, also when it is a first byte or a backslash.
SELECT hex(s) FROM format(MySQLDump, 's String', concat(
    $$/*!50503 SET NAMES sjis */;
INSERT INTO t VALUES ('$$, unhex('955C955C5A'), $$');$$));

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$/*!50503 SET NAMES big5 */;
INSERT INTO `t` VALUES (1,'$$, unhex('A45CA45C5A'), $$'),(2,'$$, unhex('A45CA45CA45C5A'), $$');
/*!50503 SET NAMES sjis */;
INSERT INTO `t` VALUES (3,'$$, unhex('955C5C5C5A'), $$'),(4,'$$, unhex('955C41'), $$\Z');
$$)) ORDER BY id;

-- A quoted character set name.
SELECT s FROM format(MySQLDump, 's String', $$SET NAMES 'utf8mb4';
INSERT INTO t VALUES ('ok');$$);

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$SET NAMES "sjis";
INSERT INTO `t` VALUES (1,'$$, unhex('955C5A'), $$');
SET NAMES `utf8mb4` COLLATE 'utf8mb4_0900_ai_ci';
INSERT INTO `t` VALUES (2,'$$, unhex('955C5A'), $$');
SET NAMES 'big5';
INSERT INTO `t` VALUES (3,'$$, unhex('A45C5A'), $$');
$$)) ORDER BY id;

SELECT hex(s) FROM format(MySQLDump, 's String', concat($$INSERT INTO `t` VALUES ('$$, unhex('955C5A'), $$');
$$));

SELECT hex(f) FROM format(MySQLDump, 'f FixedString(3)', $$INSERT INTO `t` VALUES ('\Z\Z\Z\Z');
$$); -- { serverError TOO_LARGE_STRING_SIZE }
