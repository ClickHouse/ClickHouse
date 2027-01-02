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

-- SET CHARACTER SET, SET CHARSET and an assignment to character_set_client change the character set too.
SELECT hex(s) FROM format(MySQLDump, 's String', concat(
    $$SET CHARACTER SET sjis;
INSERT INTO t VALUES ('$$, unhex('955C5A'), $$');$$));

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$SET CHARACTER SET sjis;
INSERT INTO `t` VALUES (1,'$$, unhex('955C5A'), $$'),(2,'A\ZB');
/*!40101 SET character_set_client = utf8mb4 */;
INSERT INTO `t` VALUES (3,'$$, unhex('955C5A'), $$');
SET NAMES /* encoding */ sjis;
INSERT INTO `t` VALUES (4,'$$, unhex('955C5A'), $$');
SET CHARSET utf8mb4;
INSERT INTO `t` VALUES (5,'$$, unhex('955C5A'), $$');
/*!40101 SET character_set_client = sjis */;
INSERT INTO `t` VALUES (6,'$$, unhex('955C5A'), $$');
SET @@session.character_set_client := 'big5';
INSERT INTO `t` VALUES (7,'$$, unhex('A45C5A'), $$');
SET @x = 1, SESSION character_set_client = gbk, @y = 2;
INSERT INTO `t` VALUES (8,'$$, unhex('815C5A'), $$');
SET GLOBAL character_set_client = utf8mb4;
INSERT INTO `t` VALUES (9,'$$, unhex('815C5A'), $$');
$$)) ORDER BY id;

-- mysqldump writes CREATE TABLE between SET character_set_client = utf8mb4 and a restore of the saved character set.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;
/*!50503 SET NAMES sjis */;
/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO' */;
/*!40101 SET @saved_cs_client     = @@character_set_client */;
/*!50503 SET character_set_client = utf8mb4 */;
CREATE TABLE `t` (`id` int, `s` blob);
/*!40101 SET character_set_client = @saved_cs_client */;
INSERT INTO `t` VALUES (1,'$$, unhex('955C5A'), $$'),(2,'A\ZB');
/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;
INSERT INTO `t` VALUES (3,'$$, unhex('955C5A'), $$');
$$)) ORDER BY id;

-- With NO_BACKSLASH_ESCAPES in sql_mode, \Z stays two bytes, as before.
SELECT hex(s) FROM format(MySQLDump, 's String',
    $$SET sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO t VALUES ('A\ZB');$$);

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$/*!40101 SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='ANSI,NO_BACKSLASH_ESCAPES' */;
INSERT INTO `t` VALUES (1,'A\ZB');
/*!40101 SET SQL_MODE=@OLD_SQL_MODE */;
INSERT INTO `t` VALUES (2,'A\ZB');
SET @@sql_mode = "no_backslash_escapes";
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode = '';
INSERT INTO `t` VALUES (4,'A\ZB');
$$) ORDER BY id;

-- A character set or SQL mode that the reader cannot resolve keeps \Z as two bytes.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET character_set_client = @never_set;
INSERT INTO `t` VALUES (1,'A\ZB');
SET NAMES utf8mb4;
INSERT INTO `t` VALUES (2,'A\ZB');
SET sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES');
INSERT INTO `t` VALUES (3,'A\ZB');
SET NAMES DEFAULT, sql_mode = '';
INSERT INTO `t` VALUES (4,'A\ZB');
$$) ORDER BY id;

-- The bytes that a four-byte \x escape takes are characters for MySQL too.
SELECT hex(s) FROM format(MySQLDump, 's String', concat(
    $$SET NAMES sjis;
INSERT INTO t VALUES ('$$, unhex('955C7841955C5A'), $$');$$));

SELECT hex(s) FROM format(MySQLDump, 's String', concat($$SET NAMES sjis;
INSERT INTO t VALUES ('A\xG$$, unhex('955C5A'), $$');$$));

SELECT hex(s) FROM format(MySQLDump, 's String', concat($$INSERT INTO `t` VALUES ('$$, unhex('955C5A'), $$');
$$));

SELECT hex(f) FROM format(MySQLDump, 'f FixedString(3)', $$INSERT INTO `t` VALUES ('\Z\Z\Z\Z');
$$); -- { serverError TOO_LARGE_STRING_SIZE }

-- A comment before SET, or between SET and its assignments, does not hide it.
SELECT hex(s) FROM format(MySQLDump, 's String', concat(
    $$/* load settings */ SET NAMES sjis;
INSERT INTO t VALUES ('$$, unhex('955C5A'), $$');$$));

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$# load settings
SET NAMES sjis;
INSERT INTO `t` VALUES (1,'$$, unhex('955C5A'), $$');
SET/**/ NAMES utf8mb4;
INSERT INTO `t` VALUES (2,'$$, unhex('955C5A'), $$');
SET
NAMES sjis /* ; */;
INSERT INTO `t` VALUES (3,'$$, unhex('955C5A'), $$');
/*!40101 /* nested */ SET NAMES utf8mb4 */; INSERT INTO `t` VALUES (4,'$$, unhex('955C5A'), $$');
$$)) ORDER BY id;

-- An escaped quote in one assignment does not hide the next one.
SELECT hex(s) FROM format(MySQLDump, 's String',
    $$SET @author='O\'Reilly', sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO t VALUES ('A\ZB');$$);

-- The reader follows MySQL 8.4, so a versioned comment of a newer version may or may not run.
SELECT hex(s) FROM format(MySQLDump, 's String',
    $$SET sql_mode='NO_BACKSLASH_ESCAPES';
/*!99999 SET sql_mode='' */;
INSERT INTO t VALUES ('A\ZB');$$);

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET sql_mode='NO_BACKSLASH_ESCAPES';
/*!080000 SET sql_mode='' */;
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
/*!100000 SET sql_mode='' */;
INSERT INTO `t` VALUES (2,'A\ZB');
$$) ORDER BY id;

-- sql_mode = 0 is the empty mode.
SELECT hex(s) FROM format(MySQLDump, 's FixedString(3)',
    $$SET sql_mode=0;
INSERT INTO t VALUES ('A\ZB');$$);

-- MySQL runs no assignment of a SET statement if one fails, so the reader keeps \Z as two bytes when it cannot tell.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', concat($$SET GLOBAL sql_mode='', @@sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='';
INSERT INTO `t` VALUES (2,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
SET sql_mode='NO_AUTO_CREATE_USER';
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
SET sql_mode='', foo=1;
INSERT INTO `t` VALUES (4,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
SET @p='C:\', sql_mode='';
INSERT INTO `t` VALUES (5,'A\ZB');
SET NAMES sjis;
SET TIME_ZONE='+00:00', NAMES utf8mb4;
INSERT INTO `t` VALUES (6,'$$, unhex('955C5A'), $$');
$$)) ORDER BY id;

-- A SET statement that goes on after a versioned comment does not hide its assignments.
SELECT hex(s) FROM format(MySQLDump, 's String',
    $$/*!40101 SET */ sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO t VALUES ('A\ZB');$$);

SELECT hex(s) FROM format(MySQLDump, 's String', concat(
    $$/*!40101 SET */ NAMES sjis;
INSERT INTO t VALUES ('$$, unhex('955C5A'), $$');$$));

-- A user variable assigned in an expression or by another statement is not restored from an older value.
SELECT hex(s) FROM format(MySQLDump, 's String',
    $$SET @mode='';
SET @unused=(@mode:='NO_BACKSLASH_ESCAPES');
SET sql_mode=@mode;
INSERT INTO t VALUES ('A\ZB');$$);

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET @mode='';
SELECT 'NO_BACKSLASH_ESCAPES' INTO @mode;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='', @mode='';
DO @mode:='NO_BACKSLASH_ESCAPES';
SET sql_mode=@mode;
INSERT INTO `t` VALUES (2,'A\ZB');
SET sql_mode='', @mode='';
/*!50717 SELECT 'NO_BACKSLASH_ESCAPES' INTO @mode */;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode='', @mode='';
SET @a=1, @b=(@mode:='NO_BACKSLASH_ESCAPES');
SET sql_mode=@mode;
INSERT INTO `t` VALUES (4,'A\ZB');
SET sql_mode='';
PREPARE s FROM 'SET sql_mode=''NO_BACKSLASH_ESCAPES''';
EXECUTE s;
INSERT INTO `t` VALUES (5,'A\ZB');
SET NAMES utf8mb4, sql_mode='', @mode='';
SELECT 1 INTO @other;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (6,'A\ZB');
SET sql_mode='', @mode='';
/*!50001 CREATE ALGORITHM=UNDEFINED */
/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */
/*!50001 VIEW `v` AS SELECT 1 AS `a` */;
/* comment */ COMMIT;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (7,'A\ZB');
SET sql_mode=@mode;
INSERT INTO `t` VALUES (8,'A\ZB');
$$) ORDER BY id;

-- A stored function or trigger can assign a user variable, and many statements can run it.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$CREATE FUNCTION f() RETURNS INT DETERMINISTIC RETURN (@mode:='NO_BACKSLASH_ESCAPES') IS NOT NULL;
CREATE VIEW v AS SELECT f() AS a;
SET sql_mode='', @mode='';
DO f();
SET sql_mode=@mode;
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='', @mode='';
SET @unused=f();
SET sql_mode=@mode;
INSERT INTO `t` VALUES (2,'A\ZB');
SET sql_mode='', @mode='';
INSERT INTO `other` VALUES (f());
SET sql_mode=@mode;
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode='', @mode='';
CREATE TABLE `o1` AS SELECT f() AS a;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (4,'A\ZB');
SET sql_mode='', @mode='';
CREATE TABLE `o2` TABLE v;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (5,'A\ZB');
SET sql_mode='', @mode='';
CREATE TABLE `o3` AS VALUES ROW(f());
SET sql_mode=@mode;
INSERT INTO `t` VALUES (6,'A\ZB');
SET sql_mode='', @mode='';
CREATE TABLE `o4` (a INT) PARTITION BY RANGE (a) (PARTITION p VALUES LESS THAN (10));
SET sql_mode=@mode;
INSERT INTO `t` VALUES (7,'A\ZB');
$$) ORDER BY id;

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$CREATE TRIGGER g BEFORE INSERT ON `t` FOR EACH ROW SET @mode='NO_BACKSLASH_ESCAPES';
SET @mode='';
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode=@mode;
INSERT INTO `t` VALUES (2,'A\ZB');
$$) ORDER BY id;

-- MySQL restores `sql_mode` at the end of a stored program.
SELECT hex(s) FROM format(MySQLDump, 's String', $$CREATE PROCEDURE p() SET sql_mode='NO_BACKSLASH_ESCAPES';
CALL p();
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
INSERT INTO t VALUES ('A\ZB');$$);

-- A statement for another table can assign a user variable too.
SELECT hex(s) FROM format(MySQLDump, 's String', $$SET @mode='';
INSERT INTO other VALUES (@mode:='NO_BACKSLASH_ESCAPES');
SET sql_mode=@mode;
INSERT INTO t VALUES ('A\ZB');$$)
SETTINGS input_format_mysql_dump_table_name='t';

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET @mode='';
INSERT INTO `t` VALUES (1,'A\ZB');
INSERT INTO `other` VALUES (@mode:='NO_BACKSLASH_ESCAPES');
SET sql_mode=@mode;
INSERT INTO `t` VALUES (2,'A\ZB');
SET sql_mode='', @mode='';
REPLACE INTO `other` VALUES (@mode:='NO_BACKSLASH_ESCAPES');
SET sql_mode=@mode;
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode='', @mode='';
INSERT INTO `other` VALUES ('@mode');
SET sql_mode=@mode;
INSERT INTO `t` VALUES (4,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO `other` VALUES ('C:\');
INSERT INTO `t` VALUES (5,'A\ZB');
$$) ORDER BY id;

-- MySQL compares the names of user variables by a collation, so another spelling can assign the same variable.
SELECT hex(s) FROM format(MySQLDump, 's String', $$SET @mode='';
SET @'m\ode'='NO_BACKSLASH_ESCAPES';
SET sql_mode=@mode;
INSERT INTO t VALUES ('A\ZB');$$);

SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET @mode='';
SELECT 'NO_BACKSLASH_ESCAPES' INTO @'m\ode';
SET sql_mode=@mode;
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='', @mode='';
SET @'mode '='NO_BACKSLASH_ESCAPES';
SET sql_mode=@mode;
INSERT INTO `t` VALUES (2,'A\ZB');
SET NAMES utf8mb4;
SET sql_mode='', @mode='';
SET @möde='NO_BACKSLASH_ESCAPES';
SET sql_mode=@mode;
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode='', @`a.b`='';
SET @a.b='NO_BACKSLASH_ESCAPES';
SET sql_mode=@`a.b`;
INSERT INTO `t` VALUES (4,'A\ZB');
SET sql_mode='', @mode='';
/*!50001 CREATE DEFINER=`root`@`%` VIEW v AS SELECT 1 */;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (5,'A\ZB');
$$) ORDER BY id;

-- With another delimiter of the `mysql` client, a `SET` before a `;` can be a part of a stored program, which does not run.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET sql_mode='NO_BACKSLASH_ESCAPES';
DELIMITER ;;
CREATE PROCEDURE p1() BEGIN DECLARE i INT; SET sql_mode=''; END ;;
DELIMITER ;
INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='';
DELIMITER //
SET sql_mode='NO_BACKSLASH_ESCAPES' //
DELIMITER ;
INSERT INTO `t` VALUES (2,'A\ZB');
SET sql_mode='';
SET @mode=@@sql_mode;
DELIMITER ;;
CREATE PROCEDURE p2() BEGIN DECLARE i INT; SET sql_mode='NO_BACKSLASH_ESCAPES'; END ;;
DELIMITER ;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (3,'A\ZB');
$$) ORDER BY id;

-- The body of a stored program ends at the delimiter, and an `INSERT` in it is not a row of the dump. Other statements end at a `;` too.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$SET @mode=@@sql_mode;
DELIMITER //
CREATE PROCEDURE p1() BEGIN
  IF 1 THEN SET sql_mode='NO_BACKSLASH_ESCAPES'; ELSE SET @a=CASE WHEN 1 THEN 1 END; END IF;
  INSERT INTO `t` VALUES (77,'');
END//
CREATE TRIGGER g BEFORE INSERT ON `other` FOR EACH ROW IF 1 THEN SET @a=1; SET @b=2; END IF//
/*!50003 CREATE PROCEDURE p2() */ BEGIN SELECT 1; SET sql_mode='NO_BACKSLASH_ESCAPES'; END//
DELIMITER ;
SET sql_mode=@mode;
INSERT INTO `t` VALUES (1,'A\ZB');
DELIMITER //
INSERT INTO `t` VALUES (2,'A\ZB');
DO 1; SET sql_mode='NO_BACKSLASH_ESCAPES'//
DELIMITER ;
INSERT INTO `t` VALUES (3,'A\ZB');
SET sql_mode='';
DELIMITER //
CREATE PROCEDURE p3() BEGIN SELECT 1; END; SET sql_mode='NO_BACKSLASH_ESCAPES'//
DELIMITER ;
INSERT INTO `t` VALUES (4,'A\ZB');
SET sql_mode='';
DELIMITER //
CREATE PROCEDURE p4() BEGIN SELECT 1; END; SET sql_mode='NO_BACKSLASH_ESCAPES'; CREATE PROCEDURE p5() BEGIN SELECT 1; END//
DELIMITER ;
INSERT INTO `t` VALUES (5,'A\ZB');
SET sql_mode='';
DELIMITER //
DO 1;//
SET sql_mode='NO_BACKSLASH_ESCAPES';//
DELIMITER ;
INSERT INTO `t` VALUES (6,'A\ZB');
$$) ORDER BY id;

SELECT id, hex(s) FROM format(MySQLDump, $$DELIMITER //
CREATE TABLE `t` (`id` int, `s` blob)//
DELIMITER ;
INSERT INTO `t` VALUES (1,'A\ZB');
DELIMITER //
CREATE VIEW v AS SELECT 1;
INSERT INTO `t` VALUES (2,'A\ZB')//
SET sql_mode='NO_BACKSLASH_ESCAPES'//
INSERT INTO `t` VALUES (3,'A\ZB'),(4,'A\ZB') //
$$) ORDER BY id;

SELECT * FROM format(MySQLDump, $$INSERT INTO `a` VALUES (1),(2);
DELIMITER ;;
/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER `b_ai` AFTER INSERT ON `b` FOR EACH ROW BEGIN
  SET @n = 1;
  INSERT INTO `a` VALUES (NEW.y);
END */;;
CREATE DEFINER=`root`@`localhost` TRIGGER `c_ai` AFTER INSERT ON `c` FOR EACH ROW BEGIN
  SET @n = 1;
  INSERT INTO `a` VALUES (NEW.y);
END ;;
DELIMITER ;
INSERT INTO `a` VALUES (3);
$$) ORDER BY c1;

-- The same holds for a versioned comment, but `mysqldump --events` writes whole statements in such a block, which end with `;;`.
SELECT id, hex(s) FROM format(MySQLDump, 'id UInt8, s String', $$SET sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO t VALUES (1,'A\ZB');
DELIMITER ;;
CREATE PROCEDURE p() BEGIN SELECT 1; /*!50003 SET sql_mode='' */; END ;;
DELIMITER ;
INSERT INTO t VALUES (2,'A\ZB');$$) ORDER BY id;

SELECT id, hex(s) FROM format(MySQLDump, 'id UInt8, s String', $$SET sql_mode='NO_BACKSLASH_ESCAPES';
DELIMITER ;;
/*!50003 SET sql_mode='' */ ;;
/*!50106 CREATE*/ /*!50117 DEFINER=`root`@`localhost`*/ /*!50106 EVENT e ON SCHEDULE EVERY 1 DAY DO SET @a = 1 */ ;;
DELIMITER ;
INSERT INTO t VALUES (1,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
\d ;;
CREATE PROCEDURE p1() BEGIN SELECT 1; SET sql_mode=''; END ;;
\d ;
INSERT INTO t VALUES (2,'A\ZB');$$) ORDER BY id;

-- A stored program can start in a versioned comment.
SELECT id, hex(s) FROM format(MySQLDump, 'id UInt8, s String', $$SET sql_mode='NO_BACKSLASH_ESCAPES';
/*!50003 CREATE PROCEDURE p1() */ /*!50003 SET sql_mode='' */;
INSERT INTO t VALUES (1,'A\ZB');
/*!50003 CREATE PROCEDURE p2() */ SET sql_mode='';
INSERT INTO t VALUES (2,'A\ZB');
CREATE /*!50003 PROCEDURE p3() */ SET sql_mode='';
INSERT INTO t VALUES (3,'A\ZB');
/*!999999\- enable the sandbox mode */
SET sql_mode='';
INSERT INTO t VALUES (4,'A\ZB');$$) ORDER BY id;

-- A statement can also start in a versioned comment, so the `INSERT` after the comment is not a row of the dump.
SELECT s FROM format(MySQLDump, 's String', $$/*!50003 CREATE PROCEDURE p() */ INSERT INTO t VALUES ('routine');
/*!50003 EXPLAIN */
INSERT INTO t VALUES ('plan');
INSERT INTO t VALUES ('actual');$$);

-- The `CREATE TABLE` of the table to read can run a stored function too, and MySQL evaluates the schedule of an event.
SELECT hex(s) FROM format(MySQLDump, 's String', $$SET @mode='';
CREATE TABLE t TABLE v;
SET sql_mode=@mode;
INSERT INTO t VALUES ('A\ZB');$$);

SELECT hex(s) FROM format(MySQLDump, 's String', $$SET @mode='';
CREATE TABLE t AS VALUES ROW(f());
SET sql_mode=@mode;
INSERT INTO t VALUES ('A\ZB');$$);

SELECT hex(s) FROM format(MySQLDump, 's String', $$SET @mode='';
CREATE EVENT e ON SCHEDULE EVERY IF((@mode:='NO_BACKSLASH_ESCAPES')='x', 1, 2) DAY DO SELECT 1;
SET sql_mode=@mode;
INSERT INTO t VALUES ('A\ZB');$$);

-- The user and the host of a `DEFINER` can be named as a keyword.
SELECT id, hex(s) FROM format(MySQLDump, 'id UInt8, s String', $$DELIMITER //
SET sql_mode='NO_BACKSLASH_ESCAPES'//
CREATE DEFINER=`view`@`localhost` PROCEDURE p1() BEGIN SELECT 1; SET sql_mode=''; END//
INSERT INTO t VALUES (1,'A\ZB')//
SET sql_mode=''//
CREATE DEFINER=root@a.view PROCEDURE p2() BEGIN SELECT 1; SET sql_mode='NO_BACKSLASH_ESCAPES'; END//
INSERT INTO t VALUES (2,'A\ZB')//$$) ORDER BY id;

-- The `mysql` client reads a delimiter in quotes or with a backslash, and keeps its first 15 characters.
SELECT id, hex(s) FROM format(MySQLDump, 'id UInt8, s String', $$DELIMITER '//'
SET sql_mode='NO_BACKSLASH_ESCAPES'//
INSERT INTO t VALUES (1,'A\ZB')//
DELIMITER "a b" c
SET sql_mode=''a b
INSERT INTO t VALUES (2,'A\ZB')a b
DELIMITER \|\|
SET sql_mode='NO_BACKSLASH_ESCAPES'||
INSERT INTO t VALUES (3,'A\ZB')||
DELIMITER 1234567890123456789
SET sql_mode='' 123456789012345
INSERT INTO t VALUES (4,'A\ZB') 123456789012345$$) ORDER BY id;

-- A command of the `mysql` client ends at the end of its line, and `\g` ends a statement.
SELECT id, hex(s) FROM format(MySQLDump, 'id UInt8, s String', $$USE db
SET sql_mode='NO_BACKSLASH_ESCAPES'\g
INSERT INTO t VALUES (1,'A\ZB');
\C utf8mb4
SET NAMES utf8mb4, sql_mode='';
INSERT INTO t VALUES (2,'A\ZB');
warnings
SET sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO t VALUES (3,'A\ZB');
SET sql_mode='';
resetconnection
INSERT INTO t VALUES (4,'A\ZB');$$) ORDER BY id;

-- A `CREATE` of something else than a table does not end the search for the first table.
SELECT id, hex(s) FROM format(MySQLDump, 'id Int32, s String', $$/* comment */ CREATE VIEW v AS SELECT 1;
CREATE DATABASE d;
INSERT INTO `t` VALUES (1,'A\ZB');
$$);

-- Schema inference reads the statements with the same sql_mode.
SELECT hex(c1) FROM format(MySQLDump, $$SET sql_mode='NO_BACKSLASH_ESCAPES';
SET @p='C:\';
INSERT INTO t VALUES ('A\ZB');$$);

-- The text of the `CREATE TABLE` keeps its escapes for the parser.
SELECT toTypeName(e) FROM format(MySQLDump, $$CREATE TABLE `t` (`e` enum('c\'d','e\\f') COMMENT 'it\'s; select');
INSERT INTO `t` VALUES ('e\\f');$$);

SELECT c1, hex(c2) FROM format(MySQLDump, $$INSERT INTO `t` VALUES (1,'A\ZB');
SET sql_mode='NO_BACKSLASH_ESCAPES';
INSERT INTO `other` VALUES ('C:\');
SET @p='C:\';
INSERT INTO `t` VALUES (2,'A\ZB');
$$) ORDER BY c1;
