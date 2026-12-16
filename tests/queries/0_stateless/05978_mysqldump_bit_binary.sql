-- mysqldump writes BIT values as the bytes of a big-endian number.

SELECT toTypeName(b), toTypeName(n), b, if(n IS NULL, 'NULL', toString(n)) FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(8) NOT NULL, `n` BIT(8) DEFAULT NULL);
INSERT INTO `t` VALUES (_binary 'A',NULL);
$$);

SELECT b FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(8) NOT NULL);
INSERT INTO `t` VALUES ('A');
$$);

SELECT b, n FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(16) NOT NULL, `n` BIT(64) DEFAULT NULL);
INSERT INTO `t` VALUES (_binary 'AB',_binary '\0\0\0\0\0\0\0\n'),(65,_binary '\0');
$$) ORDER BY b;

SELECT b FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(8) NOT NULL);
INSERT INTO `t` VALUES (_binary 'ABCDEFGHI');
$$); -- { serverError INCORRECT_DATA }

SELECT b, n FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(8) NOT NULL, `n` BIT(64) NOT NULL);
INSERT INTO `t` VALUES (_binary '\Z',_binary '\0\0\0\0\0\0\0\Z');
$$);

SELECT hex(b) FROM format(MySQLDump, 'b String', $$CREATE TABLE `t` (`b` BIT(8) NOT NULL);
INSERT INTO `t` VALUES (_binary 'A');
$$);

SELECT B FROM format(MySQLDump, 'B UInt64', $$CREATE TABLE `t` (`b` BIT(8) NOT NULL);
INSERT INTO `t` (`B`) VALUES (_binary 'A');
$$);

SELECT `Ä` FROM format(MySQLDump, '`Ä` UInt64', $$CREATE TABLE `t` (`ä` BIT(8) NOT NULL);
INSERT INTO `t` (`Ä`) VALUES (_binary 'A');
$$);

SELECT b FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(64) NOT NULL);
INSERT INTO `t` VALUES (_binary 'ABCDEFGHIJKLMNOPQRSTUVWXYZABCDEFGHIJKLMNOPQRSTUVWXYZ');
$$); -- { serverError INCORRECT_DATA }

-- An unknown escape in a BIT value is the character itself, as in MySQL.
SELECT b FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(8) NOT NULL);
INSERT INTO `t` VALUES (_binary '\N'),(_binary '\q'),(_binary '\Z');
$$);

SELECT b FROM format(MySQLDump, $$CREATE TABLE `t` (`b` BIT(64) NOT NULL);
INSERT INTO `t` VALUES (_binary '1234567\q');
$$);
