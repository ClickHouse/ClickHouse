-- A nullable GEOMETRY column falls back to Nullable(String), because Geometry cannot be inside Nullable.

SELECT toTypeName(g), isNull(g) FROM format(MySQLDump, $$CREATE TABLE `t` (`g` GEOMETRY DEFAULT NULL);
INSERT INTO `t` VALUES (NULL);
$$);

SELECT hex(g), toTypeName(g) FROM format(MySQLDump, $$CREATE TABLE `t` (`id` INT NOT NULL, `g` GEOMETRY);
INSERT INTO `t` VALUES (1,_binary '\0\0\0\0abc'),(2,NULL);
$$) ORDER BY id;

SELECT hex(g) FROM format(MySQLDump, 'g Nullable(String)', $$CREATE TABLE `t` (`g` GEOMETRY DEFAULT NULL);
INSERT INTO `t` VALUES (_binary 'abc');
$$);

DESCRIBE format(MySQLDump, $$CREATE TABLE `t` (`g` GEOMETRY NOT NULL);
INSERT INTO `t` VALUES (_binary 'abc');
$$) SETTINGS describe_compact_output = 1;
