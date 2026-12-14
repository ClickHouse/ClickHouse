-- `Merge` with `table_to_write` `auto` writes into the matched table with the greatest name,
-- also when a name needs quoting: the order must not depend on the quoting characters.

DROP TABLE IF EXISTS aaa;
DROP TABLE IF EXISTS `zzz-latest`;
DROP TABLE IF EXISTS m;

CREATE TABLE aaa (a UInt64) ENGINE = Memory;
CREATE TABLE `zzz-latest` (a UInt64) ENGINE = Memory;
CREATE TABLE m (a UInt64) ENGINE = Merge(currentDatabase(), '^(aaa|zzz-latest)$', auto);

INSERT INTO m VALUES (42);

SELECT count() FROM aaa;
SELECT count() FROM `zzz-latest`;

DROP TABLE m;
DROP TABLE aaa;
DROP TABLE `zzz-latest`;
