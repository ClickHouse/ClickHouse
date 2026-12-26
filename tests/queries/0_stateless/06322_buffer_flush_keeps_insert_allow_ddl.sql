-- A Buffer flush keeps `allow_ddl = 0` of the INSERT that wrote the rows.
-- `dst.ddl` is not a column of the Buffer tables, so its DEFAULT is evaluated in the flush context.

DROP TABLE IF EXISTS nested;
DROP TABLE IF EXISTS immediate;
DROP TABLE IF EXISTS held;
DROP TABLE IF EXISTS dst;

CREATE TABLE dst (id UInt8, ddl UInt8 DEFAULT getSetting('allow_ddl')) ENGINE = Memory;
-- With max_bytes = 0 every block is written through at once; `held` keeps rows until OPTIMIZE.
CREATE TABLE immediate (id UInt8) ENGINE = Buffer(currentDatabase(), dst, 1, 100, 1000, 100, 1000, 0, 0);
CREATE TABLE held (id UInt8) ENGINE = Buffer(currentDatabase(), dst, 1, 10000, 20000, 10000, 20000, 10000000, 20000000);
CREATE TABLE nested (id UInt8) ENGINE = Buffer(currentDatabase(), immediate, 1, 100, 1000, 100, 1000, 0, 0);

INSERT INTO immediate SETTINGS async_insert = 0 VALUES (0);
INSERT INTO immediate SETTINGS async_insert = 0, allow_ddl = 0 VALUES (1);
INSERT INTO held SETTINGS async_insert = 0, allow_ddl = 0 VALUES (2);
OPTIMIZE TABLE held;

-- An unrestricted batch, then a restricted insert of the same user: not flushed together.
INSERT INTO held SETTINGS async_insert = 0 VALUES (3);
INSERT INTO held SETTINGS async_insert = 0, allow_ddl = 0 VALUES (4);
OPTIMIZE TABLE held;

INSERT INTO nested SETTINGS async_insert = 0, allow_ddl = 0 VALUES (5);

SELECT id, ddl FROM dst ORDER BY id;

DROP TABLE nested;
DROP TABLE immediate;
DROP TABLE held;
DROP TABLE dst;
