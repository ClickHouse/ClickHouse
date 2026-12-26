-- A subcolumn of a `Map` column missing in a source of `Merge` is extracted from the filled `Map`,
-- not from an `EPHEMERAL` column that has a subcolumn with the same name.

DROP TABLE IF EXISTS eph_union;
DROP TABLE IF EXISTS eph_child;

CREATE TABLE eph_child (id UInt8) ENGINE = Memory;
INSERT INTO eph_child VALUES (1);

CREATE TABLE eph_union
(
    id UInt8,
    a Map(String, UInt64),
    `a.key_x` Tuple(y UInt64) EPHEMERAL
)
ENGINE = Merge(currentDatabase(), '^eph_child$');

SELECT id, `a.key_x.y` FROM eph_union;
SELECT id, getSubcolumn(a, 'key_x.y') FROM eph_union;

DROP TABLE eph_union;
DROP TABLE eph_child;
