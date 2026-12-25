-- An `ALIAS` used by a `DEFAULT` or `MATERIALIZED` expression is expanded on insert, where a name of an `EPHEMERAL` column
-- means this column, while on read it means the stored subcolumn of the same name. `RENAME COLUMN` of the `EPHEMERAL`
-- column cannot keep both meanings and is refused, and `DROP COLUMN` of it is refused because the insert depends on it.

DROP TABLE IF EXISTS eph_alias_insert;

CREATE TABLE eph_alias_insert
(
    id UInt8,
    a Tuple(x UInt64, y UInt64),
    `a.x` UInt64 EPHEMERAL 9,
    z UInt64 ALIAS `a.x`,
    w UInt64 ALIAS z + 1,
    d UInt64 DEFAULT z,
    m UInt64 MATERIALIZED w
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO eph_alias_insert (id, a) VALUES (1, (3, 1));
ALTER TABLE eph_alias_insert RENAME COLUMN `a.x` TO `a.y`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE eph_alias_insert DROP COLUMN `a.x`; -- { serverError ILLEGAL_COLUMN }
INSERT INTO eph_alias_insert (id, a) VALUES (2, (3, 1));
SELECT id, z, w, d, m FROM eph_alias_insert ORDER BY id;

-- Only through the `MATERIALIZED` column.
ALTER TABLE eph_alias_insert MODIFY COLUMN d UInt64 DEFAULT 0;
ALTER TABLE eph_alias_insert RENAME COLUMN `a.x` TO `a.y`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE eph_alias_insert DROP COLUMN `a.x`; -- { serverError ILLEGAL_COLUMN }

-- No expression evaluated on insert uses the `ALIAS` columns: the rename keeps the `ALIAS` reading the subcolumn.
ALTER TABLE eph_alias_insert MODIFY COLUMN m UInt64 MATERIALIZED 0;
ALTER TABLE eph_alias_insert RENAME COLUMN `a.x` TO `a.y`;
INSERT INTO eph_alias_insert (id, a) VALUES (3, (3, 1));
SELECT id, z, w FROM eph_alias_insert ORDER BY id;
SELECT name, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'eph_alias_insert' ORDER BY position;
DROP TABLE eph_alias_insert;

-- Without a subcolumn of the same name, the `ALIAS` can only mean the `EPHEMERAL` column: it is renamed with it.
DROP TABLE IF EXISTS eph_alias_plain;
CREATE TABLE eph_alias_plain (id UInt8, k UInt8, e UInt64 EPHEMERAL 9, z UInt64 ALIAS e, d UInt64 DEFAULT z) ENGINE = MergeTree ORDER BY id;
ALTER TABLE eph_alias_plain DROP COLUMN k;
ALTER TABLE eph_alias_plain DROP COLUMN e; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE eph_alias_plain RENAME COLUMN e TO f;
INSERT INTO eph_alias_plain (id, f) VALUES (1, 5);
INSERT INTO eph_alias_plain (id) VALUES (2);
SELECT id, d FROM eph_alias_plain ORDER BY id;
SELECT name, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'eph_alias_plain' ORDER BY position;
DROP TABLE eph_alias_plain;
