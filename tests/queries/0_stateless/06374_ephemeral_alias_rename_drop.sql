-- An `ALIAS` is evaluated on read, where a name of an `EPHEMERAL` column means the stored subcolumn of the same name.
-- `RENAME COLUMN` of the `EPHEMERAL` column does not change the `ALIAS`, and `DROP COLUMN` of the stored column is refused.

DROP TABLE IF EXISTS eph_alias_ddl;

CREATE TABLE eph_alias_ddl
(
    id UInt8,
    a Tuple(x UInt64, y UInt64),
    `a.x` UInt64 EPHEMERAL 9,
    z UInt64 ALIAS `a.x`,
    d UInt64 DEFAULT `a.x` + 100
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO eph_alias_ddl (id, a, `a.x`) VALUES (1, (3, 1), 5);
SELECT z, d FROM eph_alias_ddl;

ALTER TABLE eph_alias_ddl DROP COLUMN a; -- { serverError ILLEGAL_COLUMN }

ALTER TABLE eph_alias_ddl RENAME COLUMN `a.x` TO `a.y`;
SELECT z, d FROM eph_alias_ddl;
SELECT name, default_kind, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 'eph_alias_ddl' ORDER BY position;

-- The `DEFAULT` depends on the `EPHEMERAL` column, the `ALIAS` does not.
ALTER TABLE eph_alias_ddl DROP COLUMN `a.y`; -- { serverError ILLEGAL_COLUMN }
ALTER TABLE eph_alias_ddl MODIFY COLUMN d UInt64 DEFAULT 0;
ALTER TABLE eph_alias_ddl DROP COLUMN `a.y`;
SELECT z, d FROM eph_alias_ddl;

DROP TABLE eph_alias_ddl;
