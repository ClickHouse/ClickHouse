-- Tags: no-replicated-database
-- Tag no-replicated-database: a `Replicated` database rejects columns that collide under `basic`, which the test adds

-- A detached `basic` part cannot be attached once the columns collide in its naming scheme: a mutation would write
-- them into it with that scheme.

DROP TABLE IF EXISTS t_naming_attach;

CREATE TABLE t_naming_attach (id UInt64, p UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'basic';

INSERT INTO t_naming_attach VALUES (1, 1);
ALTER TABLE t_naming_attach DETACH PARTITION 1;
ALTER TABLE t_naming_attach MODIFY SETTING substream_naming_version = 'namespaced';
ALTER TABLE t_naming_attach ADD COLUMN c Tuple(a Tuple(b UInt64), `a.b` UInt64);

ALTER TABLE t_naming_attach ATTACH PARTITION 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_naming_attach ATTACH PART '1_1_1_0'; -- { serverError BAD_ARGUMENTS }
SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_naming_attach';

-- Without the colliding column the part is attached and can be mutated.
ALTER TABLE t_naming_attach DROP COLUMN c;
ALTER TABLE t_naming_attach ADD COLUMN c Tuple(a Tuple(b UInt64), d UInt64);
ALTER TABLE t_naming_attach ATTACH PARTITION 1;
ALTER TABLE t_naming_attach UPDATE c = tuple(tuple(42), 73) WHERE 1 SETTINGS mutations_sync = 2;
SELECT * FROM t_naming_attach;

DROP TABLE t_naming_attach;
