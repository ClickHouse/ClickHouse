-- `CLEAR COLUMN` together with `MODIFY COLUMN` that changes the default: the cleared rows keep the previous default,
-- and the dependent `MATERIALIZED` columns, column `TTL` and projections are recomputed from it.

SET alter_sync = 2, mutations_sync = 2, freeze_column_defaults_on_alter = 1;

DROP TABLE IF EXISTS t_frozen_clear_ttl;
CREATE TABLE t_frozen_clear_ttl
(
    id UInt8,
    y DateTime DEFAULT toDateTime('2100-01-01', 'UTC'),
    z UInt32 MATERIALIZED toYear(y),
    q String TTL y
) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_clear_ttl (id, y, q) VALUES (1, toDateTime('2100-01-01', 'UTC'), 'keep');
ALTER TABLE t_frozen_clear_ttl CLEAR COLUMN y, MODIFY COLUMN y DEFAULT toDateTime('2000-01-01', 'UTC');
SELECT id, toTimeZone(y, 'UTC'), z, q FROM t_frozen_clear_ttl;
INSERT INTO t_frozen_clear_ttl (id, q) VALUES (2, 'expired');
OPTIMIZE TABLE t_frozen_clear_ttl FINAL;
SELECT id, toTimeZone(y, 'UTC'), z, q FROM t_frozen_clear_ttl ORDER BY id;
DROP TABLE t_frozen_clear_ttl;

DROP TABLE IF EXISTS t_frozen_clear_projection;
CREATE TABLE t_frozen_clear_projection
(
    id UInt8,
    y UInt32 DEFAULT 5,
    z UInt32 MATERIALIZED y + 1,
    PROJECTION p (SELECT y, id ORDER BY y)
) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_frozen_clear_projection (id, y) VALUES (1, 5);
ALTER TABLE t_frozen_clear_projection CLEAR COLUMN y, MODIFY COLUMN y DEFAULT 6;
SELECT id, y, z FROM t_frozen_clear_projection;
SELECT y FROM t_frozen_clear_projection WHERE y >= 0 SETTINGS force_optimize_projection = 1, optimize_use_projections = 1;
SELECT y FROM t_frozen_clear_projection WHERE y >= 0 SETTINGS optimize_use_projections = 0;
DROP TABLE t_frozen_clear_projection;
