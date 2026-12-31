-- Tags: zookeeper
-- A merge that runs before the mutation of `MODIFY COLUMN` from `UInt8` to `Bool` writes the old values under the new type.
-- The mutation still has to convert them, and to rebuild what is computed from or copied from the column.

CREATE TABLE flags (id UInt32, active UInt8, a Array(UInt8), other UInt8 DEFAULT 0,
    INDEX ix active TYPE set(0) GRANULARITY 1, INDEX ie toString(active) TYPE set(0) GRANULARITY 1,
    PROJECTION p (SELECT id, active ORDER BY id))
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/flags', '1') ORDER BY tuple()
SETTINGS index_granularity = 1, max_replicated_mutations_in_queue = 0;

INSERT INTO flags (id, active, a) VALUES (1, 0, [0]), (2, 2, [2]);
INSERT INTO flags (id, active, a) VALUES (3, 255, [255, 0]);
ALTER TABLE flags MODIFY COLUMN active Bool, MODIFY COLUMN a Array(Bool) SETTINGS alter_sync = 0;
SYSTEM SYNC REPLICA flags;
OPTIMIZE TABLE flags FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT 'merged', count(), any(type) FROM system.parts_columns WHERE database = currentDatabase() AND table = 'flags' AND active AND column = 'active';
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'flags' AND NOT is_done;
SELECT groupArray(toUInt8(active)), groupArray(arrayMap(x -> toUInt8(x), a)) FROM (SELECT active, a FROM flags ORDER BY id) SETTINGS optimize_use_projections = 0;

ALTER TABLE flags MODIFY SETTING max_replicated_mutations_in_queue = 16;
ALTER TABLE flags UPDATE other = 1 WHERE 1 SETTINGS mutations_sync = 2;

SELECT 'mutated';
SELECT groupArray(toUInt8(active)), groupArray(arrayMap(x -> toUInt8(x), a)) FROM (SELECT active, a FROM flags ORDER BY id) SETTINGS optimize_use_projections = 0;
SELECT groupArray(toUInt8(active)) FROM (SELECT active FROM flags WHERE id > 1 ORDER BY id) SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT count() FROM flags WHERE active = true;
SELECT count() FROM flags WHERE toString(active) = 'true';
CHECK TABLE flags SETTINGS check_query_single_value_result = 1;

DROP TABLE flags;
