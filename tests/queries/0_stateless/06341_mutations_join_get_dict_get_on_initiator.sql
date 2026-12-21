-- `joinGet` and the dictionary functions with constant arguments are evaluated on the initiator
-- with `mutations_execute_nondeterministic_on_initiator = 1`, so later changes of the `Join` table
-- or of the dictionary do not change what the mutation writes.

DROP TABLE IF EXISTS t_06341;
DROP TABLE IF EXISTS r_06341;
DROP DICTIONARY IF EXISTS d_06341;
DROP TABLE IF EXISTS src_06341;
DROP TABLE IF EXISTS j_06341;

SET mutations_execute_nondeterministic_on_initiator = 1;
SET allow_nondeterministic_mutations = 0;

CREATE TABLE j_06341 (k UInt64, val UInt64) ENGINE = Join(ANY, LEFT, k);
INSERT INTO j_06341 VALUES (1, 7);

CREATE TABLE src_06341 (k UInt64, val UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src_06341 VALUES (1, 7);
CREATE DICTIONARY d_06341 (k UInt64, val UInt64) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src_06341')) LIFETIME(0) LAYOUT(FLAT());

CREATE TABLE t_06341 (k UInt64, val UInt64, val2 UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_06341 VALUES (1, 0, 0), (2, 0, 0);
SYSTEM STOP MERGES t_06341;

ALTER TABLE t_06341 UPDATE val = joinGet('j_06341', 'val', toUInt64(1)) WHERE 1;
ALTER TABLE t_06341 UPDATE val2 = dictGet('d_06341', 'val', toUInt64(1)) WHERE 1;
ALTER TABLE t_06341 DELETE WHERE k = 2 AND dictHas('d_06341', toUInt64(1));

SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 't_06341' ORDER BY mutation_id;

SELECT 'on fly', k, val, val2 FROM t_06341 ORDER BY k SETTINGS apply_mutations_on_fly = 1;

TRUNCATE TABLE j_06341;
INSERT INTO j_06341 VALUES (1, 9);
TRUNCATE TABLE src_06341;
INSERT INTO src_06341 VALUES (3, 9);
SYSTEM RELOAD DICTIONARY d_06341;

SYSTEM START MERGES t_06341;
ALTER TABLE t_06341 UPDATE val = val WHERE 1 SETTINGS mutations_sync = 2;

SELECT 'merged', k, val, val2 FROM t_06341 ORDER BY k;

-- Replicated tables accept such mutations, because they are deterministic after the rewrite.
CREATE TABLE r_06341 (k UInt64, val UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/06341_r', '1') ORDER BY k;
INSERT INTO r_06341 VALUES (1, 0);
ALTER TABLE r_06341 UPDATE val = joinGet('j_06341', 'val', toUInt64(1)) + dictGet('d_06341', 'val', toUInt64(3)) WHERE 1 SETTINGS mutations_sync = 2;
SELECT 'replicated', k, val FROM r_06341;

DROP TABLE r_06341;
DROP TABLE t_06341;
DROP DICTIONARY d_06341;
DROP TABLE src_06341;
DROP TABLE j_06341;
