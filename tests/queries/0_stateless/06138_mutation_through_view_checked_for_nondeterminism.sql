-- Tags: zookeeper, no-shared-merge-tree
-- Tag zookeeper: the tables use `ReplicatedMergeTree`.
-- Tag no-shared-merge-tree: only `ReplicatedMergeTree` rejects nondeterministic mutations without `allow_nondeterministic_mutations`.

-- Tests that a nondeterministic mutation addressed to a materialized view or an Alias table is refused like the same
-- mutation on the ReplicatedMergeTree table that runs it, and runs with allow_nondeterministic_mutations = 1.

DROP TABLE IF EXISTS rep_alias;
DROP TABLE IF EXISTS rep;
DROP TABLE IF EXISTS mv_rep;
DROP TABLE IF EXISTS src;

CREATE TABLE src (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv_rep ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/mv_rep', 'r1') ORDER BY id AS SELECT id, v FROM src;
INSERT INTO src VALUES (1, 10);

CREATE TABLE rep (id UInt64, v UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/rep', 'r1') ORDER BY id;
CREATE TABLE rep_alias ENGINE = Alias(rep);
INSERT INTO rep VALUES (1, 10);

ALTER TABLE mv_rep UPDATE v = v + 1 WHERE rand() >= 0 SETTINGS alter_update_mode = 'heavy', allow_nondeterministic_mutations = 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE rep_alias UPDATE v = v + 1 WHERE rand() >= 0 SETTINGS alter_update_mode = 'heavy', allow_nondeterministic_mutations = 0; -- { serverError BAD_ARGUMENTS }

-- Idempotent: each replica of a Replicated database queues its own copy of a mutation addressed to a materialized view.
ALTER TABLE mv_rep UPDATE v = 11 WHERE rand() >= 0 SETTINGS alter_update_mode = 'heavy', allow_nondeterministic_mutations = 1, mutations_sync = 2;
ALTER TABLE rep_alias UPDATE v = v + 1 WHERE rand() >= 0 SETTINGS alter_update_mode = 'heavy', allow_nondeterministic_mutations = 1, mutations_sync = 2;
SELECT id, v FROM mv_rep;
SELECT id, v FROM rep_alias;

DROP TABLE rep_alias;
DROP TABLE rep;
DROP TABLE mv_rep;
DROP TABLE src;
