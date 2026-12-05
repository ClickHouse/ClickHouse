-- `llmQuery` must not be stored in expressions that can run without the submitting user.
CREATE TABLE t_ttl (x String, d DateTime, y String DEFAULT (llmQuery('absent', x)).response TTL d + INTERVAL 1 DAY) ENGINE = MergeTree ORDER BY x; -- { serverError NOT_IMPLEMENTED }
CREATE TABLE t_projection (x String, PROJECTION p (SELECT (llmQuery('absent', x)).response AS y)) ENGINE = MergeTree ORDER BY x; -- { serverError NOT_IMPLEMENTED }

-- Foreground defaults remain valid; their background materialization is rejected.
CREATE TABLE t_default (x String, y String DEFAULT (llmQuery('absent', x)).status) ENGINE = MergeTree ORDER BY x;
ALTER TABLE t_default ADD COLUMN z String DEFAULT (llmQuery('absent', x)).response; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_default MODIFY COLUMN y TTL toDateTime('2100-01-01 00:00:00'); -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_default MATERIALIZE COLUMN y; -- { serverError NOT_IMPLEMENTED }
INSERT INTO t_default (x) VALUES ('foreground');
SELECT x, y FROM t_default;
DROP TABLE t_default;

CREATE TABLE t_mutation (x String, y String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_mutation VALUES ('a', 'unchanged');
ALTER TABLE t_mutation UPDATE y = (llmQuery('absent', x)).response WHERE 1 SETTINGS mutations_sync = 0, allow_nondeterministic_mutations = 1; -- { serverError NOT_IMPLEMENTED }
ALTER TABLE t_mutation DELETE WHERE (llmQuery('absent', x)).status = 'success' SETTINGS mutations_sync = 0, allow_nondeterministic_mutations = 1; -- { serverError NOT_IMPLEMENTED }
CREATE FUNCTION llm_background_05878 AS x -> (llmQuery('absent', x)).response;
ALTER TABLE t_mutation UPDATE y = llm_background_05878(x) WHERE 1 SETTINGS mutations_sync = 0, allow_nondeterministic_mutations = 1; -- { serverError NOT_IMPLEMENTED }
DROP FUNCTION llm_background_05878;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_mutation';
SELECT x, y FROM t_mutation;
DROP TABLE t_mutation;

-- `Buffer` flushes do not inherit a user. Reject them before configuration lookup or dispatch.
CREATE TABLE t_destination (x String, CONSTRAINT c CHECK (llmQuery('absent', x)).status = 'error') ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_buffer (x String) ENGINE = Buffer(currentDatabase(), t_destination, 1, 1, 1, 1, 1, 1, 1);
INSERT INTO t_buffer VALUES ('background'); -- { serverError ACCESS_DENIED }
SELECT count() FROM t_destination;
DROP TABLE t_buffer;
DROP TABLE t_destination;
