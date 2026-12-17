-- The step descriptions in `system.processors_profile_log` follow the rules of `system.query_log.query_plan`: a query
-- in which a masking rule matches, or with secret arguments, stores none, and the others are masked.
-- The rules in `tests/config/config.d/query_masking_rules.xml` replace `TOPSECRET.TOPSECRET` with `[hidden]`. With
-- parallel replicas, the step that reads from the replicas describes itself with the query or the plan sent to them.

DROP TABLE IF EXISTS t_masked;
CREATE TABLE t_masked (id UInt32, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_masked VALUES (1, 'a'), (2, 'b');

SET enable_parallel_replicas = 1, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
    parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 1,
    automatic_parallel_replicas_mode = 0, log_processors_profiles = 1;

-- A rule matches the query: no descriptions.
SELECT count() FROM t_masked WHERE s != 'find_me_TOPSECRET=TOPSECRET'
SETTINGS parallel_replicas_plan_based = 0, log_comment = '06253_declined_rule' FORMAT Null;

-- Secret arguments: no descriptions.
SELECT sipHash64Keyed((toUInt64(1234567890123), toUInt64(9876543210987)), s) FROM t_masked
SETTINGS parallel_replicas_plan_based = 0, log_comment = '06253_declined_secret' FORMAT Null;

-- No rule matches the query, but the folded value the replicas get does: it is masked.
SELECT count() FROM t_masked WHERE s != concat('find_me_TOPSECRET', '=TOPSECRET')
SETTINGS parallel_replicas_plan_based = 0, log_comment = '06253_masked_query_based' FORMAT Null;

-- No rule matches and nothing is secret, but the query holds a URL with credentials: they are masked.
SELECT count() FROM t_masked WHERE s != 'https://alice:qwerty06253@example.com/'
SETTINGS parallel_replicas_plan_based = 0, log_comment = '06253_masked_url' FORMAT Null;

-- The description is cut inside the password of such a URL: it is masked before the cut.
SELECT count() FROM t_masked WHERE s != 'https://alice:qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253qwerty06253@example.com/'
SETTINGS parallel_replicas_plan_based = 0, query_plan_max_step_description_length = 234, log_comment = '06253_masked_cut_url' FORMAT Null;

SYSTEM FLUSH LOGS query_log, processors_profile_log;

SELECT
    q.log_comment,
    -- Parallel replicas were used, and the step that reads from the replicas is logged.
    any(q.ProfileEvents['ParallelReplicasQueryCount'] > 0),
    countIf(p.plan_step_name IN ('ReadFromRemoteParallelReplicas', 'ReadFromParallelReplicas')) > 0,
    -- The query has step descriptions...
    countIf(p.plan_step_description != '') > 0,
    -- ...with the value in its masked form...
    countIf(position(p.plan_step_description, 'find_me_[hidden]') > 0 OR position(p.plan_step_description, 'https://[HIDDEN]@example.com/') > 0) > 0,
    -- ...and no row of the query holds a secret.
    countIf(position(p.plan_step_description, 'TOPSECRET=TOPSECRET') > 0 OR position(p.plan_step_description, '1234567890123') > 0 OR position(p.plan_step_description, 'qwerty06253') > 0)
FROM system.query_log AS q
INNER JOIN system.processors_profile_log AS p ON p.initial_query_id = q.query_id
WHERE q.current_database = currentDatabase() AND q.event_date >= yesterday() AND q.event_time >= now() - INTERVAL 10 MINUTE
    AND q.type = 'QueryFinish' AND q.is_initial_query
    AND q.log_comment IN ('06253_declined_rule', '06253_declined_secret', '06253_masked_cut_url', '06253_masked_query_based', '06253_masked_url')
    AND p.event_date >= yesterday() AND p.event_time >= now() - INTERVAL 10 MINUTE
GROUP BY q.log_comment
ORDER BY q.log_comment
SETTINGS enable_parallel_replicas = 0;

DROP TABLE t_masked;
