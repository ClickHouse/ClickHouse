-- Tags: shard

-- Both sets store Dynamic values, but only the Nullable probe retains NULL.
-- A serialized query must preserve both sets regardless of predicate order.
SET serialize_query_plan = 1, transform_null_in = 1, prefer_localhost_replica = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS dynamic_string_set_identity;
CREATE TABLE dynamic_string_set_identity (s String, n Nullable(String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO dynamic_string_set_identity VALUES ('ab', NULL);

WITH CAST(toFixedString('ab', 2) AS Dynamic) AS x
SELECT count() FROM remote('127.0.0.1', currentDatabase(), dynamic_string_set_identity)
WHERE s IN (x, NULL) AND n IN (x, NULL);

WITH CAST(toFixedString('ab', 2) AS Dynamic) AS x
SELECT count() FROM remote('127.0.0.1', currentDatabase(), dynamic_string_set_identity)
WHERE n IN (x, NULL) AND s IN (x, NULL);

DROP TABLE dynamic_string_set_identity;
