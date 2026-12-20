-- Tags: no-parallel
-- no-parallel: the `QUERY` resource is a singleton shared by the whole server

-- The secondary queries of a query on the same server share its only query slot instead of waiting for another one.

DROP WORKLOAD IF EXISTS w_06321;
DROP RESOURCE IF EXISTS r_06321;
CREATE RESOURCE r_06321 (QUERY);
CREATE WORKLOAD w_06321 SETTINGS max_concurrent_queries = 1;

SET workload = 'w_06321', prefer_localhost_replica = 0, workload_admission_timeout_ms = 10000;

SELECT dummy FROM remote('127.0.0.1', system.one);
SELECT count() FROM remote('127.0.0.{1,2}', system.one);
SELECT dummy FROM remote('127.0.0.1', remote('127.0.0.2', system.one));

DROP WORKLOAD w_06321;
DROP RESOURCE r_06321;
