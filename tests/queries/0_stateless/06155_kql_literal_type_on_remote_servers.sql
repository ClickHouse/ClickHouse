-- An integer literal of the Kusto dialect is signed, so the literal `5` is a non-negative `Int64` and the constant is `Int8`.
-- The query that another server gets had the plain `5` in it, which is `UInt8` there, so an expression with
-- the constant inside had one name on the initiator and another name on the other server:
-- "Not found column countIf(toBool(greater(__table1.v, 5000_Int16))) in block".

DROP TABLE IF EXISTS kql_remote;
DROP TABLE IF EXISTS kql_remote_dist;
CREATE TABLE kql_remote (k UInt32, s String, v Nullable(Int32)) ENGINE = MergeTree ORDER BY k;
INSERT INTO kql_remote SELECT number % 100, toString(number), if(number % 3 = 0, NULL, number) FROM numbers(10000);
CREATE TABLE kql_remote_dist AS kql_remote ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), kql_remote);

-- The test is about the query that is sent as a text, and every shard has to get it.
SET serialize_query_plan = 0;
SET prefer_localhost_replica = 0;

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

print '-- a Distributed table --';
kql_remote_dist | summarize matched = countif(v > 5000), total = count();
kql_remote_dist | summarize c = count() by big = (v > 5000) | sort by big asc;
kql_remote_dist | where k == 5 and s == '5' | project same = (k == 5), other = (k != 5 or s == '6'), plus = k + 5, minus = k - 300, negative = k * -100000;

SET dialect = 'clickhouse';

-- No rows are read by the initiator: all of them come from the other replicas.
SET enable_parallel_replicas = 1, max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost', parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_local_plan = 0;

SET dialect = 'kusto';

print '-- parallel replicas --';
kql_remote | summarize matched = countif(v > 5000), total = count();
kql_remote | where k == 5 | summarize matched = countif(v > 5000), missing = countif(isnull(v)) by big = (v > 5000) | sort by big asc;
kql_remote | where k == 5 and s == '5' | project same = (k == 5), other = (k != 5 or s == '6'), plus = k + 5, minus = k - 300, negative = k * -100000;

SET dialect = 'clickhouse';
DROP TABLE kql_remote_dist;
DROP TABLE kql_remote;
