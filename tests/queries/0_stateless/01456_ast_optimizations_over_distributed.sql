-- Tags: distributed

SET optimize_injective_functions_inside_uniq = 1;
SET optimize_arithmetic_operations_in_aggregate_functions = 1;
SET optimize_if_transform_strings_to_enum = 1;

SELECT uniq(bitNot(number)) FROM numbers(1);
SELECT sum(number + 1) FROM numbers(1);
SELECT transform(number, [1, 2], ['google', 'censor.net'], 'other') FROM numbers(1);
SELECT number > 0 ? 'censor.net' : 'google' FROM numbers(1);


DROP TABLE IF EXISTS local_table;
DROP TABLE IF EXISTS dist;

CREATE TABLE local_table (number UInt64) ENGINE = Memory;
CREATE TABLE dist AS local_table ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), local_table);

INSERT INTO local_table SELECT number FROM numbers(1);

SELECT uniq(bitNot(number)) FROM dist;
SELECT sum(number + 1) FROM dist;
SELECT transform(number, [1, 2], ['google', 'censor.net'], 'other') FROM dist;
SELECT number > 0 ? 'censor.net' : 'google' FROM dist;

DROP TABLE local_table;
DROP TABLE dist;

DROP TABLE IF EXISTS local_sum_types;
DROP TABLE IF EXISTS dist_sum_types;

CREATE TABLE local_sum_types (i Int64, f Float64) ENGINE = Memory;
CREATE TABLE dist_sum_types AS local_sum_types ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), local_sum_types);

INSERT INTO local_sum_types VALUES (9223372036854775807, 0), (9223372036854775807, 0);

SELECT sum(i + 1.), sum(f + 9223372036854775808) FROM dist_sum_types;
SELECT sum(i + 1.), sum(f + 9223372036854775808) FROM dist_sum_types SETTINGS distributed_group_by_no_merge = 1;

DROP TABLE local_sum_types;
DROP TABLE dist_sum_types;
