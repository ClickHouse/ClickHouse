-- Index analysis for `IN` must take every nonzero byte of a stored `Bool` for `true`, as reading the rows does.

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS pk;
DROP TABLE IF EXISTS pk_nullable;
DROP TABLE IF EXISTS pk_tuple;
DROP TABLE IF EXISTS pk_string;
DROP TABLE IF EXISTS pk_number;
DROP TABLE IF EXISTS pk_hash;
DROP TABLE IF EXISTS part;
DROP TABLE IF EXISTS skip;
DROP TABLE IF EXISTS pk_time;

CREATE TABLE src (b Bool) ENGINE = Memory;
INSERT INTO src SELECT reinterpret(toUInt8(number), 'Bool') FROM numbers(4);

CREATE TABLE pk (b Bool, x UInt8) ENGINE = MergeTree ORDER BY (b, x) SETTINGS index_granularity = 1;
INSERT INTO pk SELECT b, 1 FROM src;

SELECT 'primary key';
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (SELECT anySimpleState(true)) SETTINGS use_primary_key = 0;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (SELECT anySimpleState(true)) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (SELECT true) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (true) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (1) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (false) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b NOT IN (SELECT true) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b NOT IN (SELECT false) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE b IN (SELECT b FROM src WHERE toUInt8(b) = 2) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE (b, x) IN (SELECT true, 1) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE (b, x) IN (SELECT (true, 1));
SELECT arraySort(groupArray(toUInt8(b))) FROM pk WHERE (b, x) NOT IN (SELECT true, 1) SETTINGS force_primary_key = 1;
SELECT count() FROM pk WHERE b IN (SELECT true);
SELECT count() FROM pk WHERE b NOT IN (SELECT true);
-- The granules without `false` are pruned: at least two of the four, whatever the direction of the key.
SELECT count() FROM (EXPLAIN indexes = 1 SELECT * FROM pk WHERE b IN (SELECT false) SETTINGS use_primary_key = 1, use_query_condition_cache = 0, enable_parallel_replicas = 0) WHERE match(explain, 'Granules: [12]/4');

SELECT 'Nullable';
CREATE TABLE pk_nullable (b Nullable(Bool)) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1, allow_nullable_key = 1;
INSERT INTO pk_nullable SELECT toNullable(b) FROM src;
INSERT INTO pk_nullable VALUES (NULL);
SELECT arraySort(groupArray(toUInt8(b))) FROM pk_nullable WHERE b IN (SELECT true);
SELECT arraySort(groupArray(toUInt8(b))) FROM pk_nullable WHERE b NOT IN (SELECT true);
SELECT count() FROM pk_nullable WHERE b IN (SELECT true);
SELECT count() FROM pk_nullable WHERE b NOT IN (SELECT true);

SELECT 'tuple key column';
CREATE TABLE pk_tuple (t Tuple(Bool, UInt8)) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 1;
INSERT INTO pk_tuple SELECT (b, 1) FROM src;
SELECT arraySort(groupArray(toUInt8(t.1))) FROM pk_tuple WHERE t IN (SELECT (true, 1));
SELECT arraySort(groupArray(toUInt8(t.1))) FROM pk_tuple WHERE t NOT IN (SELECT (true, 1));

SELECT 'function of the key';
CREATE TABLE pk_string (b Bool) ENGINE = MergeTree ORDER BY toString(b) SETTINGS index_granularity = 1;
CREATE TABLE pk_number (b Bool) ENGINE = MergeTree ORDER BY toString(toUInt8(b)) SETTINGS index_granularity = 1;
CREATE TABLE pk_hash (b Bool, x UInt8) ENGINE = MergeTree ORDER BY cityHash64((b, x)) SETTINGS index_granularity = 1;
INSERT INTO pk_string SELECT b FROM src;
INSERT INTO pk_number SELECT b FROM src;
INSERT INTO pk_hash SELECT b, 1 FROM src;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk_string WHERE b IN (SELECT true) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt8(b))) FROM pk_number WHERE b IN (SELECT true);
SELECT arraySort(groupArray(toUInt8(b))) FROM pk_hash WHERE (b, x) IN (SELECT true, 1);
SELECT arraySort(groupArray(toUInt8(b))) FROM pk_hash WHERE (b, x) IN (SELECT (true, 1));

SELECT 'partition key';
CREATE TABLE part (b Bool) ENGINE = MergeTree PARTITION BY b ORDER BY tuple();
INSERT INTO part SELECT b FROM src;
SELECT arraySort(groupArray(toUInt8(b))) FROM part WHERE b IN (SELECT true) SETTINGS force_index_by_date = 1;
SELECT count() FROM part WHERE b IN (SELECT true);
SELECT count() FROM part WHERE b NOT IN (SELECT true);

SELECT 'skip indexes';
CREATE TABLE skip
(
    b1 Bool, b2 Bool, a Array(Bool), m Map(String, Bool),
    INDEX i_minmax b1 TYPE minmax GRANULARITY 1,
    INDEX i_bloom b2 TYPE bloom_filter GRANULARITY 1,
    INDEX i_array a TYPE bloom_filter GRANULARITY 1,
    INDEX i_map mapValues(m) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO skip SELECT b, b, [b], map('k', b) FROM src;
SELECT arraySort(groupArray(toUInt8(b1))) FROM skip WHERE b1 IN (SELECT true) SETTINGS force_data_skipping_indices = 'i_minmax';
SELECT arraySort(groupArray(toUInt8(b2))) FROM skip WHERE b2 IN (SELECT true);
SELECT arraySort(groupArray(toUInt8(b2))) FROM skip WHERE (b2, 1) IN (SELECT (true, 1));
SELECT arraySort(groupArray(toUInt8(b2))) FROM skip WHERE arrayJoin(a) IN (SELECT true);
SELECT arraySort(groupArray(toUInt8(b2))) FROM skip WHERE m['k'] IN (SELECT true);
-- With `transform_null_in = 1` a `Bool` is compared by its byte, but a `Nullable(Bool)` is cast to `Bool` first.
SELECT arraySort(groupArray(toUInt8(b2))) FROM skip WHERE b2 IN (SELECT true) SETTINGS transform_null_in = 1, force_data_skipping_indices = 'i_bloom';
SELECT arraySort(groupArray(toUInt8(b2))) FROM skip WHERE toNullable(b2) IN (SELECT true) SETTINGS transform_null_in = 1;

SELECT 'types stored as a number';
CREATE TABLE pk_time (t DateTime('UTC'), d Date, i IPv4) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 1;
INSERT INTO pk_time SELECT number, number, toIPv4(toUInt32(number)) FROM numbers(4);
SELECT arraySort(groupArray(toUInt32(t))) FROM pk_time WHERE t IN (SELECT true) SETTINGS use_primary_key = 0;
SELECT arraySort(groupArray(toUInt32(t))) FROM pk_time WHERE t IN (SELECT true) SETTINGS force_primary_key = 1;
SELECT arraySort(groupArray(toUInt32(t))) FROM pk_time WHERE (d, 1) IN (SELECT (true, 1));
SELECT arraySort(groupArray(toUInt32(t))) FROM pk_time WHERE i IN (SELECT true);

DROP TABLE src;
DROP TABLE pk;
DROP TABLE pk_nullable;
DROP TABLE pk_tuple;
DROP TABLE pk_string;
DROP TABLE pk_number;
DROP TABLE pk_hash;
DROP TABLE part;
DROP TABLE skip;
DROP TABLE pk_time;
