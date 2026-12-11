-- Tags: long, no-sanitizers, no-parallel, no-flaky-check, no-parallel-replicas, no-async-insert

-- no-parallel-replicas -- https://github.com/ClickHouse/ClickHouse/issues/90063
-- no-parallel -- the test requires fixed database name and table names to check deduplication blocks in part_log, which makes it incompatible with parallel execution of tests

-- Tags: deduplication blocks have different values for sync and async inserts,
-- async insert calculates it as a hash of data in the block,
-- sync insert uses MergeTreePartWriter's hash which covers only data in the partition.

DROP DATABASE IF EXISTS 03711_database;
CREATE DATABASE 03711_database;

DROP TABLE IF EXISTS 03711_database.03711_join_with;
CREATE TABLE 03711_database.03711_join_with
(
    id UInt32,
    value String
)
ENGINE = MergeTree()
ORDER BY id
SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';

SYSTEM STOP MERGES 03711_database.03711_join_with;

INSERT INTO 03711_database.03711_join_with VALUES (1, 'a1'), (1, 'b1'), (1, 'c1');
INSERT INTO 03711_database.03711_join_with VALUES (2, 'a2'), (2, 'b2'), (2, 'c2');

DROP TABLE IF EXISTS 03711_database.03711_table;
CREATE TABLE 03711_database.03711_table
(
    id UInt32
)
ENGINE = MergeTree()
ORDER BY id
SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';

SYSTEM STOP MERGES 03711_database.03711_table;

DROP TABLE IF EXISTS 03711_database.03711_mv_table_1;
CREATE TABLE 03711_database.03711_mv_table_1
(
    id UInt32,
    value String
)
ENGINE = MergeTree()
ORDER BY id
SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';

SYSTEM STOP MERGES 03711_database.03711_mv_table_1;

DROP TABLE IF EXISTS 03711_database.03711_mv_table_2;
CREATE TABLE 03711_database.03711_mv_table_2
(
    id UInt32,
    value String
)
ENGINE = MergeTree()
ORDER BY id
SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';

SYSTEM STOP MERGES 03711_database.03711_mv_table_2;

DROP TABLE IF EXISTS 03711_database.03711_mv_1;
CREATE MATERIALIZED VIEW 03711_database.03711_mv_1
TO 03711_database.03711_mv_table_1 AS
SELECT r.id as id, r.value as value FROM 03711_database.03711_table as l JOIN 03711_database.03711_join_with as r ON l.id == r.id and l.id = 1;

DROP TABLE IF EXISTS 03711_database.03711_mv_2;
CREATE MATERIALIZED VIEW 03711_database.03711_mv_2
TO 03711_database.03711_mv_table_2 AS
SELECT r.id as id, r.value as value FROM 03711_database.03711_table as l JOIN 03711_database.03711_join_with as r ON l.id == r.id and l.id = 2;

-- Tables with different column types to verify deduplication hash stability
-- across all updateHashWithValueRange overrides.

CREATE TABLE 03711_database.03711_type_decimal (v Decimal64(2)) ENGINE = MergeTree() ORDER BY v
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_decimal;

CREATE TABLE 03711_database.03711_type_float (v Float64) ENGINE = MergeTree() ORDER BY v
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_float;

CREATE TABLE 03711_database.03711_type_fixedstr (v FixedString(8)) ENGINE = MergeTree() ORDER BY v
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_fixedstr;

CREATE TABLE 03711_database.03711_type_string (v String) ENGINE = MergeTree() ORDER BY v
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_string;

CREATE TABLE 03711_database.03711_type_array (v Array(UInt32)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_array;

CREATE TABLE 03711_database.03711_type_nullable (v Nullable(UInt64)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_nullable;

CREATE TABLE 03711_database.03711_type_tuple (v Tuple(UInt32, UInt64)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_tuple;

CREATE TABLE 03711_database.03711_type_map (v Map(String, UInt32)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_map;

CREATE TABLE 03711_database.03711_type_variant (v Variant(UInt64, String, Array(UInt32))) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_variant;

CREATE TABLE 03711_database.03711_type_dynamic (v Dynamic) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream', dynamic_serialization_version = 'v2';
SYSTEM STOP MERGES 03711_database.03711_type_dynamic;

CREATE TABLE 03711_database.03711_type_json (v JSON) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream', dynamic_serialization_version = 'v2', object_serialization_version = 'v3', object_shared_data_serialization_version = 'map', object_shared_data_serialization_version_for_zero_level_parts = 'map';
SYSTEM STOP MERGES 03711_database.03711_type_json;

CREATE TABLE 03711_database.03711_type_json_mdp0 (v JSON(max_dynamic_paths=0)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream', dynamic_serialization_version = 'v2', object_serialization_version = 'v3', object_shared_data_serialization_version = 'map', object_shared_data_serialization_version_for_zero_level_parts = 'map';
SYSTEM STOP MERGES 03711_database.03711_type_json_mdp0;

CREATE TABLE 03711_database.03711_type_mixed
(
    id UInt32,
    name String,
    amount Decimal64(2),
    ratio Float64,
    tag FixedString(8),
    tags Array(UInt32),
    nullable_val Nullable(UInt64),
    pair Tuple(UInt32, UInt64),
    kv Map(String, UInt32)
) ENGINE = MergeTree() ORDER BY id
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_mixed;

-- Async insert tables: async path computes data hash directly from the block
-- (not via MergeTreePartWriter), exercising calculateDataHashBatch.
CREATE TABLE 03711_database.03711_async_uint (v UInt32) ENGINE = MergeTree() ORDER BY v
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_async_uint;

CREATE TABLE 03711_database.03711_async_string (v String) ENGINE = MergeTree() ORDER BY v
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_async_string;

CREATE TABLE 03711_database.03711_async_array (v Array(UInt32)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_async_array;

CREATE TABLE 03711_database.03711_async_mixed
(
    id UInt32,
    name String,
    amount Decimal64(2),
    ratio Float64,
    tag FixedString(8),
    tags Array(UInt32),
    nullable_val Nullable(UInt64),
    pair Tuple(UInt32, UInt64),
    kv Map(String, UInt32)
) ENGINE = MergeTree() ORDER BY id
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_async_mixed;

SET deduplicate_blocks_in_dependent_materialized_views=1;

-- The test asserts a fixed mapping of deduplication block ids to part names.
-- With max_block_size=1 each two-row INSERT is split into two blocks, and since
-- max_insert_threads now parallelizes the write side of plain INSERTs, the assignment
-- of blocks to part numbers (all_1_1_0 vs all_2_2_0) becomes nondeterministic.
-- The deduplication hashes themselves are stable regardless of the number of threads,
-- so pin a single insert stream to keep the part layout deterministic.
SET max_insert_threads = 1;

SET max_block_size=1;
SET max_insert_block_size=1;
SET min_insert_block_size_rows=0;
SET min_insert_block_size_bytes=0;

INSERT INTO 03711_database.03711_table VALUES (1), (2);

INSERT INTO 03711_database.03711_type_decimal VALUES (1.23), (4.56);
INSERT INTO 03711_database.03711_type_float VALUES (3.14), (2.72);
INSERT INTO 03711_database.03711_type_fixedstr VALUES ('abcdefgh'), ('12345678');
INSERT INTO 03711_database.03711_type_string VALUES ('hello'), ('world');
INSERT INTO 03711_database.03711_type_array VALUES ([1, 2, 3]), ([4, 5]);
INSERT INTO 03711_database.03711_type_nullable VALUES (42), (NULL);
INSERT INTO 03711_database.03711_type_tuple VALUES ((1, 100)), ((2, 200));
INSERT INTO 03711_database.03711_type_map VALUES ({'a': 1, 'b': 2}), ({'c': 3});
INSERT INTO 03711_database.03711_type_variant VALUES (42::UInt64), ('hello'::String);
INSERT INTO 03711_database.03711_type_dynamic VALUES (42::UInt64), ('hello'::String);
INSERT INTO 03711_database.03711_type_json VALUES ('{"a": 1, "b": "hello"}'), ('{"c": [1, 2, 3], "d": 42}');
INSERT INTO 03711_database.03711_type_json_mdp0 VALUES ('{"a": 1, "b": "hello"}'), ('{"c": [1, 2, 3], "d": 42}');
INSERT INTO 03711_database.03711_type_mixed VALUES (1, 'hello', 1.23, 3.14, 'abcdefgh', [1, 2, 3], 42, (1, 100), {'a': 1}), (2, 'world', 4.56, 2.72, '12345678', [4, 5], NULL, (2, 200), {'c': 3});

INSERT INTO 03711_database.03711_async_uint SETTINGS async_insert=1, wait_for_async_insert=1 VALUES (42), (99);
INSERT INTO 03711_database.03711_async_string SETTINGS async_insert=1, wait_for_async_insert=1 VALUES ('hello'), ('world');
INSERT INTO 03711_database.03711_async_array SETTINGS async_insert=1, wait_for_async_insert=1 VALUES ([1, 2, 3]), ([4, 5]);
INSERT INTO 03711_database.03711_async_mixed SETTINGS async_insert=1, wait_for_async_insert=1 VALUES (1, 'hello', 1.23, 3.14, 'abcdefgh', [1, 2, 3], 42, (1, 100), {'a': 1}), (2, 'world', 4.56, 2.72, '12345678', [4, 5], NULL, (2, 200), {'c': 3});

SYSTEM FLUSH LOGS part_log;

SELECT table, name, argMax(part_type, event_time_microseconds), argMax(deduplication_block_ids, event_time_microseconds) FROM system.part_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
    table IN ['03711_join_with', '03711_table', '03711_mv_table_1', '03711_mv_table_2',
               '03711_type_decimal', '03711_type_float', '03711_type_fixedstr', '03711_type_string',
               '03711_type_array', '03711_type_nullable', '03711_type_tuple', '03711_type_map',
               '03711_type_variant', '03711_type_dynamic', '03711_type_json', '03711_type_json_mdp0',
               '03711_type_mixed',
               '03711_async_uint', '03711_async_string', '03711_async_array', '03711_async_mixed']
    AND database = '03711_database'
group BY database, table, name
ORDER BY ALL;

-- More fixed-size types: block ids must not depend on the byte order of the server.

CREATE TABLE 03711_database.03711_type_int_narrow (a UInt8, b Int16, c Int64) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_int_narrow;

CREATE TABLE 03711_database.03711_type_int_wide (a Int128, b UInt256, c Int512, d UInt512) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_int_wide;

CREATE TABLE 03711_database.03711_type_float_narrow (a Float32, b BFloat16) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_float_narrow;

CREATE TABLE 03711_database.03711_type_uuid_ipv4 (a UUID, b IPv4) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_uuid_ipv4;

CREATE TABLE 03711_database.03711_type_ipv6 (a IPv6) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_ipv6;

CREATE TABLE 03711_database.03711_type_decimal_wide (a Decimal32(2), b Decimal128(10), c Decimal256(20), d Decimal512(40)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_decimal_wide;

CREATE TABLE 03711_database.03711_type_datetime64 (a DateTime64(3, 'UTC'), b Time64(3)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_datetime64;

CREATE TABLE 03711_database.03711_type_lc_string (a LowCardinality(String), b LowCardinality(Nullable(String))) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream';
SYSTEM STOP MERGES 03711_database.03711_type_lc_string;

CREATE TABLE 03711_database.03711_type_lc_ipv6 (a LowCardinality(IPv6)) ENGINE = MergeTree() ORDER BY tuple()
    SETTINGS non_replicated_deduplication_window = 1000, min_bytes_for_wide_part = 10000, min_rows_for_wide_part = 10000, index_granularity = 8192, serialization_info_version = 'basic', string_serialization_version = 'with_size_stream', allow_suspicious_low_cardinality_types = 1;
SYSTEM STOP MERGES 03711_database.03711_type_lc_ipv6;

INSERT INTO 03711_database.03711_type_int_narrow VALUES (200, -12345, -1234567890123456789), (17, 32001, 8070450532247928833);
INSERT INTO 03711_database.03711_type_int_wide VALUES
    (-170141183460469231731687303715882871161, 115792089237316195423570985008687907853269984665640564039457584007912141985615, -6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824379585259, 13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433636660405195),
    (1267650600228229401496703205383, 1606938044258990275541962092341162602522202993782792835301387, -2582249878086908589655919172003011874329705792829223512830659356540647622016841194629645353280137831435903171972747493389, 2907354897182427562197295231552018137414565442749272241125960796722557152453591693304764202855054262243050086425064711734138406514458641);
INSERT INTO 03711_database.03711_type_float_narrow VALUES (0.0015, -2.75), (-12345.678, 3.140625);
INSERT INTO 03711_database.03711_type_uuid_ipv4 VALUES ('61f0c404-5cb3-11e7-907b-a6006ad3dba0', '192.168.1.200'), ('fedcba98-7654-3210-0123-456789abcdef', '10.20.30.40');
INSERT INTO 03711_database.03711_type_ipv6 VALUES ('2001:db8:85a3::8a2e:370:7334'), ('fe80::1ff:fe23:4567:890a');
INSERT INTO 03711_database.03711_type_decimal_wide VALUES
    (-12345.67, -1234567890123456789.0123456789, -123456789012345678901234567890123456.78901234567890123456, -12345678901234567890123456789012345678901234567890123456789012345678901234567890.1234567890123456789012345678901234567891),
    (98765.43, 9876543210987654321.9876543210, 987654321098765432109876543210987654.32109876543210987654, 98765432109876543210987654321098765432109876543210987654321098765432109876543210.9876543210987654321098765432109876543219);
INSERT INTO 03711_database.03711_type_datetime64 VALUES ('2024-05-06 07:08:09.123', '12:34:56.789'), ('1999-12-31 23:59:59.999', '101:02:03.456');
INSERT INTO 03711_database.03711_type_lc_string VALUES ('hello', 'world'), ('abc', NULL);
INSERT INTO 03711_database.03711_type_lc_ipv6 VALUES ('2001:db8::8a2e:370:7334'), ('::ffff:192.168.1.1');

SYSTEM FLUSH LOGS part_log;

SELECT table, name, argMax(part_type, event_time_microseconds), argMax(deduplication_block_ids, event_time_microseconds) FROM system.part_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
    table IN ['03711_type_int_narrow', '03711_type_int_wide', '03711_type_float_narrow', '03711_type_uuid_ipv4',
               '03711_type_ipv6', '03711_type_decimal_wide', '03711_type_datetime64', '03711_type_lc_string',
               '03711_type_lc_ipv6']
    AND database = '03711_database'
group BY database, table, name
ORDER BY ALL;

DROP DATABASE 03711_database;
