-- Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree
-- no-fasttest: a UNIQUE KEY insert writes the dense-index SST, which needs RocksDB.
-- no-ordinary-database, no-replicated-database, no-shared-merge-tree: UNIQUE KEY is only supported on plain MergeTree.
-- CREATE TABLE rejects a UNIQUE KEY column whose type the unique key cannot encode,
-- and accepts every type it can encode.

SET enable_unique_key = 1;

DROP TABLE IF EXISTS uk_unsupported;
DROP TABLE IF EXISTS uk_supported;

CREATE TABLE uk_unsupported (id UInt64, u IPv4) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u IPv6) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u Nullable(IPv4)) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u BFloat16) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u Time64(3)) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u Array(UInt32)) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u Map(String, String)) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u Tuple(UInt32)) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u Point) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
CREATE TABLE uk_unsupported (id UInt64, u IPv4) ENGINE = MergeTree UNIQUE KEY (id, u) ORDER BY id; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }

CREATE TABLE uk_supported
(
    c_uint64 UInt64,
    c_int128 Int128,
    c_float64 Float64,
    c_bool Bool,
    c_enum8 Enum8('a' = 1, 'b' = 2),
    c_date32 Date32,
    c_datetime64 DateTime64(3),
    c_time Time,
    c_decimal64 Decimal64(2),
    c_string String,
    c_fixed_string FixedString(4),
    c_uuid UUID,
    c_nullable Nullable(UInt64),
    c_lc LowCardinality(String),
    c_lc_nullable LowCardinality(Nullable(String))
)
ENGINE = MergeTree
UNIQUE KEY (c_uint64, c_int128, c_float64, c_bool, c_enum8, c_date32, c_datetime64, c_time, c_decimal64, c_string, c_fixed_string, c_uuid, c_nullable, c_lc, c_lc_nullable)
ORDER BY c_uint64;

INSERT INTO uk_supported VALUES
    (1, -1, 1.5, true, 'a', '2026-01-01', '2026-01-01 00:00:00.001', '01:00:00', 1.25, 'x', 'abcd', '61f0c404-5cb3-11e7-907b-a6006ad3dba0', 1, 'x', 'x'),
    (2, -2, 2.5, false, 'b', '2026-01-02', '2026-01-02 00:00:00.002', '02:00:00', 2.25, 'y', 'efgh', '61f0c404-5cb3-11e7-907b-a6006ad3dba1', NULL, 'y', NULL);

SELECT count() FROM uk_supported;

DROP TABLE uk_supported;
