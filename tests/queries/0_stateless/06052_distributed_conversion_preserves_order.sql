-- Tags: shard
-- Tag shard: every query reads a `Distributed` table over the cluster `test_shard_localhost`.

-- A `Distributed` table declares its own column types. A shard resolves the shard table's own
-- types and sorts, groups and deduplicates by those; the initiator converts the result to the
-- declared types only afterwards, above that sort. So `conversionPreservesOrder`
-- (src/DataTypes/Utils.cpp) is asked, for every column a sorting key reads, whether the
-- conversion keeps the order: when it does, the query runs and the shard's order is trusted;
-- when it does not, the query is refused with `INCOMPATIBLE_COLUMNS` instead of returning
-- wrongly ordered rows (the contract is spelled out at src/Storages/StorageDistributed.cpp:711).
-- Each query below sorts by exactly one column, so its outcome - the values or the error code -
-- is the answer the decision gave for that one type pair, and flipping any of these decisions
-- changes the outcome of its query.
-- Expected behaviour of the conversions themselves:
--   docs/reference/data-types/enum.mdx - an `Enum` cast to an integer type yields the stored number
--   docs/reference/data-types/decimal.mdx - the scale is part of the type
--   docs/reference/data-types/fixedstring.mdx - `FixedString(N)` holds exactly N bytes
--   docs/reference/data-types/lowcardinality.mdx - a dictionary-encoded wrapper over the nested type

DROP TABLE IF EXISTS shard_tbl;
DROP TABLE IF EXISTS dist_tbl;

CREATE TABLE shard_tbl
(
    enum_wide Enum16('x' = 1, 'y' = 300),
    enum_signed Enum16('x' = -5, 'y' = 7),
    enum_narrow Enum16('x' = 1, 'y' = 256),
    float_text Float32,
    dec_scale Decimal(4, 2),
    fixed_pad FixedString(2),
    str_lc String
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO shard_tbl VALUES ('x', 'x', 'x', 2.5, 0.25, 'cd', 'p');
INSERT INTO shard_tbl VALUES ('y', 'y', 'y', 10.5, 1.25, 'ab', 'q');

CREATE TABLE dist_tbl
(
    enum_wide UInt16,
    enum_signed UInt16,
    enum_narrow UInt8,
    float_text String,
    dec_scale Decimal(5, 4),
    fixed_pad FixedString(1),
    str_lc LowCardinality(String)
)
ENGINE = Distributed(test_shard_localhost, currentDatabase(), shard_tbl);

SELECT '-- Enum16 -> UInt16, no negative value: every value keeps its number, so it is accepted';
SELECT enum_wide FROM dist_tbl ORDER BY enum_wide;

SELECT '-- Enum16 with a negative value -> UInt16: -5 wraps to 65531 and overtakes 7, so it is refused';
SELECT enum_signed FROM dist_tbl ORDER BY enum_signed; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT '-- Enum16 -> UInt8: 256 does not fit and wraps to 0, below 1, so it is refused';
SELECT enum_narrow FROM dist_tbl ORDER BY enum_narrow; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT '-- Float32 -> String: as text 10.5 sorts before 2.5 and after it as a number, so it is refused';
SELECT float_text FROM dist_tbl ORDER BY float_text; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT '-- Decimal(4, 2) -> Decimal(5, 4): the integer part shrinks to one digit, so 99.99 has no value there and it is refused';
SELECT dec_scale FROM dist_tbl ORDER BY dec_scale; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT '-- FixedString(2) -> FixedString(1): the second byte is cut off, which merges distinct values, so it is refused';
SELECT fixed_pad FROM dist_tbl ORDER BY fixed_pad; -- { serverError INCOMPATIBLE_COLUMNS }

SELECT '-- String -> LowCardinality(String): the wrapper orders like the nested type, so it is accepted';
SELECT str_lc FROM dist_tbl ORDER BY str_lc;

SELECT '-- the declared types are what the reader sees';
SELECT toTypeName(enum_wide), toTypeName(dec_scale), toTypeName(str_lc) FROM dist_tbl ORDER BY enum_wide LIMIT 1;

-- Only plain columns are read here: an expression over a column is computed by the shard, over
-- the shard table's own type, which is a different question from this one.
SELECT '-- a column no sorting key reads is converted above the shard order and carried along';
SELECT float_text, dec_scale FROM dist_tbl ORDER BY enum_wide
SETTINGS output_format_decimal_trailing_zeros = 1;

SELECT count() FROM dist_tbl;

DROP TABLE dist_tbl;
DROP TABLE shard_tbl;
