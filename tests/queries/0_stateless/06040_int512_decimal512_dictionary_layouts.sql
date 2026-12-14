-- The dictionaries of the hashed layouts keep the values of an attribute as unsigned integers of the same size,
-- so the 512-bit types have hash tables of their own in every layout.

DROP DICTIONARY IF EXISTS d_wide_layout;
DROP TABLE IF EXISTS t_wide_layout_source;

CREATE TABLE t_wide_layout_source (id UInt64, k String, i Int512, u UInt512, d Decimal(153, 100), n Nullable(Int512), dn Nullable(Decimal(153, 100)))
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_wide_layout_source SELECT
    number,
    'k' || toString(number),
    if(number % 2 = 0, 1, -1) * bitShiftLeft(toInt512(1), number % 500) + number,
    bitShiftLeft(toUInt512(1), number % 511) + number,
    toDecimal512(number, 100) / 7 * if(number % 3 = 0, -1, 1),
    if(number % 5 = 0, NULL, -toInt512(number) * bitShiftLeft(toInt512(1), 300)),
    if(number % 7 = 0, NULL, toDecimal512(number, 100) / 3)
FROM numbers(1000);

SELECT '-- SPARSE_HASHED';
CREATE DICTIONARY d_wide_layout (id UInt64, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(SPARSE_HASHED()) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', id) != i), countIf(dictGet('d_wide_layout', 'u', id) != u), countIf(dictGet('d_wide_layout', 'd', id) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', id) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', id) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), toUInt64(1000000)), dictHas('d_wide_layout', toUInt64(999)), dictHas('d_wide_layout', toUInt64(1000));
SELECT count(), countIf(dict.i != source.i OR dict.u != source.u OR dict.d != source.d OR NOT (dict.n <=> source.n) OR NOT (dict.dn <=> source.dn))
FROM d_wide_layout AS dict INNER JOIN t_wide_layout_source AS source USING (id);
DROP DICTIONARY d_wide_layout;

SELECT '-- SPARSE_HASHED with shards';
CREATE DICTIONARY d_wide_layout (id UInt64, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(SPARSE_HASHED(SHARDS 3)) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', id) != i), countIf(dictGet('d_wide_layout', 'u', id) != u), countIf(dictGet('d_wide_layout', 'd', id) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', id) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', id) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), toUInt64(1000000)), dictHas('d_wide_layout', toUInt64(999)), dictHas('d_wide_layout', toUInt64(1000));
DROP DICTIONARY d_wide_layout;

SELECT '-- HASHED with shards';
CREATE DICTIONARY d_wide_layout (id UInt64, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(HASHED(SHARDS 4)) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', id) != i), countIf(dictGet('d_wide_layout', 'u', id) != u), countIf(dictGet('d_wide_layout', 'd', id) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', id) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', id) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), toUInt64(1000000)), dictHas('d_wide_layout', toUInt64(999)), dictHas('d_wide_layout', toUInt64(1000));
DROP DICTIONARY d_wide_layout;

SELECT '-- HASHED_ARRAY';
CREATE DICTIONARY d_wide_layout (id UInt64, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(HASHED_ARRAY()) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', id) != i), countIf(dictGet('d_wide_layout', 'u', id) != u), countIf(dictGet('d_wide_layout', 'd', id) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', id) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', id) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), toUInt64(1000000)), dictHas('d_wide_layout', toUInt64(999)), dictHas('d_wide_layout', toUInt64(1000));
DROP DICTIONARY d_wide_layout;

SELECT '-- FLAT';
CREATE DICTIONARY d_wide_layout (id UInt64, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(FLAT()) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', id) != i), countIf(dictGet('d_wide_layout', 'u', id) != u), countIf(dictGet('d_wide_layout', 'd', id) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', id) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', id) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), toUInt64(1000000)), dictHas('d_wide_layout', toUInt64(999)), dictHas('d_wide_layout', toUInt64(1000));
DROP DICTIONARY d_wide_layout;

SELECT '-- COMPLEX_KEY_HASHED';
CREATE DICTIONARY d_wide_layout (k String, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', tuple(k)) != i), countIf(dictGet('d_wide_layout', 'u', tuple(k)) != u), countIf(dictGet('d_wide_layout', 'd', tuple(k)) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', tuple(k)) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', tuple(k)) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), tuple('missing')), dictHas('d_wide_layout', tuple('k999')), dictHas('d_wide_layout', tuple('k1000'));
DROP DICTIONARY d_wide_layout;

SELECT '-- COMPLEX_KEY_SPARSE_HASHED';
CREATE DICTIONARY d_wide_layout (k String, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(COMPLEX_KEY_SPARSE_HASHED()) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', tuple(k)) != i), countIf(dictGet('d_wide_layout', 'u', tuple(k)) != u), countIf(dictGet('d_wide_layout', 'd', tuple(k)) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', tuple(k)) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', tuple(k)) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), tuple('missing')), dictHas('d_wide_layout', tuple('k999')), dictHas('d_wide_layout', tuple('k1000'));
DROP DICTIONARY d_wide_layout;

SELECT '-- COMPLEX_KEY_HASHED_ARRAY';
CREATE DICTIONARY d_wide_layout (k String, i Int512 DEFAULT -1, u UInt512 DEFAULT 1, d Decimal(153, 100) DEFAULT 2.5, n Nullable(Int512) DEFAULT NULL, dn Nullable(Decimal(153, 100)) DEFAULT NULL)
PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 't_wide_layout_source')) LAYOUT(COMPLEX_KEY_HASHED_ARRAY()) LIFETIME(0);
SELECT count(), countIf(dictGet('d_wide_layout', 'i', tuple(k)) != i), countIf(dictGet('d_wide_layout', 'u', tuple(k)) != u), countIf(dictGet('d_wide_layout', 'd', tuple(k)) != d),
    countIf(NOT (dictGet('d_wide_layout', 'n', tuple(k)) <=> n)), countIf(NOT (dictGet('d_wide_layout', 'dn', tuple(k)) <=> dn))
FROM t_wide_layout_source;
SELECT dictGet('d_wide_layout', ('i', 'u', 'd', 'n', 'dn'), tuple('missing')), dictHas('d_wide_layout', tuple('k999')), dictHas('d_wide_layout', tuple('k1000'));
DROP DICTIONARY d_wide_layout;

-- The values themselves, to see that they do not fit into 256 bits.
SELECT id, i, u, n FROM t_wide_layout_source WHERE id IN (499, 510) ORDER BY id;

DROP TABLE t_wide_layout_source;
