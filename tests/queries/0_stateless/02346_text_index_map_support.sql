-- Tags: no-parallel-replicas, long, no-msan
-- Tests that text indexes can be build on and used with Map columns.
SET explain_query_plan_default = 'legacy';

SET query_plan_optimize_count_from_text_index = 0;

SELECT 'Function mapKeys';

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    map Map(String, String),
    map_fixed Map(FixedString(2), String),
    INDEX map_keys_idx mapKeys(map) TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX map_fixed_keys_idx mapKeys(map_fixed) TYPE text(tokenizer = 'splitByNonAlpha'),
)
ENGINE = MergeTree
ORDER BY (id);

INSERT INTO tab VALUES (0, {'K0':'V0', 'K1':'V1'}, {'K0':'V0', 'K1':'V1'});
INSERT INTO tab VALUES (1, {'K1':'V1', 'K2':'V2'}, {'K1':'V1', 'K2':'V2'});

SELECT '-- mapContains support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE mapContains(map, 'K0');
SELECT count() FROM tab WHERE mapContains(map, 'K1');
SELECT count() FROM tab WHERE mapContains(map, 'K2');
SELECT count() FROM tab WHERE mapContains(map, 'K3');

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K0', 2));
SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K1', 2));
SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K2', 2));
SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K3', 2));

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map, 'K0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map, 'K2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map, 'K1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map, 'K3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K0', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K2', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K1', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE mapContains(map_fixed, toFixedString('K3', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- operator[] support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE map['K0'] = 'V0';
SELECT count() FROM tab WHERE map['K1'] = 'V1';
SELECT count() FROM tab WHERE map['K2'] = 'V2';
SELECT count() FROM tab WHERE map['K3'] = 'V3';

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE map_fixed[toFixedString('K0', 2)] = 'V0';
SELECT count() FROM tab WHERE map_fixed[toFixedString('K1', 2)] = 'V1';
SELECT count() FROM tab WHERE map_fixed[toFixedString('K2', 2)] = 'V2';
SELECT count() FROM tab WHERE map_fixed[toFixedString('K3', 2)] = 'V3';

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K0'] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K2'] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K1'] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K3'] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K0', 'FixedString(2)')] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K2', 'FixedString(2)')] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K1', 'FixedString(2)')] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K3', 'FixedString(2)')] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- has support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE has(map, 'K0');
SELECT count() FROM tab WHERE has(map, 'K1');
SELECT count() FROM tab WHERE has(map, 'K2');
SELECT count() FROM tab WHERE has(map, 'K3');

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K0', 2));
SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K1', 2));
SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K2', 2));
SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K3', 2));

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map, 'K0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map, 'K2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map, 'K1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map, 'K3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K0', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K2', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K1', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE has(map_fixed, toFixedString('K3', 2))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- hasAnyTokens support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K0 K1');
SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K1 K2');
SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K2 K3');
SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K3 K4');

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K0 K1');
SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K1 K2');
SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K2 K3');
SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K3 K4');

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- keys exist in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K0 K1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys exist in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K1 K2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys exist only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K2 K3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys do not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map), 'K3 K4')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- keys exist in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K0 K1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys exist in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K1 K2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys exist only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K2 K3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys do not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapKeys(map_fixed), 'K3 K4')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- hasAllTokens support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K0 K1');
SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K1 K2');
SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K2 K3');
SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K3 K4');

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K0 K1');
SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K1 K2');
SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K2 K3');
SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K3 K4');

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- keys exist in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K0 K1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys exist in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K1 K2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys do not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K2 K3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys do not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map), 'K3 K4')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- keys exist in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K0 K1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys exist in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K1 K2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys do not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K2 K3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- keys do not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapKeys(map_fixed), 'K3 K4')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;


SELECT 'Function mapValues';

DROP TABLE tab;

CREATE TABLE tab
(
    id UInt32,
    map Map(String, String),
    map_fixed Map(String, FixedString(2)),
    INDEX map_values_idx mapValues(map) TYPE text(tokenizer = 'splitByNonAlpha'),
    INDEX map_fixed_values_idx mapValues(map_fixed) TYPE text(tokenizer = 'splitByNonAlpha'),
)
ENGINE = MergeTree
ORDER BY (id);

INSERT INTO tab VALUES (0, {'K0':'V0', 'K1':'V1'}, {'K0':'V0', 'K1':'V1'});
INSERT INTO tab VALUES (1, {'K1':'V1', 'K2':'V2'}, {'K1':'V1', 'K2':'V2'});

SELECT '-- operator[] support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE map['K0'] = 'V0';
SELECT count() FROM tab WHERE map['K1'] = 'V1';
SELECT count() FROM tab WHERE map['K2'] = 'V2';
SELECT count() FROM tab WHERE map['K3'] = 'V3';

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE map_fixed['K0'] = toFixedString('V0', 2);
SELECT count() FROM tab WHERE map_fixed['K1'] = toFixedString('V1', 2);
SELECT count() FROM tab WHERE map_fixed['K2'] = toFixedString('V2', 2);
SELECT count() FROM tab WHERE map_fixed['K3'] = toFixedString('V3', 2);

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K3'] = 'V0') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K3'] = 'V2') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K3'] = 'V1') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map['K3'] = 'V3') WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K3', 'FixedString(2)')] = CAST(toFixedString('V0', 2), 'String')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K3', 'FixedString(2)')] = CAST(toFixedString('V2', 2), 'String')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K3', 'FixedString(2)')] = CAST(toFixedString('V1', 2), 'String')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes = 1 SELECT count() FROM tab WHERE map_fixed[CAST('K3', 'FixedString(2)')] = CAST(toFixedString('V3', 2), 'String')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- has support';

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map), 'V0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map), 'V2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map), 'V1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map), 'V3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map_fixed), CAST('V0', 'FixedString(2)'))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map_fixed), CAST('V2', 'FixedString(2)'))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map_fixed), CAST('V1', 'FixedString(2)'))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE has(mapValues(map_fixed), CAST('V3', 'FixedString(2)'))) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- hasAnyTokens support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V0 V1');
SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V1 V2');
SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V2 V3');
SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V3 V4');

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V0 V1');
SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V1 V2');
SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V2 V3');
SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V3 V4');

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V0 V1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map), 'V3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V0 V1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAnyTokens(mapValues(map_fixed), 'V3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- hasAllTokens support';

SELECT '-- -- query with String';

SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V0 V1');
SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V1 V2');
SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V2 V3');
SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V3 V4');

SELECT '-- -- query with FixedString';

SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V0 V1');
SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V1 V2');
SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V2 V3');
SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V3 V4');

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the first granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V0 V1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map), 'V3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V0')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V2')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key exists only in the first granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V0 V1')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- -- key does not exist in granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE hasAllTokens(mapValues(map_fixed), 'V3')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- mapContains*Like support';

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    map Map(String, String),
    map_fixed Map(String, FixedString(5)),
    INDEX map_keys mapKeys(map) TYPE text(tokenizer = splitByNonAlpha),
    INDEX map_values mapValues(map) TYPE text(tokenizer = splitByNonAlpha),
    INDEX map_keys_fixed mapKeys(map_fixed) TYPE text(tokenizer = splitByNonAlpha),
    INDEX map_values_fixed mapValues(map_fixed) TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
ORDER BY (id);

INSERT INTO tab VALUES (0, {'a b c':'d e f', 'g h i':'j k l'}, {'a b c':'d e f', 'g h i':'j k l'});
INSERT INTO tab VALUES (1, {'g h i':'j k l', 'm n o':'p q r'}, {'g h i':'j k l', 'm n o':'p q r'});

SELECT '-- -- query with String';

SELECT count() from tab WHERE mapContainsKeyLike(map, '% b %');
SELECT count() from tab WHERE mapContainsKeyLike(map, '% h %');
SELECT count() from tab WHERE mapContainsKeyLike(map, '% n %');
SELECT count() from tab WHERE mapContainsValueLike(map, '% e %');
SELECT count() from tab WHERE mapContainsValueLike(map, '% k %');
SELECT count() from tab WHERE mapContainsValueLike(map, '% q %');

SELECT '-- -- query with FixedString';

SELECT count() from tab WHERE mapContainsKeyLike(map_fixed, '% b %');
SELECT count() from tab WHERE mapContainsKeyLike(map_fixed, '% h %');
SELECT count() from tab WHERE mapContainsKeyLike(map_fixed, '% n %');
SELECT count() from tab WHERE mapContainsValueLike(map_fixed, '% e %');
SELECT count() from tab WHERE mapContainsValueLike(map_fixed, '% k %');
SELECT count() from tab WHERE mapContainsValueLike(map_fixed, '% q %');

-- 

SELECT '-- -- Check that the text index actually gets used (String)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsKeyLike(map, '% b %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsKeyLike(map, '% n %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- key exists in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsKeyLike(map, '% h %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- value exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsValueLike(map, '% e %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- value exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsValueLike(map, '% q %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- value exists in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsValueLike(map, '% k %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

SELECT '-- -- Check that the text index actually gets used (FixedString)';

SELECT '-- -- -- key exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsKeyLike(map_fixed, '% b %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- key exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsKeyLike(map_fixed, '% n %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- key exists in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsKeyLike(map_fixed, '% h %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- value exists only in the first granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsValueLike(map_fixed, '% e %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- value exists only in the second granule';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsValueLike(map_fixed, '% q %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;
SELECT '-- -- -- value exists in both granules';
SELECT trimLeft(explain) AS explain FROM (EXPLAIN indexes=1 SELECT count() FROM tab WHERE mapContainsValueLike(map_fixed, '% k %')) WHERE explain LIKE '%Description:%' OR explain LIKE '%Parts:%' OR explain LIKE '%Granules:%' LIMIT 2, 3;

DROP TABLE tab;
