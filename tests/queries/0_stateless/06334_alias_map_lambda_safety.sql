SET enable_parallel_replicas = 0;
DROP TABLE IF EXISTS lambda_keys;
CREATE TABLE lambda_keys
(
    raw Map(String, String),
    flags Map(String, Bool),
    filtered ALIAS mapFilter((k, v) -> toUInt64(k) > 0, raw),
    applied ALIAS mapApply((k, v) -> (k, toUInt64(k)), raw),
    masked ALIAS mapApply((k, v) -> (k, if(k = 'k', v, 0)), flags)
) ENGINE = Memory;
INSERT INTO lambda_keys (raw, flags) VALUES (map('1', 'one'), map('k', true));

SET optimize_map_alias_pushdown = 0;
SELECT masked['missing'] AS x, masked['k'] AS y FROM lambda_keys FORMAT JSONEachRow;
SELECT filtered['missing'], has(filtered, 'missing'), mapContainsKey(filtered, 'missing'), filtered['1'] FROM lambda_keys;
SELECT applied['missing'], applied['1'] FROM lambda_keys;

SET optimize_map_alias_pushdown = 1;
SELECT masked['missing'] AS x, masked['k'] AS y FROM lambda_keys FORMAT JSONEachRow;
SELECT filtered['missing'], has(filtered, 'missing'), mapContainsKey(filtered, 'missing'), filtered['1'] FROM lambda_keys;
SELECT applied['missing'], applied['1'] FROM lambda_keys;
DROP TABLE lambda_keys;
