-- A filter on a dictionary on the right side of a JOIN is pushed down to the dictionary
-- when `join_algorithm` does not include `direct`.

SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 0;

DROP DICTIONARY IF EXISTS dict;
DROP TABLE IF EXISTS dim;
DROP TABLE IF EXISTS fact;

CREATE TABLE dim (id UInt64, name String) ENGINE = MergeTree ORDER BY id;
INSERT INTO dim SELECT number, 'name_' || toString(number) FROM numbers(100);

CREATE TABLE fact (id UInt64, key UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO fact SELECT number, number % 100 FROM numbers(1000);

CREATE DICTIONARY dict (id UInt64, name String)
PRIMARY KEY id SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'dim')) LAYOUT(HASHED()) LIFETIME(0);

SELECT 'The direct join filters after the lookup';
SELECT extract(explain, '\\w+') FROM (EXPLAIN SELECT count() FROM fact AS f INNER JOIN dict AS d ON f.key = d.id WHERE d.name IN ('name_3', 'name_5'))
WHERE match(explain, '\\b(Join|FilledJoin|Filter|ReadFromDictionary) \\(');
SELECT count() FROM fact AS f INNER JOIN dict AS d ON f.key = d.id WHERE d.name IN ('name_3', 'name_5');

SELECT 'The hash join reads the filtered dictionary';
SELECT extract(explain, '\\w+') FROM (EXPLAIN SELECT count() FROM fact AS f INNER JOIN dict AS d ON f.key = d.id WHERE d.name IN ('name_3', 'name_5') SETTINGS join_algorithm = 'hash')
WHERE match(explain, '\\b(Join|FilledJoin|Filter|ReadFromDictionary) \\(');
SELECT count() FROM fact AS f INNER JOIN dict AS d ON f.key = d.id WHERE d.name IN ('name_3', 'name_5') SETTINGS join_algorithm = 'hash';

DROP DICTIONARY dict;
DROP TABLE dim;
DROP TABLE fact;
