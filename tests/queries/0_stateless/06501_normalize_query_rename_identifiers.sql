-- The option renames identifiers, the same name gets the same number.
SELECT normalizeQuery('SELECT a, b, a', true);
SELECT normalizeQuery('SELECT a, b, a', 1);
SELECT normalizeQuery('SELECT a, b, a', NULL);

-- Without the option nothing changes.
SELECT q, normalizeQuery(q) AS n, n = normalizeQuery(q, false), n = normalizeQuery(q, 0)
FROM VALUES('q String', ('SELECT a, b, a FROM t WHERE x1234 IN (1, 2)'), ('SELECT 1 AS `a b`'), (''), ('SELECT ''not closed'));

-- Names that are also keywords, functions, or data types.
SELECT normalizeQuery('SELECT id, name, type, date, user FROM users WHERE date > today() AND status = 1', true);
SELECT normalizeQuery('SELECT count, count(), count(count), interval, INTERVAL 1 DAY, date::Date, DATE ''2020-01-01'', from FROM values', true);

-- Compound and quoted names. The quotes stay, because they can separate names.
SELECT normalizeQuery('SELECT t.a, `a`, "my column" AS `b c`, A, “a”, “my column” FROM t', true);
SELECT normalizeQuery('SELECT a"b"FROM"t"', true);
SELECT normalizeQuery('SELECT t.*, a.1, a.b.:Int64, a.^b, a[b], COLUMNS(b, c) FROM db.t', true);

-- The names in the query look like the new names or like complex aliases.
SELECT normalizeQuery('SELECT id2, id1, id2, a1234 AS `1b9b2e3a-54fd-4a6e-9d1f-0e8b7d1a2c3d`', true);
WITH arrayStringConcat(arrayMap(i -> 'c' || toString(i), range(120)), ', ') AS columns, normalizeQuery('SELECT ' || columns, true) AS n
SELECT n LIKE '%, id99, id100, id101, %', n LIKE '%, id120', n LIKE '%?%';

-- Names of functions, data types, engines, codecs, indexes, formats, and settings stay.
SELECT normalizeQuery('SELECT CAST(x AS UInt64), x::Date, count (x), quantile(0.5)(x), * APPLY(sum), * APPLY(quantile(0.5)) FROM numbers(10)', true);
SELECT normalizeQuery('CREATE TABLE db.t (a UInt64 CODEC(Delta, ZSTD(1)), n Nested(b String, c Array(Nullable(Int8))), s AggregateFunction(sum, UInt64), q AggregateFunction(quantiles(0.5), UInt64), INDEX i a TYPE minmax, INDEX j a TYPE set(0)) ENGINE = MergeTree ORDER BY (a, n.b) SETTINGS index_granularity = 1', true);
SELECT normalizeQuery('CREATE TABLE t (a UInt64) ENGINE = ReplicatedMergeTree(''/test/{database}/t'', ''r1'') ORDER BY a', true);
SELECT normalizeQuery('CREATE DICTIONARY d (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(HOST ''h'' PORT 1 USER u TABLE t)) LAYOUT(HASHED(SHARDS 4)) LIFETIME(MIN 1 MAX 2)', true);
SELECT normalizeQuery('ALTER TABLE t MODIFY SETTING index_granularity = 1; ALTER TABLE t RESET SETTING max_part_loading_threads', true);
SELECT normalizeQuery('CREATE USER u SETTINGS max_threads = 1 MIN 1 MAX 2; ALTER USER u DROP SETTINGS max_threads; SHOW SETTING max_threads', true);
SELECT normalizeQuery('SELECT x FROM t SETTINGS max_threads = 1, custom_x = 2 FORMAT JSONEachRow', true);
SELECT normalizeQuery('INSERT INTO t (a, b) FORMAT CSV aa,bb', true);
SELECT normalizeQuery('CREATE FUNCTION my_func AS (x) -> x + other_func(x)', true);
SELECT normalizeQuery('DROP FUNCTION my_func; SYSTEM RELOAD FUNCTION my_func', true);
SELECT normalizeQuery('CREATE FUNCTION f LANGUAGE WASM ARGUMENTS (a Int32) RETURNS UInt64 FROM ''m'' ABI ROW_DIRECT', true);
SELECT normalizeQuery('CREATE FUNCTION f ARGUMENTS (a Int32) RETURNS Int32 ENGINE = Driver(image = ''i'') AS ''code''', true);
SELECT normalizeQuery('ALTER TABLE t EXECUTE expire_snapshots(''2024-01-01'')', true);
SELECT normalizeQuery('COPY t (a) TO STDOUT WITH (FORMAT csv, HEADER true)', true);
SELECT normalizeQuery('COPY t FROM STDIN CSV', true);
SELECT normalizeQuery('COPY t (a, b) TO STDOUT WITH (FORMAT csv, FORCE_QUOTE (a, name), HEADER true)', true);
SELECT normalizeQuery('COPY t FROM STDIN CSV FORCE NOT NULL a, b', true);
SELECT normalizeQuery('COPY t FROM STDIN WITH (FORMAT csv) WHERE (a > 1 AND lower(b) = ''x'')', true);
SELECT normalizeQuery('SELECT ARRAY[a, b]', true);
SELECT normalizeQuery('CREATE TABLE t (j JSON(SHARED a.b UInt8))', true);
SELECT normalizeQuery('CREATE WORKLOAD w IN p SETTINGS max_io_requests = 100 FOR r, weight = 2', true);
SELECT normalizeQuery('CREATE NAMED COLLECTION nc AS url = ''x'', my_key = 1; SELECT * FROM db.v(p = 1)', true);

-- Other places where a name is declared or used.
SELECT normalizeQuery('WITH c AS (SELECT 1 AS z) SELECT c.z, arrayMap(v -> v + z, arr), sum(z) OVER w FROM c JOIN (SELECT k FROM d) AS s USING (k) WINDOW w AS (PARTITION BY p)', true);
SELECT normalizeQuery('SELECT {p:UInt8}, {p:Array(String)}, p FROM {t:Identifier} AS {a:Identifier}; SET param_p = 1', true);
SELECT normalizeQuery('SELECT a FROM t; SELECT b, a', true);
SELECT normalizeQuery('  SELECT a, -- comment\n  1, 2, /* a */ b  ', true);

-- The text does not parse: a name that is also a keyword can stay after the place of the error.
SELECT normalizeQuery('SELECT secret FROM t WHERE x =', true);
SELECT normalizeQuery('[1, 2, 3, x]', true);
SELECT normalizeQuery('name = secret', true);
SELECT normalizeQuery('SELECT a FROM t WHERE (b = 1 ORDER BY secret, f(a)', true);
SELECT normalizeQuery('SELECT a FROM t WHERE b = ''not closed', true);
SELECT normalizeQuery('', true);

-- The parser throws different exceptions for these texts, but the function does not.
SELECT normalizeQuery('SET param_ = 1; SELECT secret', true);
SELECT normalizeQuery('SELECT secret FROM t LIMIT 1 WITH TIES', true);
SELECT normalizeQuery('CREATE USER u HOST IP ''1.2.3.x''; SELECT secret', true);
WITH normalizeQuery('SELECT ' || repeat('(', 3000) || 'secret', true) AS n SELECT length(n), n LIKE '%secret%', n LIKE '%id1';

-- Types and constness of the arguments.
SELECT normalizeQuery(materialize('SELECT a, b, a'), true), normalizeQuery(materialize(toLowCardinality('SELECT a, b, a')), true),
    normalizeQuery(materialize(toNullable('SELECT a, b, a')), true), normalizeQuery('SELECT a, b, a'::Dynamic, true);
SELECT normalizeQuery(q, true) FROM VALUES('q String', ('SELECT a'), (''), ('SELECT b, a'));
SELECT normalizeQuery('SELECT a', materialize(true)); -- { serverError ILLEGAL_COLUMN }
SELECT normalizeQuery('SELECT a', 'true'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT normalizeQuery('SELECT a', true, true); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- `highlightQuery` does not tell a built-in name from an identifier.
SELECT arrayMap(r -> (substring(q, r.begin + 1, r.end - r.begin), r.type), highlightQuery(q))
FROM VALUES('q String', ('CREATE TABLE t (a UInt64) ENGINE = Memory SETTINGS x = 1'));
