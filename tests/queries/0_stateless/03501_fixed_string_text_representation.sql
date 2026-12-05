-- Tags: no-fasttest
-- no-fasttest: uses base64Encode, which is not built in the fast test.
-- FixedString(N, 'representation'): values are stored as N raw bytes and converted from/to Hex, Base64, Base64URL or Base58 text.

SELECT '-- type names';
SELECT toTypeName(CAST('abc' AS FixedString(3))), toTypeName(CAST('abc' AS FixedString(3, 'Raw')));
SELECT toTypeName(CAST('0102' AS FixedString(2, 'hex'))), toTypeName(CAST('AQI=' AS FixedString(2, 'BASE64'))), toTypeName(CAST('AQI' AS FixedString(2, 'base64url'))), toTypeName(CAST('5y' AS FixedString(2, 'base58')));
SELECT CAST('abc' AS FixedString(3, 'Unknown')); -- { serverError BAD_ARGUMENTS }
SELECT CAST('abc' AS FixedString(3, 1)); -- { serverError UNEXPECTED_AST_STRUCTURE }
SELECT CAST('abc' AS FixedString(3, 'Hex', 'Hex')); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

DROP TABLE IF EXISTS fs_accounts;
DROP TABLE IF EXISTS fs_transfers;
DROP TABLE IF EXISTS fs_migration;

-- 32 bytes keys, the text order of the Base58 values differs from the order of bytes. index_granularity = 1 so that wrong primary key analysis would lose rows.
CREATE TABLE fs_accounts
(
    id FixedString(32, 'Base58'),
    id64 FixedString(32, 'Base64'),
    id64url FixedString(32, 'Base64URL'),
    idhex FixedString(32, 'Hex'),
    name String
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO fs_accounts (id, name) VALUES
    ('11111111111111111111111111111111', 'zero'),
    ('V8r5WP8Hq5HN6PN1kAXYUcskoSgvSVoYAqqjwsXQNtw', 'beta'),
    ('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', 'alpha'),
    ('EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y', 'gamma'),
    ('ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF', 'delta');

-- The same bytes in the other representations.
ALTER TABLE fs_accounts UPDATE id64 = id, id64url = id, idhex = id WHERE 1 SETTINGS mutations_sync = 2;

SELECT '-- output in the declared representation, sorted by bytes';
SELECT id, id64, id64url, idhex, name FROM fs_accounts ORDER BY id;

SELECT '-- output formats';
SELECT id, id64 FROM fs_accounts WHERE name = 'gamma' FORMAT TSV;
SELECT id, id64 FROM fs_accounts WHERE name = 'gamma' FORMAT CSV;
SELECT id, id64 FROM fs_accounts WHERE name = 'gamma' FORMAT JSONEachRow;
SELECT id, id64 FROM fs_accounts WHERE name = 'gamma' FORMAT Values;
SELECT '';
SELECT id64, id64url, idhex FROM fs_accounts WHERE name = 'alpha' FORMAT JSONEachRow;
SELECT id64 FROM fs_accounts WHERE name = 'alpha' FORMAT JSONEachRow SETTINGS output_format_json_escape_forward_slashes = 0;
SELECT id64, idhex FROM fs_accounts WHERE name = 'alpha' FORMAT CSV;
SELECT id64 FROM fs_accounts WHERE name = 'alpha' FORMAT XML SETTINGS output_format_write_statistics = 0;
SELECT '';

SELECT '-- stored bytes';
SELECT length(id), hex(id) = idhex, base58Encode(id) = toString(id), base64Encode(id64) = toString(id64) FROM fs_accounts WHERE name = 'gamma';

SELECT '-- toString and CAST to String return the text representation';
SELECT toString(id), CAST(id AS String), toString(id64), toString(id64url), toString(idhex) FROM fs_accounts WHERE name = 'alpha';
SELECT toTypeName(toString(id)), toString(id) = 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j' FROM fs_accounts WHERE name = 'alpha';

SELECT '-- equality with string constants uses the primary key';
SELECT name FROM fs_accounts WHERE id = 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y' SETTINGS force_primary_key = 1;
SELECT name FROM fs_accounts WHERE 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y' = id SETTINGS force_primary_key = 1;
SELECT name FROM fs_accounts WHERE id != 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y' ORDER BY name;
SELECT count() FROM fs_accounts WHERE id64 = base64Encode(base58Decode('EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y'));
SELECT count() FROM fs_accounts WHERE id = 'not base58 0OIl'; -- { serverError INCORRECT_DATA }
SELECT count() FROM fs_accounts WHERE id = '1'; -- { serverError INCORRECT_DATA }

SELECT '-- comparison with FixedString(32) holding the same bytes';
SELECT name FROM fs_accounts WHERE id = toFixedString(base58Decode('EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y'), 32) SETTINGS force_primary_key = 1;
SELECT count() FROM fs_accounts WHERE id = CAST(id64 AS FixedString(32));
SELECT count() FROM fs_accounts WHERE id = id64; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT count() FROM fs_accounts WHERE id = CAST('abc' AS FixedString(3)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT '-- comparison with a String column';
SELECT count() FROM fs_accounts WHERE id = materialize('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j');
SELECT count() FROM fs_accounts WHERE id = materialize('invalid!'); -- { serverError INCORRECT_DATA }

SELECT '-- toString is not monotonic for Base58 and Base64: neither the primary key nor reading in order must rely on it';
SELECT name FROM fs_accounts WHERE toString(id) = 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y';
SELECT name FROM fs_accounts WHERE toString(id) >= 'T' ORDER BY name;
SELECT groupArray(s) FROM (SELECT toString(id) AS s FROM fs_accounts ORDER BY toString(id));
SELECT groupArray(s) FROM (SELECT toString(id) AS s FROM fs_accounts ORDER BY toString(id) DESC LIMIT 2);

SELECT '-- top-K filtering uses the stored bytes as the threshold';
SELECT id FROM fs_accounts ORDER BY id LIMIT 2 SETTINGS use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 100;
SELECT id FROM fs_accounts ORDER BY id DESC LIMIT 2 SETTINGS use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 100;
SELECT id FROM fs_accounts ORDER BY id LIMIT 2 SETTINGS use_top_k_dynamic_filtering = 0;

SELECT '-- IN';
SELECT name FROM fs_accounts WHERE (id, name) IN ((toFixedString(base58Decode('EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y'), 32), 'gamma'), ('ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF', 'delta')) ORDER BY name;
SELECT name FROM fs_accounts WHERE id IN ('EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y', 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j') ORDER BY name SETTINGS force_primary_key = 1;
SELECT name FROM fs_accounts WHERE id NOT IN ('EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y', 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j') ORDER BY name;
SELECT name FROM fs_accounts WHERE id IN (SELECT id FROM fs_accounts WHERE name IN ('beta', 'delta')) ORDER BY name;
SELECT name FROM fs_accounts WHERE id IN (SELECT 'ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF') ORDER BY name;
SELECT 'ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF' IN (SELECT id FROM fs_accounts);
SELECT count() FROM fs_accounts WHERE id IN ('invalid!'); -- { serverError INCORRECT_DATA }

SELECT '-- arrays';
SELECT has([id], 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y'), hasAny([id], ['EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y']), hasAll([id], [id, 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y']), indexOf([id64, id64], 'xnoO/WwfBo+ye0zSkAoUMz07UIgt1RE28npxtsYGGCU=') FROM fs_accounts WHERE name = 'gamma';
SELECT name, has(['EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y', 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j'], id), indexOf(['TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y'], id), has([toString(id)], id) FROM fs_accounts ORDER BY name;
SELECT name FROM fs_accounts WHERE has(['EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y', 'ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF'], id) ORDER BY name;
SELECT has(['invalid!'], id) FROM fs_accounts; -- { serverError INCORRECT_DATA }
SELECT toTypeName([id, 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j']), [id, 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j'] FROM fs_accounts WHERE name = 'gamma';
SELECT groupArray(id) FROM (SELECT id FROM fs_accounts WHERE name IN ('gamma', 'alpha') ORDER BY id);
-- There is no common FixedString type for different representations.
SELECT [id, id64] FROM fs_accounts SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT toTypeName([id, id64]), [id, id64] FROM fs_accounts WHERE name = 'gamma' SETTINGS use_variant_as_common_type = 1;

SELECT '-- common type with String';
SELECT toTypeName(if(name = 'gamma', id, 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j')), if(name = 'gamma', id, 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j') FROM fs_accounts WHERE name IN ('gamma', 'delta') ORDER BY name;
SELECT id FROM (SELECT id FROM fs_accounts WHERE name = 'delta' UNION ALL SELECT 'V8r5WP8Hq5HN6PN1kAXYUcskoSgvSVoYAqqjwsXQNtw') ORDER BY id;
SELECT if(name = 'gamma', id, 'not base58!') FROM fs_accounts; -- { serverError INCORRECT_DATA }

SELECT '-- JOIN';
CREATE TABLE fs_transfers
(
    source FixedString(32, 'Base58'),
    destination FixedString(32, 'Base58'),
    destination_str String,
    amount UInt64,
    INDEX destination_bf destination TYPE bloom_filter GRANULARITY 1,
    INDEX destination_set destination TYPE set(100) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY (source, amount) SETTINGS index_granularity = 1;
INSERT INTO fs_transfers SELECT a.id, b.id, toString(b.id), number FROM fs_accounts AS a, fs_accounts AS b, numbers(2) AS n WHERE a.name = 'gamma' AND b.name != 'gamma';
SELECT a.name, sum(t.amount), count() FROM fs_transfers AS t INNER JOIN fs_accounts AS a ON t.destination = a.id GROUP BY a.name ORDER BY a.name;
SELECT a.name, count() FROM fs_transfers AS t INNER JOIN fs_accounts AS a ON t.destination_str = a.id GROUP BY a.name ORDER BY a.name;
SELECT a.name, count() FROM fs_transfers AS t INNER JOIN fs_accounts AS a ON toFixedString(base58Decode(t.destination_str), 32) = a.id GROUP BY a.name ORDER BY a.name;
SELECT t.destination, a.name FROM fs_transfers AS t LEFT JOIN fs_accounts AS a ON t.destination = a.id WHERE t.amount = 0 ORDER BY t.destination;

SELECT '-- skipping indexes';
SELECT count() FROM fs_transfers WHERE destination = 'ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF' SETTINGS force_data_skipping_indices = 'destination_bf';
SELECT count() FROM fs_transfers WHERE destination IN ('ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF', 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j') SETTINGS force_data_skipping_indices = 'destination_bf';
SELECT count() FROM fs_transfers WHERE destination = 'ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF' SETTINGS force_data_skipping_indices = 'destination_set';
SELECT count() FROM fs_transfers WHERE has(['ahUhdBiK524uzg5ihjoLrU5fnsaWnpzbJoKeAQPjeyF'], destination) SETTINGS force_data_skipping_indices = 'destination_bf';

SELECT '-- GROUP BY, DISTINCT, ORDER BY, aggregate functions';
SELECT destination, count() FROM fs_transfers GROUP BY destination ORDER BY destination;
SELECT DISTINCT source FROM fs_transfers;
SELECT uniqExact(destination), min(destination), max(destination), argMax(destination, (amount, destination)), any(source) FROM fs_transfers;
SELECT toTypeName(min(destination)), toTypeName(groupArray(destination)) FROM fs_transfers;

SELECT '-- Nullable, LowCardinality, Map, Tuple';
SELECT CAST(NULL AS Nullable(FixedString(32, 'Base58'))), CAST('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j' AS Nullable(FixedString(32, 'Base58')));
SELECT CAST('invalid!' AS Nullable(FixedString(32, 'Base58'))), accurateCastOrNull('invalid!', 'FixedString(32, \'Base58\')'), accurateCastOrNull('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', 'FixedString(32, \'Base58\')');
SELECT CAST(materialize('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j') AS LowCardinality(FixedString(32, 'Base58'))) AS x, toTypeName(x), x = 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j';
SELECT CAST(map('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', 'AQI='), 'Map(FixedString(32, \'Base58\'), FixedString(2, \'Base64\'))') AS m, toTypeName(m), m['TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j'], mapContains(m, 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j'), mapContainsKey(m, 'EMmg4BpEzf3RJwoZH9HFzQ1mmdm7gQEYqFa8k4ib3s4Y');
SELECT CAST(('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', '0102'), 'Tuple(a FixedString(32, \'Base58\'), b FixedString(2, \'Hex\'))') AS t, t.a = 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', t.b = '0x0102';
SELECT x FROM (SELECT CAST(arrayJoin(['TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j', NULL]) AS Nullable(FixedString(32, 'Base58'))) AS x) WHERE x = 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j';

SELECT '-- Dynamic and Variant keep the representation';
SELECT CAST(CAST('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j' AS FixedString(32, 'Base58')) AS Dynamic) AS d, dynamicType(d);
SELECT CAST(CAST('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j' AS FixedString(32, 'Base58')) AS Variant(UInt64, FixedString(32, 'Base58'))) AS v, variantType(v);
DROP TABLE IF EXISTS fs_dynamic;
CREATE TABLE fs_dynamic (d Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fs_dynamic SELECT CAST('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j' AS FixedString(32, 'Base58'));
INSERT INTO fs_dynamic SELECT CAST('0x0102' AS FixedString(2, 'Hex'));
SELECT d, dynamicType(d) FROM fs_dynamic ORDER BY dynamicType(d);
DROP TABLE fs_dynamic;
-- With max_types = 1, the second type is stored in the shared variant.
CREATE TABLE fs_dynamic (d Dynamic(max_types = 1)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO fs_dynamic VALUES (42::UInt64);
INSERT INTO fs_dynamic SELECT CAST('TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j' AS FixedString(32, 'Base58'));
OPTIMIZE TABLE fs_dynamic FINAL;
SELECT d, dynamicType(d), isDynamicElementInSharedData(d) FROM fs_dynamic ORDER BY dynamicType(d);
SELECT groupArray(d) FROM (SELECT d FROM fs_dynamic ORDER BY dynamicType(d));
DROP TABLE fs_dynamic;

SELECT '-- input formats';
SELECT * FROM format(JSONEachRow, 'id FixedString(32, \'Base58\'), h FixedString(2, \'Hex\')', '{"id":"TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j","h":"0x0aFF"}');
SELECT * FROM format(CSV, 'id FixedString(32, \'Base58\'), b FixedString(1, \'Base64URL\')', '"TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j",_w');
SELECT * FROM format(TSV, 'id FixedString(32, \'Base58\'), b FixedString(1, \'Base64\')', 'TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j\t/w==');
SELECT * FROM format(JSONEachRow, 'id FixedString(32, \'Base58\')', '{"id":"invalid!"}'); -- { serverError INCORRECT_DATA }
SELECT * FROM format(JSONEachRow, 'id FixedString(32, \'Base58\')', '{"id":"invalid!"}\n{"id":"TNEYcisRwH4QpzGBov7zrizG9VnddqNbDaYEqsfWe2j"}') SETTINGS input_format_allow_errors_num = 1;

SELECT '-- invalid values in INSERT';
INSERT INTO fs_accounts (id, name) VALUES ('invalid!', 'invalid'); -- { error INCORRECT_DATA }
INSERT INTO fs_accounts (id, name) SELECT 'invalid!', 'invalid'; -- { serverError INCORRECT_DATA }
SELECT count() FROM fs_accounts;

SELECT '-- persisted type';
DETACH TABLE fs_accounts;
ATTACH TABLE fs_accounts;
SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'fs_accounts' ORDER BY position;
SELECT id FROM fs_accounts WHERE name = 'beta';

SELECT '-- migration from FixedString(32)';
CREATE TABLE fs_migration (id FixedString(32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO fs_migration SELECT toFixedString(base58Decode('V8r5WP8Hq5HN6PN1kAXYUcskoSgvSVoYAqqjwsXQNtw'), 32);
ALTER TABLE fs_migration MODIFY COLUMN id FixedString(32, 'Base58') SETTINGS mutations_sync = 2;
SELECT id, toTypeName(id) FROM fs_migration WHERE id = 'V8r5WP8Hq5HN6PN1kAXYUcskoSgvSVoYAqqjwsXQNtw';

DROP TABLE fs_accounts;
DROP TABLE fs_transfers;
DROP TABLE fs_migration;

SELECT '-- Base58 of other sizes';
SELECT CAST('2g' AS FixedString(1, 'Base58')), hex(CAST('1' AS FixedString(1, 'Base58'))), hex(CAST('11' AS FixedString(2, 'Base58')));
SELECT CAST(base58Encode(unhex('00000102030405060708090a0b0c0d0e')) AS FixedString(16, 'Base58')) AS x, hex(x);
SELECT CAST(base58Encode(repeat('\xFF', 20)) AS FixedString(20, 'Base58')) AS x, length(toString(x));
SELECT CAST(base58Encode(repeat('\xFF', 64)) AS FixedString(64, 'Base58')) AS x, length(toString(x));
SELECT CAST(repeat('1', 64) AS FixedString(64, 'Base58')) = toFixedString(repeat('\0', 64), 64);
-- A value decoded to more than N bytes must be rejected without writing past the column buffer.
SELECT CAST(repeat('z', 10000) AS FixedString(16, 'Base58')); -- { serverError INCORRECT_DATA }
SELECT CAST(repeat('z', 23) AS FixedString(16, 'Base58')); -- { serverError INCORRECT_DATA }
SELECT CAST(base58Encode(repeat('\xFF', 17)) AS FixedString(16, 'Base58')); -- { serverError INCORRECT_DATA }
SELECT CAST(base58Encode(repeat('\xFF', 15)) AS FixedString(16, 'Base58')); -- { serverError INCORRECT_DATA }
SELECT CAST(repeat('z', 10000) AS FixedString(32, 'Base58')); -- { serverError INCORRECT_DATA }
SELECT CAST(repeat('z', 10000) AS FixedString(64, 'Base58')); -- { serverError INCORRECT_DATA }
SELECT CAST('' AS FixedString(32, 'Base58')); -- { serverError INCORRECT_DATA }

SELECT '-- Hex';
SELECT CAST('0x0aFF' AS FixedString(2, 'Hex')), CAST('0X0AFF' AS FixedString(2, 'Hex')), hex(CAST('0aff' AS FixedString(2, 'Hex')));
SELECT CAST('0g' AS FixedString(1, 'Hex')); -- { serverError INCORRECT_DATA }
SELECT CAST('0a0' AS FixedString(2, 'Hex')); -- { serverError INCORRECT_DATA }
SELECT CAST('0x' AS FixedString(1, 'Hex')); -- { serverError INCORRECT_DATA }
SELECT toString(x) FROM (SELECT arrayJoin(['0x01', '0x00', '0xff', '0x10']) AS s, CAST(s AS FixedString(1, 'Hex')) AS x) WHERE toString(x) > '0f' ORDER BY x;

SELECT '-- Base64 and Base64URL';
SELECT CAST('/w==' AS FixedString(1, 'Base64')), CAST('_w' AS FixedString(1, 'Base64URL')), CAST('_w==' AS FixedString(1, 'Base64URL')), CAST('/w==' AS FixedString(1, 'Base64URL'));
SELECT hex(CAST('AQID' AS FixedString(3, 'Base64'))), hex(CAST('AQID' AS FixedString(3, 'Base64URL')));
SELECT CAST('/w' AS FixedString(1, 'Base64')); -- { serverError INCORRECT_DATA }
SELECT CAST('AQID' AS FixedString(2, 'Base64')); -- { serverError INCORRECT_DATA }
SELECT CAST('AQID' AS FixedString(4, 'Base64')); -- { serverError INCORRECT_DATA }
SELECT CAST('!!!!' AS FixedString(3, 'Base64')); -- { serverError INCORRECT_DATA }
SELECT CAST(base64Encode(repeat('x', 10000)) AS FixedString(3, 'Base64')); -- { serverError INCORRECT_DATA }

SELECT '-- Raw is the default';
SELECT CAST('ab' AS FixedString(3, 'Raw')) = CAST('ab' AS FixedString(3)), toTypeName([CAST('ab' AS FixedString(3, 'Raw')), CAST('ab' AS FixedString(3))]);

SELECT '-- NULL rows are not parsed in comparisons and Map lookups';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x = arrayJoin(['6162', NULL]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x != arrayJoin(['6162', NULL]);
WITH map(CAST('6162' AS FixedString(2, 'Hex')), 1) AS m SELECT m[arrayJoin(['6162', NULL])];
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x = arrayJoin(['6162', 'zz']); -- { serverError INCORRECT_DATA }

SELECT '-- A String in IN with FixedString values and with a subquery';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x, CAST('6364' AS FixedString(2, 'Hex')) AS y
SELECT '6162' = x, '6162' IN (x, y), '6162' IN (SELECT x UNION ALL SELECT y), '6566' IN (x, y);

SELECT '-- Nested values that are already decoded are not parsed again';
SELECT CAST([CAST('6162' AS FixedString(2, 'Hex'))] AS Dynamic) = CAST([CAST('6162' AS FixedString(2, 'Hex'))] AS Dynamic);
SELECT CAST([CAST('6162' AS FixedString(2, 'Hex'))] AS Dynamic) = [CAST('6162' AS FixedString(2, 'Hex'))];
SELECT [CAST('6162' AS FixedString(2, 'Hex'))] = $$['6162']$$;
SELECT (CAST('6162' AS FixedString(2, 'Hex')), 1) = $$('6162', 1)$$;

SELECT '-- A bloom filter index does not skip the rows matched by a decoded value';
DROP TABLE IF EXISTS t_fs_bloom;
CREATE TABLE t_fs_bloom (s Array(String), v UInt64, INDEX idx s TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom VALUES (['abcd'], 1), (['6364'], 2), (['ABCD'], 3);
SELECT v FROM t_fs_bloom WHERE has(s, CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS use_skip_indexes = 1;
SELECT v FROM t_fs_bloom WHERE has(s, CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS use_skip_indexes = 0;
SELECT v FROM t_fs_bloom WHERE hasAny(s, [CAST('abcd' AS FixedString(2, 'Hex')), CAST('6364' AS FixedString(2, 'Hex'))]) ORDER BY v SETTINGS use_skip_indexes = 1;
DROP TABLE t_fs_bloom;

SELECT '-- Base58 is limited to a size where the quadratic conversion is cheap';
SELECT toString(CAST(base58Encode(repeat('a', 1000)) AS FixedString(1000, 'Base58'))) = base58Encode(repeat('a', 1000)) SETTINGS allow_suspicious_fixed_string_types = 1;
SELECT CAST('a', 'FixedString(1025, \'Base58\')') SETTINGS allow_suspicious_fixed_string_types = 1; -- { serverError ARGUMENT_OUT_OF_BOUND }

SELECT '-- A typed partition value is not parsed again';
DROP TABLE IF EXISTS t_fs_partition;
CREATE TABLE t_fs_partition (id FixedString(2, 'Base58'), label String) ENGINE = MergeTree ORDER BY id PARTITION BY id;
INSERT INTO t_fs_partition VALUES ('AKb', 'target'), ('zz', 'other');
ALTER TABLE t_fs_partition DROP PARTITION CAST('AKb' AS FixedString(2, 'Base58'));
SELECT toString(id), label FROM t_fs_partition;
DROP TABLE t_fs_partition;

SELECT '-- An invalid key of a Map is an error, also when the lookup column is Nullable';
WITH map(CAST('0000' AS FixedString(2, 'Hex')), 7) AS m SELECT m[arrayJoin(['0000', 'zz', NULL])]; -- { serverError INCORRECT_DATA }
WITH map(CAST('0000' AS FixedString(2, 'Hex')), 7) AS m SELECT m[arrayJoin(['0000', NULL])];

SELECT '-- LowCardinality, null-safe comparison and other spellings of the same bytes';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x = toLowCardinality(arrayJoin(['6162', '6364']));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x = toLowCardinality(arrayJoin(['6162', NULL]));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, arrayJoin(['6162', NULL]));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x, CAST('6364' AS FixedString(2, 'Hex')) AS y
SELECT 'ABCD' = x, 'ABCD' IN (x, y), 'ABCD' IN (SELECT x UNION ALL SELECT y);
WITH [CAST('6162' AS FixedString(2, 'Hex'))] AS x, [CAST('6364' AS FixedString(2, 'Hex'))] AS y
SELECT ['6162'] = x, ['6162'] IN (x, y), ['6162'] IN (SELECT x UNION ALL SELECT y);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x
SELECT has([toLowCardinality('ABCD')], x), has(['ABCD'], x), countEqual([toLowCardinality('ABCD'), toLowCardinality('abcd')], x), countEqual(['ABCD', 'abcd'], x);
WITH [CAST('6162' AS FixedString(2, 'Hex'))] AS x SELECT has([x], ['6162']), has(materialize([x]), ['6162']);

SELECT '-- A bloom filter index with a set of decoded values';
DROP TABLE IF EXISTS t_fs_bloom_in;
CREATE TABLE t_fs_bloom_in (s String, v UInt64, INDEX idx s TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom_in VALUES ('abcd', 1), ('6364', 2), ('ABCD', 3);
SELECT v FROM t_fs_bloom_in WHERE s IN (SELECT CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS use_skip_indexes = 1;
SELECT v FROM t_fs_bloom_in WHERE s IN (SELECT CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_in;

SELECT '-- JSON';
SELECT hex(j.id) FROM format(JSONEachRow, 'j JSON(id FixedString(2, \'Hex\'))', '{"j":{"id":"6162"}}');
SELECT hex(j.id) FROM format(JSONEachRow, 'j JSON(id FixedString(2, \'Hex\'))', '{"j":{"id":"ab"}}'); -- { serverError INCORRECT_DATA }
SELECT hex(JSONExtract('"6162"', 'FixedString(2, \'Hex\')')), hex(JSONExtract('{"a":"6162"}', 'a', 'LowCardinality(FixedString(2, \'Hex\'))'));

SELECT '-- An empty String is not a valid text, whether it is constant or not, and the NULL rows are skipped';
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x = materialize(''); -- { serverError INCORRECT_DATA }
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x <= materialize(''); -- { serverError INCORRECT_DATA }
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x >= materialize(''); -- { serverError INCORRECT_DATA }
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x = arrayJoin(['0000', NULL]);
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, arrayJoin(['0000', NULL]));
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT isDistinctFrom(arrayJoin([NULL, '0000']), x);

SELECT '-- Constants in both domains are not folded in a conjunction';
SELECT s, s = 'ABCD', s = CAST('abcd' AS FixedString(2, 'Hex')), (s = 'ABCD') AND (s = CAST('abcd' AS FixedString(2, 'Hex')))
FROM (SELECT arrayJoin(['ABCD', 'abcd']) AS s) ORDER BY s;

SELECT '-- A Map with String keys is indexed by a FixedString like mapContains and has';
WITH map('ABCD', 7) AS m, CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT m[x], mapContains(m, x), has(mapKeys(m), x);
WITH map('ABCD', 7, '6364', 8) AS m, CAST('6364' AS FixedString(2, 'Hex')) AS x SELECT m[x], mapContains(m, x), m[materialize(x)];
WITH map('ABCD', 7) AS m, CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT materialize(m)[x], materialize(m)[materialize(x)], materialize(m)[CAST('6162' AS FixedString(2, 'Hex'))];

SELECT '-- A multi-key IN with a String and a FixedString';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT ('ABCD', 1) = (x, 1), ('ABCD', 1) IN ((x, 1)), ('ABCD', 1) IN (SELECT (x, 1));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT ('ABCD', 1) IN ((x, 1), (x, 2)), ('ABCD', 3) IN ((x, 1), (x, 2));

SELECT '-- IN with a single-element tuple, nested tuples and a list that starts with a String';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x
SELECT tuple('ABCD') = tuple(x), tuple('ABCD') IN (tuple(x)), tuple('ABCD') IN (SELECT tuple(x));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT 'ABCD' = x, 'ABCD' IN ('0000', x), 'ABCD' IN (x, '0000');
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT (('ABCD', 1), 2) IN (((x, 1), 2));

SELECT '-- LowCardinality dictionary default is not parsed in null-safe comparison and Map lookups';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, toLowCardinality(arrayJoin(['6162', '6364'])));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, toLowCardinality(arrayJoin(['6162', NULL])));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isDistinctFrom(x, toLowCardinality(arrayJoin(['6162', '6364'])));
WITH map(CAST('6162' AS FixedString(2, 'Hex')), 7) AS m SELECT m[toLowCardinality(arrayJoin(['6162', '6364']))];
WITH map(CAST('6162' AS FixedString(2, 'Hex')), 7) AS m SELECT m[toLowCardinality(arrayJoin(['6162', NULL]))];

SELECT '-- Constants are not decoded twice: tuple comparison, query parameters, remote queries';
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS needle
SELECT toString(x), x = needle, (x, 1) = (needle, 1)
FROM (SELECT CAST(arrayJoin(['AKb', 'zz']) AS FixedString(2, 'Base58')) AS x) ORDER BY 1;
SET param_p = 'AKb';
SELECT {p:FixedString(2, 'Base58')}, hex({p:FixedString(2, 'Base58')});
SET param_q = 'ab12';
SELECT hex({q:FixedString(2, 'Hex')}), hex({q:Nullable(FixedString(2, 'Hex'))});
DROP TABLE IF EXISTS t_fs_remote;
CREATE TABLE t_fs_remote (id FixedString(2, 'Base58'), label String) ENGINE = Memory;
INSERT INTO t_fs_remote VALUES ('AKb', 'target'), ('zz', 'other');
SELECT id, label FROM remote('127.0.0.2', currentDatabase(), t_fs_remote) WHERE id = CAST('AKb' AS FixedString(2, 'Base58'));
DROP TABLE t_fs_remote;

SELECT '-- The conversion of a block of large Base58 values obeys the time limit';
SELECT sum(length(toString(CAST(toFixedString(materialize(repeat('a', 1024)), 1024) AS FixedString(1024, 'Base58')))))
FROM numbers(262144)
SETTINGS allow_suspicious_fixed_string_types = 1, max_block_size = 262144, max_execution_time = 1, timeout_before_checking_execution_speed = 0; -- { serverError TIMEOUT_EXCEEDED }

SELECT '-- IN with a column on the left, a single Array or Map member and a nullable tuple';
SELECT s IN (CAST('abcd' AS FixedString(2, 'Hex'))) FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364']) AS s);
SELECT s IN (CAST('abcd' AS FixedString(2, 'Hex')), CAST('6364' AS FixedString(2, 'Hex'))), toLowCardinality(s) IN (CAST('abcd' AS FixedString(2, 'Hex')))
FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364', '0000']) AS s);
SELECT s IN (CAST('abcd' AS FixedString(2, 'Hex'))) FROM (SELECT arrayJoin(['ABCD', NULL, '6364'])::Nullable(String) AS s);
SELECT (s, 1) IN ((CAST('abcd' AS FixedString(2, 'Hex')), 1)) FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364']) AS s);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT ['ABCD'] = [x], ['ABCD'] IN ([x]), ['ABCD'] IN ([x], [x]), ['ABCD'] IN (SELECT [x]);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT map('ABCD', 1) = map(x, 1), map('ABCD', 1) IN (map(x, 1)), map('ABCD', 1) IN (SELECT map(x, 1));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT CAST(('ABCD', 1) AS Nullable(Tuple(String, UInt8))) IN ((x, 1));

SELECT '-- A nullable tuple is compared without its NULL rows';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT tuple(x) = arrayJoin([tuple('6162'), NULL]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(tuple(x), arrayJoin([tuple('6162'), NULL]));

SELECT '-- The text output of a block of large Base58 values obeys the time limit';
SELECT sum(length(formatRowNoNewline('TSV', CAST(toFixedString(materialize(repeat('a', 1024)), 1024) AS FixedString(1024, 'Base58')))))
FROM numbers(262144)
SETTINGS allow_suspicious_fixed_string_types = 1, max_block_size = 262144, max_execution_time = 1, timeout_before_checking_execution_speed = 0; -- { serverError TIMEOUT_EXCEEDED }

SELECT '-- IN with a subquery of Strings parses them as the text representation';
DROP TABLE IF EXISTS t_fs_subquery;
CREATE TABLE t_fs_subquery (id FixedString(2, 'Hex'), v UInt8) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_fs_subquery VALUES ('abcd', 1), ('6364', 2), ('0000', 3), ('ffff', 4);
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'ABCD');
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'abcd');
SELECT v FROM t_fs_subquery WHERE id IN (SELECT arrayJoin(['ABCD', '0000'])) ORDER BY v;
SELECT v FROM t_fs_subquery WHERE id IN (SELECT arrayJoin(['ABCD', NULL])::Nullable(String));
SELECT v FROM t_fs_subquery WHERE (id, v) IN (SELECT 'ABCD', 1);
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'ABCD' UNION ALL SELECT '6364') ORDER BY v;
SELECT v FROM t_fs_subquery WHERE id NOT IN (SELECT 'ABCD') ORDER BY v;
SELECT v FROM t_fs_subquery WHERE id IN (SELECT toLowCardinality('ABCD'));
SELECT CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'ABCD'), CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'abcd');
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'zz'); -- { serverError INCORRECT_DATA }
DROP TABLE t_fs_subquery;

SELECT '-- transform and CASE match by the bytes in both directions';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x
SELECT CASE x WHEN 'ABCD' THEN 'yes' ELSE 'no' END, CASE 'ABCD' WHEN x THEN 'yes' ELSE 'no' END, CASE '6364' WHEN x THEN 'yes' ELSE 'no' END;
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform('ABCD', [x], [1], 0), transform('6364', [x], ['a'], 'unchanged');
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364']) AS s);
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', NULL, '6364'])::Nullable(String) AS s);
SELECT transform(toLowCardinality(s), [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', '6364']) AS s);
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit']) FROM (SELECT arrayJoin(['ABCD', '6364']) AS s);

SELECT '-- the set of a subquery depends on the type of the left side';
SELECT CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'ABCD') AS h, 'abcd' IN (SELECT 'ABCD') AS s;
SELECT 'abcd' IN (SELECT 'ABCD') AS s, CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'ABCD') AS h;

SELECT '-- IN with a subquery of Array, Map and Tuple values';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT [x] IN (SELECT ['ABCD']), map(x, 1) IN (SELECT map('ABCD', 1)), tuple(x) IN (SELECT tuple('ABCD'));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT [x] IN (SELECT ['zz']); -- { serverError INCORRECT_DATA }

SELECT '-- invalid text is an error and is not a NULL';
SELECT has([CAST('0000' AS FixedString(2, 'Hex')), NULL], s) FROM (SELECT arrayJoin(['zz', '0000'])::Nullable(String) AS s); -- { serverError INCORRECT_DATA }
SELECT has([CAST('0000' AS FixedString(2, 'Hex')), NULL], s) FROM (SELECT arrayJoin(['0000', NULL, '6364'])::Nullable(String) AS s);
SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) IN (SELECT toNullable('zz')) SETTINGS transform_null_in = 1; -- { serverError INCORRECT_DATA }
SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) IN (SELECT CAST(NULL AS Nullable(String))) SETTINGS transform_null_in = 1;
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', 'zz'])::Nullable(String) AS s); -- { serverError INCORRECT_DATA }

SELECT '-- invalid text is an error in array functions, array comparison and join keys';
SELECT hasAny([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [toNullable('zz')]); -- { serverError INCORRECT_DATA }
SELECT hasAll([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [toNullable('zz')]); -- { serverError INCORRECT_DATA }
SELECT hasSubstr([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [toNullable('zz')]); -- { serverError INCORRECT_DATA }
SELECT [CAST(NULL AS Nullable(FixedString(2, 'Hex')))] = [toNullable('zz')]; -- { serverError INCORRECT_DATA }
SELECT hasAny([CAST('abcd' AS Nullable(FixedString(2, 'Hex'))), NULL], [toNullable('ABCD')]), hasAny([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [CAST(NULL AS Nullable(String))]);
SELECT [CAST('abcd' AS Nullable(FixedString(2, 'Hex')))] = [toNullable('ABCD')];
SELECT count() FROM (SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT toNullable('zz') AS k) b ON isNotDistinctFrom(a.k, b.k); -- { serverError INCORRECT_DATA }
SELECT count() FROM (SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT toNullable('zz') AS k) b ON isNotDistinctFrom(a.k, b.k) SETTINGS query_plan_use_new_logical_join_step = 0; -- { serverError INCORRECT_DATA }
SELECT count() FROM (SELECT CAST('abcd' AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT toNullable('ABCD') AS k) b ON isNotDistinctFrom(a.k, b.k);
SELECT count() FROM (SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT CAST(NULL AS Nullable(String)) AS k) b ON isNotDistinctFrom(a.k, b.k);

SELECT '-- IN with a Set table';
DROP TABLE IF EXISTS t_fs_set_string;
DROP TABLE IF EXISTS t_fs_set_fs;
CREATE TABLE t_fs_set_string (s String) ENGINE = Set;
CREATE TABLE t_fs_set_fs (s FixedString(2, 'Hex')) ENGINE = Set;
INSERT INTO t_fs_set_string VALUES ('ABCD');
INSERT INTO t_fs_set_fs VALUES ('ABCD');
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT x IN t_fs_set_string; -- { serverError UNSUPPORTED_METHOD }
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT x IN t_fs_set_fs;
SELECT 'ABCD' IN t_fs_set_string;
DROP TABLE t_fs_set_string;
DROP TABLE t_fs_set_fs;

SELECT '-- NULL rows in if, multiIf, CASE, ifNull and array';
SELECT if(i = 0, CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL));
SELECT multiIf(i = 0, CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL));
SELECT CASE WHEN i = 0 THEN CAST('abcd' AS FixedString(2, 'Hex')) ELSE s END FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL));
SELECT if(i = 0, CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL)) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT ifNull(s, CAST('abcd' AS FixedString(2, 'Hex'))) FROM VALUES('s Nullable(String)', ('ABCD'), (NULL));
SELECT [CAST('abcd' AS FixedString(2, 'Hex')), s] FROM VALUES('s Nullable(String)', ('ABCD'), (NULL));
SELECT array(CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('s Nullable(String)', ('ABCD'), (NULL), ('zz')); -- { serverError INCORRECT_DATA }

SELECT '-- IN with a Set table of FixedString and a String probe';
DROP TABLE IF EXISTS t_fs_set_probe;
CREATE TABLE t_fs_set_probe (id FixedString(2, 'Hex')) ENGINE = Set;
INSERT INTO t_fs_set_probe VALUES ('abcd');
SELECT 'ABCD' IN t_fs_set_probe, 'abcd' IN t_fs_set_probe, '6364' IN t_fs_set_probe;
DROP TABLE t_fs_set_probe;

SELECT '-- IN rejects the FixedString types that = rejects';
SELECT CAST('AKb' AS FixedString(2, 'Base58')) IN (CAST('7a7a' AS FixedString(2, 'Hex'))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST('AKb' AS FixedString(2, 'Base58')) IN (SELECT CAST('7a7a' AS FixedString(2, 'Hex'))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT [CAST('AKb' AS FixedString(2, 'Base58'))] IN ([CAST('7a7a' AS FixedString(2, 'Hex'))]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST('7a7a' AS FixedString(2, 'Hex')) IN (CAST('7a7a' AS FixedString(2, 'Hex')), toFixedString('zz', 2));

SELECT '-- A LowCardinality constant sent to a shard keeps its value';
DROP TABLE IF EXISTS t_fs_remote_lc;
CREATE TABLE t_fs_remote_lc (id FixedString(2, 'Base58'), label String) ENGINE = Memory;
INSERT INTO t_fs_remote_lc VALUES ('AKb', 'target'), ('zz', 'other');
SELECT id, label FROM t_fs_remote_lc WHERE id = CAST('AKb' AS LowCardinality(FixedString(2, 'Base58')));
SELECT id, label FROM remote('127.0.0.2', currentDatabase(), t_fs_remote_lc) WHERE id = CAST('AKb' AS LowCardinality(FixedString(2, 'Base58')));
DROP TABLE t_fs_remote_lc;

SELECT '-- IN a subquery that returns one tuple of several elements';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT (x, 1) = ('ABCD', 1), (x, 1) IN (('ABCD', 1)), (x, 1) IN (SELECT ('ABCD', 1)), (x, 1) IN (SELECT 'ABCD', 1);

SELECT '-- IN a Set table with a composite key that holds a String';
DROP TABLE IF EXISTS t_fs_set_composite;
CREATE TABLE t_fs_set_composite (id Array(Tuple(String, FixedString(2, 'Hex')))) ENGINE = Set;
INSERT INTO t_fs_set_composite VALUES ([('ABCD', '6364')]);
WITH [(CAST('abcd' AS FixedString(2, 'Hex')), '6364')] AS x SELECT x IN t_fs_set_composite; -- { serverError UNSUPPORTED_METHOD }
DROP TABLE t_fs_set_composite;

SELECT '-- ALTER a FixedString key to LowCardinality(FixedString)';
DROP TABLE IF EXISTS t_fs_alter_lc;
CREATE TABLE t_fs_alter_lc (id FixedString(2)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_fs_alter_lc VALUES ('ab');
ALTER TABLE t_fs_alter_lc MODIFY COLUMN id LowCardinality(FixedString(2));
SELECT id, toTypeName(id) FROM t_fs_alter_lc;
DROP TABLE t_fs_alter_lc;

SELECT '-- Short-circuit of a conditional function converts only the rows that the result takes';
SELECT if(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT if(s = '6162', lower(s), CAST('6162' AS FixedString(2, 'Hex'))) FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT multiIf(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), s = 'zz', CAST('6161' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT CASE WHEN s = '6162' THEN CAST('6162' AS FixedString(2, 'Hex')) ELSE lower(s) END FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT if(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364']) AS s) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT if(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', 'zz']) AS s); -- { serverError INCORRECT_DATA }
SELECT multiIf(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), s = '6364', CAST('6161' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364', 'zz']) AS s); -- { serverError INCORRECT_DATA }
SELECT multiIf(c, CAST('6162' AS FixedString(2, 'Hex')), c2, CAST('6161' AS FixedString(2, 'Hex')), lower(s)) FROM VALUES('c Nullable(UInt8), c2 UInt8, s String', (1, 0, 'x'), (NULL, 1, 'y'), (NULL, 0, '6364'), (0, 0, '6465'));

SELECT '-- A typed identifier as a parameter of an aggregate function';
SELECT groupArrayInsertAt(CAST('AKb' AS FixedString(2, 'Base58')), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt('AKb', 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);

SELECT '-- The values table function with a nested String';
SELECT * FROM values('v Array(String)', [CAST('6162' AS FixedString(2, 'Hex'))]);
SELECT * FROM values('v Tuple(String, UInt8)', (CAST('6162' AS FixedString(2, 'Hex')), 1));
SELECT CAST([CAST('6162' AS FixedString(2, 'Hex'))] AS Array(String));

SELECT '-- A JOIN keeps the trailing zero byte of an invalid text';
SELECT count() FROM (SELECT CAST('6162' AS FixedString(2, 'Hex')) AS k) AS a INNER JOIN (SELECT '6162\0' AS k) AS b ON a.k = b.k; -- { serverError INCORRECT_DATA }
SELECT CAST('6162' AS FixedString(2, 'Hex')) = '6162\0'; -- { serverError INCORRECT_DATA }
SELECT count() FROM (SELECT CAST('6162' AS FixedString(2, 'Hex')) AS k) AS a INNER JOIN (SELECT '6162' AS k) AS b ON a.k = b.k;

SELECT '-- Map and transform reject FixedString types with different representations';
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS a, CAST('7a7a' AS FixedString(2, 'Hex')) AS b SELECT map(a, 7)[b]; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS a, CAST('7a7a' AS FixedString(2, 'Hex')) AS b SELECT transform(a, [b], [1], 0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS a SELECT map(a, 7)[a], transform(a, [a], [1], 0), map(a, 7)['AKb'], transform('AKb', [a], [1], 0);

SELECT '-- transform with composite probes holding a String that faces a represented FixedString';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(tuple('ABCD'), [tuple(x)], [1], 0), transform(tuple(x), [tuple('ABCD')], [1], 0), tuple('ABCD') = tuple(x);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(['ABCD'], [[x]], [1], 0), transform([x], [['ABCD']], [1], 0), ['ABCD'] = [x];
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(map('ABCD', 1), [map(x, 1)], [1], 0), transform(map(x, 1), [map('ABCD', 1)], [1], 0), map('ABCD', 1) = map(x, 1);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(s, [tuple(x)], [1], 0) FROM (SELECT arrayJoin([tuple('ABCD'), tuple('abcd'), tuple('6364')]) AS s);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(s, [[x]], [1], 0) FROM (SELECT arrayJoin([['ABCD'], ['abcd'], ['6364']]) AS s);

SELECT '-- Conjunction of comparisons with nested Strings';
WITH [CAST('abcd' AS FixedString(2, 'Hex'))] AS x SELECT s = ['ABCD'], s = x, s = ['ABCD'] AND s = x FROM (SELECT arrayJoin([['ABCD'], ['abcd']]) AS s);
WITH [CAST('abcd' AS FixedString(2, 'Hex'))] AS x SELECT s FROM (SELECT arrayJoin([['ABCD'], ['abcd']]) AS s) WHERE s = ['ABCD'] AND s = x;

SELECT '-- Distributed table: both shards read the same table, so every row comes once for each shard that the query is sent to';
DROP TABLE IF EXISTS t_fs_shard_string;
DROP TABLE IF EXISTS t_fs_shard_string_dist;
CREATE TABLE t_fs_shard_string (s String) ENGINE = Memory;
CREATE TABLE t_fs_shard_string_dist AS t_fs_shard_string ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_string, cityHash64(s));
INSERT INTO t_fs_shard_string VALUES ('ABCD'), ('abcd'), ('6364');
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST('abcd' AS FixedString(2, 'Hex')) ORDER BY s SETTINGS optimize_skip_unused_shards = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST('abcd' AS FixedString(2, 'Hex')) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s IN (CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
DROP TABLE t_fs_shard_string_dist;
DROP TABLE t_fs_shard_string;

SELECT '-- Distributed IN list of a represented FixedString is not rewritten';
DROP TABLE IF EXISTS t_fs_shard_ids;
DROP TABLE IF EXISTS t_fs_shard_ids_dist;
CREATE TABLE t_fs_shard_ids (id FixedString(2, 'Base58')) ENGINE = Memory;
CREATE TABLE t_fs_shard_ids_dist AS t_fs_shard_ids ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_ids, cityHash64(id));
INSERT INTO t_fs_shard_ids VALUES ('11'), ('4k8'), ('4k9'), ('4kA'), ('4kB');
SELECT id FROM t_fs_shard_ids_dist WHERE id IN (CAST('4k8' AS FixedString(2, 'Base58')), CAST('4k9' AS FixedString(2, 'Base58')), CAST('4kA' AS FixedString(2, 'Base58')), CAST('4kB' AS FixedString(2, 'Base58'))) ORDER BY id SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1;
DROP TABLE t_fs_shard_ids_dist;
DROP TABLE t_fs_shard_ids;

SELECT '-- Aggregate function parameter of a represented FixedString carried by Dynamic or Variant';
SELECT groupArrayInsertAt(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt(CAST('AKb' AS Variant(FixedString(2, 'Base58'), UInt64)), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt(CAST('ab' AS Dynamic), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);

SELECT '-- Distributed table: a Dynamic or Variant constant of a represented FixedString is not a bound of a String key';
DROP TABLE IF EXISTS t_fs_shard_string;
DROP TABLE IF EXISTS t_fs_shard_string_dist;
CREATE TABLE t_fs_shard_string (s String) ENGINE = Memory;
CREATE TABLE t_fs_shard_string_dist AS t_fs_shard_string ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_string, cityHash64(s));
INSERT INTO t_fs_shard_string VALUES ('ABCD'), ('abcd'), ('6364');
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic) ORDER BY s SETTINGS optimize_skip_unused_shards = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
SELECT s FROM t_fs_shard_string_dist WHERE s = CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) ORDER BY s SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 0;
DROP TABLE t_fs_shard_string_dist;
DROP TABLE t_fs_shard_string;

SELECT '-- Index analysis: nested Strings compared with represented FixedString values';
DROP TABLE IF EXISTS t_fs_index_minmax;
CREATE TABLE t_fs_index_minmax (s Array(String), m Map(String, UInt8), t Tuple(String, UInt8), v UInt64, INDEX ix_s s TYPE minmax GRANULARITY 1, INDEX ix_m m TYPE minmax GRANULARITY 1, INDEX ix_t t TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_index_minmax VALUES (['ABCD'], map('ABCD', 1), ('ABCD', 1), 1), (['abcd'], map('abcd', 1), ('abcd', 1), 2), (['6364'], map('6364', 1), ('6364', 1), 3);
SELECT s FROM t_fs_index_minmax WHERE s = [CAST('abcd' AS FixedString(2, 'Hex'))] ORDER BY s;
SELECT m FROM t_fs_index_minmax WHERE m = map(CAST('abcd' AS FixedString(2, 'Hex')), 1) ORDER BY v;
SELECT t FROM t_fs_index_minmax WHERE t = tuple(CAST('abcd' AS FixedString(2, 'Hex')), 1) ORDER BY v;
DROP TABLE t_fs_index_minmax;
DROP TABLE IF EXISTS t_fs_index_key;
CREATE TABLE t_fs_index_key (s Array(String), v UInt64) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO t_fs_index_key VALUES (['ABCD'], 1), (['6364'], 2), (['abcd'], 3), (['ef01'], 4);
SELECT s FROM t_fs_index_key WHERE s = [CAST('abcd' AS FixedString(2, 'Hex'))] ORDER BY v;
SELECT s FROM t_fs_index_key WHERE s IN ([CAST('abcd' AS FixedString(2, 'Hex'))]) ORDER BY v;
DROP TABLE t_fs_index_key;

SELECT '-- Index, primary key and partition analysis: IN, ORDER BY and carriers with nested Strings';
DROP TABLE IF EXISTS t_fs_nested_minmax;
DROP TABLE IF EXISTS t_fs_nested_key;
DROP TABLE IF EXISTS t_fs_nested_partition;
CREATE TABLE t_fs_nested_minmax (c Array(String), v UInt64, INDEX ix c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
CREATE TABLE t_fs_nested_key (c Map(String, UInt8), v UInt64) ENGINE = MergeTree ORDER BY (c, v) SETTINGS index_granularity = 1;
CREATE TABLE t_fs_nested_partition (c Tuple(String, UInt8), v UInt64) ENGINE = MergeTree PARTITION BY c ORDER BY v;
INSERT INTO t_fs_nested_minmax VALUES (['ABCD'], 1), (['abcd'], 2), (['6364'], 3);
INSERT INTO t_fs_nested_key VALUES (map('ABCD', 1), 1), (map('abcd', 1), 2), (map('6364', 1), 3);
INSERT INTO t_fs_nested_partition VALUES (('ABCD', 1), 1), (('abcd', 1), 2), (('6364', 1), 3);
SELECT v FROM t_fs_nested_minmax WHERE c IN ([CAST('abcd' AS FixedString(2, 'Hex'))]) ORDER BY v;
SELECT v FROM t_fs_nested_minmax WHERE c IN (SELECT [CAST('abcd' AS FixedString(2, 'Hex'))]) ORDER BY v;
SELECT v FROM t_fs_nested_key WHERE c = map(CAST('abcd' AS FixedString(2, 'Hex')), 1) ORDER BY v;
SELECT v FROM t_fs_nested_key WHERE c IN (map(CAST('abcd' AS FixedString(2, 'Hex')), 1)) ORDER BY v;
SELECT v FROM t_fs_nested_partition WHERE c IN (tuple(CAST('abcd' AS FixedString(2, 'Hex')), 1)) ORDER BY v;
SELECT v FROM t_fs_nested_partition WHERE c = tuple(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), 1) ORDER BY v;
SELECT v FROM t_fs_nested_partition WHERE c = tuple(CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)), 1) ORDER BY v;
CREATE TABLE t_fs_hex_partition (c Tuple(FixedString(2, 'Hex'), UInt8), v UInt64) ENGINE = MergeTree PARTITION BY c ORDER BY v;
INSERT INTO t_fs_hex_partition VALUES (('abcd', 1), 1), (('6364', 1), 2);
SELECT v FROM t_fs_hex_partition WHERE c = tuple(CAST('ABCD' AS Dynamic), 1) ORDER BY v;
SELECT v FROM t_fs_hex_partition WHERE c = tuple(CAST('abcd' AS Variant(String, UInt64)), 1) ORDER BY v;
DROP TABLE t_fs_hex_partition;
DROP TABLE t_fs_nested_minmax;
DROP TABLE t_fs_nested_key;
DROP TABLE t_fs_nested_partition;

SELECT '-- Distributed IN list of Map keys carried by Dynamic is not rewritten';
DROP TABLE IF EXISTS t_fs_shard_map;
DROP TABLE IF EXISTS t_fs_shard_map_dist;
CREATE TABLE t_fs_shard_map (c Map(String, UInt8), v UInt64) ENGINE = MergeTree ORDER BY v;
CREATE TABLE t_fs_shard_map_dist AS t_fs_shard_map ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_fs_shard_map, cityHash64(c));
INSERT INTO t_fs_shard_map VALUES (map('ABCD', 1), 1), (map('abcd', 1), 2);
SELECT DISTINCT v FROM t_fs_shard_map_dist WHERE c IN (map(CAST(CAST('abcd' AS FixedString(2, 'Hex')) AS Dynamic), 1), map(CAST(CAST('6364' AS FixedString(2, 'Hex')) AS Dynamic), 1)) ORDER BY v SETTINGS optimize_skip_unused_shards = 1, optimize_skip_unused_shards_rewrite_in = 1;
DROP TABLE t_fs_shard_map_dist;
DROP TABLE t_fs_shard_map;

SELECT '-- A bloom filter index on Map keys or values does not skip the rows matched by a decoded value';
DROP TABLE IF EXISTS t_fs_bloom_map_values;
DROP TABLE IF EXISTS t_fs_bloom_map_keys;
CREATE TABLE t_fs_bloom_map_values (m Map(String, FixedString(2, 'Hex')), v UInt64, INDEX idx mapValues(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
CREATE TABLE t_fs_bloom_map_keys (m Map(String, UInt8), v UInt64, INDEX idx mapKeys(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom_map_values VALUES (map('k', CAST('abcd' AS FixedString(2, 'Hex'))), 1), (map('k', CAST('6364' AS FixedString(2, 'Hex'))), 2);
INSERT INTO t_fs_bloom_map_keys VALUES (map('abcd', 1), 1), (map('ABCD', 1), 2), (map('ef01', 1), 3);
SELECT v FROM t_fs_bloom_map_values WHERE m['k'] = 'ABCD' ORDER BY v;
SELECT v FROM t_fs_bloom_map_values WHERE m['k'] = 'abcd' ORDER BY v SETTINGS use_skip_indexes = 0;
SELECT v FROM t_fs_bloom_map_keys WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v;
SELECT v FROM t_fs_bloom_map_keys WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_map_values;
DROP TABLE t_fs_bloom_map_keys;

SELECT '-- A bloom filter index of a represented column does not decode the bytes of a Dynamic constant';
DROP TABLE IF EXISTS t_fs_bloom_dynamic;
CREATE TABLE t_fs_bloom_dynamic (id FixedString(1, 'Base58'), v UInt64, INDEX idx id TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom_dynamic VALUES (CAST('A' AS FixedString(1, 'Base58')), 1), (CAST('B' AS FixedString(1, 'Base58')), 2);
SELECT v FROM t_fs_bloom_dynamic WHERE id = CAST(CAST('A' AS FixedString(1, 'Base58')) AS Dynamic) ORDER BY v;
SELECT v FROM t_fs_bloom_dynamic WHERE id = CAST(CAST('A' AS FixedString(1, 'Base58')) AS Dynamic) ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_dynamic;

SELECT '-- has of a Map key is the same as mapContains, also for the NULL rows of a String';
WITH map('ABCD', 7) AS m, CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT has(m, x), mapContains(m, x);
WITH map(CAST('abcd' AS FixedString(2, 'Hex')), 7) AS m SELECT s, has(m, s), mapContains(m, s) FROM (SELECT arrayJoin(['ABCD', NULL, 'abcd'])::Nullable(String) AS s) ORDER BY s;

SELECT '-- if with a constant condition fails on an invalid text like if with a column condition';
SELECT if(1, s, CAST('6162' AS FixedString(2, 'Hex'))) FROM VALUES('s Nullable(String)', ('zz')); -- { serverError INCORRECT_DATA }
SELECT if(materialize(1), s, CAST('6162' AS FixedString(2, 'Hex'))) FROM VALUES('s Nullable(String)', ('zz')); -- { serverError INCORRECT_DATA }

SELECT '-- A parameter of an aggregate function is the text of a represented value held by a Dynamic that stores it in the shared variant';
SELECT groupArrayInsertAt(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic(max_types = 0)), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);

SELECT '-- A Map key lookup by a represented constant is not rewritten to a key subcolumn';
DROP TABLE IF EXISTS t_fs_map_buckets;
CREATE TABLE t_fs_map_buckets (m Map(String, UInt8), v UInt64) ENGINE = MergeTree ORDER BY v SETTINGS map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_fs_map_buckets VALUES (map('abcd', 1), 1), (map('ABCD', 1), 2), (map('ef01', 1), 3);
SELECT v FROM t_fs_map_buckets WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v;
SELECT v FROM t_fs_map_buckets WHERE m[CAST('abcd' AS FixedString(2, 'Hex'))] = 1 ORDER BY v SETTINGS optimize_functions_to_subcolumns = 0;
SELECT v FROM t_fs_map_buckets WHERE mapContains(m, CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v;
SELECT v FROM t_fs_map_buckets WHERE mapContains(m, CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS optimize_functions_to_subcolumns = 0;
DROP TABLE t_fs_map_buckets;

SELECT '-- A bloom filter index of bucketed Map values does not skip the rows matched by a decoded value';
DROP TABLE IF EXISTS t_fs_bloom_map_buckets;
CREATE TABLE t_fs_bloom_map_buckets (m Map(String, FixedString(2, 'Hex')), v UInt64, INDEX idx mapValues(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1, map_serialization_version = 'with_buckets', map_serialization_version_for_zero_level_parts = 'with_buckets';
INSERT INTO t_fs_bloom_map_buckets VALUES (map('k', CAST('abcd' AS FixedString(2, 'Hex'))), 1), (map('k', CAST('6364' AS FixedString(2, 'Hex'))), 2);
SELECT v FROM t_fs_bloom_map_buckets WHERE m['k'] = 'ABCD' ORDER BY v;
SELECT v FROM t_fs_bloom_map_buckets WHERE m['k'] = 'abcd' ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_map_buckets;

SELECT '-- A NULL tuple compared null-safe with a String tuple does not parse the String';
SELECT isNotDistinctFrom(CAST(NULL AS Nullable(Tuple(FixedString(2, 'Hex')))), tuple('zz'));
SELECT isNotDistinctFrom(tuple('zz'), CAST(NULL AS Nullable(Tuple(FixedString(2, 'Hex')))));
SELECT isDistinctFrom(CAST(NULL AS Nullable(Tuple(FixedString(2, 'Hex')))), tuple('zz'));
SELECT isNotDistinctFrom(CAST(NULL AS Nullable(FixedString(2, 'Hex'))), 'zz');
SELECT isNotDistinctFrom(tuple(CAST('6162' AS FixedString(2, 'Hex'))), arrayJoin([tuple('6162'), NULL]));

SELECT '-- A represented value inside an Array held by a Dynamic keeps its text';
SELECT groupArrayInsertAt([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)], 2)([CAST('zz' AS FixedString(2, 'Base58'))], 1);
SELECT groupArrayInsertAt(map('k', CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);
SELECT groupArrayInsertAt(map('k', CAST('AKb' AS FixedString(2, 'Base58'))), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);
SELECT groupArrayInsertAt(tuple(CAST('AKb' AS FixedString(2, 'Base58')), [map('k', CAST('AKb' AS FixedString(2, 'Base58')))]), 2)(tuple(CAST('zz' AS FixedString(2, 'Base58')), [map('k', CAST('zz' AS FixedString(2, 'Base58')))]), 1);
SELECT * FROM values('v Array(String)', [CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)]);
SELECT CAST([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)] AS Array(String));
SELECT * FROM values('v Tuple(String, UInt8)', (CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic), 1));
SELECT * FROM values('v Array(String)', [CAST(CAST('abc' AS String) AS Dynamic), CAST(5 AS Dynamic)]);

SELECT '-- sumMapFiltered matches the represented keys by their bytes';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFiltered([x])([x], [toUInt64(1)]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFiltered(['6162'])([x], [toUInt64(1)]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFiltered(['6364'])([x], [toUInt64(1)]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT sumMapFilteredWithOverflow([x])([x], [toUInt64(1)]);
WITH toFixedString('ab', 2) AS x SELECT sumMapFiltered([x])([x], [toUInt64(1)]);

SELECT '-- A Map lookup by a nullable represented key does not parse the keys of the NULL rows';
SELECT map(if(number = 0, 'zz', 'abcd'), 7)[if(number = 0, NULL, CAST('abcd' AS FixedString(2, 'Hex')))] FROM numbers(2);
SELECT map(if(number = 0, 'zz', 'abcd'), 7)[if(number = 0, NULL, CAST('ABCD' AS FixedString(2, 'Hex')))] FROM numbers(2);
SELECT map('zz', 7)[CAST(NULL AS Nullable(FixedString(2, 'Hex')))];
SELECT map('zz', 7)[CAST('zz' AS Nullable(String))];
SELECT map(if(number = 0, 'zz', 'abcd'), 7)[if(number = 0, 'zz', 'ABCD')::Nullable(String)] FROM numbers(2);

SELECT '-- A partition value held by a Dynamic or a Variant is not parsed again';
DROP TABLE IF EXISTS t_fs_partition_carrier;
CREATE TABLE t_fs_partition_carrier (id FixedString(2, 'Base58'), label String) ENGINE = MergeTree ORDER BY id PARTITION BY id;
INSERT INTO t_fs_partition_carrier VALUES ('AKb', 'target'), ('zz', 'other');
ALTER TABLE t_fs_partition_carrier DROP PARTITION CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic);
SELECT toString(id), label FROM t_fs_partition_carrier;
INSERT INTO t_fs_partition_carrier VALUES ('AKb', 'target');
ALTER TABLE t_fs_partition_carrier DROP PARTITION CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Variant(FixedString(2, 'Base58'), UInt64));
SELECT toString(id), label FROM t_fs_partition_carrier;
DROP TABLE t_fs_partition_carrier;

SELECT '-- A represented value in an Array of Dynamic held by a Dynamic or in a Map held by a Variant keeps its text';
SELECT groupArrayInsertAt(CAST([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)] AS Dynamic), 2)([CAST('zz' AS FixedString(2, 'Base58'))], 1);
SELECT groupArrayInsertAt(CAST(map('k', CAST('AKb' AS FixedString(2, 'Base58'))) AS Dynamic), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);
SELECT groupArrayInsertAt(CAST(map('k', CAST('AKb' AS FixedString(2, 'Base58'))) AS Variant(Map(String, FixedString(2, 'Base58')), UInt64)), 2)(map('k', CAST('zz' AS FixedString(2, 'Base58'))), 1);

SELECT '-- sumMapFiltered reads the keys of a raw FixedString and of a represented one by their bytes';
SELECT sumMapFiltered([toFixedString('zz', 2)])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([toFixedString('ab', 2)], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([toFixedString('cd', 2)], [toUInt64(1)]);
SELECT sumMapFiltered([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)])([CAST('6162' AS FixedString(2, 'Hex'))], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT sumMapFiltered([CAST('6162' AS FixedString(2, 'Hex'))])([CAST('8Qq' AS FixedString(2, 'Base58'))], [toUInt64(1)]);

SELECT '-- A represented value in an Array or a Tuple that a Dynamic holds in a partition value is not parsed again';
DROP TABLE IF EXISTS t_fs_partition_array;
CREATE TABLE t_fs_partition_array (id Array(FixedString(2, 'Base58')), label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY id;
INSERT INTO t_fs_partition_array VALUES (['AKb'], 'target'), (['zz'], 'other');
ALTER TABLE t_fs_partition_array DROP PARTITION tuple([CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic)]);
SELECT arrayMap(x -> toString(x), id), label FROM t_fs_partition_array;
DROP TABLE t_fs_partition_array;
DROP TABLE IF EXISTS t_fs_partition_tuple;
CREATE TABLE t_fs_partition_tuple (id Tuple(FixedString(2, 'Base58'), UInt8), label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY id;
INSERT INTO t_fs_partition_tuple VALUES (('AKb', 1), 'target'), (('zz', 1), 'other');
ALTER TABLE t_fs_partition_tuple DROP PARTITION tuple(CAST(tuple(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 1) AS Dynamic));
SELECT toString(id.1), label FROM t_fs_partition_tuple;
DROP TABLE t_fs_partition_tuple;

SELECT '-- A Map in a Dynamic in an Array keeps its type in the parameter of an aggregate function';
SELECT arrayMap(xs -> arrayMap(x -> dynamicType(x), xs), groupArrayInsertAt([CAST(map('k', CAST('AKb' AS FixedString(2, 'Base58'))) AS Dynamic)], 2)([CAST(map('k', CAST('zz' AS FixedString(2, 'Base58'))) AS Dynamic)], 1));
SELECT arrayMap(xs -> arrayMap(x -> dynamicType(x), xs), groupArrayInsertAt([CAST(map('k', toFixedString('AKb', 3)) AS Dynamic)], 2)([CAST(map('k', toFixedString('zz', 3)) AS Dynamic)], 1));

SELECT '-- A represented value in an Array of Dynamic that a Dynamic holds is converted by its type';
SELECT * FROM values('v Array(String)', CAST([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)] AS Dynamic));
SELECT CAST(CAST([CAST(CAST('6162' AS FixedString(2, 'Hex')) AS Dynamic)] AS Dynamic) AS Array(String));

SELECT '-- The combinator State reads the parameter in the same way';
SELECT finalizeAggregation(sumMapFilteredState([toFixedString('zz', 2)])([CAST('AKb' AS FixedString(2, 'Base58'))], [toUInt64(1)]));
SELECT finalizeAggregation(groupArrayInsertAtState(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1));
SELECT groupArrayInsertAt(toFixedString('zz', 2), 2)(CAST('4k8' AS FixedString(2, 'Base58')), 1);

SELECT '-- A represented identifier compared after ARRAY JOIN does not parse a row that produced no output';
SELECT CAST('6162' AS FixedString(2, 'Hex')) = s FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT CAST('6162' AS FixedString(2, 'Hex')) = s FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2, 3])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 0;
SELECT map('6162', 1)[CAST('6162' AS FixedString(2, 'Hex'))] FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT length(toString(least(CAST('6162' AS FixedString(2, 'Hex')), s))) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT length(toString(greatest(CAST('6162' AS FixedString(2, 'Hex')), s))) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT length(array(CAST('6162' AS FixedString(2, 'Hex')), s)) FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;
SELECT nullIf(CAST('6162' AS FixedString(2, 'Hex')), s) IS NULL FROM (SELECT * FROM values('s String, a Array(UInt8)', ('zz', []), ('6162', [1, 2])) ARRAY JOIN a LIMIT 100) SETTINGS enable_lazy_columns_replication = 1;

SELECT '-- An outer Dynamic that holds a Tuple with a Dynamic does not make a partition value parsed again for a multi-column key';
DROP TABLE IF EXISTS t_fs_partition_multi;
CREATE TABLE t_fs_partition_multi (id FixedString(2, 'Base58'), k UInt8, label String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY (id, k);
INSERT INTO t_fs_partition_multi VALUES ('AKb', 1, 'target'), ('zz', 1, 'other');
ALTER TABLE t_fs_partition_multi DROP PARTITION CAST(tuple(CAST(CAST('AKb' AS FixedString(2, 'Base58')) AS Dynamic), 1) AS Dynamic);
SELECT toString(id), k, label FROM t_fs_partition_multi;
DROP TABLE t_fs_partition_multi;

SELECT '-- A represented FixedString that a Variant carries is matched by its bytes in a subquery and is not looked up in a Set of Strings';
WITH CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) AS x SELECT x = 'ABCD', x IN ('ABCD'), x IN (SELECT 'ABCD');
WITH CAST('ab' AS Variant(FixedString(2), UInt64)) AS x SELECT x IN ('ab'), x IN (SELECT 'ab');
DROP TABLE IF EXISTS t_fs_set_string;
CREATE TABLE t_fs_set_string (s String) ENGINE = Set;
INSERT INTO t_fs_set_string VALUES ('ABCD');
WITH CAST('abcd' AS Variant(FixedString(2, 'Hex'), UInt64)) AS x SELECT x IN t_fs_set_string; -- { serverError UNSUPPORTED_METHOD }
DROP TABLE t_fs_set_string;

SELECT '-- A nullable branch of if does not parse the rows that the condition does not select';
SELECT if(i = 0, CAST('6162' AS FixedString(2, 'Hex')), s) FROM values('i UInt8, s Nullable(String)', (0, 'zz'), (1, '6364')) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT if(i = 0, s, CAST('6162' AS FixedString(2, 'Hex'))) FROM values('i UInt8, s Nullable(String)', (1, 'zz'), (0, '6364')) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT if(i = 0, CAST('6162' AS FixedString(2, 'Hex')), s) FROM values('i UInt8, s Nullable(String)', (0, 'zz'), (1, NULL), (1, '6364')) SETTINGS short_circuit_function_evaluation = 'disable';

SELECT '-- The combinators Array and ForEach read the parameter in the same way as the plain function';
SELECT sumMapFilteredArray([toFixedString('zz', 2)])([[CAST('AKb' AS FixedString(2, 'Base58'))]], [[toUInt64(1)]]);
SELECT groupArrayInsertAtArray(toFixedString('zz', 2), 2)([CAST('4k8' AS FixedString(2, 'Base58'))], [toUInt64(1)]);
SELECT groupArrayInsertAtForEach(toFixedString('zz', 2), 2)([CAST('4k8' AS FixedString(2, 'Base58'))], [toUInt64(1)]);

SELECT '-- A chain of comparisons through a raw FixedString does not compare two representations';
SELECT a, b FROM (SELECT CAST(arrayJoin(['7a7a', '6162']) AS FixedString(2, 'Hex')) AS a) x CROSS JOIN (SELECT toFixedString(arrayJoin(['zz', 'ab']), 2) AS b) y WHERE a = b AND b = CAST('AKb' AS FixedString(2, 'Base58')) ORDER BY a, b;
