SET enable_parallel_replicas = 0;
SET optimize_map_alias_pushdown = 1;

DROP TABLE IF EXISTS fixed_keys;
CREATE TABLE fixed_keys
(
    key FixedString(2),
    value String,
    raw Map(FixedString(2), String),
    attrs ALIAS map(key, value),
    filtered ALIAS mapFilter((k, v) -> k != 'xx', raw),
    transformed ALIAS mapApply((k, v) -> (k, upper(v)), raw),
    updated ALIAS mapUpdate(raw, attrs)
) ENGINE = Memory;
INSERT INTO fixed_keys VALUES ('k', 'present', map('k', 'raw'));

-- A shorter `String` must not acquire padding. Membership also depends on the argument types.
SELECT attrs['k'], has(attrs, 'k\0'), mapContainsKey(attrs, 'k\0') FROM fixed_keys;
SELECT filtered['k'], transformed['k'], updated['k'], has(filtered, 'k\0') FROM fixed_keys;

-- The same bytes with the exact key type are a match.
WITH toFixedString('k', 2) AS needle
SELECT attrs[needle], has(attrs, needle), mapContainsKey(attrs, needle),
       filtered[needle], transformed[needle], updated[needle] FROM fixed_keys;

DROP TABLE fixed_keys;
