-- https://github.com/ClickHouse/ClickHouse/issues/139056
-- With a two-element key (address, prefix length), an IP_TRIE dictionary names one exact subnet:
-- dictHas answers whether that subnet is stored, as dictGet finds it, and dictGetOrNull gives NULL
-- for an absent one. A one-element key keeps the longest-prefix match.
-- A key of the other address family is looked up as its mapped address, with the prefix read in the
-- key's family: an IPv4 subnet a.b.c.d/n is (::ffff:a.b.c.d, n + 96) for an IPv6 key.

DROP DICTIONARY IF EXISTS d4;
DROP DICTIONARY IF EXISTS d6;
DROP DICTIONARY IF EXISTS d_cnt;
DROP TABLE IF EXISTS s4;
DROP TABLE IF EXISTS s6;
DROP TABLE IF EXISTS keys_v4;
DROP TABLE IF EXISTS keys_v6;

-- d4 stores IPv4 only.
CREATE TABLE s4 (prefix String, v String) ENGINE = Memory;
INSERT INTO s4 VALUES ('202.79.32.0/24', 'a24'), ('202.79.32.0/20', 'a20'), ('202.79.32.7/32', 'a32');
CREATE DICTIONARY d4 (prefix String, v String DEFAULT 'none')
PRIMARY KEY prefix SOURCE(CLICKHOUSE(TABLE 's4')) LAYOUT(IP_TRIE) LIFETIME(0);

-- d6 holds an IPv6 subnet, so it stores its IPv4 subnets as mapped IPv6 addresses.
CREATE TABLE s6 (prefix String, v String) ENGINE = Memory;
INSERT INTO s6 VALUES ('202.79.32.0/24', 'a24'), ('2001:db8::/32', 'b32'), ('0.0.0.0/0', 'any');
CREATE DICTIONARY d6 (prefix String, v String DEFAULT 'none')
PRIMARY KEY prefix SOURCE(CLICKHOUSE(TABLE 's6')) LAYOUT(IP_TRIE) LIFETIME(0);

CREATE TABLE keys_v4 (addr UInt32, len UInt8) ENGINE = Memory;
INSERT INTO keys_v4 VALUES
    (toUInt32(toIPv4('202.79.32.0')), 0), (toUInt32(toIPv4('202.79.32.0')), 20), (toUInt32(toIPv4('202.79.32.0')), 24),
    (toUInt32(toIPv4('202.79.32.0')), 25), (toUInt32(toIPv4('202.79.32.1')), 24), (toUInt32(toIPv4('202.79.32.7')), 32),
    (toUInt32(toIPv4('202.79.32.7')), 33), (toUInt32(toIPv4('202.79.32.7')), 255), (toUInt32(toIPv4('0.0.0.0')), 0),
    (toUInt32(toIPv4('8.8.8.8')), 32);

CREATE TABLE keys_v6 (addr FixedString(16), len UInt8) ENGINE = Memory;
INSERT INTO keys_v6 VALUES
    (IPv6StringToNum('2001:db8::'), 0), (IPv6StringToNum('2001:db8::'), 32), (IPv6StringToNum('2001:db8::'), 33),
    (IPv6StringToNum('2001:db8::'), 255), (IPv6StringToNum('2001:db8::1'), 32), (IPv6StringToNum('::ffff:202.79.32.0'), 24),
    (IPv6StringToNum('::ffff:202.79.32.0'), 120), (IPv6StringToNum('::ffff:202.79.32.7'), 128),
    (IPv6StringToNum('::ffff:0.0.0.0'), 96), (IPv6StringToNum('::'), 0);

-- Both key elements are columns; the IPv4-typed address too; dictGet and dictGetOrNull of the same family next to dictHas.
SELECT 'v4', IPv4NumToString(addr), len,
    dictHas('d4', (addr, len)), dictHas('d6', (addr, len)),
    dictHas('d4', (CAST(addr AS IPv4), len)), dictHas('d6', (CAST(addr AS IPv4), len)),
    dictGet('d4', 'v', (addr, len)), dictGetOrNull('d4', 'v', (addr, len))
FROM keys_v4 ORDER BY addr, len;

-- The same with UInt32/FixedString(16) keys, and the IPv6-typed address.
SELECT 'v6', IPv6NumToString(addr), len,
    dictHas('d4', (addr, len)), dictHas('d6', (addr, len)),
    dictHas('d4', (toIPv6(IPv6NumToString(addr)), len)), dictHas('d6', (toIPv6(IPv6NumToString(addr)), len)),
    dictGet('d6', 'v', (addr, len)), dictGetOrNull('d6', 'v', (addr, len))
FROM keys_v6 ORDER BY addr, len;

-- The address is a column, the prefix a constant.
SELECT 'column address', IPv4NumToString(addr), dictHas('d4', (addr, toUInt8(24))), dictHas('d6', (addr, toUInt8(24)))
FROM (SELECT DISTINCT addr FROM keys_v4) ORDER BY addr;

-- The address is a constant, the prefix a column.
SELECT 'column prefix', len, dictHas('d4', (toUInt32(toIPv4('202.79.32.0')), len)), dictHas('d6', (toIPv6('::ffff:202.79.32.0'), len))
FROM (SELECT DISTINCT len FROM keys_v6) ORDER BY len;

-- Both are constants: the rows of the issue.
SELECT 'const d4', dictHas('d4', (toUInt32(toIPv4('202.79.32.0')), toUInt8(20))), dictHas('d4', (toUInt32(toIPv4('202.79.32.0')), toUInt8(24))),
    dictHas('d4', (toUInt32(toIPv4('202.79.32.0')), toUInt8(25))), dictHas('d4', (toUInt32(toIPv4('202.79.32.1')), toUInt8(24))),
    dictHas('d4', (toFixedString(IPv6StringToNum('::ffff:202.79.32.0'), 16), toUInt8(24))),
    dictHas('d4', (toFixedString(IPv6StringToNum('::ffff:202.79.32.0'), 16), toUInt8(120)));
SELECT 'const d6', dictHas('d6', (toFixedString(IPv6StringToNum('2001:db8::'), 16), toUInt8(32))),
    dictHas('d6', (toFixedString(IPv6StringToNum('2001:db8::'), 16), toUInt8(33))),
    dictHas('d6', (toFixedString(IPv6StringToNum('::ffff:202.79.32.0'), 16), toUInt8(120))),
    dictHas('d6', (toUInt32(toIPv4('202.79.32.0')), toUInt8(24))), dictHas('d6', (toIPv4('202.79.32.0'), toUInt8(24)));
SELECT 'const null', dictGetOrNull('d4', 'v', (toUInt32(toIPv4('202.79.32.0')), toUInt8(24))),
    dictGetOrNull('d4', 'v', (toUInt32(toIPv4('202.79.32.0')), toUInt8(25)));

-- dictGet, and so dictGetOrNull, still reject a key of the other family.
SELECT dictGet('d6', 'v', (toUInt32(toIPv4('202.79.32.0')), toUInt8(24))); -- { serverError TYPE_MISMATCH }
SELECT dictGetOrNull('d6', 'v', (toUInt32(toIPv4('202.79.32.0')), toUInt8(24))); -- { serverError TYPE_MISMATCH }
SELECT dictGetOrNull('d4', 'v', (toFixedString(IPv6StringToNum('::ffff:202.79.32.0'), 16), toUInt8(120))); -- { serverError TYPE_MISMATCH }

-- A one-element key is a longest-prefix match.
SELECT 'one key d4', dictHas('d4', toIPv4('202.79.32.5')), dictHas('d4', tuple(toUInt32(toIPv4('202.79.32.5')))),
    dictHas('d4', toIPv4('8.8.8.8')), dictHas('d4', toIPv6('::ffff:202.79.33.5')),
    dictGet('d4', 'v', toIPv4('202.79.32.5')), dictGet('d4', 'v', toIPv4('202.79.33.5')), dictGetOrNull('d4', 'v', toIPv4('8.8.8.8'));
SELECT 'one key d6', dictHas('d6', toIPv6('2001:db8::5')), dictHas('d6', toIPv6('2001:db9::')), dictHas('d6', toIPv4('8.8.8.8')),
    dictGet('d6', 'v', toIPv4('202.79.32.5')), dictGet('d6', 'v', toIPv4('8.8.8.8'));

-- A two-element dictHas counts each row as a query and each stored subnet as found.
CREATE DICTIONARY d_cnt (prefix String, v String DEFAULT 'none')
PRIMARY KEY prefix SOURCE(CLICKHOUSE(TABLE 's4')) LAYOUT(IP_TRIE) LIFETIME(0);
SELECT 'count', count(), sum(dictHas('d_cnt', (addr, len))) FROM keys_v4;
SELECT 'count', query_count, found_rate FROM system.dictionaries WHERE database = currentDatabase() AND name = 'd_cnt';

DROP DICTIONARY d4;
DROP DICTIONARY d6;
DROP DICTIONARY d_cnt;
DROP TABLE s4;
DROP TABLE s6;
DROP TABLE keys_v4;
DROP TABLE keys_v6;
