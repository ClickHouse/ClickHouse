-- Pin a single entry so the iteration order of the hash table cannot affect the bytes.
SELECT hex(uniqExactState(toString('hello'), toUInt8(1)));
SELECT hex(uniqExactState(toIPv6('2001:db8::1'), toUInt8(1)));
SELECT hex(uniqExactState(toLowCardinality('hello'), toUInt8(1)));
SELECT hex(uniqExactState(toLowCardinality(toIPv6('2001:db8::1')), toUInt8(1)));
