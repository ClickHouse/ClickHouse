-- Tags: no-fasttest, no-openssl-fips
-- no-fasttest: `keccak256` needs OpenSSL, which the fast test build does not have.
-- no-openssl-fips: `keccak256` is the legacy Keccak-256 (Ethereum), which is not approved in FIPS mode.

-- Known vectors. The legacy Keccak padding differs from `SHA3-256`.
SELECT hex(keccak256(''));
SELECT hex(keccak256('abc'));
SELECT hex(keccak256('The quick brown fox jumps over the lazy dog'));

-- Lengths around the rate of 136 bytes, all in one block, so the state of one row must not leak into the next one.
SELECT n, hex(keccak256(repeat('a', n))) FROM (SELECT arrayJoin([0, 1, 135, 136, 137, 271, 272, 273]) AS n) ORDER BY n;

-- Long strings.
SELECT hex(keccak256(repeat('abc', 100000)));
SELECT hex(keccak256(materialize(repeat('x', 1000000))));

-- FixedString: the trailing zero bytes are hashed too.
SELECT hex(keccak256(toFixedString('hello', 5)));
SELECT hex(keccak256(toFixedString('hello', 10)));
SELECT number, hex(keccak256(toFixedString(toString(number), 3))) FROM numbers(3);

-- Nullable.
SELECT hex(keccak256(toNullable('abc')));
SELECT keccak256(NULL);
SELECT number, hex(keccak256(if(number % 2 = 0, NULL, toString(number)))) FROM numbers(4);

-- Many rows, hashed by several threads.
SELECT count(), uniqExact(h), min(h), max(h), hex(keccak256(arrayStringConcat(arraySort(groupArray(h)))))
FROM (SELECT hex(keccak256(toString(number))) AS h FROM numbers(1000000));
