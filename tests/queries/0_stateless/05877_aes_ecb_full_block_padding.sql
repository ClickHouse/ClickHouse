-- Tags: no-fasttest
-- Requires OpenSSL, which is not enabled in the fast test.

-- Exercise every tail length, including the extra padding block for complete blocks.
SELECT countIf(decrypt('aes-128-ecb', encrypt('aes-128-ecb', s, repeat('k', 16)), repeat('k', 16)) != s)
FROM (SELECT repeat('x', number) AS s FROM numbers(65));

SELECT countIf(decrypt('aes-192-ecb', encrypt('aes-192-ecb', s, repeat('k', 24)), repeat('k', 24)) != s)
FROM (SELECT repeat('x', number) AS s FROM numbers(65));

SELECT countIf(decrypt('aes-256-ecb', encrypt('aes-256-ecb', s, repeat('k', 32)), repeat('k', 32)) != s)
FROM (SELECT repeat('x', number) AS s FROM numbers(65));

-- Check ciphertext independently of the decryption path at padding boundaries.
SELECT length(s), hex(encrypt('aes-128-ecb', s, repeat('k', 16)))
FROM (SELECT repeat('x', arrayJoin([0, 1, 7, 15, 16, 17, 31, 32])) AS s);
