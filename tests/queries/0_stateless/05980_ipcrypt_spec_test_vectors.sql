-- Tags: no-fasttest
-- Tag no-fasttest: Depends on OpenSSL

-- Test vectors of the `ipcrypt` specification (draft-denis-ipcrypt) for `ipcrypt-deterministic` and `ipcrypt-pfx`.

SET enable_ipcrypt = 1;

SELECT 'deterministic';
SELECT ip, ipcryptEncrypt(ip, '0123456789abcdeffedcba9876543210') AS encrypted,
    toIPv6(ipcryptDecrypt(encrypted, '0123456789abcdeffedcba9876543210')) = toIPv6(ip)
FROM values('ip String', ('0.0.0.0'));
SELECT ip, ipcryptEncrypt(ip, '1032547698badcfeefcdab8967452301') AS encrypted,
    toIPv6(ipcryptDecrypt(encrypted, '1032547698badcfeefcdab8967452301')) = toIPv6(ip)
FROM values('ip String', ('255.255.255.255'));
SELECT ip, ipcryptEncrypt(ip, '2b7e151628aed2a6abf7158809cf4f3c') AS encrypted,
    toIPv6(ipcryptDecrypt(encrypted, '2b7e151628aed2a6abf7158809cf4f3c')) = toIPv6(ip)
FROM values('ip String', ('192.0.2.1'));

SELECT 'deterministic, typed';
SELECT ipcryptEncrypt(toIPv4('0.0.0.0'), '0123456789abcdeffedcba9876543210');
SELECT ipcryptDecrypt(toIPv6('bde9:6789:d353:824c:d7c6:f58a:6bd2:26eb'), '0123456789abcdeffedcba9876543210');

SELECT 'pfx';
SELECT ip, ipcryptPrefixEncrypt(ip, '0123456789abcdeffedcba98765432101032547698badcfeefcdab8967452301') AS encrypted,
    toIPv6(ipcryptPrefixDecrypt(encrypted, '0123456789abcdeffedcba98765432101032547698badcfeefcdab8967452301')) = toIPv6(ip)
FROM values('ip String', ('0.0.0.0'), ('255.255.255.255'), ('192.0.2.1'), ('2001:db8::1'));
SELECT ip, ipcryptPrefixEncrypt(ip, '2b7e151628aed2a6abf7158809cf4f3ca9f5ba40db214c3798f2e1c23456789a') AS encrypted,
    toIPv6(ipcryptPrefixDecrypt(encrypted, '2b7e151628aed2a6abf7158809cf4f3ca9f5ba40db214c3798f2e1c23456789a')) = toIPv6(ip)
FROM values('ip String',
    ('10.0.0.47'), ('10.0.0.129'), ('10.0.0.234'),
    ('172.16.5.193'), ('172.16.97.42'), ('172.16.248.177'),
    ('2001:db8::a5c9:4e2f:bb91:5a7d'), ('2001:db8::7234:d8f1:3c6e:9a52'), ('2001:db8::f1e0:937b:26d4:8c1a'),
    ('2001:db8:3a5c::e7d1:4b9f:2c8a:f673'), ('2001:db8:9f27::b4e2:7a3d:5f91:c8e6'), ('2001:db8:d8b4::193c:a5e7:8b2f:46d1'));

SELECT 'pfx, typed';
SELECT ipcryptPrefixEncrypt(toIPv4('192.0.2.1'), '0123456789abcdeffedcba98765432101032547698badcfeefcdab8967452301');
SELECT ipcryptPrefixEncrypt(toIPv6('2001:db8::1'), '0123456789abcdeffedcba98765432101032547698badcfeefcdab8967452301');
SELECT ipcryptPrefixDecrypt(toIPv4('100.115.72.131'), '0123456789abcdeffedcba98765432101032547698badcfeefcdab8967452301');
SELECT ipcryptPrefixDecrypt(toIPv6('c180:5dd4:2587:3524:30ab:fa65:6ab6:f88'), '0123456789abcdeffedcba98765432101032547698badcfeefcdab8967452301');

-- The vectors in a block of many rows, where IPv4-mapped and other addresses are interleaved.
SELECT 'pfx, block';
SELECT count(),
    countIf(ipcryptPrefixDecrypt(encrypted, '2b7e151628aed2a6abf7158809cf4f3ca9f5ba40db214c3798f2e1c23456789a') = ip),
    countIf(ip = toIPv6('172.16.5.193') AND encrypted = toIPv6('210.78.229.136')),
    countIf(ip = toIPv6('2001:db8::a5c9:4e2f:bb91:5a7d') AND encrypted = toIPv6('7cec:702c:1243:f70:1956:125:b9bd:1aba'))
FROM
(
    SELECT ip, ipcryptPrefixEncrypt(ip, '2b7e151628aed2a6abf7158809cf4f3ca9f5ba40db214c3798f2e1c23456789a') AS encrypted
    FROM
    (
        SELECT toIPv6(multiIf(
            number % 3 = 0, '172.16.5.193',
            number % 3 = 1, '2001:db8::a5c9:4e2f:bb91:5a7d',
            IPv6NumToString(sipHash128(number)))) AS ip
        FROM numbers(1000)
    )
);

SELECT 'deterministic, block';
SELECT count(),
    countIf(ipcryptDecrypt(encrypted, '0123456789abcdeffedcba9876543210') = ip),
    countIf(ip = toIPv6('0.0.0.0') AND encrypted = toIPv6('bde9:6789:d353:824c:d7c6:f58a:6bd2:26eb'))
FROM
(
    SELECT ip, ipcryptEncrypt(ip, '0123456789abcdeffedcba9876543210') AS encrypted
    FROM
    (
        SELECT toIPv6(if(number % 2 = 0, '0.0.0.0', IPv6NumToString(sipHash128(number)))) AS ip
        FROM numbers(10000)
    )
);
