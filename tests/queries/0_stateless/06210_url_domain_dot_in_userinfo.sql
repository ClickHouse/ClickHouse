-- A dot in the userinfo must not leak into the result: a host without a dot is rejected, as in 'http://localhost',
-- and a password in the userinfo gives an empty result, as in 'http://user:password@example.com'.
SELECT
    u,
    domain(u),
    domainWithoutWWW(u),
    topLevelDomain(u),
    firstSignificantSubdomain(u),
    cutToFirstSignificantSubdomain(u),
    cutToFirstSignificantSubdomainWithWWW(u),
    firstSignificantSubdomainCustom(u, 'public_suffix_list'),
    cutToFirstSignificantSubdomainCustom(u, 'public_suffix_list'),
    port(u),
    port(u, toUInt16(80))
FROM
(
    SELECT arrayJoin([
        'http://first.last@localhost',
        'http://first.last@localhost/path',
        'http://first.last@localhost:8080',
        'first.last@localhost',
        '//a.b@host',
        'http://a@b.c@localhost',
        'http://a.@localhost',
        'http://first@localhost',
        'http://localhost',
        'http://first.last@example.com',
        'http://paul@www.example.com:80/',
        'http://a@b@localhost.com',
        'http://first.last:secret@localhost',
        'http://first.last:secret@example.com',
        'http://paypal.com:80@evil.com/',
        'http://user@paypal.com:80@evil.com/',
        'http://user:secret@example.com',
        'http://example.com:8080/a@b',
        'http://example.com:8080?a@b',
        'http://example.com:8080#a@b']) AS u
);
