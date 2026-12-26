-- A '?' inside the fragment does not start a query string (RFC 3986, 3.5).
SELECT queryString('http://example.com/#frag?x=1'), queryStringAndFragment('http://example.com/#frag?x=1'), cutQueryString('http://example.com/#frag?x=1'), cutQueryStringAndFragment('http://example.com/#frag?x=1');
SELECT queryString(materialize('http://example.com/#frag?x=1')), queryStringAndFragment(materialize('http://example.com/#frag?x=1')), cutQueryString(materialize('http://example.com/#frag?x=1')), cutQueryStringAndFragment(materialize('http://example.com/#frag?x=1'));
-- Unchanged: a real query before the fragment, a '?' in both, a fragment only, a query only, '?' and '#' with empty parts.
SELECT u, queryString(u), queryStringAndFragment(u), cutQueryString(u), cutQueryStringAndFragment(u)
FROM (SELECT arrayJoin(['http://example.com/?q=1#frag?x=1', 'http://example.com/?q=1#frag', 'http://example.com/#frag', 'http://example.com/?q=1', 'http://example.com/?#', 'http://example.com/#?', '//example.com/#/route?tab=1', '#?x', '']) AS u);
