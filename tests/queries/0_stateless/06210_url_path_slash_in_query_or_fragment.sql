-- A '/' inside the query string or fragment is not the path.
SELECT path('http://example.com?a=1/2'), path('http://example.com#foo/bar'), pathFull('http://example.com?a=1/2'), pathFull('http://example.com#foo/bar');
SELECT path(materialize('http://example.com?a=1/2')), path(materialize('http://example.com#foo/bar')), pathFull(materialize('http://example.com?a=1/2')), pathFull(materialize('http://example.com#foo/bar'));
SELECT u, path(u), pathFull(u)
FROM (SELECT arrayJoin([
    'http://example.com?a=1/2', 'http://example.com#foo/bar', 'example.com?a=1/2', '//example.com?a=/b',
    'http://example.com:8080?x=/y', 'http://user@example.com?x=/y', 'https://app.example.com#/dashboard/settings',
    'http://example.com/p?a=1/2', 'http://example.com/?a=1/2', 'http://example.com/#/route', 'http://example.com',
    'http://example.com?a=1', 'example.com/p?x', '/p?x/y', 'file:///etc/passwd?x/y', '']) AS u);
