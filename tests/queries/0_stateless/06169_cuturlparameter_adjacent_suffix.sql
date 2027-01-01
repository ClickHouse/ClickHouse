SELECT cutURLParameter('http://example.com/?a=1&b=2&c=3#anchor', ['b', 'c']);
SELECT cutURLParameter('http://example.com/?a=1&b=2&c=3&d=4', ['d', 'b', 'c']);

SELECT cutURLParameter(url, ['c', 'b'])
FROM values('url String',
    ('http://example.com/?a=1&b=2&&c=3'),
    ('http://example.com/?a=1&b=2&&c=3#anchor'),
    ('http://example.com/?a=1&b=2&c=3'),
    ('http://example.com/?a=1&b=2&c=3#anchor'),
    ('http://example.com/?a=1&b=2&c=3&d=4'),
    ('http://example.com/?a=1&b=2&c=3&#anchor'))
ORDER BY url;
