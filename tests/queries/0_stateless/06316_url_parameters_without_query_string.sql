-- URLs without a query string and without a fragment identifier, and URLs that end right after `?` or `#`,
-- have no parameters to extract or to cut. A text like `a=b` outside of a query string is not a parameter.

-- Several URLs in one block.
SELECT
    url,
    extractURLParameter(url, 'a'),
    extractURLParameters(url),
    extractURLParameterNames(url),
    cutURLParameter(url, 'a'),
    cutURLParameter(url, ['a', 'c'])
FROM
(
    SELECT arrayJoin(['', 'path', 'a=b&c=d', 'http://example.com/a=b', 'path?', 'path#', 'path']) AS url
)
FORMAT CSV;

-- Every URL in a block of its own, so the URL ends where the data of the column ends.
SELECT
    url,
    extractURLParameter(url, 'a'),
    extractURLParameters(url),
    extractURLParameterNames(url),
    cutURLParameter(url, 'a'),
    cutURLParameter(url, ['a', 'c'])
FROM
(
    SELECT ['', 'path', 'a=b&c=d', 'http://example.com/a=b', 'path?', 'path#'][number + 1] AS url FROM numbers(6)
)
SETTINGS max_block_size = 1
FORMAT CSV;

-- Constant URLs.
SELECT
    extractURLParameter('', 'a'),
    extractURLParameters(''),
    extractURLParameterNames(''),
    cutURLParameter('', 'a'),
    cutURLParameter('', ['a', 'c'])
FORMAT CSV;

SELECT
    extractURLParameter('path', 'a'),
    extractURLParameters('path'),
    extractURLParameterNames('path'),
    cutURLParameter('path', 'a'),
    cutURLParameter('path', ['a', 'c'])
FORMAT CSV;

SELECT
    extractURLParameter('a=b&c=d', 'a'),
    extractURLParameters('a=b&c=d'),
    extractURLParameterNames('a=b&c=d'),
    cutURLParameter('a=b&c=d', 'a'),
    cutURLParameter('a=b&c=d', ['a', 'c'])
FORMAT CSV;

SELECT
    extractURLParameter('path?', 'a'),
    extractURLParameters('path?'),
    extractURLParameterNames('path?'),
    cutURLParameter('path?', 'a'),
    cutURLParameter('path?', ['a', 'c'])
FORMAT CSV;

SELECT
    extractURLParameter('path#', 'a'),
    extractURLParameters('path#'),
    extractURLParameterNames('path#'),
    cutURLParameter('path#', 'a'),
    cutURLParameter('path#', ['a', 'c'])
FORMAT CSV;
