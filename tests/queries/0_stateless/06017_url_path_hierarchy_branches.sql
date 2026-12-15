-- Branch coverage of URLPathHierarchyImpl::get in src/Functions/URL/URLHierarchy.cpp:
-- the rejecting side of the protocol and `://` test, and the `?`, `#` and
-- repeated-separator sides of the three scanning loops.
-- Expected behaviour: docs/reference/functions/regular-functions/url-functions.mdx,
-- section URLPathHierarchy, which is the REGISTER_FUNCTION(URLPathHierarchy)
-- FunctionDocumentation block of the file above: the result is the path part of the
-- URL, truncated at the end by the symbols `/`, `?` and `#`, and consecutive
-- separator characters are counted as one. The hierarchy is computed only for URLs
-- that have a protocol followed by two slashes and something after them; every other
-- input gives an empty array.

-- No protocol: the very first character ends the protocol scan.
SELECT '/foo/bar' AS url, URLPathHierarchy(url);
-- `{` is greater than `z`, so it ends the protocol scan, and it is not a colon.
SELECT 'http{://abcd' AS url, URLPathHierarchy(url);
-- Fewer than three characters follow the colon.
SELECT 'http:/' AS url, URLPathHierarchy(url);
-- The colon is there, the first slash is not.
SELECT 'http:xx//abcd' AS url, URLPathHierarchy(url);
-- The colon and the first slash are there, the second slash is not.
SELECT 'http:/xabcd' AS url, URLPathHierarchy(url);
-- Protocol and host only: no path, no query string and no fragment.
SELECT 'http://localhost' AS url, URLPathHierarchy(url);

-- The host ends at `?` resp. `#`, and the single element starts there.
SELECT 'http://localhost?q=1' AS url, URLPathHierarchy(url);
SELECT 'http://localhost#f' AS url, URLPathHierarchy(url);
-- Two separators in a row count as one, so there is one element, not two.
SELECT 'http://localhost//a' AS url, URLPathHierarchy(url);
SELECT 'http://localhost/?a=1' AS url, URLPathHierarchy(url);
SELECT 'http://localhost/#f' AS url, URLPathHierarchy(url);
-- The first element ends at `?` resp. `#`, the second one at the end of the URL.
SELECT 'http://localhost/a?b' AS url, URLPathHierarchy(url);
SELECT 'http://localhost/a#b' AS url, URLPathHierarchy(url);
