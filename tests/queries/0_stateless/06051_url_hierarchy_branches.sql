-- Branch coverage of URLHierarchyImpl::get in src/Functions/URL/URLPathHierarchy.cpp:
-- the rejecting sides of the protocol scan and of the `://` test, the `#` side of
-- the host scan, and the end-of-string side of the separator-skipping loop.
-- Expected behaviour: docs/reference/functions/regular-functions/url-functions.mdx,
-- section URLHierarchy, which is the REGISTER_FUNCTION(URLHierarchy)
-- FunctionDocumentation block of the file above: the result is the URL truncated at
-- the end by the symbols `/`, `?` and `#`, and consecutive separator characters are
-- counted as one. The comment at URLPathHierarchy.cpp:63-66 adds the restriction:
-- the hierarchy is computed only for URLs that have a protocol followed by two
-- slashes and at least something after them; every other input gives the full URL
-- as the only element of the hierarchy.

-- `.` is below `0`, so it ends the protocol scan at the very first character and
-- there is no protocol at all.
SELECT '.hidden/path' AS url, URLHierarchy(url);
-- `{` is above `z`, so it ends the protocol scan, and it is not a colon.
SELECT 'abc{://wxyz' AS url, URLHierarchy(url);
-- Fewer than four characters are left at the colon, so `://` plus something cannot
-- fit any more.
SELECT 'ftp:' AS url, URLHierarchy(url);
-- The colon is there, the first slash is not.
SELECT 'mailto:user@localhost' AS url, URLHierarchy(url);
-- The colon and the first slash are there, the second slash is not.
SELECT 'magnet:/x/y/z' AS url, URLHierarchy(url);

-- The host ends at `#`, so the first element stops right behind it.
SELECT 'http://localhost#frag' AS url, URLHierarchy(url);
-- The URL ends in two slashes: the first one closes the element `a`, the second one
-- is skipped as a repeated separator and nothing is left behind it, so it adds no
-- element of its own.
SELECT 'http://localhost/a//' AS url, URLHierarchy(url);
