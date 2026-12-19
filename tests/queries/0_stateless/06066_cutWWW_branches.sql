-- Branch coverage for cutWWW: every case below takes the side of a condition in
-- ExtractWWW::execute (src/Functions/URL/cutWWW.cpp) that 00398_url_functions does not.
-- Expected behaviour is the FunctionDocumentation block in src/Functions/URL/cutWWW.cpp:
-- "Removes the leading `www.`, if present, from the URL's domain" - the prefix is cut only
-- from the host of a // authority, and every other input is returned unchanged.

-- The first slash is not the one that follows the scheme, because there is no scheme:
-- "abc" is a path segment, not a protocol, so this is not an authority and nothing is cut.
SELECT 'slash_without_scheme', cutWWW('abc/def');

-- A single slash is shorter than the two characters a // authority needs.
SELECT 'single_slash', cutWWW('/');

-- The character after the first slash is not a slash, so this is a path, not an authority.
SELECT 'slash_not_authority', cutWWW('/x');

-- The authority is ended by the query string instead of by a path.
SELECT 'authority_ended_by_query', cutWWW('ftp://www.example.com?q=1');

-- The authority is ended by the fragment instead of by a path.
SELECT 'authority_ended_by_fragment', cutWWW('ftp://www.example.com#f');

-- The host is shorter than "www.", so it cannot carry the prefix.
SELECT 'host_shorter_than_prefix', cutWWW('ftp://ab');

-- The host is long enough but does not begin with "www.".
SELECT 'host_without_prefix', cutWWW('ftp://example.com/p');

-- Control: the prefix is present and the authority is ended by a path, as in the
-- documented example, so exactly the leading "www." is removed.
SELECT 'prefix_present', cutWWW('ftp://www.example.com/path?query=value#fragment');
