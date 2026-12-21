-- The symbol table in docs/reference/functions/regular-functions/url-functions.mdx lists the
-- sixteen symbols that the non-RFC URL functions cannot parse: ' ', '\t', '<', '>', '%', '{', '}',
-- '|', '\', '^', '~', '[', ']', ';', '=' and '&'. When the host cannot be parsed, `domain` returns
-- "an empty string" (its FunctionDocumentation in src/Functions/URL/domain.cpp). Of those symbols
-- '%', '~', ';', '=' and '&' would be legal in an RFC 3986 reg-name ('%' as the start of a
-- percent-encoded octet, the other four as unreserved or sub-delims), but host parsing here follows
-- RFC 1034 - names that may be registered, so letters, digits and '-' only - which is why they are
-- rejected as well (see the note on that in src/Functions/URL/domain.h).

-- Here each symbol sits in the leading part that is scanned for a scheme, so that scan rejects it.
SELECT 'space', domain('a b.com') FORMAT CSV;
SELECT 'tab', domain('a\tb.com') FORMAT CSV;
SELECT 'less-than', domain('a<b.com') FORMAT CSV;
SELECT 'greater-than', domain('a>b.com') FORMAT CSV;
SELECT 'percent', domain('a%b.com') FORMAT CSV;
SELECT 'brace-open', domain('a{b.com') FORMAT CSV;
SELECT 'brace-close', domain('a}b.com') FORMAT CSV;
SELECT 'pipe', domain('a|b.com') FORMAT CSV;
SELECT 'backslash', domain('a\\b.com') FORMAT CSV;
SELECT 'caret', domain('a^b.com') FORMAT CSV;
SELECT 'tilde', domain('a~b.com') FORMAT CSV;
SELECT 'bracket-open', domain('a[b.com') FORMAT CSV;
SELECT 'bracket-close', domain('a]b.com') FORMAT CSV;
SELECT 'semicolon', domain('a;b.com') FORMAT CSV;
SELECT 'equals', domain('a=b.com') FORMAT CSV;
SELECT 'ampersand', domain('a&b.com') FORMAT CSV;

-- Once a scheme has been consumed, or the input opens with '//' and there is no scheme to consume,
-- the authority is scanned with the same restricted set, so a tab there leaves no host either.
SELECT 'tab-after-scheme', domain('ftp://a\tb.com/p') FORMAT CSV;
SELECT 'tab-after-slashes', domain('//a\tb.com/p') FORMAT CSV;
SELECT 'authority-after-slashes', domain('//a.b.com/p') FORMAT CSV;

-- '.', '-' and '+' are the three non-alphanumeric symbols a scheme may contain (RFC 3986:
-- scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )), so the scan passes over them instead of
-- rejecting the input: a dotted name, with or without a hyphen, is a host of its own,
SELECT 'dot', domain('a.b.com') FORMAT CSV;
SELECT 'hyphen', domain('a-b.com') FORMAT CSV;
-- and in front of '://' the same three symbols are read as part of the scheme.
SELECT 'full', domain('a+b-c://host.example.com:8080/x?y#z') FORMAT CSV;
