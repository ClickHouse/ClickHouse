-- A `{ }` pattern of `url` generates addresses instead of filtering a listing, so the number of
-- addresses a pattern describes is counted before anything is read. A pattern that does not parse,
-- and one whose size does not fit into the counter at all, are both rejected while the query is
-- analysed, and no address is ever requested.
-- Expected behaviour: docs/reference/functions/table-functions/url.mdx, sections "Globs in URL" and
-- "Patterns generate addresses, they do not filter a listing".

-- An unterminated group is not a pattern: the counting pass reaches the end of the description with
-- the group still open, and the parser then reports the malformed brace sequence.
SELECT * FROM url('http://localhost:1/{abc', TSV); -- { serverError BAD_ARGUMENTS }

-- Sixty-four nested failover groups describe 2^64 addresses, which no counter can hold, so the
-- number cannot be reported and the limit is exceeded for every value of the setting that bounds it.
SELECT * FROM url('http://localhost:1/{{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}}', TSV, 'a String'); -- { serverError BAD_ARGUMENTS }

-- A numeric range in front of those groups is a well formed factor: it is counted first, and the
-- count of the whole first argument still does not fit, so the limit is reported without a number.
SELECT * FROM url('http://localhost:1/{1..2}{{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}{a|b}}', TSV, 'a String'); -- { serverError BAD_ARGUMENTS }
