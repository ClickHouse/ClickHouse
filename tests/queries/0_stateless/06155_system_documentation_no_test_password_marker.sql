-- The test server config aborts on a log line that contains the marker of the test passwords, and an error message can quote
-- a documentation text, so no documentation contains it. The pattern uses a character class, so this query does not contain the marker.
SELECT type, name FROM system.documentation WHERE match(description, '(?i)p@ss[w]0rd') ORDER BY type, name;
