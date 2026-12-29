-- The documentation of a regular function in `system.documentation` ends with the declarative signature of the
-- function: the types of the arguments it accepts and the type of its result, as in the `signature` column of
-- `system.functions`, one alternative per line with the name of the function in front. It is a part of the Markdown,
-- so every reader of it shows the signature: the `/docs` page of the HTTP interface, the `help` command of the client.

-- The section is the last one, after the version in which the function was introduced.
SELECT description LIKE '%\n\n**Introduced in:** %\n\n**Signature**\n\n```text\nround(%) -> %\n```'
FROM system.documentation
WHERE type = 'Function' AND name = 'round';

-- The section agrees with `system.functions` for every documented function: it is there if and only if the function
-- has a signature, every line starts with the name of the function, and the lines without the name, joined back with
-- the keyword `OR` that separates the alternatives, give the signature. Some functions have several alternatives.
WITH
    extract(description, '(?s)\n\n\\*\\*Signature\\*\\*\n\n```text\n(.*)\n```$') AS section,
    arrayFilter(line -> line != '', splitByChar('\n', section)) AS alternatives
SELECT
    countIf(section != '') > 0,
    countIf(length(alternatives) > 1) > 0,
    countIf(NOT arrayAll(line -> startsWith(line, name || '('), alternatives)),
    countIf((name, arrayStringConcat(arrayMap(line -> substring(line, length(name) + 1), alternatives), ' OR '))
        NOT IN (SELECT name, replaceRegexpAll(signature, '\\s+', ' ') FROM system.functions WHERE NOT is_aggregate AND alias_to = ''))
FROM system.documentation
WHERE type = 'Function' AND name IN (SELECT name FROM system.functions WHERE NOT is_aggregate AND alias_to = '');

-- The documentation of an alias stays a reference to the function it is an alias of, where the signature is.
SELECT name, description FROM system.documentation WHERE type = 'Function' AND name = 'ceiling';

-- Only regular functions have declarative signatures.
SELECT count()
FROM system.documentation
WHERE type IN ('Aggregate Function', 'Window Function', 'Table Function') AND description LIKE '%\n\n**Signature**\n\n```text\n%';

-- To read the signatures, the table creates every regular function. It is not a use of these functions by the query,
-- so the query log does not list them: only the few functions that the query itself calls.
SET log_queries = 1;

SELECT count() FROM system.documentation WHERE type = 'Function' AND description LIKE '%**Signature**%' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT has(used_functions, 'round'), length(used_functions) < 20
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - INTERVAL 600 SECOND
    AND current_database = currentDatabase() AND type = 'QueryFinish'
    AND query LIKE 'SELECT count() FROM system.documentation WHERE type = \'Function\' AND description LIKE%'
ORDER BY event_time_microseconds DESC
LIMIT 1;
