-- Tags: no-fasttest
-- Tag no-fasttest: JSONMergePatch needs the RapidJSON library, which the fast test build does not enable.

-- Merge-patch semantics as described by the FunctionDocumentation block of
-- src/Functions/jsonMergePatch.cpp (JSON merge patch, RFC 7396): a member that is an object on both
-- sides is merged recursively, every other member of the patch replaces the member of the target.
-- Here the first argument stays a constant while the patch varies per row, so the function sees a
-- constant first argument next to a non-constant one.

SELECT n, JSONMergePatch('{"a":{"b":1,"c":2},"d":9}', patch) AS merged
FROM
(
    SELECT
        number AS n,
        ['{"a":{"c":5,"e":6}}', '{"a":7}', '{"d":{"x":1}}'][number + 1] AS patch
    FROM numbers(3)
)
ORDER BY n;

-- n = 0: "a" is an object on both sides, so "b" survives and "c" is replaced.
-- n = 1: "a" is an object in the target and a number in the patch, so the whole member is replaced.
-- n = 2: "d" is a number in the target and an object in the patch, so the whole member is replaced.

-- A constant first argument must give the same rows as a materialized one.
SELECT countIf(JSONMergePatch('{"a":{"b":1,"c":2},"d":9}', patch) != JSONMergePatch(materialize('{"a":{"b":1,"c":2},"d":9}'), patch)) AS differing_rows
FROM
(
    SELECT ['{"a":{"c":5,"e":6}}', '{"a":7}', '{"d":{"x":1}}'][number + 1] AS patch
    FROM numbers(3)
);
