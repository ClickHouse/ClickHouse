-- `EXPLAIN json = 1, actions = 1` describes the filters of a read step under the key
-- "Prewhere info". Expected behaviour: docs/reference/statements/explain.mdx, the `json = 1`
-- section ("Other optional keys may be added depending on node type and settings" and
-- "With `actions` = 1, added keys depend on step type").
-- `ReadFromMerge` keeps the generic description of `SourceStepWithFilter`, so a `Merge`
-- table over a `MergeTree` table read with an explicit PREWHERE and a row policy is the
-- surface that shows every field of it.

DROP ROW POLICY IF EXISTS prewhere_policy ON prewhere_merge;
DROP TABLE IF EXISTS prewhere_merge;
DROP TABLE IF EXISTS prewhere_src;

CREATE TABLE prewhere_src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
INSERT INTO prewhere_src VALUES (0, 'hidden by the row policy'), (7, 'kept'), (11, 'filtered out by PREWHERE');

CREATE TABLE prewhere_merge (id UInt64, v String) ENGINE = Merge(currentDatabase(), '^prewhere_src$');
CREATE ROW POLICY prewhere_policy ON prewhere_merge USING id > 0 TO ALL;

-- The row policy hides the row with id = 0, so two of the three rows remain.
SELECT count() FROM prewhere_merge;

-- PREWHERE keeps one of those two.
SELECT v FROM prewhere_merge PREWHERE id = 7;

-- Every field that the description of the `ReadFromMerge` step holds for those two filters:
-- the two filter columns, the `need filter` and `remove filter column` flags and the two
-- serialized filter expressions. The slice ends at the "Plans" key of the same node, so the
-- description of the child `ReadFromMergeTree` step is not part of it.
SELECT field
FROM
(
    SELECT trimLeft(arrayJoin(splitByChar('\n', node))) AS field
    FROM
    (
        SELECT substring(explain, node_start, position(explain, '"Plans"', node_start) - node_start) AS node
        FROM
        (
            SELECT explain, position(explain, '"Node Type": "ReadFromMerge"') AS node_start
            FROM (EXPLAIN json = 1, actions = 1 SELECT id, v FROM prewhere_merge PREWHERE id = 7)
        )
    )
)
WHERE field LIKE '"Need filter"%' OR field LIKE '"Prewhere%' OR field LIKE '"Row level filter%' OR field LIKE '"Function"%'
ORDER BY field;

DROP ROW POLICY prewhere_policy ON prewhere_merge;
DROP TABLE prewhere_merge;
DROP TABLE prewhere_src;
