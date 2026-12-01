-- The recursive member of a recursive CTE is rebuilt in every iteration, but the tables it reads keep
-- their names, so an `IN` set built from them must not be reused across iterations through the
-- `PreparedSetsCache` that a mutation installs with `enable_sharing_sets_for_mutations`.
-- A background mutation does not see the settings of the session, so the scalar subquery enables
-- `USING KEY` itself.

DROP TABLE IF EXISTS recursive_cte_mutation;
CREATE TABLE recursive_cte_mutation (id UInt64, keyed UInt64, plain UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO recursive_cte_mutation VALUES (1, 0, 0);

ALTER TABLE recursive_cte_mutation UPDATE
    keyed =
    (
        WITH RECURSIVE t USING KEY (k) AS
        (
            SELECT toUInt64(1) AS k
            UNION ALL
            SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
        )
        SELECT max(k) FROM t
        SETTINGS allow_experimental_keyed_recursive_cte = 1
    ),
    plain =
    (
        WITH RECURSIVE t AS
        (
            SELECT toUInt64(1) AS k
            UNION ALL
            SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t)
        )
        SELECT max(k) FROM t
    )
WHERE id = 1
SETTINGS mutations_sync = 2, enable_sharing_sets_for_mutations = 1, mutations_execute_subqueries_on_initiator = 0;

SELECT 'sharing enabled', keyed, plain FROM recursive_cte_mutation;

ALTER TABLE recursive_cte_mutation UPDATE keyed = 0, plain = 0 WHERE id = 1 SETTINGS mutations_sync = 2;

ALTER TABLE recursive_cte_mutation UPDATE
    keyed =
    (
        WITH RECURSIVE t USING KEY (k) AS
        (
            SELECT toUInt64(1) AS k
            UNION ALL
            SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t_settled)
        )
        SELECT max(k) FROM t
        SETTINGS allow_experimental_keyed_recursive_cte = 1
    ),
    plain =
    (
        WITH RECURSIVE t AS
        (
            SELECT toUInt64(1) AS k
            UNION ALL
            SELECT k + 1 FROM t WHERE k < 3 AND k IN (SELECT k FROM t)
        )
        SELECT max(k) FROM t
    )
WHERE id = 1
SETTINGS mutations_sync = 2, enable_sharing_sets_for_mutations = 0, mutations_execute_subqueries_on_initiator = 0;

SELECT 'sharing disabled', keyed, plain FROM recursive_cte_mutation;

DROP TABLE recursive_cte_mutation;
