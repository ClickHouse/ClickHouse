-- Tags: zookeeper, no-replicated-database
-- Tag no-replicated-database: the worker cannot execute `ON CLUSTER` on a table of a `Replicated` database.

CREATE TABLE ids (id UInt64) ENGINE = Set;
CREATE TABLE ids_alias ENGINE = Alias(ids);
INSERT INTO ids VALUES (1);
CREATE TABLE dst (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO dst VALUES (1), (2);

-- The initiator checks the policy on the alias before sending the mutation to the cluster.
CREATE ROW POLICY p ON ids_alias USING id = 2 TO CURRENT_USER;
ALTER TABLE dst ON CLUSTER test_shard_localhost DELETE WHERE id IN ids_alias; -- { serverError ACCESS_DENIED }
DROP ROW POLICY p ON ids_alias;

-- An unrelated policy still makes the initiator check subqueries. `IN` uses the `Set` directly
-- through the alias, so the check must not try to read it with `SELECT`.
CREATE TABLE other (id UInt64) ENGINE = Memory;
CREATE ROW POLICY p ON other USING id = 2 TO CURRENT_USER;
ALTER TABLE dst ON CLUSTER test_shard_localhost DELETE WHERE id IN ids_alias
    SETTINGS mutations_sync = 2, distributed_ddl_output_mode = 'none';
SELECT id FROM dst ORDER BY id;

DROP ROW POLICY p ON other;
DROP TABLE other;
DROP TABLE dst;
DROP TABLE ids_alias;
DROP TABLE ids;
