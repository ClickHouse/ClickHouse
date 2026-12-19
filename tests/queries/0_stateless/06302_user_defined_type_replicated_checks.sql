-- Tags: zookeeper, no-replicated-database, no-shared-merge-tree
-- The test requires explicit replica names and the ReplicatedMergeTree metadata log.
SET async_insert = 0, alter_sync = 2;
CREATE TABLE replicated_checks
(
    LOCAL TYPE CustomerId AS UInt64 CHECK VALUE > 0,
    customer CustomerId
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/local_types', 'r1')
ORDER BY customer;

ALTER TABLE replicated_checks ADD CONSTRAINT positive CHECK customer != 42;
SYSTEM RESTART REPLICA replicated_checks;
SELECT name FROM system.constraints WHERE database = currentDatabase() AND table = 'replicated_checks' ORDER BY name;
ALTER TABLE replicated_checks DROP CONSTRAINT udt_customer_check_1; -- { serverError BAD_ARGUMENTS }
INSERT INTO replicated_checks VALUES (0); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO replicated_checks VALUES (42); -- { serverError VIOLATED_CONSTRAINT }
DROP TABLE replicated_checks SYNC;
