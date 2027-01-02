#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# no-replicated-database, no-shared-merge-tree: `ATTACH ... AS [NOT] REPLICATED` needs a MergeTree table.

# A retry of `ATTACH PARTITION FROM` must be deduplicated even if the source table in an `Ordinary` database
# (which has no UUID) was converted between `ReplicatedMergeTree` and `MergeTree` in between.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}_ordinary"

$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 --multiquery "
DROP DATABASE IF EXISTS ${DB};
CREATE DATABASE ${DB} ENGINE = Ordinary;

CREATE TABLE ${DB}.dst (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1')
PARTITION BY k ORDER BY v;

-- ReplicatedMergeTree converted to MergeTree.
CREATE TABLE ${DB}.src_r (k Int32, v Int32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src_r', 'r1')
PARTITION BY k ORDER BY v;
INSERT INTO ${DB}.src_r VALUES (0, 1), (0, 2), (0, 3);

ALTER TABLE ${DB}.dst ATTACH PARTITION 0 FROM ${DB}.src_r;
SELECT 'replicated source', count() FROM ${DB}.dst WHERE k = 0;
DETACH TABLE ${DB}.src_r SYNC;
ATTACH TABLE ${DB}.src_r AS NOT REPLICATED;
ALTER TABLE ${DB}.dst ATTACH PARTITION 0 FROM ${DB}.src_r;
SELECT 'retry after conversion to MergeTree', count() FROM ${DB}.dst WHERE k = 0;

-- MergeTree converted to ReplicatedMergeTree.
CREATE TABLE ${DB}.src_m (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
INSERT INTO ${DB}.src_m VALUES (1, 1), (1, 2), (1, 3);

ALTER TABLE ${DB}.dst ATTACH PARTITION 1 FROM ${DB}.src_m;
SELECT 'non-replicated source', count() FROM ${DB}.dst WHERE k = 1;
DETACH TABLE ${DB}.src_m SYNC;
ATTACH TABLE ${DB}.src_m AS REPLICATED;
SYSTEM RESTORE REPLICA ${DB}.src_m;
ALTER TABLE ${DB}.dst ATTACH PARTITION 1 FROM ${DB}.src_m;
SELECT 'retry after conversion to ReplicatedMergeTree', count() FROM ${DB}.dst WHERE k = 1;

-- A different source table with identical data is still attached.
CREATE TABLE ${DB}.src_other (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
INSERT INTO ${DB}.src_other VALUES (0, 1), (0, 2), (0, 3);
ALTER TABLE ${DB}.dst ATTACH PARTITION 0 FROM ${DB}.src_other;
SELECT 'different source', count() FROM ${DB}.dst WHERE k = 0;

DROP DATABASE ${DB} SYNC;
"
