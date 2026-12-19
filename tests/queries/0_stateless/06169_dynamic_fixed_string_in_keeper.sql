-- Tags: zookeeper
-- A Dynamic literal must still supply an exact path for the restricted read.
SELECT count() > 0 FROM system.zookeeper
WHERE path IN (CAST(toFixedString('/', 1) AS Dynamic))
SETTINGS allow_unrestricted_reads_from_keeper = 0;
