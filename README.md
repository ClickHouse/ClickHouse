# Telemetry of the scale test of `DistributedMergeTree`

This branch has the data of an interactive page that shows the runs of the scale test of the `DistributedMergeTree` table engine
(https://github.com/ClickHouse/ClickHouse/pull/145608) in motion: every replica, every data part that it stores, the parts in flight
between the replicas, the merges, the replicas that are killed. It is a one-off branch for these files: it is not meant to be merged.

- `index.json`: the list of the runs (`title`, `file`, `bytes`, `default`, `note`).
- `<run>.json.gz`: one run. `meta`: the parameters and the outcome of the run; `nodes`: the replicas (name, zone, whether it stores parts,
  when it was stopped and started again, in milliseconds from the start); `parts`: the data parts as columns (name, level, block numbers,
  rows, bytes, how the part was made, its source parts); `events`: the events of the parts as columns sorted by time
  (`t` in milliseconds from the start, `kind`, `node`, `part`, `aux`, `dur`), where `kind` is 0 for an insert, 1 for a fetch of a copy
  (`aux` is the replica it was fetched from), 2 and 3 for the start and the end of a merge, 4 for a removal of a part from a replica,
  7 for a mutation; `progress`: the state of the table as the orchestrator has sampled it; `queries`: the queries that ran during the run;
  `marks`: moments of the run.

The events are the `system.part_log` tables of the replicas, the sources of the fetches are taken from `system.text_log`,
the times when replicas were killed and started again are recorded by the orchestrator of the test.
