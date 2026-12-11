-- `planToASCII` renders the `query_plan` column of the query log as the text tree of `EXPLAIN ANALYZE`.
-- The plans below are written by hand into a table of the type of the column, so the output does not
-- depend on timings. A field left out of a row holds its default, as a statistic that does not apply
-- to a step does in the column.

SET input_format_json_ignore_unknown_keys_in_named_tuple = 0;

DROP TABLE IF EXISTS plans;
CREATE TABLE plans ENGINE = Memory AS SELECT 0::UInt8 AS id, query_plan AS plan FROM system.query_log WHERE current_database = currentDatabase() LIMIT 0;

-- Every kind of line: details, a detail that a statistics group replaces (`Cost:` and `Left:`), indexes,
-- projections, the time and concurrency groups, a concurrency that is unknown, labelled and unlabelled
-- stages, a stage with what the join reported about it, and a stage that did no work.
INSERT INTO plans FORMAT JSONEachRow {"id": 1, "plan": {"Version": 1, "Root": 3, "ExecutionTimeNs": 2000000, "MaxThreads": 4, "Collected": {"Time": true}, "Output": ["k", "c"], "Nodes": [{"NodeType": "Expression", "NodeId": 3, "Description": "Project names", "Children": [2], "Statistics": {"IO": {"InputRows": 10, "OutputRows": 10}, "Time": {"StepTimeNs": 1000, "StepTimeShare": 0.05, "BranchTimeNs": 1500000, "BranchTimeShare": 75}, "Concurrency": {"Step": {"Numerator": 1, "Denominator": 4}}, "Main": {"WallClockTimeNs": 1200, "Processors": 1, "ProcessorTimeNs": {"Min": 1000, "Median": 1000, "Max": 1000, "Sum": 1000}}}}, {"NodeType": "Join", "NodeId": 2, "Description": "JOIN FillRightFirst", "Details": ["t1 ⋈ t2", "Type: inner", "Cost: estimated 100", "Left: rows estimated 50", "Join conditions: k = k"], "Children": [0, 1], "Statistics": {"IO": {"InputRows": 5040, "OutputRows": 10, "InputBytes": 80640, "OutputBytes": 160}, "Join": {"HashTable": {"UniqueKeys": 40, "Memory": 4096}, "Cost": {"Estimated": 100, "Actual": 5000}, "Output": {"Estimated": 10, "Actual": 10, "QError": 1}, "Build": {"GroupId": 1, "WallClockTimeNs": 300000, "Processors": 1, "ProcessorTimeNs": {"Sum": 290000}, "Rows": 40}, "Probe": {"GroupId": 2, "WallClockTimeNs": 500000, "Processors": 8, "ProcessorTimeNs": {"Sum": 1500000}, "SortTimeNs": 62500, "SortShare": 12.5, "RowsEstimated": 50, "Rows": 5000, "QError": 100, "Matched": 5000, "MatchRate": 100, "Fanout": 1}}}}, {"NodeType": "ReadFromMergeTree", "NodeId": 0, "Description": "default.t", "Details": ["Read type: Default"], "Indexes": [{"Type": "MinMax", "Keys": ["d"], "Condition": "true", "Selected Parts": 2, "Selected Granules": 10}, {"Type": "PrimaryKey", "Keys": ["k", "d"], "Condition": "(k in [1, +Inf))", "Initial Parts": 2, "Selected Parts": 1, "Initial Granules": 10, "Selected Granules": 3, "Search Algorithm": "binary search"}], "Projections": [{"Name": "p_by_d", "Description": "Projection has been analyzed and is used for part-level filtering", "Condition": "(d in [1, 1])", "Search Algorithm": "binary search", "Selected Parts": 1, "Selected Marks": 1, "Selected Ranges": 1, "Selected Rows": 8192, "Filtered Parts": 1}], "Statistics": {"IO": {"OutputRows": 5000, "OutputBytes": 80000}}}, {"NodeType": "ReadFromSystemNumbers", "NodeId": 1, "Statistics": {"IO": {"OutputRows": 40, "OutputBytes": 640}, "Main": {"Processors": 1}}}]}}

-- Runtime filters: the `RuntimeFilter` group is printed on one line, as `EXPLAIN ANALYZE` does, with the
-- reason of a disabled filter after its type and the unique keys not rounded.
INSERT INTO plans FORMAT JSONEachRow {"id": 2, "plan": {"Version": 1, "Root": 1, "Output": ["k"], "Nodes": [{"NodeType": "BuildRuntimeFilter", "NodeId": 1, "Children": [0], "Statistics": {"IO": {"InputRows": 100, "OutputRows": 100}, "RuntimeFilter": {"Type": "exact set", "Replaced": "bloom filter", "UniqueKeys": 123456, "Size": 32768, "Probe": {"RowsChecked": 200, "RowsPassed": 50, "PassRate": 25}}}}, {"NodeType": "BuildRuntimeFilter", "NodeId": 0, "Statistics": {"IO": {"InputRows": 100, "OutputRows": 100}, "RuntimeFilter": {"Type": "disabled", "Reason": "bloom filter saturated", "Size": 524288, "SetBits": 0.07, "Probe": {"RowsSkipped": 1000, "RowsBeforeReady": 10}}}}]}}

-- The plan of a query that threw has no statistics: only the tree is printed.
INSERT INTO plans FORMAT JSONEachRow {"id": 3, "plan": {"Version": 1, "Root": 1, "Output": ["x"], "Nodes": [{"NodeType": "Expression", "NodeId": 1, "Children": [0]}, {"NodeType": "ReadFromSystemOne", "NodeId": 0}]}}

-- No plan, as on a `QueryStart` row: the default of the column.
INSERT INTO plans (id) VALUES (4);

-- A step that spilled says so, and a join also says how much from each side.
INSERT INTO plans FORMAT JSONEachRow {"id": 5, "plan": {"Version": 1, "Root": 2, "Nodes": [{"NodeId": 2, "NodeType": "Join", "Children": [1], "Statistics": {"Spilled": 3145728, "Join": {"Probe": {"Spilled": 1048576}, "Build": {"Spilled": 2097152}}}}, {"NodeId": 1, "NodeType": "Sorting", "Statistics": {"Spilled": 524288}}]}}

-- A version this server does not read renders as an error of its own row, so the other rows of a query
-- over the query log still render.
INSERT INTO plans FORMAT JSONEachRow {"id": 6, "plan": {"Version": 99, "Nodes": [{"NodeType": "T"}]}}
{"id": 7, "plan": {"Version": 1, "Nodes": [{"NodeType": "T"}]}}

SELECT id, planToASCII(plan) FROM plans WHERE id <= 7 ORDER BY id FORMAT TSVRaw;

-- A tree that refers to a node it does not have, one that holds a node twice, and two nodes with one id.
INSERT INTO plans FORMAT JSONEachRow {"id": 8, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T", "Children": [1]}]}}
{"id": 9, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T", "Children": [0]}]}}
{"id": 10, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T"}, {"NodeType": "U"}]}}

SELECT planToASCII(plan) FROM plans WHERE id = 8; -- { serverError BAD_ARGUMENTS }
SELECT planToASCII(plan) FROM plans WHERE id = 9; -- { serverError BAD_ARGUMENTS }
SELECT planToASCII(plan) FROM plans WHERE id = 10; -- { serverError BAD_ARGUMENTS }

-- The argument is the column, not some other value.
SELECT planToASCII(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT planToASCII('{"Version": 1}'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT planToASCII(tuple(1)); -- { serverError BAD_ARGUMENTS }

DROP TABLE plans;
