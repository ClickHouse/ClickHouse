-- `planToString` renders the `query_plan` column of the query log as the text tree of `EXPLAIN ANALYZE`.
-- The plans below are written by hand as JSON documents into a table with a `JSON` column, as the column
-- is, so the output does not depend on timings. A field left out of a document is absent, as a
-- statistic that does not apply to a step is in the column.

DROP TABLE IF EXISTS plans;
CREATE TABLE plans ENGINE = Memory AS SELECT 0::UInt8 AS id, query_plan AS plan FROM system.query_log WHERE current_database = currentDatabase() LIMIT 0;

-- Every kind of line: the kind, strictness and algorithm of a join, indexes, projections, the time and concurrency groups, a concurrency that is unknown, labelled and unlabelled
-- stages, a stage with what the join reported about it, and a stage that did no work.
INSERT INTO plans FORMAT JSONEachRow {"id": 1, "plan": {"Version": 1, "Root": 3, "ExecutionTimeNs": 2000000, "MaxThreads": 4, "Collected": {"Time": true}, "Nodes": [{"NodeType": "Expression", "NodeId": 3, "Children": [2], "Statistics": {"IO": {"InputRows": 10, "OutputRows": 10}, "Time": {"StepTimeNs": 1000, "BranchTimeNs": 1500000}, "Concurrency": {"Step": {"Numerator": 1, "Denominator": 4}}}, "Stages": [{"Name": "Main", "WallClockTimeNs": 1200, "Processors": 1, "ProcessorTimeNs": {"Min": 1000, "Median": 1000, "Max": 1000, "Sum": 1000}}]}, {"NodeType": "ReadFromMergeTree", "NodeId": 0, "Statistics": {"IO": {"OutputRows": 5000, "OutputBytes": 80000}}}, {"NodeType": "ReadFromSystemNumbers", "NodeId": 1, "Statistics": {"IO": {"OutputRows": 40, "OutputBytes": 640}}, "Stages": [{"Name": "Main", "Processors": 1}]}], "Joins": [{"NodeType": "Join", "NodeId": 2, "Children": [0, 1], "Statistics": {"IO": {"InputRows": 5040, "OutputRows": 10, "InputBytes": 80640, "OutputBytes": 160}}, "Kind": "INNER", "Strictness": "ALL", "Algorithm": "HASH", "Build": {"Child": 1, "Rows": 40, "GroupId": 1, "WallClockTimeNs": 300000, "Processors": 1, "ProcessorTimeNs": {"Sum": 290000}}, "Probe": {"Child": 0, "SortTimeNs": 62500, "RowsEstimated": 50, "Rows": 5000, "Matched": 5000, "Fanout": 1, "GroupId": 2, "WallClockTimeNs": 500000, "Processors": 8, "ProcessorTimeNs": {"Sum": 1500000}}, "HashTable": {"UniqueKeys": 40, "Memory": 4096}, "Cost": {"Estimated": 100, "Actual": 5000}, "Output": {"Estimated": 10}}], "Indexes": [{"NodeId": 0, "Type": "MinMax", "SelectedParts": 2, "SelectedGranules": 10}, {"NodeId": 0, "Type": "PrimaryKey", "InitialParts": 2, "SelectedParts": 1, "InitialGranules": 10, "SelectedGranules": 3}], "Projections": [{"NodeId": 0, "Name": "p_by_d", "SelectedParts": 1, "SelectedMarks": 1, "SelectedRanges": 1, "SelectedRows": 8192, "FilteredParts": 1}]}}

-- Runtime filters: the `RuntimeFilter` group is printed on one line, as `EXPLAIN ANALYZE` does, with the
-- reason of a disabled filter after its type and the unique keys not rounded.
INSERT INTO plans FORMAT JSONEachRow {"id": 2, "plan": {"Version": 1, "Root": 1, "Nodes": [{"NodeType": "BuildRuntimeFilter", "NodeId": 1, "Children": [0], "Statistics": {"IO": {"InputRows": 100, "OutputRows": 100}}}, {"NodeType": "BuildRuntimeFilter", "NodeId": 0, "Statistics": {"IO": {"InputRows": 100, "OutputRows": 100}}}], "RuntimeFilters": [{"NodeId": 1, "Type": "ExactSet", "Replaced": "BloomFilter", "UniqueKeys": 123456, "Size": 32768, "Probe": {"RowsChecked": 200, "RowsPassed": 50}}, {"NodeId": 0, "Type": "Disabled", "Reason": "BloomFilterSaturated", "Size": 524288, "SetBits": 0.07, "Probe": {"RowsSkipped": 1000, "RowsBeforeReady": 10}}]}}

-- The plan of a query that threw has no statistics: only the tree is printed.
INSERT INTO plans FORMAT JSONEachRow {"id": 3, "plan": {"Version": 1, "Root": 1, "Nodes": [{"NodeType": "Expression", "NodeId": 1, "Children": [0]}, {"NodeType": "ReadFromSystemOne", "NodeId": 0}]}}

-- No plan, as on a `QueryStart` row: the empty document.
INSERT INTO plans (id) VALUES (4);

-- A step that spilled says so, and a join also says how much from each side.
INSERT INTO plans FORMAT JSONEachRow {"id": 5, "plan": {"Version": 1, "Root": 2, "Joins": [{"NodeId": 2, "NodeType": "Join", "Children": [1], "Statistics": {"Spilled": 3145728}, "Probe": {"Spilled": 1048576}, "Build": {"Spilled": 2097152}}], "Nodes": [{"NodeId": 1, "NodeType": "Sorting", "Statistics": {"Spilled": 524288}}]}}

-- A version this server does not read renders as an error of its own row, so the other rows of a query
-- over the query log still render.
INSERT INTO plans FORMAT JSONEachRow {"id": 6, "plan": {"Version": 99, "Nodes": [{"NodeType": "T"}]}}
{"id": 7, "plan": {"Version": 1, "Nodes": [{"NodeType": "T"}]}}

SELECT id, planToString(plan) FROM plans WHERE id <= 7 ORDER BY id FORMAT TSVRaw;

-- The document as a `String` renders the same.
SELECT id, planToString(toString(plan)) = planToString(plan) FROM plans WHERE id <= 7 ORDER BY id;

-- A `String` that holds no plan.
SELECT planToString('');
SELECT planToString('{}');

-- A tree that refers to a node it does not have, one that holds a node twice, two nodes with one id, and
-- two steps with one id in different arrays.
INSERT INTO plans FORMAT JSONEachRow {"id": 8, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T", "Children": [1]}]}}
{"id": 9, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T", "Children": [0]}]}}
{"id": 10, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T"}, {"NodeType": "U"}]}}
{"id": 11, "plan": {"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T"}], "Joins": [{"NodeType": "Join"}]}}

SELECT planToString(plan) FROM plans WHERE id = 8; -- { serverError BAD_ARGUMENTS }
SELECT planToString(plan) FROM plans WHERE id = 9; -- { serverError BAD_ARGUMENTS }
SELECT planToString(plan) FROM plans WHERE id = 10; -- { serverError BAD_ARGUMENTS }
SELECT planToString(plan) FROM plans WHERE id = 11; -- { serverError BAD_ARGUMENTS }

-- A document that is not a plan: not an object, a field of the wrong type, an array that is an object,
-- and text after the document.
SELECT planToString('not json'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT planToString('[1]'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT planToString('{"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T", "Statistics": {"IO": {"InputRows": "many"}}}]}'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
SELECT planToString('{"Version": 1, "Root": 0, "Nodes": {"NodeType": "T"}}'); -- { serverError CANNOT_READ_ARRAY_FROM_TEXT }
SELECT planToString('{"Version": 1, "Root": 0, "Nodes": [{"NodeType": "T"}]} x'); -- { serverError BAD_ARGUMENTS }

-- The argument is the column or a `String`, not some other value.
SELECT planToString(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT planToString(tuple(1)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE plans;
