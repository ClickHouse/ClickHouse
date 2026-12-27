-- Tags: no-fasttest
-- no-fasttest: the rapidjson parser is not built in the fast test.

-- Documents whose parse stacks fit in the parser's inline buffer interleaved, in one block, with documents whose
-- stacks outgrow it: a long string, many members, deep nesting.
SET allow_simdjson = 0;

SELECT
    number,
    JSONExtractInt(doc, 'a'),
    length(JSONExtractString(doc, 's')),
    JSONExtractString(doc, 's') = repeat(toString(number), JSONExtractInt(doc, 'n')),
    JSONLength(doc)
FROM
(
    SELECT number, multiIf(
        number % 4 = 0, concat('{"a":1,"n":1,"s":"', toString(number), '"}'),
        number % 4 = 1, concat('{"a":2,"n":5000,"s":"', repeat(toString(number), 5000), '"}'),
        number % 4 = 2, concat('{"a":3,"n":1,"s":"', toString(number), '",', arrayStringConcat(arrayMap(i -> concat('"k', toString(i), '":', toString(i)), range(300)), ','), '}'),
        concat('{"a":4,"n":1,"s":"', toString(number), '","d":', repeat('{"d":', 100), '0', repeat('}', 101))) AS doc
    FROM numbers(8)
)
ORDER BY number;

-- Small documents must not allocate their parse stacks: with every tracked allocation of at least 200 bytes sampled,
-- the samples are the few hundred of the query itself, not at least one for each of the 3000 documents.
SET make_distributed_plan = 0;
SELECT count() FROM numbers(3000) WHERE NOT ignore(JSONExtractInt(concat('{"a":', toString(number), '}'), 'a'))
SETTINGS log_comment = '05320_small_documents', log_queries = 1,
    max_untracked_memory = 0, memory_profiler_sample_probability = 1, memory_profiler_sample_min_allocation_size = 200;

SYSTEM FLUSH LOGS query_log, trace_log;

SELECT 'small documents', count() > 0, count() < 3000
FROM system.trace_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND trace_type = 'MemorySample' AND size > 0
    AND query_id =
    (
        SELECT query_id FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND current_database = currentDatabase()
            AND type = 'QueryFinish' AND log_comment = '05320_small_documents'
        ORDER BY event_time_microseconds DESC LIMIT 1
    )
SETTINGS max_rows_to_read = 0;
