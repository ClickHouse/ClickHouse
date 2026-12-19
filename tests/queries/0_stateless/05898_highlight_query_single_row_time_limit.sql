-- `highlightQuery` does not bound its argument by `max_query_size`, so a single row can take arbitrarily
-- long to parse. A cancellation check at the entry of each row is not enough for it: the query has to
-- stop in the middle of the row.

-- 1. One row of 22 MB, two million `OR` terms, under a 3 s limit. The row is materialized so that it is
--    parsed during execution. The parser limits are lifted because otherwise `max_parser_backtracks`
--    stops this row first.
SELECT length(highlightQuery(materialize('SELECT 1 WHERE x = 0' || repeat(repeat(' OR (y = 1)', 1000), 2000)))) /* 05898_timed */
FORMAT Null SETTINGS max_execution_time = 3, max_parser_backtracks = 0, max_parser_depth = 0; -- { serverError TIMEOUT_EXCEEDED }

-- 2. A long row that is not cancelled goes through the checks inside the row and gives the usual result.
--    It has a hundredth of the terms of the row above.
SELECT length(highlightQuery(materialize('SELECT 1 WHERE x = 0' || repeat(' OR (y = 1)', 20000)))) /* 05898_hundredth */;
SELECT length(tokenizeQuery(materialize('SELECT 1 WHERE x = 0' || repeat(' OR (y = 1)', 20000))));

-- 3. The assertion is on the CPU time rather than on the error: without a check inside the row the first
--    query fails with the same `TIMEOUT_EXCEEDED`, only after the whole row is parsed. The bound is the 3 s
--    limit plus the CPU time of a tenth of that row, taken as ten times the row of part 2, because a
--    sanitizer build parses this row hundreds of times slower than a release build. `read_rows` shows
--    that the query got as far as executing the function.
SYSTEM FLUSH LOGS query_log;

SELECT 'bounded',
       countIf(marker = 'timed') = 1
   AND countIf(marker = 'hundredth') = 1
   AND countIf(marker = 'timed' AND read_rows = 0) = 0
   AND sumIf(cpu, marker = 'timed') > 0
   AND sumIf(cpu, marker = 'timed') < 3000000 + 10 * sumIf(cpu, marker = 'hundredth')
FROM
(
    SELECT if(query LIKE '%05898\_timed%', 'timed', 'hundredth') AS marker,
           read_rows,
           ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'] AS cpu
    FROM system.query_log
    WHERE current_database = currentDatabase()
      AND type != 'QueryStart'
      AND event_time > now() - INTERVAL 10 MINUTE
      AND (query LIKE '%05898\_timed%' OR query LIKE '%05898\_hundredth%')
)
SETTINGS enable_parallel_replicas = 0;
