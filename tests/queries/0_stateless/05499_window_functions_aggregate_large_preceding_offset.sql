-- A frame start far before the partition stays at the first row, so every row adds only the rows that
-- entered the frame instead of aggregating the whole frame again.
-- The limit is a few times the linear time on the slowest builds and a fraction of the quadratic time on a release build.
SET max_execution_time = 100;
SELECT sum(number) OVER (ROWS BETWEEN 1000000000 PRECEDING AND CURRENT ROW) FROM numbers(2000000) FORMAT Null;
-- Recalculated from the rows of the frame instead of sliding partial states, a moved frame start would aggregate the whole frame again.
SELECT sum(number) OVER (ROWS BETWEEN 1000000000 PRECEDING AND CURRENT ROW) FROM numbers(2000000) SETTINGS window_sliding_aggregation_min_frame_rows = 0 FORMAT Null;
