-- Result-set parts of the Template output format: ${totals}, ${min}, ${max}, ${time},
-- ${rows_before_limit} and ${rows_before_aggregation}.
--
-- docs/reference/formats/Template/Template.mdx, section format_template_resultset, specifies:
--   totals             the row with total values              -- when using WITH TOTALS
--   min, max           the rows with minimum / maximum values -- when extremes are set to 1
--   rows_before_limit  the number of rows without LIMIT       -- only if the query contains LIMIT
--   time               the request execution time in seconds
-- When the request does not provide the statistic that the format string asks for, the
-- Template output format rejects the format string with INVALID_TEMPLATE_FORMAT.
-- The rejections are client-side: the output format of a SELECT runs in the clickhouse
-- client, not in the server (same as in 00937_format_schema_rows_template.sh).
--
-- Covered code paths in src/Processors/Formats/Impl/TemplateBlockOutputFormat.cpp, finalizeImpl:
--   line 153      totals requested, but the request has no totals row
--   line 158      min requested, but the request has no extremes
--   line 163      max requested, but the request has no extremes
--   line 171      rows_before_limit requested, but no LIMIT was applied
--   lines 174-176 time printed
--   lines 184-185 rows_before_aggregation requested, but the request did not aggregate
--   lines 186-187 rows_before_aggregation printed
--
-- The rejecting queries return an empty result set and put the rejected part directly behind
-- ${data}: the output buffer is flushed even when finalizeImpl throws, so nothing may be
-- written before the rejected part is reached.

-- A statistic the request provides is printed.

SELECT number % 2 AS k, count() AS c FROM numbers(6) GROUP BY k WITH TOTALS ORDER BY k FORMAT Template SETTINGS
    format_template_row_format = '${k:Escaped} ${c:Escaped}',
    format_template_resultset_format = '${data}\ntotals: ${totals}\n';

SELECT number AS x FROM numbers(1, 5) ORDER BY x FORMAT Template SETTINGS
    extremes = 1,
    format_template_row_format = '${x:Escaped}',
    format_template_resultset_format = '${data}\nmin: ${min}\nmax: ${max}\n';

SELECT number AS x FROM numbers(5) GROUP BY number ORDER BY number FORMAT Template SETTINGS
    rows_before_aggregation = 1,
    format_template_row_format = '${x:Escaped}',
    format_template_resultset_format = '${data}\nrows_before_aggregation: ${rows_before_aggregation:Escaped}\n';

-- The value of the time part is the duration of the request, so it cannot be put into the
-- reference: the result goes to /dev/null and the query asserts that the part is accepted.
SELECT 1 AS x INTO OUTFILE '/dev/null' TRUNCATE FORMAT Template SETTINGS
    format_template_row_format = '${x:Escaped}',
    format_template_resultset_format = '${data}\ntime: ${time:Escaped}\n';

-- A statistic the request does not provide is rejected.

-- No WITH TOTALS, so the request has no totals row.
SELECT 1 AS x WHERE 0 FORMAT Template SETTINGS format_template_row_format = '${x:Escaped}', format_template_resultset_format = '${data}${totals}'; -- { clientError INVALID_TEMPLATE_FORMAT }

-- extremes = 0, so the request has neither a minimum nor a maximum row. One query per part:
-- with both parts in one format string, ${min} is rejected before ${max} is looked at.
SELECT 1 AS x WHERE 0 FORMAT Template SETTINGS extremes = 0, format_template_row_format = '${x:Escaped}', format_template_resultset_format = '${data}${min}'; -- { clientError INVALID_TEMPLATE_FORMAT }
SELECT 1 AS x WHERE 0 FORMAT Template SETTINGS extremes = 0, format_template_row_format = '${x:Escaped}', format_template_resultset_format = '${data}${max}'; -- { clientError INVALID_TEMPLATE_FORMAT }

-- No LIMIT, so rows_before_limit was not applied.
SELECT 1 AS x WHERE 0 FORMAT Template SETTINGS format_template_row_format = '${x:Escaped}', format_template_resultset_format = '${data}${rows_before_limit:Escaped}'; -- { clientError INVALID_TEMPLATE_FORMAT }

-- No GROUP BY, so rows_before_aggregation was not applied even though the setting asks for it.
SELECT 1 AS x WHERE 0 FORMAT Template SETTINGS rows_before_aggregation = 1, format_template_row_format = '${x:Escaped}', format_template_resultset_format = '${data}${rows_before_aggregation:Escaped}'; -- { clientError INVALID_TEMPLATE_FORMAT }
