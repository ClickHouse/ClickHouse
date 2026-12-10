-- Space-padded `%e` must write the padding byte itself when another formatter in the format
-- string selects the variable-width path, where the output buffer is not pre-filled with the template.

SET formatdatetime_e_with_space_padding = 1;

SELECT d, concat('[', formatDateTime(d, '%e|%W'), ']')
FROM (SELECT arrayJoin([toDate('2024-01-01'), toDate('2024-01-09'), toDate('2024-01-10'), toDate('2024-01-31')]) AS d)
ORDER BY d;

SELECT d, concat('[', formatDateTime(d, '%e|%M'), ']')
FROM (SELECT arrayJoin([toDate('2024-01-01'), toDate('2024-01-09'), toDate('2024-01-10'), toDate('2024-01-31')]) AS d)
ORDER BY d
SETTINGS formatdatetime_parsedatetime_m_is_month_name = 1;

SELECT d, concat('[', formatDateTime(d, '%e|%k'), ']')
FROM (SELECT arrayJoin([toDateTime('2024-01-01 05:00:00', 'UTC'), toDateTime('2024-01-09 05:00:00', 'UTC'), toDateTime('2024-01-10 05:00:00', 'UTC'), toDateTime('2024-01-31 05:00:00', 'UTC')]) AS d)
ORDER BY d
SETTINGS formatdatetime_format_without_leading_zeros = 1;

-- Leave non-space bytes in freed buffers, then check every row of a full column.
SELECT sum(length(s)) FROM (SELECT repeat('Z', 200) AS s FROM numbers(1000)) FORMAT Null;

SELECT count() = countIf(s = concat(repeat(' 1', 64), 'Wednesday'))
FROM (SELECT formatDateTime(toDate('2024-05-01') + 0 * number, concat(repeat('%e', 64), '%W')) AS s FROM numbers(1000));
