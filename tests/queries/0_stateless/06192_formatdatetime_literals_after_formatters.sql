-- Literals after variable-length formatters (%M is the month name): short, exactly 16 bytes, longer than 16 bytes,
-- several in a row, multi-byte, at the start and at the end of the format.
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), '%H:%M:%S');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), 'Month %M|0123456789abcdef|%d');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), '%M|0123456789abcd|%d');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), '%M|0123456%%789abc|%d');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), '%M, the time is exactly %H:%i:%s, see you later!');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), '%M%%%%%%%d');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC'), '%M é ü 日本語 %W ');
SELECT formatDateTime(toDateTime('2024-05-01 23:59:59', 'UTC') + number * 86400 * 40, '[%M] [%W] [%Y-%m-%d %H:%i:%s] end') FROM numbers(10);
SELECT formatDateTime(toDateTime64('2024-09-07 03:04:05.123456', 6, 'UTC'), '%M %f %M %f');
SELECT formatDateTime(toDate('2024-09-07'), '%M -- %d -- %Y');
SELECT formatDateTime(toDateTime('2024-09-07 03:04:05', 'UTC') + number, '%M:%s') FROM numbers(3);
SELECT length(groupConcat(formatDateTime(toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600 * 24 * 7, '%M----------------%W----------------'))) FROM numbers(1000);
-- The same in Joda syntax.
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-09-07 03:04:05', 'UTC'), 'yyyy-MM-dd HH:mm:ss');
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-09-07 03:04:05', 'UTC'), '\'at\' HH \'o\'\'clock\', MMMM, EEEE \'and some longer text after\'');
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-09-07 03:04:05', 'UTC'), 'MMMM.-/,;:!?+_#é日 dd');
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-09-07 03:04:05', 'UTC'), '\'\'yyyy\'\'');
SELECT formatDateTimeInJodaSyntax(toDate('2024-09-07'), 'yyyy-MM-dd HH:mm:ss');
SELECT formatDateTimeInJodaSyntax(toDateTime64('2024-09-07 03:04:05.123456', 6, 'UTC'), 'yyyy-MM-dd HH:mm:ss.SSSSSS \'end\'');
SELECT formatDateTimeInJodaSyntax(toDateTime('2024-05-01 23:59:59', 'UTC') + number * 86400 * 40, '[MMMM] [EEEE] [yyyy-MM-dd HH:mm:ss] \'end\'') FROM numbers(5);
SELECT fromUnixTimestampInJodaSyntax(1725678245, 'yyyy/MM/dd -- HH:mm:ss', 'UTC');
