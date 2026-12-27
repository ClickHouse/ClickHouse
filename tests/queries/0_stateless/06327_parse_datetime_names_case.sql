SELECT parseDateTime('Saturday, 01 January 2000 00:00:00', '%W, %d %M %Y %H:%i:%s', 'UTC');
SELECT parseDateTime('sAtUrDaY, 01 jAnUaRy 2000 00:00:00', '%W, %d %M %Y %H:%i:%s', 'UTC');
SELECT parseDateTime('MON 03 SEP 2001', '%a %d %b %Y', 'UTC');
SELECT parseDateTime('tue 15 may 2001', '%a %d %b %Y', 'UTC');
SELECT parseDateTime('December 2001', '%M %Y', 'UTC');
SELECT parseDateTimeInJodaSyntax('wEdNeSdAy 02 MaY 2001', 'EEEE dd MMMM yyyy', 'UTC');
SELECT parseDateTimeInJodaSyntax('Fri 04 Jan 2002', 'EEE dd MMM yyyy', 'UTC');
SELECT parseDateTimeInJodaSyntax('Sun 06 Jan 2002', 'EEEE dd MMMM yyyy', 'UTC');
SELECT parseDateTimeOrNull('Septembre 2001', '%M %Y', 'UTC');
SELECT parseDateTimeOrNull('Xyz 2001', '%b %Y', 'UTC');
SELECT parseDateTimeOrNull('Ju 2001', '%b %Y', 'UTC');
SELECT parseDateTimeOrNull('Satur, 01 January 2000', '%W, %d %M %Y', 'UTC');
SELECT parseDateTimeOrNull('Jun', '%M', 'UTC');
SELECT parseDateTimeOrNull('JunE 2001', '%M %Y', 'UTC');
SELECT parseDateTimeOrZero('Q' || toString(number), '%b', 'UTC') FROM numbers(2);
SELECT parseDateTime('Sept 2001', '%M %Y', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTime('Abc 2001', '%M %Y', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
SELECT parseDateTimeInJodaSyntax('Abc 2001', 'EEE yyyy', 'UTC'); -- { serverError CANNOT_PARSE_DATETIME }
