-- A size suffix requires at least one digit.
SELECT getSetting('max_result_rows') SETTINGS max_result_rows = 'Ki'; -- { clientError CANNOT_PARSE_NUMBER }
SELECT getSetting('max_result_rows') SETTINGS max_result_rows = 'M'; -- { clientError CANNOT_PARSE_NUMBER }

SELECT getSetting('max_result_rows') SETTINGS max_result_rows = '0Ki';
SELECT getSetting('max_result_rows') SETTINGS max_result_rows = '2Ki';
SELECT getSetting('max_result_rows') SETTINGS max_result_rows = '2M';
