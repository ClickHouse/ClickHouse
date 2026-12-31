-- `EXPLAIN` with `json = 1` writes `/` unescaped, so its URLs are masked like in the text output.
SELECT 'json_explain_leaks', countIf(explain LIKE '%SECRET\_06021\_1%')
FROM (EXPLAIN PLAN actions = 1, json = 1 SELECT 'https://h/?token=SECRET_06021_1')
SETTINGS format_display_secrets_in_show_and_select = 0;
