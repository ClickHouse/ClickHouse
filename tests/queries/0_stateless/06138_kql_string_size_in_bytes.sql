-- In Kusto `strlen` is the length of a string in characters and `string_size` is its size in bytes.
-- The dialect used to translate both to `lengthUTF8`:
-- https://github.com/ClickHouse/ClickHouse/issues/140082

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

print s = 'привет' | extend chars = strlen(s), bytes = string_size(s);

-- The example of the Kusto documentation.
print chars = strlen('⒦⒰⒮⒯⒪'), bytes = string_size('⒦⒰⒮⒯⒪');

print chars = strlen(''), bytes = string_size('');
print chars = strlen('abc'), bytes = string_size('abc');

datatable (s:string) ['a', 'бв', '€', '']
| summarize chars = sum(strlen(s)), bytes = sum(string_size(s)), longest = max(string_size(s));

datatable (s:string) ['a', 'бв', '€', '']
| where string_size(s) > strlen(s)
| project s, chars = strlen(s), bytes = string_size(s)
| sort by s asc;
