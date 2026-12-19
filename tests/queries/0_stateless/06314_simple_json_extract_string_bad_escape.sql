-- An escape sequence that cannot be unescaped makes simpleJSONExtractString return an empty string, not the rest of the value.
SELECT simpleJSONExtractString('{"s":"\\ud800x"}', 's');
SELECT simpleJSONExtractString('{"s":"prefix\\ud800x"}', 's');
SELECT simpleJSONExtractString('{"s":"prefix\\ud800"}', 's');
SELECT visitParamExtractString('{"s":"p\\ud800\\u0041q"}', 's');
SELECT simpleJSONExtractString('{"s":"a\\ud83d\\ude00b"}', 's');
SELECT simpleJSONExtractString(json, 's') FROM values('json String', ('{"s":"first"}'), ('{"s":"bad\\ud800x"}'), ('{"s":"last"}'));
