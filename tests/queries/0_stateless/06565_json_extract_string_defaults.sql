CREATE TEMPORARY TABLE events
(
    payload String,
    a String MATERIALIZED JSONExtractString(payload, 'a'),
    b String DEFAULT JSONExtractString(payload, 'b'),
    again String MATERIALIZED JSONExtractString(payload, 'a')
) ENGINE = Memory;

INSERT INTO events (payload) VALUES
    ('{"a":"first","a":"second","b":42}'),
    ('{"a":null,"b":[1,2]}'),
    ('{"a":{"x":1}}'),
    ('["a","b"]'),
    ('invalid');

INSERT INTO events (payload, b) VALUES ('{"a":"x","b":"ignored"}', 'supplied');

SELECT a, b, again FROM events ORDER BY payload FORMAT JSONEachRow;
