-- ALTER TABLE ... ATTACH PARTITION ... FROM remote(...) counts the data that it receives for the limits of the query
-- on the bytes that go over the network, as a query to the table function `remote` does.

DROP TABLE IF EXISTS fetch_network_src;
DROP TABLE IF EXISTS fetch_network_dst;

CREATE TABLE fetch_network_src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE fetch_network_dst (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO fetch_network_src SELECT number, toString(number) FROM numbers(10000);

SELECT 'more bytes than the limit';
ALTER TABLE fetch_network_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_network_src) SETTINGS max_network_bytes = 1; -- { serverError LIMIT_EXCEEDED }
SELECT count() FROM fetch_network_dst;

SELECT 'within the limit';
ALTER TABLE fetch_network_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), fetch_network_src) SETTINGS max_network_bytes = 100000000;
SELECT count() FROM fetch_network_dst;

DROP TABLE fetch_network_src;
DROP TABLE fetch_network_dst;
