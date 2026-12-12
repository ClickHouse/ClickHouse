-- `COMPRESSION` of an `INSERT` with a bare `FORMAT` or with `input` survives the `clickhouse_json` round trip.
SELECT formatQueryFromJSON(parseQueryToJSON('INSERT INTO t COMPRESSION ''gzip'' FORMAT CSV'));
SELECT formatQueryFromJSON(parseQueryToJSON('INSERT INTO t COMPRESSION ''gzip'' SELECT * FROM input(''a UInt8'') FORMAT CSV'));
SELECT formatQueryFromJSON(parseQueryToJSON('INSERT INTO t COMPRESSION ''gzip'' SELECT * FROM input(''a UInt8'') SETTINGS input_format = ''CSV'''));

-- Without a data stream there is nothing to decompress: no `FORMAT` and no `INFILE`, or a `SELECT` without `input`.
SELECT formatQueryFromJSON('{"type":"InsertQuery","table":{"type":"Identifier","name":"t"},"compression":{"type":"Literal","value":{"field_type":"String","value":"gzip"}}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replaceOne(parseQueryToJSON('INSERT INTO t SELECT 1'), '"select"', '"compression":{"type":"Literal","value":{"field_type":"String","value":"gzip"}},"select"')); -- { serverError BAD_ARGUMENTS }
