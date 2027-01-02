-- `ParserCreateViewQuery` must record `has_inner_uuid_clause` when a materialized view
-- specifies `TO INNER UUID '...'`, matching `ASTCreateQuery::readJSON` validation.

SELECT position(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x'), '"has_inner_uuid_clause":true') > 0;
SELECT position(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO dst AS SELECT 1 AS x'), '"has_inner_uuid_clause":false') > 0;

SELECT formatQueryFromJSON(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000001'' ENGINE = Memory AS SELECT 1 AS x'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) AS SELECT 1 AS x'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) ENGINE = MergeTree ORDER BY x EMPTY AS SELECT 1 AS x'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR APPEND TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x'));
SELECT formatQueryFromJSON(parseQueryToJSON('ATTACH MATERIALIZED VIEW mv UUID ''3bd68e3c-2693-4352-ad66-a66eba9e345e'' TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x'));

-- Nil `TO INNER UUID` is rejected by the SQL parser:
SELECT parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000000'' (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x'); -- { serverError BAD_ARGUMENTS }

-- Stripping `has_inner_uuid_clause` back to false is still rejected by `ASTCreateQuery::readJSON`:
SELECT formatQueryFromJSON(replace(parseQueryToJSON('CREATE MATERIALIZED VIEW mv TO INNER UUID ''00000000-0000-0000-0000-000000000001'' (x UInt32) ENGINE = MergeTree ORDER BY x AS SELECT 1 AS x'), '"has_inner_uuid_clause":true', '"has_inner_uuid_clause":false')); -- { serverError BAD_ARGUMENTS }
