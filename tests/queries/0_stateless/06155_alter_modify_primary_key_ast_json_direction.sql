-- The parser accepts only a plain expression as a `PRIMARY KEY`, so an `ORDER BY` element with a direction
-- (`x DESC`) in a `PRIMARY KEY` restored from AST JSON is rejected instead of being stored as `PRIMARY KEY x DESC`.

-- `ALTER TABLE ... MODIFY PRIMARY KEY`: relabel a `MODIFY ORDER BY x DESC` command.
SELECT formatQueryFromJSON(parseQueryToJSON('ALTER TABLE t MODIFY PRIMARY KEY x'));
SELECT formatQueryFromJSON(replace(replace(parseQueryToJSON('ALTER TABLE t MODIFY ORDER BY x DESC'),
    '"MODIFY_ORDER_BY"', '"MODIFY_PRIMARY_KEY"'), '"order_by"', '"primary_key"')); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(replace(replace(parseQueryToJSON('ALTER TABLE t MODIFY ORDER BY (x DESC, y)'),
    '"MODIFY_ORDER_BY"', '"MODIFY_PRIMARY_KEY"'), '"order_by"', '"primary_key"')); -- { serverError BAD_ARGUMENTS }

-- A node that is not an expression (an empty `Storage`) would be formatted as nothing after `MODIFY PRIMARY KEY`.
SELECT formatQueryFromJSON(replace(replace(parseQueryToJSON('ALTER TABLE t MODIFY ORDER BY x'),
    '"MODIFY_ORDER_BY"', '"MODIFY_PRIMARY_KEY"'), '"order_by":{"type":"Identifier","name":"x"}', '"primary_key":{"type":"Storage"}')); -- { serverError BAD_ARGUMENTS }

-- `CREATE TABLE ... PRIMARY KEY`: move the sorting key into the primary key.
SELECT formatQueryFromJSON(replace(parseQueryToJSON('CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x DESC'),
    '"order_by"', '"primary_key"')); -- { serverError BAD_ARGUMENTS }
