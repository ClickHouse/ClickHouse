SET async_insert = 0;

-- Identical comparisons on different columns must keep their own inputs and diagnostics.
CREATE TABLE checked_keys
(
    LOCAL TYPE KeyId AS UInt64 CHECK VALUE > 0 CHECK VALUE < 100,
    LOCAL TYPE SmallId AS UInt64 CHECK VALUE > 5 CHECK VALUE < 10,
    LOCAL TYPE SignedId AS Int64 CHECK VALUE > 0,
    a KeyId, b KeyId, c SmallId, d SignedId, e SmallId, f SignedId
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO checked_keys VALUES (1, 2, 6, 4, 7, 5);
INSERT INTO checked_keys VALUES (1, 0, 6, 4, 7, 5); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO checked_keys VALUES (1, 100, 6, 4, 7, 5); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO checked_keys VALUES (1, 2, 6, 4, 5, 5); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO checked_keys VALUES (1, 2, 6, 4, 10, 5); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO checked_keys VALUES (1, 2, 6, 4, 7, -1); -- { serverError VIOLATED_CONSTRAINT }
SET compile_expressions = 1, min_count_to_compile_expression = 1;
INSERT INTO checked_keys SELECT number + 2, 2, 7, 4, 9, 6 FROM numbers(2);
INSERT INTO checked_keys VALUES (1, 100, 7, 4, 7, 6); -- { serverError VIOLATED_CONSTRAINT }
SELECT * FROM checked_keys ORDER BY a;

-- A two-column constraint requires the full input block.
ALTER TABLE checked_keys ADD CONSTRAINT distinct_keys CHECK a != b;
INSERT INTO checked_keys VALUES (1, 1, 7, 4, 7, 6); -- { serverError VIOLATED_CONSTRAINT }
INSERT INTO checked_keys VALUES (1, 2, 7, 4, 7, -2); -- { serverError VIOLATED_CONSTRAINT }
DROP TABLE checked_keys;

-- Repeated result names, constant checks and non-integer expressions.
CREATE TABLE checked_labels
(
    LOCAL TYPE Label AS String CHECK notEmpty(VALUE) CHECK notEmpty(VALUE) CHECK 1,
    a Label, b Label
)
ENGINE = Memory;

INSERT INTO checked_labels VALUES ('first', 'second');
INSERT INTO checked_labels VALUES ('first', ''); -- { serverError VIOLATED_CONSTRAINT }
SELECT * FROM checked_labels;
DROP TABLE checked_labels;
