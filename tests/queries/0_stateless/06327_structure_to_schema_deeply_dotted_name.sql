-- A column name with many dot-separated components made `collectNested` recurse once per component
-- and overflow the stack. It must throw `TOO_DEEP_RECURSION` instead.

SELECT structureToProtobufSchema(concat('`', repeat('x.', 19999), 'x` UInt8')) FORMAT Null; -- { serverError TOO_DEEP_RECURSION }
SELECT structureToCapnProtoSchema(concat('`', repeat('x.', 19999), 'x` UInt8')) FORMAT Null; -- { serverError TOO_DEEP_RECURSION }

-- A name with a few components is still split into nested messages.
SELECT structureToProtobufSchema('`a.b.c` UInt8') FORMAT TSVRaw;
SELECT position(structureToCapnProtoSchema('`a.b.c` UInt8'), 'struct B') > 0;
