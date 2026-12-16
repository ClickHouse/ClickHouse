-- The bail-out guards of RewriteHasToInPass (src/Analyzer/Passes/HasToInPass.cpp).
-- `optimize_rewrite_has_to_in` rewrites `has(<constant array>, x)` into `x IN <constant array>`
-- and `notHas(<constant array>, x)` into `x NOT IN <constant array>`; see the description of the
-- setting in src/Core/Settings.cpp ("Rewrite `has` functions to `IN` when the first argument is
-- a constant array"). Expected behaviour of `has` itself, from
-- docs/reference/functions/regular-functions/array-functions.mdx: "Returns 1 if the haystack
-- contains the specified needle, otherwise 0"; `notHas` is documented as its negation.
-- The rewrite is only sound where `has` and `IN` agree, so the pass refuses an array whose
-- elements are containers, an empty array, an array that carries a NULL, and a needle whose
-- type is not interchangeable with the element type. Every case below is asked twice, with the
-- rewrite enabled and with it disabled, and must give the same answer both ways. The needle is
-- wrapped in materialize() because a wholly constant `has` call is folded before the pass runs.

-- Eligible: an array of native integers and a native integer needle. The rewrite happens.
SELECT 'rewritten, present', has([1, 2], materialize(2)), notHas([1, 2], materialize(2)) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'rewritten, present', has([1, 2], materialize(2)), notHas([1, 2], materialize(2)) SETTINGS optimize_rewrite_has_to_in = 0;
SELECT 'rewritten, absent', has([1, 2], materialize(3)), notHas([1, 2], materialize(3)) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'rewritten, absent', has([1, 2], materialize(3)), notHas([1, 2], materialize(3)) SETTINGS optimize_rewrite_has_to_in = 0;

-- Guard: the element type is a container (JSON here). `IN` does not accept a JSON argument
-- (ILLEGAL_TYPE_OF_ARGUMENT), so the rewrite would turn a working query into an error.
SELECT 'json element', has(['{"a":1}'::JSON], materialize('{"a":1}'::JSON)), has(['{"a":1}'::JSON], materialize('{"a":2}'::JSON)) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'json element', has(['{"a":1}'::JSON], materialize('{"a":1}'::JSON)), has(['{"a":1}'::JSON], materialize('{"a":2}'::JSON)) SETTINGS optimize_rewrite_has_to_in = 0;

-- Guard: an empty constant array. The pass keeps `has`, which finds nothing in an empty array.
SELECT 'empty array', has(CAST([], 'Array(Int32)'), materialize(1)), notHas(CAST([], 'Array(Int32)'), materialize(1)) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'empty array', has(CAST([], 'Array(Int32)'), materialize(1)), notHas(CAST([], 'Array(Int32)'), materialize(1)) SETTINGS optimize_rewrite_has_to_in = 0;

-- Guard: the array carries a NULL while its element type is not Nullable -- a Variant holds a
-- NULL in its discriminator. `has` and `IN` disagree about NULL, so the pass keeps `has`.
SELECT 'null in variant array', has(CAST([NULL, 1], 'Array(Variant(UInt8, String))'), materialize(CAST(1, 'Variant(UInt8, String)'))), has(CAST([NULL, 1], 'Array(Variant(UInt8, String))'), materialize(CAST(2, 'Variant(UInt8, String)'))) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'null in variant array', has(CAST([NULL, 1], 'Array(Variant(UInt8, String))'), materialize(CAST(1, 'Variant(UInt8, String)'))), has(CAST([NULL, 1], 'Array(Variant(UInt8, String))'), materialize(CAST(2, 'Variant(UInt8, String)'))) SETTINGS optimize_rewrite_has_to_in = 0;

-- Guard: the needle is a wide integer, so the two sides are not both native integers and the
-- types are not equal either. `has` compares the raw Field values; the pass keeps it.
SELECT 'wide integer needle', has([1, 2], materialize(1::Int128)), has([1, 2], materialize(3::Int128)) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'wide integer needle', has([1, 2], materialize(1::Int128)), has([1, 2], materialize(3::Int128)) SETTINGS optimize_rewrite_has_to_in = 0;

-- Guard: the needle type is Dynamic. It carries a NULL in a discriminator rather than in a
-- Nullable wrapper, and `IN` does not accept a Dynamic argument either, so the pass keeps `has`.
SELECT 'dynamic needle', has([1, 2], materialize(1::Dynamic)), has([1, 2], materialize(3::Dynamic)) SETTINGS optimize_rewrite_has_to_in = 1;
SELECT 'dynamic needle', has([1, 2], materialize(1::Dynamic)), has([1, 2], materialize(3::Dynamic)) SETTINGS optimize_rewrite_has_to_in = 0;
