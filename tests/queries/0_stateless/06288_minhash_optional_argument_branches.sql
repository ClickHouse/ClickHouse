-- The optional arguments of the MinHash string-hash functions: the type check and
-- the constant check of `ngramsize` and `hashnum`, their bounds, and the shape of
-- the return type that `hashnum` produces.
-- Expected behaviour: the FunctionDocumentation of `ngramMinHash` and of
-- `ngramMinHashArg` in src/Functions/FunctionsStringHash.cpp -- both take
-- `ngramsize` and `hashnum` as optional constant UInt8 arguments, "any number
-- from 1 to 25", default 3 and 6; `ngramMinHash` returns "a tuple with two
-- hashes" and `ngramMinHashArg` "a tuple with two tuples with `hashnum`
-- n-grams each".

-- The shingle size must be an unsigned integer.
SELECT ngramMinHash('abc', 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The number of hashes must be an unsigned integer, too.
SELECT ngramMinHash('abc', 3, 'x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- It must also be constant. The shingle size stays constant here, so the
-- constant check of the third argument is the one that rejects the call.
SELECT ngramMinHash('abc', 3, materialize(2)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- There is no fourth argument.
SELECT ngramMinHash('abc', 3, 2, 1); -- { serverError TOO_MANY_ARGUMENTS_FOR_FUNCTION }

-- The number of hashes is bounded by 1 and 25, independently of the shingle size.
SELECT ngramMinHash('abc', 3, 0); -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT ngramMinHash('abc', 3, 26); -- { serverError ARGUMENT_OUT_OF_BOUND }

-- Both bounds are inclusive, and the result of ngramMinHash stays a pair of
-- hashes whatever `hashnum` is.
SELECT toTypeName(ngramMinHash('abc', 1, 1));
SELECT toTypeName(ngramMinHash('abc', 25, 25));
SELECT toTypeName(ngramMinHash('abc', 3, 2));

-- ngramMinHashArg returns `hashnum` n-grams in each of its two tuples.
SELECT toTypeName(ngramMinHashArg('a b c d e', 3, 2));
SELECT toTypeName(ngramMinHashArg('a b c d e', 3, 4));

-- All 2 * `hashnum` n-grams that it returns are shingles of the input.
SELECT arrayAll(x -> position('a b c d e', x) > 0,
                [t.1.1, t.1.2, t.1.3, t.1.4, t.2.1, t.2.2, t.2.3, t.2.4])
FROM (SELECT ngramMinHashArg('a b c d e', 3, 4) AS t);
