-- `ULIDStringToDateTime` reads Crockford's base32: letters in any case, `I` and `L` as `1`, `O` as `0`.

SELECT ULIDStringToDateTime('01GNB2S2FGN2P93QPXDNB4EN2R', 'UTC');
SELECT ULIDStringToDateTime('01gnb2s2fgn2p93qpxdnb4en2r', 'UTC');
SELECT ULIDStringToDateTime('OIGNB2S2FGN2P93QPXDNB4EN2R', 'UTC');
SELECT ULIDStringToDateTime('oLGNB2S2FGN2P93QPXDNB4EN2R', 'UTC');
SELECT ULIDStringToDateTime(toFixedString('olgnb2s2fgn2p93qpxdnb4en2r', 26), 'UTC');

-- The smallest and the largest values. The timestamp of the largest one is beyond the range of `DateTime64`, so check its milliseconds.
SELECT ULIDStringToDateTime('00000000000000000000000000', 'UTC');
SELECT toUnixTimestamp64Milli(ULIDStringToDateTime('7ZZZZZZZZZZZZZZZZZZZZZZZZZ', 'UTC'));

-- `U` is not in the alphabet, wherever it is.
SELECT ULIDStringToDateTime('U1GNB2S2FGN2P93QPXDNB4EN2R'); -- { serverError BAD_ARGUMENTS }
SELECT ULIDStringToDateTime('01GNB2S2FGN2P93QPXDNB4EN2U'); -- { serverError BAD_ARGUMENTS }
SELECT ULIDStringToDateTime('01GNB2S2FGN2P93QPXDNB4ENu2'); -- { serverError BAD_ARGUMENTS }
SELECT ULIDStringToDateTime('01GNB2S2FG-2P93QPXDNB4EN2R'); -- { serverError BAD_ARGUMENTS }

-- 26 characters hold 130 bits, so the first one cannot be greater than `7`.
SELECT ULIDStringToDateTime('81GNB2S2FGN2P93QPXDNB4EN2R'); -- { serverError BAD_ARGUMENTS }
SELECT ULIDStringToDateTime('Z1GNB2S2FGN2P93QPXDNB4EN2R'); -- { serverError BAD_ARGUMENTS }

-- `generateULID` writes only upper case characters of the alphabet, and the values of one block are increasing.
SELECT countIf(NOT match(u, '^[0-7][0-9A-HJKMNP-TV-Z]{25}$')) FROM (SELECT generateULID() AS u FROM numbers(10000));
SELECT arrayAll((a, b) -> a < b, arrayPopBack(us), arrayPopFront(us)), length(us)
FROM (SELECT groupArray(u) AS us FROM (SELECT generateULID() AS u FROM numbers(100000)))
SETTINGS max_threads = 1, max_block_size = 100000;
