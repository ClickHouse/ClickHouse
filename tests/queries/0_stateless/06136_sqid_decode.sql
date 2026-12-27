-- The UInt64 maximum survives a round trip.
SELECT sqidEncode(18446744073709551615) AS id, sqidDecode(id);
SELECT sqidDecode('fWu07LGH8zTg');

-- Values above the UInt64 maximum wrap around.
SELECT sqidDecode('fWu07LGH8zTH');

-- IDs padded to a minimum length by other implementations decode to their numbers.
SELECT sqidDecode('XMbTbzjunk');
