-- Any nonzero byte of the null map means NULL, not only 1, also for `Nullable` values nested in `Array` and `Tuple`.
-- The two rows below have the null map bytes 0x01 and 0x02 with different nested values (11 and 22), so they are equal keys.

SELECT a, count()
FROM format(Native, 'a Array(Nullable(UInt8))',
    unhex('01020161164172726179284e756c6c61626c652855496e743829290100000000000000020000000000000001020b16'))
GROUP BY a;

SELECT uniqExact(a)
FROM format(Native, 'a Array(Nullable(UInt8))',
    unhex('01020161164172726179284e756c6c61626c652855496e743829290100000000000000020000000000000001020b16'));

SELECT a, count()
FROM format(Native, 'a Tuple(Nullable(UInt8))',
    unhex('01020161165475706c65284e756c6c61626c652855496e7438292901020b16'))
GROUP BY a;
