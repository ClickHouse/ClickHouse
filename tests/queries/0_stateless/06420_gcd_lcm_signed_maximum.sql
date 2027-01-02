-- gcd and lcm of the maximum value of a signed type as wide as the result: it is not rejected as an overflow.

SELECT 'issue #145668';
SELECT gcd(toInt64('9223372036854775807'), toInt64(1)), lcm(toInt64('9223372036854775807'), toInt64(1));
SELECT gcd(toInt128('170141183460469231731687303715884105727'), toInt128(1));

SELECT 'every width, both argument orders';
WITH toInt64('9223372036854775807') AS m SELECT gcd(m, 1), gcd(1, m), lcm(m, 1), lcm(1, m), gcd(m, -1), lcm(-1, m), gcd(m, m), lcm(m, m), gcd(m, 3), lcm(3, m);
WITH toInt128('170141183460469231731687303715884105727') AS m SELECT gcd(m, 1), gcd(1, m), lcm(m, 1), lcm(1, m), gcd(m, -1), lcm(-1, m), gcd(m, m), lcm(m, m), gcd(m, 3), lcm(3, m);
WITH toInt256('57896044618658097711785492504343953926634992332820282019728792003956564819967') AS m SELECT gcd(m, 1), gcd(1, m), lcm(m, 1), lcm(1, m), gcd(m, -1), lcm(-1, m), gcd(m, m), lcm(m, m), gcd(m, 3), lcm(3, m);
WITH toInt512('6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047') AS m SELECT gcd(m, 1), gcd(1, m), lcm(m, 1), lcm(1, m), gcd(m, -1), lcm(-1, m), gcd(m, m), lcm(m, m), gcd(m, 3), lcm(3, m);

SELECT 'columns, a narrower and an unsigned argument';
SELECT a, b, gcd(a, b), lcm(a, b) FROM values('a Int64, b Int64', (9223372036854775807, 1), (-1, 9223372036854775807), (7, 9223372036854775807)) ORDER BY a;
SELECT gcd(toInt64(9223372036854775807), toInt32(-7)), lcm(toInt32(-7), toInt64(9223372036854775807)), gcd(toUInt64(3), toInt64(9223372036854775807)), lcm(toUInt64(3), toInt64(9223372036854775807));

SELECT 'unchanged';
SELECT gcd(toInt64(-9223372036854775808), toInt64(1)); -- { serverError DECIMAL_OVERFLOW }
SELECT lcm(toInt64(1), toInt64(-9223372036854775808)); -- { serverError DECIMAL_OVERFLOW }
