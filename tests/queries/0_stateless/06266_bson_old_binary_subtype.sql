-- The data of the old binary subtype (\x02) starts with its own size, which is not a part of the value.
select hex(a) from format(BSONEachRow, 'a String', x'0f0000000561000200000000aabb00');
select hex(a) from format(BSONEachRow, 'a String', x'13000000056100060000000202000000aabb00');
select hex(a) from format(BSONEachRow, 'a FixedString(2)', x'13000000056100060000000202000000aabb00');
select hex(a), toTypeName(a) from format(BSONEachRow, x'13000000056100060000000202000000aabb00');

select hex(a) from format(BSONEachRow, 'a String', x'0f0000000561000200000002aabb00'); -- {serverError INCORRECT_DATA}
select hex(a) from format(BSONEachRow, 'a String', x'13000000056100060000000209000000aabb00'); -- {serverError INCORRECT_DATA}
