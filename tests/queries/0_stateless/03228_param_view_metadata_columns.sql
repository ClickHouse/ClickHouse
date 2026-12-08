create view paramview as select * from system.numbers where number <= {top:UInt64};

describe paramview; -- { serverError UNSUPPORTED_METHOD }
describe paramview(top = 10);
describe paramview(top = 2 + 2);

create view p2 as select number, {name:String} from system.numbers where number <= {top:UInt64};
describe p2(top = 10); -- { serverError UNKNOWN_QUERY_PARAMETER }
describe p2(name = 'Biba', top = 2);

SELECT * FROM paramview(plus(equals(equals(equals(t), equals(toLowCardinality(6) = 6, 2), top)), 'String', 6, 6), materialize(3), equals(paramview(globalIn(1), p2(equals(top)), top = 1) = top, paramview(globalIn(1), p2(equals(top)), top = 1), 'Int', toNullable(toUInt256(3)), 3, 3), top = 1);

select arrayReduce('sum', (select groupArray(number) from paramview(top=10)));

create view test_pv as select number from numbers(100) where number < {limit:UInt64};
with (select sum(number) from test_pv(limit=10)) as sm select sm;

-- An unknown name must still be reported as an unknown table function (with hints), not as a missing table.
describe this_table_function_does_not_exist(x = 1); -- { serverError UNKNOWN_FUNCTION }
describe numbersx(10); -- { serverError UNKNOWN_FUNCTION }
