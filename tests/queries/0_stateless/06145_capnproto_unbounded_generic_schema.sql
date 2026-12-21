-- A generic struct can refer to itself with other parameters each time: `Chain(Text)` contains `Chain(Box(Text))`,
-- which contains `Chain(Box(Box(Text)))`, and so on. Such a schema describes an unbounded number of different structs,
-- so only the structs of the columns which are read or written are created.

SET engine_file_truncate_on_insert = 1;

SET format_schema_source = 'string';
SET format_schema = '@0x844f048b15c12dab; struct Box(T) { value @0 :T; } struct Chain(T) { item @0 :T; next @1 :Chain(Box(T)); } struct Message { v @0 :UInt8; chain @1 :Chain(Text); other @2 :Other; } struct Other { chain @0 :Chain(Data); list @1 :List(Chain(Other)); }';
SET format_schema_message_name = 'Message';

SELECT 'a message without the recursive field';
SELECT v FROM format(CapnProto, 'v UInt8', unhex('000000000200000000000000010000002A00000000000000'));
SELECT * FROM format(CapnProto, 'v UInt8, chain Tuple(item String, next Tuple(item Tuple(value String)))', unhex('000000000200000000000000010000002A00000000000000'));

SELECT 'three levels of the recursive field';
INSERT INTO FUNCTION file(currentDatabase() || '_06145.capnp', CapnProto, 'v UInt8, chain Tuple(item String, next Tuple(item Tuple(value String), next Tuple(item Tuple(value Tuple(value String)))))') VALUES (1, ('a', (('b'), ((('c')))))), (2, ('', ((''), ((('')))))), (3, ('ddd', (('ee'), ((('f'))))));
SELECT * FROM file(currentDatabase() || '_06145.capnp', CapnProto, 'v UInt8, chain Tuple(item String, next Tuple(item Tuple(value String), next Tuple(item Tuple(value Tuple(value String)))))') ORDER BY v;

SELECT 'a part of it';
SELECT * FROM file(currentDatabase() || '_06145.capnp', CapnProto, 'v UInt8') ORDER BY v;
SELECT * FROM file(currentDatabase() || '_06145.capnp', CapnProto, 'chain Tuple(next Tuple(next Tuple(item Tuple(value Tuple(value String))))), v UInt8') ORDER BY v;
SELECT * FROM file(currentDatabase() || '_06145.capnp', CapnProto, '`chain.next.item.value` String, `chain.item` String') ORDER BY `chain.item`;

SELECT 'the recursive struct in a list and with another parameter';
INSERT INTO FUNCTION file(currentDatabase() || '_06145.capnp', CapnProto, 'v UInt8, other Tuple(chain Tuple(item String, next Tuple(item Tuple(value String))), list Array(Tuple(item Tuple(chain Tuple(item String)), next Tuple(item Tuple(value Tuple(chain Tuple(item String)))))))') VALUES (1, (('a', (('b'))), [((('c')), (((('d'))))), ((('e')), (((('f')))))])), (2, (('', ((''))), []));
SELECT * FROM file(currentDatabase() || '_06145.capnp', CapnProto, 'v UInt8, other Tuple(chain Tuple(item String, next Tuple(item Tuple(value String))), list Array(Tuple(item Tuple(chain Tuple(item String)), next Tuple(item Tuple(value Tuple(chain Tuple(item String)))))))') ORDER BY v;

-- All the structs are needed for it, and there is no end of them.
SELECT 'the structure of the whole schema';
DESC format(CapnProto, ''); -- { serverError CANNOT_PARSE_CAPN_PROTO_SCHEMA, TOO_DEEP_RECURSION }

-- The same with a struct that refers to itself without parameters, which is one struct.
SET format_schema = '@0x844f048b15c12dab; struct Message { v @0 :UInt8; next @1 :Message; }';
SELECT 'a struct inside itself';
SELECT * FROM format(CapnProto, 'v UInt8, next Tuple(v UInt8, next Tuple(v UInt8))', unhex('000000000200000000000000010000002A00000000000000'));
-- Schema inference reports such a struct as a type it does not support.
DESC format(CapnProto, ''); -- { serverError CAPN_PROTO_BAD_TYPE }
