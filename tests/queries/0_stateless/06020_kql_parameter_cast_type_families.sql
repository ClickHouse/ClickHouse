-- The declared type of a KQL function parameter picks the documented ClickHouse carrier, and
-- accepts exactly the type family it names. Expected behaviour: `## kqlParameterCast` in
-- docs/reference/functions/regular-functions/type-conversion-functions.mdx, and the typed
-- parameter rules in docs/guides/clickhouse/kusto-query-language.mdx ("The declared types are
-- enforced at the call boundary: an argument ... whose type does not belong to the declared KQL
-- type is rejected, a lossless conversion such as `long` to `real` is applied"). The KQL scalar
-- type names and their carriers: string -> String, long -> Int64, int -> Int32,
-- real/double -> Float64, bool/boolean -> Bool, datetime/date -> DateTime64(7, 'UTC'),
-- decimal -> Decimal128(20), guid/uuid -> UUID.

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

-- A `null` literal is a typed null of whatever the parameter declares: every declared type
-- accepts it, and the carrier it converts to becomes nullable.
let P = (s:string) { strcat(toTypeName(s), ' ', tostring(isnull(s))) }; print P(null);
let P = (n:long) { strcat(toTypeName(n), ' ', tostring(isnull(n))) }; print P(null);
let P = (n:int) { strcat(toTypeName(n), ' ', tostring(isnull(n))) }; print P(null);
let P = (x:real) { strcat(toTypeName(x), ' ', tostring(isnull(x))) }; print P(null);
let P = (b:bool) { strcat(toTypeName(b), ' ', tostring(isnull(b))) }; print P(null);
let P = (d:datetime) { strcat(toTypeName(d), ' ', tostring(isnull(d))) }; print P(null);
let P = (m:decimal) { strcat(toTypeName(m), ' ', tostring(isnull(m))) }; print P(null);
let P = (g:guid) { strcat(toTypeName(g), ' ', tostring(isnull(g))) }; print P(null);

-- The second name of a type pair declares the same carrier as the first one: `double` is `real`,
-- `boolean` is `bool`, `date` is `datetime` and `uuid` is `guid`. A nullable argument - which a
-- `datetime(...)` or a `guid(...)` literal is - keeps its nullability.
let P = (x:double) { strcat(toTypeName(x), ' ', tostring(x)) }; print P(3);
let P = (b:boolean) { strcat(toTypeName(b), ' ', tostring(b)) }; print P(true);
let P = (d:date) { strcat(toTypeName(d), ' ', tostring(d)) }; print P(datetime(2026-08-01 12:34:56));
let P = (g:uuid) { strcat(toTypeName(g), ' ', tostring(g)) }; print P(guid(74be27de-1e4e-49d9-b579-fe0b331d3642));

-- A `bool` parameter accepts a plain `UInt8` argument, not only a `Bool` one.
let P = (b:bool) { strcat(toTypeName(b), ' ', tostring(b)) }; print P(toUInt8(0));
let P = (b:bool) { strcat(toTypeName(b), ' ', tostring(b)) }; print P(toUInt8(1));

-- A lossless conversion is applied: an integer argument of a `decimal` parameter widens.
let P = (m:decimal) { strcat(toTypeName(m), ' ', tostring(m)) }; print P(5);

-- A string argument belongs to no other declared type's family, so each one rejects it.
let P = (v:int) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
let P = (v:real) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
let P = (v:double) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
let P = (v:boolean) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
let P = (v:date) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
let P = (v:decimal) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
let P = (v:uuid) { v }; print P('x'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
