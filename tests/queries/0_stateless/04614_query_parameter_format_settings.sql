-- Test for issue #95913: query parameter values were parsed with default format
-- settings, ignoring the settings of the session such as `date_time_input_format`.

set param_dt = '2026-02-03T21:03:24Z';

select 'best_effort parses an ISO 8601 value with a timezone suffix';
set date_time_input_format = 'best_effort';
select {dt:DateTime('UTC')};

select 'basic rejects the timezone suffix';
set date_time_input_format = 'basic';
select {dt:DateTime('UTC')}; -- { serverError BAD_QUERY_PARAMETER }

select 'parameters in a SETTINGS clause still work';
set param_limit = '54321';
select getSetting('max_rows_to_read') settings max_rows_to_read = {limit:UInt64};

select 'parameters in INSERT VALUES respect the setting';
set date_time_input_format = 'best_effort';
drop table if exists t_04614;
create table t_04614 (d DateTime('UTC')) engine = Memory;
insert into t_04614 values ({dt:DateTime('UTC')});
select * from t_04614;
drop table t_04614;

select 'output format settings do not change the value of a parameter';
set param_p = '1.23456789';
set output_format_float_precision = 3;
select variantElement({p:Variant(Float64, String)}, 'Float64') = 1.23456789;
set param_j = '{"x":123,"y":1.23456789}';
set output_format_json_quote_64bit_integers = 1;
select dynamicType(j.x), dynamicType(j.y), j.y::Float64 = 1.23456789 from (select {j:JSON} as j);
set output_format_float_precision = 0;
set output_format_json_quote_64bit_integers = 0;

select 'input format settings do not reinterpret arguments of a parameterized view';
drop view if exists pv_04614;
create view pv_04614 as select isNull({x:Nullable(String)}) as is_null;
set format_tsv_null_representation = 'NULL';
select * from pv_04614(x = cast(null, 'Nullable(String)'));
select * from pv_04614(x = 'NULL');
drop view pv_04614;
drop view if exists pv_enum_04614;
create view pv_enum_04614 as select {e:Enum8('hello' = 1)} as e;
set input_format_tsv_enum_as_number = 1;
select * from pv_enum_04614(e = cast('hello', 'Enum8(\'hello\' = 1)'));
drop view pv_enum_04614;

select 'custom boolean representations inside Variant';
set bool_true_representation = 'enabled';
set bool_false_representation = 'disabled';
set param_p = 'enabled';
select variantType({p:Variant(Bool, String)});
set param_p = 'disabled';
select variantType({p:Variant(Bool, String)});
set param_p = 'other';
select variantType({p:Variant(Bool, String)});

select 'Bool parameter as a setting value under custom boolean representations';
set param_p = 'true';
select 1 settings log_queries = {p:Bool};
set param_p = 'enabled';
select 2 settings log_queries = {p:Bool};
set log_queries = {p:Bool};
select value from system.settings where name = 'log_queries';
set param_p = 'disabled';
select 3 settings log_queries = {p:Bool};
