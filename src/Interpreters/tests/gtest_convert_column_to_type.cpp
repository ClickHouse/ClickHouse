#include <cmath>
#include <limits>
#include <string>
#include <vector>

#include <Core/Field.h>
#include <Columns/IColumn.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeFactory.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/convertFieldToType.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_register.h>

#include <gtest/gtest.h>
#include <base/types.h>
#include <base/Decimal.h>

namespace DB::ErrorCodes
{
    extern const int TYPE_MISMATCH;
}

using namespace DB;

namespace
{

/// `convertColumnToTypeOrNull` must give exactly the same answer as `convertFieldToType`: for every
/// (from_type, value, to_type, strict, convert_inexact_floats), the column twin returns null iff the
/// Field version returns a Null Field, and otherwise its single value equals the Field result. This
/// pins the contract so column-native fast paths can replace the delegation without changing results.
struct Case
{
    const char * from_type;
    Field from_value;
    const char * to_type;
    bool strict = false;
    bool inexact = false;
};

void checkEquivalent(const Case & c)
{
    const auto & type_factory = DataTypeFactory::instance();
    const auto from = type_factory.get(c.from_type);
    const auto to = type_factory.get(c.to_type);

    /// Oracle. `try` variant so throwing cases (bad string, tuple size mismatch, ...) map to Null on
    /// both sides uniformly instead of crashing the test.
    const Field expected = tryConvertFieldToType(c.from_value, *to, from.get(), {}, c.strict, c.inexact);

    auto column = from->createColumn();
    column->insert(c.from_value);
    const ColumnPtr actual = tryConvertColumnToTypeOrNull(*column, from, to, {}, c.strict, c.inexact);

    /// Real callers (e.g. evaluateConstantExpressionAsColumn) pass a ColumnConst; it must work too.
    const auto const_column = ColumnConst::create(std::move(column), 1);
    const ColumnPtr actual_const = tryConvertColumnToTypeOrNull(*const_column, from, to, {}, c.strict, c.inexact);

    SCOPED_TRACE(std::string(c.from_type) + " -> " + c.to_type + (c.strict ? " strict" : "")
        + (c.inexact ? " inexact" : ""));

    /// The const and non-const inputs must agree.
    ASSERT_EQ(actual == nullptr, actual_const == nullptr);
    if (actual && actual_const)
        EXPECT_EQ(actual->compareAt(0, 0, *actual_const->convertToFullColumnIfConst(), 1), 0);

    if (expected.isNull())
    {
        /// `convertFieldToType` returns a Null `Field` both for a legitimate NULL result (NULL input
        /// into a nullable-capable type) and for "not representable". The column twin distinguishes
        /// them: a valid NULL is a size-1 column holding NULL; "not representable" is `ColumnPtr{}`.
        if (c.from_value.isNull() && canContainNull(*to))
        {
            ASSERT_NE(actual, nullptr);
            ASSERT_EQ(actual->size(), 1u);
            EXPECT_TRUE(actual->isNullAt(0));
        }
        else
        {
            EXPECT_EQ(actual, nullptr);
        }
    }
    else
    {
        ASSERT_NE(actual, nullptr);
        ASSERT_EQ(actual->size(), 1u);
        /// Compare the value as stored in a column of `to` (what callers get), rather than comparing
        /// raw `Field`s: reading a value back out of a column canonicalizes its `Field` tag
        /// (e.g. `Bool` -> `UInt64`), so a raw `Field` `==` would spuriously differ from
        /// `convertFieldToType`'s result even when the values are identical.
        auto expected_column = to->createColumn();
        expected_column->insert(expected);
        EXPECT_EQ(actual->compareAt(0, 0, *expected_column, 1), 0);
    }
}

}

TEST(ConvertColumnToType, MatchesConvertFieldToType)
{
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const double inf = std::numeric_limits<double>::infinity();

    const std::vector<Case> cases = {
        /// integers: widen / narrow / overflow / sign
        {"Int32", Field(Int64(5)), "Int64"},
        {"UInt64", Field(UInt64(5)), "UInt8"},
        {"UInt64", Field(UInt64(256)), "UInt8"},          // overflow -> null
        {"Int64", Field(Int64(-1)), "UInt8"},             // negative -> null
        {"UInt64", Field(UInt64(255)), "UInt8"},
        {"Int64", Field(Int64(-128)), "Int8"},
        {"Int64", Field(Int64(-129)), "Int8"},            // overflow -> null

        /// wide integers (Int128/256, UInt128/256): `convertFieldToType` routes them through the same
        /// `accurate::convertNumeric` as native numbers, so the column-native fast path serves them too.
        {"Int64", Field(Int64(5)), "Int128"},                           // widen native -> wide
        {"UInt64", Field(UInt64(5)), "UInt256"},                        // widen native -> wide
        {"Int128", Field(Int128(5)), "Int64"},                          // wide -> native, in range
        {"Int128", Field(Int128(5)), "Int256"},                         // widen wide -> wide
        {"Int256", Field(Int256(200)), "UInt8"},                        // wide -> native, in range
        {"Int256", Field(Int256(300)), "UInt8"},                        // overflow -> null
        {"Int128", Field(Int128(-1)), "UInt64"},                        // negative -> null
        {"Int128", Field(Int128(1) << 70), "Int64"},                    // wide overflows native -> null
        {"Int128", Field(Int128(1) << 70), "Int256"},                   // wide -> wider, exact
        {"UInt256", Field(UInt256(255)), "UInt8"},                      // wide -> native, in range
        {"Float64", Field(Float64(5.0)), "Int128"},                     // float -> wide, exact
        {"Int128", Field(Int128(5)), "Float64"},                        // wide -> float
        /// wide integers, strict
        {"Int128", Field(Int128(5)), "Int64", true},                    // in range -> 5
        {"Int128", Field(Int128(1) << 70), "Int64", true},              // overflow -> null
        {"Int256", Field(Int256(300)), "UInt8", true},                  // overflow -> null
        {"Float64", Field(Float64(3.0)), "Int128", true},               // exact -> 3
        {"Float64", Field(Float64(3.5)), "Int128", true},               // non-integer -> null
        {"UInt64", Field(UInt64(5)), "Int256", true},                   // widen across sign -> 5
        /// wide int -> float precision loss: strict must reject (this is what IN/set building relies on)
        {"Int128", Field(Int128(9007199254740993ll)), "Float64"},        // 2^53+1: default -> nearest float
        {"Int128", Field(Int128(9007199254740993ll)), "Float64", true},  // 2^53+1: strict -> null
        {"UInt256", Field(UInt256(9007199254740993ull)), "Float64", true}, // strict -> null
        {"Int128", Field(Int128(16777217)), "Float32", true},            // 2^24+1: strict -> null (Float32)

        /// floats: exact / inexact in all three modes / overflow / NaN / inf
        {"Float64", Field(Float64(0.5)), "Float32"},
        {"Float64", Field(Float64(0.1)), "Float32"},                      // default: exact -> null
        {"Float64", Field(Float64(0.1)), "Float32", false, true},        // inexact -> 0.1f
        {"Float64", Field(Float64(0.1)), "Float32", true, false},        // strict -> null
        {"Float64", Field(Float64(1e300)), "Float32", false, true},      // overflow -> null
        {"Float64", Field(nan), "Float32"},
        {"Float64", Field(nan), "Float64"},
        {"Float64", Field(inf), "Float32"},
        {"Float64", Field(Float64(3.25)), "Int32"},
        {"Float64", Field(Float64(3.9)), "Int32"},

        /// bool clamp vs strict {0,1}
        {"UInt64", Field(UInt64(255)), "Bool"},
        {"UInt64", Field(UInt64(255)), "Bool", true, false},             // strict -> null
        {"UInt64", Field(UInt64(1)), "Bool", true, false},

        /// decimals
        {"Decimal64(2)", Field(DecimalField<Decimal64>(Decimal64(3333), 2)), "Decimal64(1)"},              // 33.33 -> 33.3 (round)
        {"Decimal64(2)", Field(DecimalField<Decimal64>(Decimal64(3333), 2)), "Decimal64(1)", true, false}, // strict -> null
        {"Int64", Field(Int64(5)), "Decimal64(2)"},

        /// more decimals (column-native path): int/wide/float/decimal sources into every width, default + strict
        {"UInt64", Field(UInt64(42)), "Decimal64(2)"},                                                     // 42.00
        {"Int64", Field(Int64(-5)), "Decimal64(2)"},                                                       // -5.00
        {"UInt64", Field(UInt64(1000000000000000000ull)), "Decimal32(0)"},                                 // too big -> throws -> null
        {"Int128", Field(Int128(5)), "Decimal128(3)"},                                                     // wide int -> 5.000
        {"UInt256", Field(UInt256(7)), "Decimal256(2)"},                                                   // wide int -> 7.00
        {"Float64", Field(Float64(0.5)), "Decimal64(2)"},                                                  // 0.50
        {"Float64", Field(Float64(0.5)), "Decimal64(2)", true},                                            // exact -> 0.50
        {"Float64", Field(Float64(0.125)), "Decimal64(2)", true},                                          // inexact -> null
        {"Decimal32(2)", Field(DecimalField<Decimal32>(Decimal32(333), 2)), "Decimal64(4)"},               // widen 3.33 -> 3.3300
        {"Decimal128(4)", Field(DecimalField<Decimal128>(Decimal128(12345), 4)), "Decimal64(2)"},          // narrow 1.2345 -> 1.23 (round)
        {"Decimal128(4)", Field(DecimalField<Decimal128>(Decimal128(12345), 4)), "Decimal64(2)", true},    // narrow lossy -> null
        {"Decimal64(1)", Field(DecimalField<Decimal64>(Decimal64(333), 1)), "Decimal128(3)", true},        // widen exact -> 33.300

        /// string <-> number
        {"String", Field(String("42")), "Int32"},
        {"String", Field(String("256")), "UInt8"},                       // out of range -> null
        {"String", Field(String("not a number")), "Int32"},              // throws -> null (via try)
        {"UInt64", Field(UInt64(42)), "String"},

        /// date / datetime
        {"UInt16", Field(UInt64(19000)), "Date"},
        {"Date", Field(UInt64(19000)), "DateTime('UTC')"},

        /// numeric -> date family (column-native path)
        {"UInt64", Field(UInt64(19000)), "Date"},                         // 19000
        {"Int64", Field(Int64(19000)), "Date"},                          // 19000
        {"UInt64", Field(UInt64(70000)), "Date"},                        // out of UInt16 range -> null
        {"Int64", Field(Int64(-1)), "Date"},                             // negative -> null
        {"Int64", Field(Int64(19000)), "Date32"},                        // in window
        {"UInt64", Field(UInt64(19000)), "Date32"},                      // in window
        {"Int64", Field(Int64(3000000)), "Date32"},                      // > max extended day -> null
        {"Int64", Field(Int64(-800000)), "Date32"},                      // < min extended day -> null
        {"UInt64", Field(UInt64(1700000000)), "DateTime('UTC')"},        // fits UInt32
        {"UInt64", Field(UInt64(4294967295)), "DateTime('UTC')"},        // UInt32 max -> fits
        {"UInt64", Field(UInt64(4294967296)), "DateTime('UTC')"},        // UInt32 max + 1 -> null (no wrap to the epoch)
        {"UInt64", Field(UInt64(5000000000)), "DateTime('UTC')"},        // > UInt32 max -> null

        /// cross-calendar Date/Date32 <-> DateTime (timezone-aware): day 19000 == 2022-01-08 == 1641600000 UTC
        {"DateTime('UTC')", Field(UInt64(1641600000)), "Date"},          // -> day 19000
        {"Date32", Field(Int64(19000)), "DateTime('UTC')"},              // -> 1641600000
        {"DateTime('UTC')", Field(UInt64(1641600000)), "Date32"},        // -> day 19000
        /// non-UTC: proves the timezone object of the DateTime type is actually consulted
        {"Date32", Field(Int64(19000)), "DateTime('Europe/Berlin')"},    // fromDayNum in Berlin tz
        {"DateTime('Europe/Berlin')", Field(UInt64(1641600000)), "Date"}, // toDayNum in Berlin tz
        {"DateTime('Europe/Berlin')", Field(UInt64(1641600000)), "Date32"},

        /// nullable / lowcardinality wrappers
        {"Nullable(Int32)", Field(Int64(7)), "Int64"},
        {"Nullable(Int32)", Field(Null()), "Int64"},                     // null in, non-null to -> not representable
        {"Nullable(Int32)", Field(Int64(7)), "Nullable(Int64)"},
        {"Nullable(Int32)", Field(Null()), "Nullable(Int64)"},           // null in, nullable to -> valid NULL
        {"LowCardinality(String)", Field(String("x")), "String"},

        /// composites: element conversion + "unconvertible element -> whole null"
        {"Array(UInt8)", Field(Array{UInt64(1), UInt64(2)}), "Array(Int64)"},
        {"Array(UInt64)", Field(Array{UInt64(256)}), "Array(UInt8)"},     // element overflow -> whole null
        {"Tuple(UInt8, String)", Field(Tuple{UInt64(1), String("a")}), "Tuple(Int64, String)"},

        /// `Bool`-source. `IColumn::get` on a `DataTypeBool` column (backed by `ColumnUInt8`) yields a
        /// `UInt64` `Field`, but `convertColumnToTypeOrNull` re-tags it back to `Bool` before delegating
        /// (see `retagBoolInField`), so it matches `convertFieldToType` for tag-sensitive targets too:
        /// `Bool -> String` gives 'true'/'false', not '1'/'0'. Numeric targets are value-preserving
        /// either way. Nested `Bool` (Array/Tuple/Map, and under Nullable) is re-tagged recursively.
        {"Bool", Field(true), "Int32"},
        {"Bool", Field(false), "UInt8"},
        {"Bool", Field(true), "String"},
        {"Bool", Field(false), "String"},
        {"Nullable(Bool)", Field(true), "Nullable(String)"},
        {"Array(Bool)", Field(Array{true, false}), "Array(String)"},
        {"Tuple(Bool, UInt8)", Field(Tuple{true, UInt64(7)}), "Tuple(String, String)"},
        {"Map(String, Bool)", Field(Map{Tuple{String("k"), true}}), "Map(String, String)"},

        /// Controls: other custom/dedicated-column types already round-trip their `Field` tag through
        /// `IColumn::get`, so their textual conversions match `convertFieldToType` without re-tagging.
        {"Enum8('a' = 1, 'b' = 2)", Field(Int64(1)), "String"},
        {"Date", Field(UInt64(19000)), "String"},
        {"Decimal64(2)", Field(DecimalField<Decimal64>(Decimal64(3333), 2)), "String"},
        {"IPv4", Field(IPv4(0x7f000001)), "String"},

        /// `strict` native-number matrix. `convertColumnToType` now serves `strict` for native numbers
        /// via the column-native fast path (`accurate::convertNumeric` on the column value), which must match
        /// `convertFieldToType` with `strict=true`. This is what the IN/set set builder relies on
        /// (it converts with `strict=true` to exclude values not exactly representable in the LHS type).
        {"UInt64", Field(UInt64(5)), "UInt8", true},                       // in range -> 5
        {"UInt64", Field(UInt64(256)), "UInt8", true},                     // overflow -> null
        {"Int64", Field(Int64(-1)), "UInt8", true},                        // negative -> null
        {"Int64", Field(Int64(-128)), "Int8", true},                       // in range -> -128
        {"Int64", Field(Int64(-129)), "Int8", true},                       // overflow -> null
        {"Float64", Field(Float64(3.0)), "Int32", true},                   // exact -> 3
        {"Float64", Field(Float64(3.5)), "Int32", true},                   // non-integer -> null
        {"Float64", Field(Float64(0.5)), "Float32", true},                 // exact -> 0.5
        {"Float64", Field(Float64(1e300)), "Float32", true},               // overflow -> null
        {"Int64", Field(Int64(9007199254740993ll)), "Float64", true},      // int -> float precision loss
        {"Int64", Field(Int64(5)), "Float32", true},                       // exact int -> float
        /// `Float32` sources: read as `Float32` here and as a `Float64` `Field` there; the results must agree.
        {"Float32", Field(Float64(0.5)), "Int32", true},                   // exact -> 0
        {"Float32", Field(Float64(0.5)), "Float32", true},                 // same type
        {"Float32", Field(inf), "Int32", true},                            // inf -> null
        /// `NaN` -> integer: not representable (guarded before the cast, as in the accurate `CAST`).
        {"Float64", Field(nan), "Int32", true},
        {"Float64", Field(nan), "Int32"},
        {"Float32", Field(nan), "Int64", true},
        {"Float64", Field(nan), "UInt256", true},
        {"Float32", Field(nan), "Float64", true},                          // NaN stays NaN
        {"UInt8", Field(UInt64(200)), "Int256", true},                     // native -> wide
        {"Int256", Field(Int256(-5)), "UInt8", true},                      // wide negative -> null
        {"UInt128", Field(UInt128(255)), "UInt8", true},                   // wide -> native, fits
        {"UInt64", Field(UInt64(5)), "Int8", true},                        // in range across sign -> 5

        /// `strict` non-native controls: these keep going through the `Field` fallback (Decimal must NOT
        /// use an accurate `CAST`, which would round `33.33` to `33.3` instead of rejecting it).
        {"Decimal64(2)", Field(DecimalField<Decimal64>(Decimal64(3333), 2)), "Decimal64(1)", true}, // scale loss -> null
        {"Decimal64(1)", Field(DecimalField<Decimal64>(Decimal64(333), 1)), "Decimal64(2)", true},  // widen -> 33.30
        /// Rescaling that does not fit the target: `strict` -> not representable (an `IN` set skips it), while
        /// the default mode throws `DECIMAL_OVERFLOW` (null on both sides through the `try` variants).
        {"Decimal128(0)", Field(DecimalField<Decimal128>(Decimal128(1000000000), 0)), "Decimal128(30)", true},
        {"Decimal128(0)", Field(DecimalField<Decimal128>(Decimal128(1000000000), 0)), "Decimal128(30)"},
        {"Decimal128(0)", Field(DecimalField<Decimal128>(Decimal128(170141183), 0)), "Decimal128(30)", true}, // fits

        /// `convert_inexact_floats` native-number matrix. The flag relaxes the exactness check only for
        /// a floating-point target, so the column-native fast path serves it for every native-number
        /// pair rather than falling back to the `Field` path - which matters because the `values` table
        /// function passes it for every single conversion it makes.
        {"Float64", Field(Float64(0.1)), "Float32", true, true},              // strict wins over inexact -> null
        {"Float64", Field(Float64(3.0)), "Int32", false, true},               // integer target, exact -> 3
        {"Float64", Field(Float64(3.5)), "Int32", false, true},               // integer target stays exact -> null
        {"Int64", Field(Int64(9007199254740993ll)), "Float64", false, true},  // float target -> nearest
        {"UInt64", Field(UInt64(5)), "UInt8", false, true},                   // integer target stays exact -> 5
        {"UInt64", Field(UInt64(256)), "UInt8", false, true},                 // out of range -> null
        {"Int64", Field(Int64(-1)), "UInt8", false, true},                    // negative -> null

        /// identical types: the value passes through untouched (including a genuine NULL)
        {"UInt64", Field(UInt64(5)), "UInt64", true},
        {"String", Field(String("abc")), "String", true},
        {"Nullable(UInt8)", Field(), "Nullable(UInt8)", true},
        {"Decimal64(2)", Field(DecimalField<Decimal64>(Decimal64(3333), 2)), "Decimal64(2)", true},
        /// `String` sources, converted column-natively by the same parse step as `convertFieldToType`
        /// (`parseStringForConversion`). `strict` does not apply to a string source on either path.
        {"String", Field(String("200")), "UInt8"},
        {"String", Field(String("300")), "UInt8"},                                              // above max -> null
        {"String", Field(String("-1")), "UInt8"},                                               // below min -> null
        {"String", Field(String("-128")), "Int8", true},
        {"String", Field(String("-129")), "Int8", true},                                        // below min -> null
        {"String", Field(String("18446744073709551615")), "UInt64"},
        {"String", Field(String("18446744073709551616")), "UInt64"},                            // above max -> null
        {"String", Field(String("-170141183460469231731687303715884105728")), "Int128"},
        {"String", Field(String("115792089237316195423570985008687907853269984665640564039457584007913129639935")), "UInt256"},
        {"String", Field(String("1.5")), "Int32"},                                              // throws on both sides
        {"String", Field(String("abc")), "UInt8"},                                              // throws on both sides
        {"String", Field(String("")), "UInt8"},                                                 // throws on both sides
        {"String", Field(String("0.1")), "Float32", true},                                      // parsed as Float32, not promoted
        {"String", Field(String("0.1")), "Float64", true},
        {"String", Field(String("1e3")), "Float64"},
        {"String", Field(String("-inf")), "Float64"},
        {"String", Field(String("nan")), "Float32"},
        {"String", Field(String("true")), "Bool", true},
        {"String", Field(String("0")), "Bool"},
        {"String", Field(String("2")), "Bool"},
        {"String", Field(String("1.23")), "Decimal32(2)", true},
        {"String", Field(String("1.234")), "Decimal32(2)"},
        {"String", Field(String("12345678.9")), "Decimal32(2)"},                                // does not fit
        {"String", Field(String("1.23.4")), "Decimal32(2)"},                                    // a second point is ignored
        {"String", Field(String("-0.5")), "Decimal128(10)"},
        {"String", Field(String("1.5")), "Decimal(100, 2)"},                                    // `Decimal512`: `Field` path
        {"String", Field(String("1.5")), "Decimal(153, 2)"},
        {"String", Field(String("-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048")), "Int512"},
        {"String", Field(String("13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095")), "UInt512"},
        {"String", Field(String("13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084096")), "UInt512"}, // above max -> null
        {"String", Field(String("2024-01-08")), "Date", true},
        {"String", Field(String("2200-01-01")), "Date"},                                        // past the `Date` range
        {"String", Field(String("2024-13-45")), "Date"},                                        // invalid, parsed as 1970-01-01
        {"String", Field(String("2024-01-08")), "Date32"},
        {"String", Field(String("1900-01-01")), "Date32"},
        {"String", Field(String("0000-01-01")), "Date32"},
        {"String", Field(String("2299-12-31")), "Date32"},
        {"String", Field(String("2024-01-08 10:11:12")), "DateTime('UTC')", true},
        {"String", Field(String("2024-01-08 10:11:12")), "DateTime('Europe/Berlin')"},
        {"String", Field(String("1700000000")), "DateTime('UTC')"},
        {"String", Field(String("0")), "DateTime('UTC')"},                                      // too short for a timestamp: throws
        {"String", Field(String("a")), "Enum8('a' = 1, 'b' = 2)", true},
        {"String", Field(String("2")), "Enum8('a' = 1, 'b' = 2)"},                              // the value of 'b'
        {"String", Field(String("c")), "Enum8('a' = 1, 'b' = 2)"},                              // unknown element: throws
        {"String", Field(String("00000000-0000-0000-0000-000000000001")), "UUID", true},
        {"String", Field(String("127.0.0.1")), "IPv4"},
        {"String", Field(String("::ffff:127.0.0.1")), "IPv6"},
        {"FixedString(4)", Field(String("1234")), "UInt16"},
        /// A `FixedString(8)` holds the text with its zero padding - also what the `Field` fallback reads from the column.
        {"FixedString(8)", Field(String("1234\0\0\0\0", 8)), "UInt16"},                         // zero padding: throws
        {"LowCardinality(String)", Field(String("42")), "UInt8"},
        {"Nullable(String)", Field(String("42")), "Nullable(UInt8)", true},
        {"Nullable(String)", Field(Null()), "Nullable(UInt8)"},                                 // valid NULL
        {"String", Field(String("42")), "Nullable(UInt8)"},
        {"String", Field(String("2024-01-08")), "LowCardinality(Nullable(Date))"},
        {"String", Field(String("b")), "Nullable(Enum8('a' = 1, 'b' = 2))"},
        /// Controls that stay on the `Field` path: `FixedString(16)` is the binary representation of an `IPv6`, and the
        /// parsed `DateTime64` goes through the tick window of `convertFieldToType`.
        {"FixedString(16)", Field(String("0123456789abcdef")), "IPv6"},
        {"FixedString(16)", Field(String("2001:db8::1:2:34")), "IPv6"},
        /// ... but only a bare `FixedString(16)`: under `Nullable`/`LowCardinality` it is the text of an `IPv6`, on both paths.
        {"Nullable(FixedString(16))", Field(String("2001:db8::1:2:34")), "IPv6"},
        {"LowCardinality(FixedString(16))", Field(String("2001:db8::1:2:34")), "IPv6"},
        {"String", Field(String("2024-01-08 10:11:12.123")), "DateTime64(3, 'UTC')"},
    };

    for (const auto & c : cases)
        checkEquivalent(c);
}

/// `SimpleAggregateFunction` names its storage type: a number is promoted and narrowed as the bare type, and the
/// custom serialization of `Bool` survives under it, so its text is parsed as a `Bool`.
TEST(ConvertColumnToType, StringToSimpleAggregateFunctionMatchesConvertFieldToType)
{
    tryRegisterAggregateFunctions();

    const std::vector<Case> cases = {
        {"String", Field(String("200")), "SimpleAggregateFunction(any, UInt8)"},
        {"String", Field(String("300")), "SimpleAggregateFunction(any, UInt8)"},
        {"String", Field(String("true")), "SimpleAggregateFunction(any, Bool)"},
        {"String", Field(String("2")), "SimpleAggregateFunction(any, Bool)"},
        {"String", Field(String("1.23")), "SimpleAggregateFunction(max, Decimal32(2))"},
        {"String", Field(String("12345678.9")), "SimpleAggregateFunction(max, Decimal32(2))"},
        {"String", Field(String("2024-01-08")), "SimpleAggregateFunction(max, Date)"},
    };

    for (const auto & c : cases)
        checkEquivalent(c);
}

/// A text that does not parse throws the same exception on both paths - same code and same message - because the
/// parse step is the same function. Checked directly: the differential cases above only see "no result" on both sides.
TEST(ConvertColumnToType, StringParseErrorsMatchConvertFieldToType)
{
    const auto & type_factory = DataTypeFactory::instance();
    const auto from = type_factory.get("String");
    const std::vector<std::pair<String, String>> cases = {
        {"", "UInt8"},
        {"abc", "UInt8"},
        {"1.5", "Int32"},
        {"abc", "Float64"},
        {"maybe", "Bool"},
        {"c", "Enum8('a' = 1, 'b' = 2)"},
        {"abc", "Date"},
        {"2024-01-0x", "Date"},
        {"0", "DateTime('UTC')"},
        {"x", "UUID"},
        {"1.2.3", "IPv4"},
        {"zz::1", "IPv6"},
        {"1.2x", "Decimal32(2)"},
    };

    for (const auto & [text, to_name] : cases)
    {
        SCOPED_TRACE(text + " -> " + to_name);
        const auto to = type_factory.get(to_name);
        auto column = from->createColumn();
        column->insert(Field(text));

        int field_code = 0;
        String field_message;
        try
        {
            convertFieldToType(Field(text), *to, from.get());
        }
        catch (const Exception & e)
        {
            field_code = e.code();
            field_message = e.message();
        }

        int column_code = 0;
        String column_message;
        try
        {
            convertColumnToTypeOrNull(*column, from, to);
        }
        catch (const Exception & e)
        {
            column_code = e.code();
            column_message = e.message();
        }

        EXPECT_NE(field_code, 0);
        EXPECT_EQ(column_code, field_code);
        EXPECT_EQ(column_message, field_message);
    }
}

/// A `Date`/`Date32` whose local midnight is outside the `UInt32` range of `DateTime` is not representable.
/// Deliberately NOT differential: `convertFieldToType` returns the exact out-of-range `Int64` timestamp, which a
/// `DateTime` column can only hold truncated modulo 2^32 - e.g. `0000-01-01` became `2257290240`, so
/// `dt IN (toDate32('0000-01-01'))` matched a row in 2041, and `2149-06-06` matched a row in 2013.
TEST(ConvertColumnToType, DateToDateTimeOutOfRange)
{
    const auto & type_factory = DataTypeFactory::instance();

    auto convert = [&](const char * from_type, const Field & from_value, const char * to_type, bool strict)
    {
        const auto from = type_factory.get(from_type);
        auto column = from->createColumn();
        column->insert(from_value);
        return convertColumnToTypeOrNull(*column, from, type_factory.get(to_type), {}, strict);
    };

    for (const bool strict : {false, true})
    {
        SCOPED_TRACE(strict ? "strict" : "default");

        /// A `Date32` before the epoch: 0000-01-01 and 1969-12-31.
        EXPECT_EQ(convert("Date32", Field(Int64(-719528)), "DateTime('UTC')", strict), nullptr);
        EXPECT_EQ(convert("Date32", Field(Int64(-1)), "DateTime('UTC')", strict), nullptr);
        /// Past the last `DateTime` second (2106-02-07 06:28:15 UTC): 2106-02-08, and the `Date` maximum
        /// 2149-06-06, which `CAST` wraps to 2013-04-29.
        EXPECT_EQ(convert("Date32", Field(Int64(49711)), "DateTime('UTC')", strict), nullptr);
        EXPECT_EQ(convert("Date", Field(UInt64(49711)), "DateTime('UTC')", strict), nullptr);
        EXPECT_EQ(convert("Date", Field(UInt64(65535)), "DateTime('UTC')", strict), nullptr);

        /// Wrapping the source or the target type must not bypass the check: these take the `Field` fallback.
        EXPECT_EQ(convert("Nullable(Date32)", Field(Int64(-719528)), "DateTime('UTC')", strict), nullptr);
        EXPECT_EQ(convert("Date32", Field(Int64(-719528)), "Nullable(DateTime('UTC'))", strict), nullptr);
        EXPECT_EQ(convert("LowCardinality(Date)", Field(UInt64(65535)), "DateTime('UTC')", strict), nullptr);
        EXPECT_EQ(convert("Date", Field(UInt64(65535)), "LowCardinality(Nullable(DateTime('UTC')))", strict), nullptr);
        /// ... while an in-range value still converts through them.
        EXPECT_NE(convert("Nullable(Date32)", Field(Int64(19000)), "Nullable(DateTime('UTC'))", strict), nullptr);

        /// A `Date` cannot go before the epoch: `fromDayNum(DayNum)` saturates, so 1970-01-01 in Berlin
        /// (local midnight -3600) stays representable.
        EXPECT_NE(convert("Date", Field(UInt64(0)), "DateTime('Europe/Berlin')", strict), nullptr);

        /// The boundaries that do fit.
        const auto epoch = convert("Date", Field(UInt64(0)), "DateTime('UTC')", strict);
        ASSERT_NE(epoch, nullptr);
        EXPECT_EQ(epoch->getUInt(0), 0u);
        const auto last_day = convert("Date32", Field(Int64(49710)), "DateTime('UTC')", strict);
        ASSERT_NE(last_day, nullptr);
        EXPECT_EQ(last_day->getUInt(0), 49710u * 86400u);
    }

    const auto date32 = type_factory.get("Date32");
    auto before_epoch = date32->createColumn();
    before_epoch->insert(Field(Int64(-719528)));
    EXPECT_ANY_THROW(convertColumnToTypeOrThrow(*before_epoch, date32, type_factory.get("DateTime('UTC')")));
}

/// Checked directly rather than against `convertFieldToType`: converting `NaN` to an integer must be rejected before
/// any cast, in both modes and for native and wide targets.
TEST(ConvertColumnToType, NaNToIntegerIsNotRepresentable)
{
    const auto & type_factory = DataTypeFactory::instance();
    for (const char * from_type : {"Float32", "Float64"})
    {
        const auto from = type_factory.get(from_type);
        auto column = from->createColumn();
        column->insert(Field(std::numeric_limits<double>::quiet_NaN()));
        for (const char * to_type : {"UInt8", "Int32", "Int64", "UInt128", "Int256"})
        {
            for (const bool strict : {false, true})
            {
                SCOPED_TRACE(std::string(from_type) + " -> " + to_type + (strict ? " strict" : ""));
                EXPECT_EQ(convertColumnToTypeOrNull(*column, from, type_factory.get(to_type), {}, strict), nullptr);
            }
        }
        /// A floating-point target keeps the `NaN`.
        const auto to_float = convertColumnToTypeOrNull(*column, from, type_factory.get("Float64"), {}, true);
        ASSERT_NE(to_float, nullptr);
        EXPECT_TRUE(std::isnan(to_float->getFloat64(0)));
    }
}

TEST(ConvertColumnToType, OrThrow)
{
    const auto & type_factory = DataTypeFactory::instance();
    const auto u64 = type_factory.get("UInt64");
    const auto u8 = type_factory.get("UInt8");

    auto in_range = u64->createColumn();
    in_range->insert(Field(UInt64(200)));
    const ColumnPtr ok = convertColumnToTypeOrThrow(*in_range, u64, u8);
    ASSERT_NE(ok, nullptr);
    EXPECT_EQ((*ok)[0], Field(UInt64(200)));

    auto out_of_range = u64->createColumn();
    out_of_range->insert(Field(UInt64(256)));
    EXPECT_ANY_THROW(convertColumnToTypeOrThrow(*out_of_range, u64, u8));

    /// NULL handling mirrors convertFieldToTypeOrThrow: NULL into a non-nullable target throws;
    /// NULL into a nullable target is a valid NULL result (a size-1 column holding NULL).
    const auto nullable_i32 = type_factory.get("Nullable(Int32)");
    const auto nullable_i64 = type_factory.get("Nullable(Int64)");
    const auto i64 = type_factory.get("Int64");

    auto null_value = nullable_i32->createColumn();
    null_value->insert(Field());
    EXPECT_ANY_THROW(convertColumnToTypeOrThrow(*null_value, nullable_i32, i64));

    const ColumnPtr null_ok = convertColumnToTypeOrThrow(*null_value, nullable_i32, nullable_i64);
    ASSERT_NE(null_ok, nullptr);
    ASSERT_EQ(null_ok->size(), 1u);
    EXPECT_TRUE(null_ok->isNullAt(0));
}

/// `Dynamic` hides its payload type from the type tree, so a `Bool` row inside it must not take the
/// identity fast path either: a raw `Bool` byte (2 here) is normalized through the `Field` path, as it
/// is for a plain `Bool`, and the result compares equal to a genuine `true`.
TEST(ConvertColumnToType, DynamicHoldingRawBoolIsNormalized)
{
    const auto dynamic = DataTypeFactory::instance().get("Dynamic");

    auto raw = dynamic->createColumn();
    raw->insert(Field(true));
    auto & raw_dynamic = assert_cast<ColumnDynamic &>(*raw);
    const auto bool_discriminator = raw_dynamic.getVariantInfo().variant_name_to_discriminator.at("Bool");
    assert_cast<ColumnUInt8 &>(raw_dynamic.getVariantColumn().getVariantByGlobalDiscriminator(bool_discriminator)).getData()[0] = 2;

    auto expected = dynamic->createColumn();
    expected->insert(Field(true));

    EXPECT_NE(raw->compareAt(0, 0, *expected, 1), 0);

    const ColumnPtr converted = convertColumnToTypeOrNull(*raw, dynamic, dynamic);
    ASSERT_NE(converted, nullptr);
    ASSERT_EQ(converted->size(), 1u);
    EXPECT_EQ(converted->compareAt(0, 0, *expected, 1), 0);
}

TEST(ConvertColumnToType, JSONDefaultPathTypeConversionAndBoolNormalization)
{
    const auto & type_factory = DataTypeFactory::instance();
    const auto json_plain = type_factory.get("JSON(max_dynamic_paths=1)");
    const auto json_u64 = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64)");
    const auto json_u8 = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8)");
    const auto json_str = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String)");
    const auto json_bool = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)");

    /// Coercion from plain JSON to DEFAULT PATH TYPE String across dynamic and shared paths.
    {
        auto src = json_plain->createColumn();
        src->insert(Object{{"a", Int64(1)}, {"b", Int64(2)}});
        const ColumnPtr converted = convertColumnToTypeOrThrow(*src, json_plain, json_str);
        ASSERT_NE(converted, nullptr);
        ASSERT_EQ(converted->size(), 1u);
        EXPECT_EQ((*converted)[0], Field(Object{{"a", String("1")}, {"b", String("2")}}));
    }

    /// Out-of-range UInt64 -> UInt8 rejected for both dynamic and shared paths (never silently wrapped to 0).
    for (const auto & obj : {Object{{"a", UInt64(256)}}, Object{{"a", UInt64(1)}, {"b", UInt64(256)}}})
    {
        auto src = json_u64->createColumn();
        src->insert(obj);
        EXPECT_ANY_THROW(convertColumnToTypeOrThrow(*src, json_u64, json_u8));
        EXPECT_EQ(tryConvertColumnToTypeOrNull(*src, json_u64, json_u8), nullptr);
    }

    /// Raw non-canonical Bool byte (2) in both dynamic path and shared data is normalized to 1 (true).
    {
        auto raw = json_bool->createColumn();
        raw->insert(Object{{"a", UInt64(2)}, {"b", UInt64(2)}});
        auto expected = json_bool->createColumn();
        expected->insert(Object{{"a", UInt64(1)}, {"b", UInt64(1)}});

        const auto & raw_obj = assert_cast<const ColumnObject &>(*raw);
        ASSERT_EQ(assert_cast<const ColumnUInt8 &>(*ColumnObject::getDefaultTypeDynamicPathValuesColumn(*raw_obj.getDynamicPathsPtrs<true>().at("a"))).getData()[0], 2);
        ASSERT_EQ(assert_cast<const ColumnUInt8 &>(*raw_obj.getSharedDataPathsAndValues<IColumn>().second).getData()[0], 2);

        const ColumnPtr converted = convertColumnToTypeOrNull(*raw, json_bool, json_bool);
        ASSERT_NE(converted, nullptr);
        ASSERT_EQ(converted->size(), 1u);
        EXPECT_EQ(converted->compareAt(0, 0, *expected, 1), 0);
        const auto & conv_obj = assert_cast<const ColumnObject &>(*converted);
        EXPECT_EQ(assert_cast<const ColumnUInt8 &>(*ColumnObject::getDefaultTypeDynamicPathValuesColumn(*conv_obj.getDynamicPathsPtrs<true>().at("a"))).getData()[0], 1);
        EXPECT_EQ(assert_cast<const ColumnUInt8 &>(*conv_obj.getSharedDataPathsAndValues<IColumn>().second).getData()[0], 1);
    }

    /// LowCardinality(Nullable(Bool)) raw byte (2) normalization in DPT JSON.
    {
        const auto json_lc_bool = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE LowCardinality(Nullable(Bool)))");
        auto raw = json_lc_bool->createColumn();
        raw->insert(Object{{"a", UInt64(2)}, {"b", UInt64(2)}});
        auto expected = json_lc_bool->createColumn();
        expected->insert(Object{{"a", UInt64(1)}, {"b", UInt64(1)}});

        const ColumnPtr converted = convertColumnToTypeOrNull(*raw, json_lc_bool, json_lc_bool);
        ASSERT_NE(converted, nullptr);
        ASSERT_EQ(converted->size(), 1u);
        EXPECT_EQ(converted->compareAt(0, 0, *expected, 1), 0);
    }

    /// Non-Object scalar source into JSON keeps TYPE_MISMATCH diagnostics via Field path.
    {
        const auto uint8_type = type_factory.get("UInt8");
        auto src = uint8_type->createColumn();
        src->insert(UInt64(1));
        EXPECT_THROW(
            try
            {
                convertColumnToTypeOrThrow(*src, uint8_type, json_u8);
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::TYPE_MISMATCH);
                throw;
            },
            Exception);
    }

    /// Dynamic wrapping an Object source is unwrapped and validated against target DPT.
    {
        const auto dynamic_type = type_factory.get("Dynamic");
        auto src = dynamic_type->createColumn();
        auto obj_col = json_u64->createColumn();
        obj_col->insert(Object{{"a", UInt64(256)}});
        assert_cast<ColumnDynamic &>(*src).insertFrom(
            *castColumn({std::move(obj_col), json_u64, ""}, dynamic_type), 0);
        EXPECT_ANY_THROW(convertColumnToTypeOrThrow(*src, dynamic_type, json_u8));
    }

    /// Variant(JSON(DEFAULT PATH TYPE String), UInt8) accepts both Object coercion and scalar UInt8.
    {
        const auto variant_type = type_factory.get("Variant(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String), UInt8)");
        auto src_obj = json_plain->createColumn();
        src_obj->insert(Object{{"a", Int64(1)}, {"b", Int64(2)}});
        const ColumnPtr conv_obj = convertColumnToTypeOrThrow(*src_obj, json_plain, variant_type);
        ASSERT_NE(conv_obj, nullptr);
        EXPECT_EQ((*conv_obj)[0], Field(Object{{"a", String("1")}, {"b", String("2")}}));

        const auto int64_type = type_factory.get("Int64");
        auto src_num = int64_type->createColumn();
        src_num->insert(Int64(5));
        const ColumnPtr conv_num = convertColumnToTypeOrThrow(*src_num, int64_type, variant_type);
        ASSERT_NE(conv_num, nullptr);
        EXPECT_EQ((*conv_num)[0], Field(UInt64(5)));
    }

    /// Variant(Array(JSON(DEFAULT PATH TYPE Bool)), UInt8) normalizes underlying Bool byte to 1
    /// both from Array(JSON(DEFAULT PATH TYPE UInt8)) and from Array(JSON(DEFAULT PATH TYPE Bool)) with raw byte 2.
    {
        const auto arr_json_u8 = type_factory.get("Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt8))");
        const auto arr_json_bool = type_factory.get("Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool))");
        const auto var_arr_bool = type_factory.get("Variant(Array(JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Bool)), UInt8)");

        for (const auto & src_type : {arr_json_u8, arr_json_bool})
        {
            auto src = src_type->createColumn();
            src->insert(Array{Object{{"a", UInt64(2)}, {"b", UInt64(2)}}});
            const ColumnPtr converted = convertColumnToTypeOrThrow(*src, src_type, var_arr_bool);
            ASSERT_NE(converted, nullptr);
            const auto & var_col = assert_cast<const ColumnVariant &>(*converted);
            const auto discr = var_col.globalDiscriminatorAt(0);
            const auto & arr_col = assert_cast<const ColumnArray &>(var_col.getVariantByGlobalDiscriminator(discr));
            const auto & obj_col = assert_cast<const ColumnObject &>(arr_col.getData());
            EXPECT_EQ(assert_cast<const ColumnUInt8 &>(*ColumnObject::getDefaultTypeDynamicPathValuesColumn(*obj_col.getDynamicPathsPtrs<true>().at("a"))).getData()[0], 1);
            EXPECT_EQ(assert_cast<const ColumnUInt8 &>(*obj_col.getSharedDataPathsAndValues<IColumn>().second).getData()[0], 1);
        }
    }

    /// Dynamic target preserves JSON(DEFAULT PATH TYPE Bool) schema and normalizes raw byte 2 to 1.
    {
        const auto dynamic_type = type_factory.get("Dynamic");
        auto raw = json_bool->createColumn();
        raw->insert(Object{{"a", UInt64(2)}, {"b", UInt64(2)}});
        const ColumnPtr converted = convertColumnToTypeOrThrow(*raw, json_bool, dynamic_type);
        ASSERT_NE(converted, nullptr);
        const auto & dyn_col = assert_cast<const ColumnDynamic &>(*converted);
        const auto discr = dyn_col.getVariantColumn().globalDiscriminatorAt(0);
        EXPECT_EQ(dyn_col.getVariantInfo().variant_names[discr], json_bool->getName());
        const auto & obj_col = assert_cast<const ColumnObject &>(dyn_col.getVariantColumn().getVariantByGlobalDiscriminator(discr));
        EXPECT_EQ(assert_cast<const ColumnUInt8 &>(*ColumnObject::getDefaultTypeDynamicPathValuesColumn(*obj_col.getDynamicPathsPtrs<true>().at("a"))).getData()[0], 1);
        EXPECT_EQ(assert_cast<const ColumnUInt8 &>(*obj_col.getSharedDataPathsAndValues<IColumn>().second).getData()[0], 1);
    }

    /// convertFieldToType honors type_json_use_partial_match_to_skip_paths_by_regexp for DPT JSON.
    {
        const auto json_skip_re = type_factory.get("JSON(DEFAULT PATH TYPE Int64, SKIP REGEXP 'a')");
        const Field src(Object{{"a", Int64(1)}, {"ab", Int64(2)}, {"c", Int64(3)}});

        FormatSettings partial_settings;
        partial_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp = true;
        EXPECT_EQ(convertFieldToType(src, *json_skip_re, nullptr, partial_settings), Field(Object{{"c", Int64(3)}}));

        FormatSettings full_settings;
        full_settings.json.type_json_use_partial_match_to_skip_paths_by_regexp = false;
        EXPECT_EQ(convertFieldToType(src, *json_skip_re, nullptr, full_settings), Field(Object{{"ab", Int64(2)}, {"c", Int64(3)}}));
        EXPECT_EQ(
            convertFieldToType(Field(Object{{"a.b", Int64(1)}, {"ab", Int64(2)}}), *json_skip_re, nullptr, full_settings),
            Field(Object{{"ab", Int64(2)}}));
    }

    /// Strict mode rejects lossy JSON path conversions (e.g. Int64(9007199254740993) -> Float64 and raw Bool byte 2)
    /// so Variant selection prefers an exact alternative across dynamic and shared paths.
    {
        const auto json_i64 = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)");
        const auto json_f64 = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Float64)");
        const auto json_u64_dpt = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE UInt64)");
        const Int64 big_exact = 9007199254740993LL;

        for (const auto & obj : {Object{{"a", big_exact}}, Object{{"a", Int64(1)}, {"b", big_exact}}})
        {
            auto src = json_i64->createColumn();
            src->insert(obj);
            EXPECT_EQ(convertColumnToTypeOrNull(*src, json_i64, json_f64, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);
            EXPECT_EQ(convertColumnToTypeOrNull(*src, json_i64, json_f64, {}, /*strict=*/false, /*convert_inexact_floats=*/false), nullptr);
            EXPECT_NE(convertColumnToTypeOrNull(*src, json_i64, json_f64, {}, /*strict=*/false, /*convert_inexact_floats=*/true), nullptr);
            const ColumnPtr exact = convertColumnToTypeOrNull(*src, json_i64, json_u64_dpt, {}, /*strict=*/true, /*convert_inexact_floats=*/false);
            ASSERT_NE(exact, nullptr);
            if (obj.contains("b"))
                EXPECT_EQ((*exact)[0], Field(Object{{"a", UInt64(1)}, {"b", UInt64(big_exact)}}));
            else
                EXPECT_EQ((*exact)[0], Field(Object{{"a", UInt64(big_exact)}}));
        }

        auto u8_two = json_u8->createColumn();
        u8_two->insert(Object{{"a", UInt64(2)}});
        EXPECT_EQ(convertColumnToTypeOrNull(*u8_two, json_u8, json_bool, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);
        const ColumnPtr non_strict_bool = convertColumnToTypeOrNull(*u8_two, json_u8, json_bool, {}, /*strict=*/false, /*convert_inexact_floats=*/true);
        ASSERT_NE(non_strict_bool, nullptr);
        EXPECT_EQ((*non_strict_bool)[0], Field(Object{{"a", UInt64(1)}}));

        /// Plain JSON destination infers Decimal(20, 2) via Float64, losing precision; strict mode must reject it
        /// so Variant selection picks an exact Decimal alternative instead.
        const auto json_dec20 = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Decimal(20, 2))");
        const auto json_dec21 = type_factory.get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Decimal(21, 2))");
        const auto dec20_val = DecimalField<Decimal128>(Int128(1234567890123456789LL), 2);
        auto src_dec = json_dec20->createColumn();
        src_dec->insert(Object{{"a", dec20_val}, {"b", dec20_val}});
        EXPECT_EQ(convertColumnToTypeOrNull(*src_dec, json_dec20, json_plain, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);
        EXPECT_NE(convertColumnToTypeOrNull(*src_dec, json_dec20, json_plain, {}, /*strict=*/false, /*convert_inexact_floats=*/true), nullptr);
        const ColumnPtr exact_dec = convertColumnToTypeOrNull(*src_dec, json_dec20, json_dec21, {}, /*strict=*/true, /*convert_inexact_floats=*/false);
        ASSERT_NE(exact_dec, nullptr);
        EXPECT_EQ((*exact_dec)[0], Field(Object{{"a", dec20_val}, {"b", dec20_val}}));

        /// Nested JSON(a JSON(DEFAULT PATH TYPE Decimal(20, 2))) flattened to plain JSON loses precision on a.b;
        /// strict mode rejects plain JSON and accepts exact nested Decimal alternative.
        const auto json_nested_dec20 = type_factory.get("JSON(a JSON(DEFAULT PATH TYPE Decimal(20, 2)))");
        const auto json_nested_dec21 = type_factory.get("JSON(DEFAULT PATH TYPE String, a JSON(DEFAULT PATH TYPE Decimal(21, 2)))");
        auto src_nested_dec = json_nested_dec20->createColumn();
        src_nested_dec->insert(Object{{"a", Object{{"b", dec20_val}}}});
        EXPECT_EQ(convertColumnToTypeOrNull(*src_nested_dec, json_nested_dec20, json_plain, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);
        EXPECT_NE(convertColumnToTypeOrNull(*src_nested_dec, json_nested_dec20, json_plain, {}, /*strict=*/false, /*convert_inexact_floats=*/true), nullptr);
        const ColumnPtr exact_nested_dec = convertColumnToTypeOrNull(*src_nested_dec, json_nested_dec20, json_nested_dec21, {}, /*strict=*/true, /*convert_inexact_floats=*/false);
        ASSERT_NE(exact_nested_dec, nullptr);
        EXPECT_EQ((*exact_nested_dec)[0], Field(Object{{"a", Object{{"b", dec20_val}}}}));

        /// Ordinary non-Object Variant alternatives (such as String in Variant(String, UInt8)) remain reachable for JSON sources.
        const auto var_str_u8 = type_factory.get("Variant(String, UInt8)");
        auto src_plain = json_plain->createColumn();
        src_plain->insert(Object{{"a", Int64(1)}});
        const ColumnPtr conv_str = convertColumnToTypeOrThrow(*src_plain, json_plain, var_str_u8);
        ASSERT_NE(conv_str, nullptr);
        const auto & var_col = assert_cast<const ColumnVariant &>(*conv_str);
        EXPECT_EQ(assert_cast<const DataTypeVariant &>(*var_str_u8).getVariant(var_col.globalDiscriminatorAt(0))->getName(), "String");

        /// Strict conversion permits missing non-nullable typed paths of the destination (including non-zero Enum defaults)
        /// to materialize as their default value while still rejecting dropped SKIP paths.
        const auto json_typed_u64 = type_factory.get("JSON(x UInt64)");
        const auto json_typed_enum = type_factory.get("JSON(e Enum8('k' = 1, 'm' = 2))");
        const auto json_skip_a = type_factory.get("JSON(SKIP a)");
        const ColumnPtr strict_typed_u64 = convertColumnToTypeOrNull(*src_plain, json_plain, json_typed_u64, {}, /*strict=*/true, /*convert_inexact_floats=*/false);
        ASSERT_NE(strict_typed_u64, nullptr);
        EXPECT_EQ((*strict_typed_u64)[0], Field(Object{{"a", Int64(1)}, {"x", UInt64(0)}}));
        const ColumnPtr strict_typed_enum = convertColumnToTypeOrNull(*src_plain, json_plain, json_typed_enum, {}, /*strict=*/true, /*convert_inexact_floats=*/false);
        ASSERT_NE(strict_typed_enum, nullptr);
        EXPECT_EQ((*strict_typed_enum)[0], Field(Object{{"a", Int64(1)}, {"e", Int64(1)}}));
        EXPECT_EQ(convertColumnToTypeOrNull(*src_plain, json_plain, json_skip_a, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);

        /// Same-type JSON(DEFAULT PATH TYPE Bool) with raw byte 2 is rejected in strict mode.
        auto raw_bool = json_bool->createColumn();
        raw_bool->insert(Object{{"a", UInt64(2)}});
        EXPECT_EQ(convertColumnToTypeOrNull(*raw_bool, json_bool, json_bool, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);

        /// Out-of-range JSON path returns nullptr (rather than throwing) under strict mode.
        auto src_u64_oob = json_u64->createColumn();
        src_u64_oob->insert(Object{{"a", UInt64(256)}});
        EXPECT_EQ(convertColumnToTypeOrNull(*src_u64_oob, json_u64, json_u8, {}, /*strict=*/true, /*convert_inexact_floats=*/false), nullptr);
    }
}
