#include <DataTypes/FunctionSignature.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime.h>
#include <DataTypes/DataTypeTime64.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/NumberTraits.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/getMostSubtype.h>
#include <DataTypes/DataTypeFactory.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Field.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/FieldVisitorToString.h>
#include <Common/typeid_cast.h>
#include <Poco/String.h>

#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int ILLEGAL_COLUMN;
    extern const int BAD_ARGUMENTS;
    extern const int ARGUMENT_OUT_OF_BOUND;
}

namespace FunctionSignatures
{

/// Read a numeric constant field as `UInt64`, regardless of whether the matcher
/// captured it from a signed (`Int8`/`Int32`/…) or unsigned type. `Field::safeGet<UInt64>`
/// throws `Bad get` when the field is stored as `Int64`, but matchers such as `Integer`
/// and `Number` accept signed constants, so a positive signed scale (e.g. for `DateTime64`)
/// must be coerced the way the legacy `extractPrecision` did via `getInt`/`get64`.
static UInt64 fieldToUInt64(const Field & field)
{
    return applyVisitor(FieldVisitorConvertToNumber<UInt64>(), field);
}

/// `DataTypeDateTime64` / `DataTypeTime64` take a `UInt32` scale and validate its maximum
/// after the conversion. A captured negative or above-`UINT32_MAX` constant would wrap before
/// that check (e.g. `-1` becomes `4294967295` and `4294967305` becomes `9`), so range-check it
/// here — with the same `ARGUMENT_OUT_OF_BOUND` code the legacy per-function extractors used —
/// and let the type constructor reject any remaining out-of-range scale.
static UInt32 fieldToScale(const Field & field, const std::string & type_function_name)
{
    if ((field.getType() == Field::Types::Int64 && field.safeGet<Int64>() < 0)
        || (field.getType() == Field::Types::Float64 && field.safeGet<Float64>() < 0))
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "Scale {} is out of range for type function {}", applyVisitor(FieldVisitorToString(), field), type_function_name);

    const UInt64 scale = fieldToUInt64(field);
    if (scale > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "Scale {} is out of range for type function {}", scale, type_function_name);
    return static_cast<UInt32>(scale);
}

/// A parameterised type function (`FixedString(N)`, `DateTime64(scale)`, `Time64(scale)`, ...) is
/// sometimes spelled bare (e.g. `-> FixedString`) in a documentation-only signature whose
/// authoritative result type is produced by the function's own `getReturnTypeImpl`. On the
/// types-only `IFunction::getReturnTypeImpl(DataTypes)` fallback the DSL still evaluates that
/// return type and reaches the type function with no arguments. Report this as a clean,
/// user-facing `ILLEGAL_COLUMN` — the result type genuinely depends on a constant value that is
/// unavailable on this path, the same condition `Variables::get` reports for an unavailable
/// captured const — instead of the internal `LOGICAL_ERROR` a plain wrong-arity check would raise.
[[noreturn]] static void throwParametricTypeFunctionNeedsValue(const std::string & type_function_name, const std::string & argument_name)
{
    throw Exception(ErrorCodes::ILLEGAL_COLUMN,
        "Type function {} requires a constant {} argument to determine the result type",
        type_function_name, argument_name);
}

/// A container type function (`Array(T)`, `Map(K, V)`, ...) is sometimes spelled bare
/// (e.g. `-> Array`) in a documentation-only signature whose authoritative result type is
/// produced by the function's own `getReturnTypeImpl`. On the types-only fallback the DSL still
/// evaluates that return type and reaches the type function with no element operands. Report this
/// as a clean, user-facing `ILLEGAL_COLUMN` — the element type is not expressible on this path —
/// instead of the internal `LOGICAL_ERROR` a plain wrong-arity check would raise (which would
/// abort a build with `ABORT_ON_LOGICAL_ERROR`).
[[noreturn]] static void throwContainerTypeFunctionNeedsElement(const std::string & type_function_name)
{
    throw Exception(ErrorCodes::ILLEGAL_COLUMN,
        "Type function {} requires an explicit element type to determine the result type",
        type_function_name);
}

class TypeFunctionLeastSupertype : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        DataTypes types;
        types.reserve(args.size());
        for (const Value & arg : args)
            types.emplace_back(arg.type());
        return Value(getLeastSupertype(types));
    }

    [[nodiscard]] std::string name() const override { return "leastSupertype"; }
};

/// `leastSupertypeOrVariant(T1, T2, ...)` — like `leastSupertype` but, when the inputs
/// have no common supertype (and the `use_variant_as_common_type` setting is on), falls
/// back to `Variant(T1, T2, ...)` instead of throwing. Used by `map` and any other
/// constructor that needs to honour that setting.
class TypeFunctionLeastSupertypeOrVariant : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        DataTypes types;
        types.reserve(args.size());
        for (const Value & arg : args)
            types.emplace_back(arg.type());
        return Value(getLeastSupertypeOrVariant(types));
    }

    [[nodiscard]] std::string name() const override { return "leastSupertypeOrVariant"; }
};

class TypeFunctionArray : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throwContainerTypeFunctionNeedsElement("Array");
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function Array");
        return Value(DataTypePtr(make_intrusive<DataTypeArray>(args.front().type())));
    }

    [[nodiscard]] std::string name() const override { return "Array"; }
};

class TypeFunctionTuple : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            return Value(DataTypePtr(make_intrusive<DataTypeTuple>(DataTypes{})));

        DataTypes elems;
        Strings names;
        elems.reserve(args.size());
        names.reserve(args.size());
        bool any_named = false;
        for (const Value & arg : args)
        {
            elems.emplace_back(arg.type());
            names.emplace_back(arg.name);
            if (!arg.name.empty())
                any_named = true;
        }

        if (any_named)
        {
            /// All elements must be named (mixing named and unnamed is not a valid Tuple).
            for (size_t i = 0; i < args.size(); ++i)
                if (names[i].empty())
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Tuple element {} has no name but other elements are named — "
                        "either all elements must be wrapped in NamedField or none", i + 1);
            return Value(DataTypePtr(make_intrusive<DataTypeTuple>(elems, names)));
        }
        return Value(DataTypePtr(make_intrusive<DataTypeTuple>(elems)));
    }

    [[nodiscard]] std::string name() const override { return "Tuple"; }
};

/// Attach a name to a type. Only meaningful inside the Tuple type-function — flows through
/// the Value::name field. Syntax: `NamedField('field_name', Type)`.
class TypeFunctionNamedField : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "NamedField requires exactly 2 arguments (name, type)");
        Value res = args[1];
        res.name = args[0].field().safeGet<String>();
        return res;
    }

    [[nodiscard]] std::string name() const override { return "NamedField"; }
};

class TypeFunctionMap : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function Map requires exactly 2 arguments (key, value)");
        return Value(DataTypePtr(make_intrusive<DataTypeMap>(args[0].type(), args[1].type())));
    }

    [[nodiscard]] std::string name() const override { return "Map"; }
};

class TypeFunctionFixedString : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throwParametricTypeFunctionNeedsValue("FixedString", "size");
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function FixedString");
        return Value(DataTypePtr(make_intrusive<DataTypeFixedString>(args.front().field().safeGet<UInt64>())));
    }

    [[nodiscard]] std::string name() const override { return "FixedString"; }
};

/// Creates DateTime with specified time zone.
class TypeFunctionDateTime : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function DateTime");
        if (args.empty())
            return Value(DataTypePtr(make_intrusive<DataTypeDateTime>()));
        return Value(DataTypePtr(make_intrusive<DataTypeDateTime>(args.front().field().safeGet<String>())));
    }

    [[nodiscard]] std::string name() const override { return "DateTime"; }
};

/// Creates DateTime64 with specified scale and optional time zone.
class TypeFunctionDateTime64 : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throwParametricTypeFunctionNeedsValue("DateTime64", "scale");
        if (args.size() > 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function DateTime64");
        const UInt32 scale = fieldToScale(args[0].field(), name());
        if (args.size() == 1)
            return Value(DataTypePtr(make_intrusive<DataTypeDateTime64>(scale)));
        return Value(DataTypePtr(make_intrusive<DataTypeDateTime64>(scale, args[1].field().safeGet<String>())));
    }

    [[nodiscard]] std::string name() const override { return "DateTime64"; }
};

/// Creates Time64 with specified scale.
class TypeFunctionTime64 : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throwParametricTypeFunctionNeedsValue("Time64", "scale");
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function Time64");
        return Value(DataTypePtr(make_intrusive<DataTypeTime64>(fieldToScale(args.front().field(), name()))));
    }

    [[nodiscard]] std::string name() const override { return "Time64"; }
};

/// Extracts the scale of a DateTime64 / Time64, or DataTypeDateTime64::default_scale if the
/// argument has no scale (Date, Date32, DateTime, ...).
class TypeFunctionScaleOf : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function scaleOf");
        const DataTypePtr & type = args.front().type();
        if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(type.get()))
            return Value(Field(static_cast<UInt64>(dt64->getScale())));
        if (const auto * t64 = typeid_cast<const DataTypeTime64 *>(type.get()))
            return Value(Field(static_cast<UInt64>(t64->getScale())));
        return Value(Field(static_cast<UInt64>(DataTypeDateTime64::default_scale)));
    }

    [[nodiscard]] std::string name() const override { return "scaleOf"; }
};

/// Extracts the explicit time zone name of a DateTime / DateTime64 argument, or the empty
/// string when the argument carries no explicit time zone (Date, Date32, or a DateTime
/// whose time zone was not specified). Mirrors `extractTimeZoneNameFromFunctionArguments`
/// so that `(T : DateOrDateTime) -> DateTime(timezoneOf(T))` propagates the source time
/// zone exactly as the legacy `getReturnTypeImpl` did.
class TypeFunctionTimezoneOf : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function timezoneOf");
        const DataTypePtr & type = args.front().type();
        if (const auto * dt = typeid_cast<const DataTypeDateTime *>(type.get()))
            return Value(Field(dt->hasExplicitTimeZone() ? dt->getTimeZone().getTimeZone() : std::string()));
        if (const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(type.get()))
            return Value(Field(dt64->hasExplicitTimeZone() ? dt64->getTimeZone().getTimeZone() : std::string()));
        return Value(Field(std::string()));
    }

    [[nodiscard]] std::string name() const override { return "timezoneOf"; }
};

/// max(a, b) over UInt64 constants.
class TypeFunctionMax : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function max");
        const UInt64 a = args[0].field().safeGet<UInt64>();
        const UInt64 b = args[1].field().safeGet<UInt64>();
        return Value(Field(std::max(a, b)));
    }

    [[nodiscard]] std::string name() const override { return "max"; }
};

/// Resolve a const-string type name to a `DataType`. Used in signatures of
/// functions that take the result type as a string argument:
///   reinterpret(value, const t String) -> typeFromString(t)
///   JSONExtract(json, [...], const t String) -> typeFromString(t)
class TypeFunctionTypeFromString : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function typeFromString");

        const DataTypeFactory & factory = DataTypeFactory::instance();
        return Value(factory.get(args.front().field().safeGet<String>()));
    }

    [[nodiscard]] std::string name() const override { return "typeFromString"; }
};

/// `subcolumnTypeOf(T, const name)` — looks up the type of a named subcolumn
/// (or tuple element, or variant element, …) of `T`. Throws if `T` does not
/// expose a subcolumn with that name. Used by:
///   getSubcolumn(any, const name String) -> subcolumnTypeOf(any, name)
///   tupleElement(Tuple(...), const name String) -> subcolumnTypeOf(t, name)
///   variantElement(Variant(...), const name String) -> subcolumnTypeOf(v, name)
class TypeFunctionSubcolumnTypeOf : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function subcolumnTypeOf takes 2 arguments");
        const DataTypePtr & container = args[0].type();
        const String & name = args[1].field().safeGet<String>();
        return Value(container->getSubcolumnType(name));  // throws `ILLEGAL_COLUMN` if absent
    }

    [[nodiscard]] std::string name() const override { return "subcolumnTypeOf"; }
};

class TypeFunctionDifference : public ITypeFunction
{
private:
    /// Call polymorphic lambda with tag argument of concrete field type of src_type.
    template <typename F>
    void dispatchForSourceType(const IDataType & src_type, F && f) const
    {
        WhichDataType which(src_type);

        if (which.isUInt8())
            f(UInt8());
        else if (which.isUInt16())
            f(UInt16());
        else if (which.isUInt32())
            f(UInt32());
        else if (which.isUInt64())
            f(UInt64());
        else if (which.isInt8())
            f(Int8());
        else if (which.isInt16())
            f(Int16());
        else if (which.isInt32())
            f(Int32());
        else if (which.isInt64())
            f(Int64());
        else if (which.isFloat32())
            f(Float32());
        else if (which.isFloat64())
            f(Float64());
        else if (which.isDate())
            f(DataTypeDate::FieldType());
        else if (which.isDateTime())
            f(DataTypeDateTime::FieldType());
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Argument for function {} must have numeric type.", name());
    }

public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function difference");

        const DataTypePtr & type = args.front().type();

        DataTypePtr res;

        dispatchForSourceType(*type, [&res](auto value)
        {
            res = make_intrusive<DataTypeNumber<typename NumberTraits::ResultOfSubtraction<decltype(value), decltype(value)>::Type>>();
        });

        return Value(res);
    }

    [[nodiscard]] std::string name() const override { return "difference"; }
};

/// `additionMultiplicationResult(A, B)` — the result type of multiplying then summing values of
/// types `A` and `B`, i.e. `NumberTraits::ResultOfAdditionMultiplication<A, B>` evaluated at
/// runtime. Supports the native integer and floating types plus `BFloat16` (the set accepted by
/// `arrayDotProduct`); anything else raises a clean `ILLEGAL_TYPE_OF_ARGUMENT`.
class TypeFunctionAdditionMultiplicationResult : public ITypeFunction
{
private:
    template <typename F>
    static void dispatchNumeric(const IDataType & type, F && f)
    {
        WhichDataType which(type);
        if (which.isUInt8()) f(UInt8{});
        else if (which.isUInt16()) f(UInt16{});
        else if (which.isUInt32()) f(UInt32{});
        else if (which.isUInt64()) f(UInt64{});
        else if (which.isInt8()) f(Int8{});
        else if (which.isInt16()) f(Int16{});
        else if (which.isInt32()) f(Int32{});
        else if (which.isInt64()) f(Int64{});
        else if (which.isBFloat16()) f(BFloat16{});
        else if (which.isFloat32()) f(Float32{});
        else if (which.isFloat64()) f(Float64{});
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Type function additionMultiplicationResult only supports UInt8, UInt16, UInt32, UInt64, "
                "Int8, Int16, Int32, Int64, BFloat16, Float32, Float64, got {}", type.getName());
    }

public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Wrong number of arguments for type function additionMultiplicationResult");

        DataTypePtr res;
        dispatchNumeric(*args[0].type(), [&](auto left)
        {
            dispatchNumeric(*args[1].type(), [&](auto right)
            {
                using Result = typename NumberTraits::ResultOfAdditionMultiplication<decltype(left), decltype(right)>::Type;
                res = make_intrusive<DataTypeNumber<Result>>();
            });
        });
        return Value(res);
    }

    [[nodiscard]] std::string name() const override { return "additionMultiplicationResult"; }
};

/// `arraySumResult(T)` — the element type of `arraySum` / `arrayCumSum` /
/// `arrayCumSumNonNegative` over an array of `T`. Mirrors
/// `ArrayAggregateResultImpl<T, sum>` in `arrayAggregation.cpp`: native unsigned → `UInt64`,
/// native signed → `Int64`, big integers keep their width, floating (incl. `BFloat16`) → `Float64`,
/// `Decimal32`/`64`/`128` → `Decimal128`, `Decimal256` → `Decimal256` and `Decimal512` → `Decimal512`
/// (each at maximum precision, preserving the input scale). Anything else raises a clean `ILLEGAL_TYPE_OF_ARGUMENT`.
class TypeFunctionArraySumResult : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function arraySumResult");

        const DataTypePtr & type = args.front().type();
        WhichDataType which(type);

        DataTypePtr res;
        if (which.isNativeUInt())
            res = make_intrusive<DataTypeUInt64>();
        else if (which.isNativeInt())
            res = make_intrusive<DataTypeInt64>();
        else if (which.isUInt128())
            res = make_intrusive<DataTypeUInt128>();
        else if (which.isInt128())
            res = make_intrusive<DataTypeInt128>();
        else if (which.isUInt256())
            res = make_intrusive<DataTypeUInt256>();
        else if (which.isInt256())
            res = make_intrusive<DataTypeInt256>();
        else if (which.isUInt512())
            res = make_intrusive<DataTypeUInt512>();
        else if (which.isInt512())
            res = make_intrusive<DataTypeInt512>();
        else if (which.isFloat())
            res = make_intrusive<DataTypeFloat64>();
        else if (which.isDecimal512())
            res = make_intrusive<DataTypeDecimal<Decimal512>>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal512>), getDecimalScale(*type));
        else if (which.isDecimal256())
            res = make_intrusive<DataTypeDecimal<Decimal256>>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal256>), getDecimalScale(*type));
        else if (which.isDecimal())
            res = make_intrusive<DataTypeDecimal<Decimal128>>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal128>), getDecimalScale(*type));
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Type function arraySumResult does not support type {}", type->getName());

        return Value(res);
    }

    [[nodiscard]] std::string name() const override { return "arraySumResult"; }
};

/// `arrayDifferenceResult(T)` — the element type of `arrayDifference` over an array of `T`.
/// Mirrors `ArrayDifferenceImpl::getReturnType` in `arrayDifference.cpp`: the type widens to hold a
/// signed difference (`UInt8`/`Int8` → `Int16`, `UInt16`/`Int16`/`Date` → `Int32`,
/// `UInt32`/`UInt64`/`Int32`/`Int64`/`Date32`/`DateTime` → `Int64`, big integers → `Int128`/`Int256`/`Int512`),
/// native floating types → `Float64`, `Decimal` keeps its type, and `DateTime64` becomes a signed
/// `Decimal64` of the same precision and scale. Anything else raises `ILLEGAL_TYPE_OF_ARGUMENT`.
class TypeFunctionArrayDifferenceResult : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function arrayDifferenceResult");

        const DataTypePtr & type = args.front().type();
        WhichDataType which(type);

        DataTypePtr res;
        if (which.isUInt8() || which.isInt8())
            res = make_intrusive<DataTypeInt16>();
        else if (which.isUInt16() || which.isInt16() || which.isDate())
            res = make_intrusive<DataTypeInt32>();
        else if (which.isUInt32() || which.isUInt64() || which.isInt32() || which.isInt64() || which.isDate32() || which.isDateTime())
            res = make_intrusive<DataTypeInt64>();
        else if (which.isUInt128() || which.isInt128())
            res = make_intrusive<DataTypeInt128>();
        else if (which.isUInt256() || which.isInt256())
            res = make_intrusive<DataTypeInt256>();
        else if (which.isUInt512() || which.isInt512())
            res = make_intrusive<DataTypeInt512>();
        else if (which.isFloat32() || which.isFloat64())
            res = make_intrusive<DataTypeFloat64>();
        else if (which.isDecimal())
            res = type;
        else if (which.isDateTime64())
            res = make_intrusive<DataTypeDecimal<Decimal64>>(getDecimalPrecision(*type), getDecimalScale(*type));
        else
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Type function arrayDifferenceResult does not support type {}", type->getName());

        return Value(res);
    }

    [[nodiscard]] std::string name() const override { return "arrayDifferenceResult"; }
};

/// `rangeResult(A1, [A2], [A3])` — the result type of `range`. Mirrors `FunctionRange::getReturnTypeImpl`:
/// if any argument is `onlyNull` the whole result collapses to a scalar `Nullable(Nothing)`; otherwise
/// each argument is taken without its `Nullable` wrapper (an `IPv4` in either of the first two positions
/// counts as `UInt32`), and the element type is their least common supertype, so the result is
/// `Array(leastSupertype(...))`. The `Nullable` wrappers are stripped, not propagated, matching the
/// manual null handling in `range` (`useDefaultImplementationForNulls` is disabled there).
class TypeFunctionRangeResult : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty() || args.size() > 3)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function rangeResult");

        for (const Value & arg : args)
            if (arg.type()->onlyNull())
                return Value(makeNullable(make_intrusive<DataTypeNothing>()));

        DataTypes arg_types;
        arg_types.reserve(args.size());
        for (size_t i = 0; i < args.size(); ++i)
        {
            DataTypePtr type_no_nullable = removeNullable(args[i].type());
            if (i < 2 && WhichDataType(type_no_nullable).isIPv4())
                arg_types.emplace_back(make_intrusive<DataTypeUInt32>());
            else if (isInteger(type_no_nullable))
                arg_types.push_back(type_no_nullable);
            else
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Type function rangeResult does not support type {}", args[i].type()->getName());
        }

        return Value(make_intrusive<DataTypeArray>(getLeastSupertype(arg_types)));
    }

    [[nodiscard]] std::string name() const override { return "rangeResult"; }
};

/// `Decimal(precision, scale)` — builds a Decimal type from two const values, choosing
/// `Decimal32`/`64`/`128`/`256`/`512` by precision (exactly like `DataTypeFactory` for `Decimal(P, S)`).
/// Used by the `toDecimalNN` conversion signatures, where the precision is the fixed maximum for the
/// width (9 / 18 / 38 / 76 / 153) and the scale comes from the const scale argument, e.g.
/// `toDecimal64(Any, const S UInt8) -> Decimal(18, S)`.
class TypeFunctionDecimal : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        /// The scale comes from a const argument; on the types-only fallback its value is
        /// unavailable, so only the precision literal reaches us — report that cleanly.
        if (args.size() < 2)
            throwParametricTypeFunctionNeedsValue("Decimal", "scale");
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function Decimal");
        const UInt64 precision = applyVisitor(FieldVisitorConvertToNumber<UInt64>(), args[0].field());
        const UInt64 scale = applyVisitor(FieldVisitorConvertToNumber<UInt64>(), args[1].field());
        return Value(createDecimal<DataTypeDecimal>(precision, scale));
    }

    [[nodiscard]] std::string name() const override { return "Decimal"; }
};

/// `dateTimeFromScale(scale, [tz])` — the result type of `toDateTime` when the scale is given as a
/// const argument: `DateTime(tz)` when the scale is 0 and `DateTime64(scale, tz)` otherwise. This
/// mirrors the scale==0 collapse in `FunctionConvert` (a zero scale falls back to `DateTime`).
class TypeFunctionDateTimeFromScale : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throwParametricTypeFunctionNeedsValue("dateTimeFromScale", "scale");
        if (args.size() > 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function dateTimeFromScale");

        const UInt32 scale = fieldToScale(args[0].field(), name());
        if (args.size() == 2)
        {
            const String timezone = args[1].field().safeGet<String>();
            if (scale == 0)
                return Value(DataTypePtr(make_intrusive<DataTypeDateTime>(timezone)));
            return Value(DataTypePtr(make_intrusive<DataTypeDateTime64>(scale, timezone)));
        }
        if (scale == 0)
            return Value(DataTypePtr(make_intrusive<DataTypeDateTime>()));
        return Value(DataTypePtr(make_intrusive<DataTypeDateTime64>(scale)));
    }

    [[nodiscard]] std::string name() const override { return "dateTimeFromScale"; }
};

/// `timeFromScale(scale)` — the result type of `toTime` when the scale is given as a const argument:
/// `Time` when the scale is 0 and `Time64(scale)` otherwise. `Time`/`Time64` carry no time zone.
class TypeFunctionTimeFromScale : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throwParametricTypeFunctionNeedsValue("timeFromScale", "scale");
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function timeFromScale");

        const UInt32 scale = fieldToScale(args[0].field(), name());
        if (scale == 0)
            return Value(DataTypePtr(make_intrusive<DataTypeTime>()));
        return Value(DataTypePtr(make_intrusive<DataTypeTime64>(scale)));
    }

    [[nodiscard]] std::string name() const override { return "timeFromScale"; }
};

/// `sizeOfValueInMemory(T)` — the fixed in-memory size (in bytes) of a value of type T, as a UInt64
/// constant. Used by `reinterpretAsFixedString`, whose result is `FixedString(N)` with N equal to
/// the source value's memory size. The caller constrains T to a fixed-size contiguous type (via the
/// `UnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion` matcher), so the size is well defined.
class TypeFunctionSizeOfValueInMemory : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function sizeOfValueInMemory");
        return Value(Field(static_cast<UInt64>(args.front().type()->getSizeOfValueInMemory())));
    }

    [[nodiscard]] std::string name() const override { return "sizeOfValueInMemory"; }
};

/// If the type was already Nullable, return it as is.
class TypeFunctionNullable : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function Nullable");

        /// For `LowCardinality(T)` the only well-formed nullable shape is `LowCardinality(Nullable(T))`,
        /// since `Nullable(LowCardinality(...))` is not a valid SQL type. Mirror the convention used by
        /// hand-written `getReturnTypeImpl` in functions affected by `join_use_nulls`.
        return Value(makeNullableOrLowCardinalityNullable(args.front().type()));
    }

    [[nodiscard]] std::string name() const override { return "Nullable"; }
};

class TypeFunctionLowCardinality : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function LowCardinality");

        const DataTypePtr & type = args.front().type();
        if (type->lowCardinality())
            return Value(type);
        else
            return Value(DataTypePtr(make_intrusive<DataTypeLowCardinality>(type)));
    }

    [[nodiscard]] std::string name() const override { return "LowCardinality"; }
};

/// Extract the underlying dictionary type of a LowCardinality(T). Used by lowCardinalityKeys.
class TypeFunctionDictionaryTypeOf : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function dictionaryTypeOf");
        const auto * lc = typeid_cast<const DataTypeLowCardinality *>(args.front().type().get());
        if (!lc)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Type function dictionaryTypeOf expects a LowCardinality argument, got {}",
                args.front().type()->getName());
        return Value(lc->getDictionaryType());
    }

    [[nodiscard]] std::string name() const override { return "dictionaryTypeOf"; }
};


class TypeFunctionTuplesHaveSameSize : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() <= 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function tuplesHaveSameSize");

        std::optional<size_t> tuple_size;

        for (const auto & arg : args)
        {
            const DataTypePtr & type = arg.type();
            if (!isTuple(type))
                return Value(Field(UInt64(0)));

            const DataTypeTuple & tuple = typeid_cast<const DataTypeTuple &>(*type);
            if (!tuple_size)
                tuple_size = tuple.getElements().size();
            else if (*tuple_size != tuple.getElements().size())
                return Value(Field(UInt64(0)));
        }

        return Value(Field(UInt64(1)));
    }

    [[nodiscard]] std::string name() const override { return "tuplesHaveSameSize"; }
};


/// removeNullable(T) → unwraps an outer Nullable, leaving non-Nullable types unchanged.
/// Used by functions like coalesce that strip Nullable from intermediate arguments before
/// computing a common supertype.
class TypeFunctionRemoveNullable : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function removeNullable");

        return Value(removeNullable(args.front().type()));
    }

    [[nodiscard]] std::string name() const override { return "removeNullable"; }
};


/// `NULL` on the return-type side evaluates to `Nullable(Nothing)`, the type of
/// the SQL NULL constant. Lets signatures write `(NULL, Any) -> NULL` instead of
/// `(Nullable(Nothing), Any) -> Nullable(Nothing)`.
class TypeFunctionNull : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (!args.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function NULL takes no arguments");

        return Value(DataTypePtr(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>())));
    }

    [[nodiscard]] std::string name() const override { return "NULL"; }
};


/// Helpers used by the arithmetic-promotion type functions below.
/// Native number sizes are expressed in *bits* throughout (8, 16, 32, 64, 128, 256, 512).
namespace
{

    /// Bit-width of a native number type. Returns 0 for non-native-number types.
    size_t nativeNumberBits(const DataTypePtr & type)
    {
        WhichDataType w(type);
        if (w.isUInt8() || w.isInt8())   return 8;
        if (w.isUInt16() || w.isInt16()) return 16;
        if (w.isUInt32() || w.isInt32() || w.isFloat32()) return 32;
        if (w.isUInt64() || w.isInt64() || w.isFloat64()) return 64;
        if (w.isUInt128() || w.isInt128()) return 128;
        if (w.isUInt256() || w.isInt256()) return 256;
        if (w.isUInt512() || w.isInt512()) return 512;
        if (w.isBFloat16()) return 16;
        return 0;
    }

    /// Whether the type is a signed native number — for `is_signed` flag.
    /// (Floats are signed by nature.)
    bool nativeNumberIsSigned(const DataTypePtr & type)
    {
        WhichDataType w(type);
        return w.isInt() || w.isFloat() || w.isBFloat16();
    }

    /// Whether the type is a floating-point native number.
    bool nativeNumberIsFloating(const DataTypePtr & type)
    {
        WhichDataType w(type);
        return w.isFloat() || w.isBFloat16();
    }

    /// Whether the type is an integer (signed or unsigned, native or big).
    bool nativeNumberIsInteger(const DataTypePtr & type)
    {
        WhichDataType w(type);
        return w.isInt() || w.isUInt();
    }

    /// Build a native number type from (bits, is_signed, is_floating).
    /// Sizes are 8, 16, 32, 64, 128, 256, 512 — `Construct<is_signed, is_floating, bits/8>`
    /// from `NumberTraits.h` expressed in bits.
    DataTypePtr constructNativeNumber(size_t bits, bool is_signed, bool is_floating)
    {
        if (is_floating)
        {
            switch (bits)
            {
                case 8: case 16: return make_intrusive<DataTypeBFloat16>();
                case 32:         return make_intrusive<DataTypeFloat32>();
                case 64:         return make_intrusive<DataTypeFloat64>();
                default:
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Cannot construct a floating-point type of {} bit(s)", bits);
            }
        }
        if (is_signed)
        {
            switch (bits)
            {
                case 8:   return make_intrusive<DataTypeInt8>();
                case 16:  return make_intrusive<DataTypeInt16>();
                case 32:  return make_intrusive<DataTypeInt32>();
                case 64:  return make_intrusive<DataTypeInt64>();
                case 128: return make_intrusive<DataTypeInt128>();
                case 256: return make_intrusive<DataTypeInt256>();
                case 512: return make_intrusive<DataTypeInt512>();
                default:
                    throw Exception(ErrorCodes::LOGICAL_ERROR,
                        "Cannot construct a signed integer of {} bit(s)", bits);
            }
        }
        switch (bits)
        {
            case 8:   return make_intrusive<DataTypeUInt8>();
            case 16:  return make_intrusive<DataTypeUInt16>();
            case 32:  return make_intrusive<DataTypeUInt32>();
            case 64:  return make_intrusive<DataTypeUInt64>();
            case 128: return make_intrusive<DataTypeUInt128>();
            case 256: return make_intrusive<DataTypeUInt256>();
            case 512: return make_intrusive<DataTypeUInt512>();
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Cannot construct an unsigned integer of {} bit(s)", bits);
        }
    }

}


/// `nativeNumber(bits, signed_flag, floating_flag)` — the runtime analogue of
/// `NumberTraits::Construct<signed_flag, floating_flag, bits/8>::Type`. `bits` is
/// 8, 16, 32, 64, 128, 256, or 512 (floating only supports 8, 16, 32, 64 — 8 and 16
/// collapse to `BFloat16`). `signed_flag` and `floating_flag` are 0/1 integer literals.
/// Example: `nativeNumber(64, 1, 0)` → `Int64`.
class TypeFunctionNativeNumber : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 3)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Type function nativeNumber takes 3 arguments: (bits, signed, floating)");
        size_t bits = args[0].field().safeGet<UInt64>();
        bool is_signed = args[1].field().safeGet<UInt64>() != 0;
        bool is_floating = args[2].field().safeGet<UInt64>() != 0;
        return Value(constructNativeNumber(bits, is_signed, is_floating));
    }

    [[nodiscard]] std::string name() const override { return "nativeNumber"; }
};


/// `makeSigned(T)` — signed counterpart of a native number type. UInt8→Int8,
/// UInt16→Int16, …, UInt512→Int512. Signed integers and floats pass through.
class TypeFunctionMakeSigned : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function makeSigned takes 1 argument");
        const DataTypePtr & type = args.front().type();
        size_t bits = nativeNumberBits(type);
        if (!bits)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "makeSigned requires a native number type, got {}", type->getName());
        return Value(constructNativeNumber(bits, /*signed*/ true, nativeNumberIsFloating(type)));
    }

    [[nodiscard]] std::string name() const override { return "makeSigned"; }
};


/// `makeUnsigned(T)` — unsigned counterpart of a native integer type. Int8→UInt8,
/// …, Int512→UInt512. Unsigned integers pass through. Floating-point types are
/// rejected (no unsigned float makes sense).
class TypeFunctionMakeUnsigned : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function makeUnsigned takes 1 argument");
        const DataTypePtr & type = args.front().type();
        if (nativeNumberIsFloating(type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "makeUnsigned rejects floating-point type {}", type->getName());
        size_t bits = nativeNumberBits(type);
        if (!bits)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "makeUnsigned requires a native integer type, got {}", type->getName());
        return Value(constructNativeNumber(bits, /*signed*/ false, /*floating*/ false));
    }

    [[nodiscard]] std::string name() const override { return "makeUnsigned"; }
};


/// `nextLargerNativeBits(n)` — bit-wise analogue of `NumberTraits::nextSize`:
/// doubles `n` while it is below 64 bits, otherwise clamps. Used to widen the
/// result type for `plus`, `minus`, `multiply` to avoid overflow at the common
/// max(bits(A), bits(B)).
class TypeFunctionNextLargerNativeBits : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function nextLargerNativeBits takes 1 argument");
        UInt64 n = args[0].field().safeGet<UInt64>();
        if (n < 64)
            n *= 2;
        return Value(Field(n));
    }

    [[nodiscard]] std::string name() const override { return "nextLargerNativeBits"; }
};


/// `maxBits(T1, T2, ...)` — max bit-width across native-number arguments.
/// Non-native-number arguments contribute 0. Returns a `UInt64` Field.
class TypeFunctionMaxBits : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        UInt64 result = 0;
        for (const auto & arg : args)
            result = std::max<UInt64>(result, nativeNumberBits(arg.type()));
        return Value(Field(result));
    }

    [[nodiscard]] std::string name() const override { return "maxBits"; }
};


/// `maxSignedBits(T1, ...)` — max bit-width among inputs that are signed
/// integers/floats. Returns 0 if none are signed.
class TypeFunctionMaxSignedBits : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        UInt64 result = 0;
        for (const auto & arg : args)
            if (nativeNumberIsSigned(arg.type()))
                result = std::max<UInt64>(result, nativeNumberBits(arg.type()));
        return Value(Field(result));
    }

    [[nodiscard]] std::string name() const override { return "maxSignedBits"; }
};


/// `maxUnsignedBits(T1, ...)` — max bit-width among inputs that are unsigned
/// native integers. Returns 0 if none are unsigned.
class TypeFunctionMaxUnsignedBits : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        UInt64 result = 0;
        for (const auto & arg : args)
            if (!nativeNumberIsSigned(arg.type()) && nativeNumberIsInteger(arg.type()))
                result = std::max<UInt64>(result, nativeNumberBits(arg.type()));
        return Value(Field(result));
    }

    [[nodiscard]] std::string name() const override { return "maxUnsignedBits"; }
};


/// `maxIntegerBits(T1, ...)` — max bit-width among integer (signed or unsigned) arguments.
class TypeFunctionMaxIntegerBits : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        UInt64 result = 0;
        for (const auto & arg : args)
            if (nativeNumberIsInteger(arg.type()))
                result = std::max<UInt64>(result, nativeNumberBits(arg.type()));
        return Value(Field(result));
    }

    [[nodiscard]] std::string name() const override { return "maxIntegerBits"; }
};


/// `maxFloatingBits(T1, ...)` — max bit-width among floating-point arguments.
class TypeFunctionMaxFloatingBits : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        UInt64 result = 0;
        for (const auto & arg : args)
            if (nativeNumberIsFloating(arg.type()))
                result = std::max<UInt64>(result, nativeNumberBits(arg.type()));
        return Value(Field(result));
    }

    [[nodiscard]] std::string name() const override { return "maxFloatingBits"; }
};


/// `anySigned(T1, ...)` — `1` if any argument is a signed integer or a floating-point
/// type (which is signed by nature), otherwise `0`.
class TypeFunctionAnySigned : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        for (const auto & arg : args)
            if (nativeNumberIsSigned(arg.type()))
                return Value(Field(UInt64{1}));
        return Value(Field(UInt64{0}));
    }

    [[nodiscard]] std::string name() const override { return "anySigned"; }
};


/// `anyFloating(T1, ...)` — `1` if any argument is a floating-point type, otherwise `0`.
class TypeFunctionAnyFloating : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        for (const auto & arg : args)
            if (nativeNumberIsFloating(arg.type()))
                return Value(Field(UInt64{1}));
        return Value(Field(UInt64{0}));
    }

    [[nodiscard]] std::string name() const override { return "anyFloating"; }
};

/// `anyFloat64(T1, T2, ...)` — predicate type function that returns `1` if
/// any argument is `Float64` (native, not BFloat16), otherwise `0`. Used by
/// `greatCircleDistance` and friends to widen the result to `Float64`
/// whenever one of the coordinate inputs is `Float64`.
class TypeFunctionAnyFloat64 : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        for (const auto & arg : args)
            if (WhichDataType(arg.type()).isFloat64())
                return Value(Field(UInt64{1}));
        return Value(Field(UInt64{0}));
    }

    [[nodiscard]] std::string name() const override { return "anyFloat64"; }
};

/// `anyBool(T1, T2, ...)` — predicate type function that returns `1` if any
/// argument is the `Bool` custom-named UInt8 type, otherwise `0`. Mirrors
/// `isBool` (which matches the literal type name) — `Nullable(Bool)` does
/// *not* satisfy this predicate, matching the legacy `and`/`or`/`xor` rule
/// that only un-wrapped Bool inputs propagate to a Bool result.
class TypeFunctionAnyBool : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        for (const auto & arg : args)
            if (arg.type()->getName() == "Bool")
                return Value(Field(UInt64{1}));
        return Value(Field(UInt64{0}));
    }

    [[nodiscard]] std::string name() const override { return "anyBool"; }
};

/// `anyNullable(T1, T2, ...)` — predicate type function that returns `1` if
/// any argument is a `Nullable(...)` type, otherwise `0`.
class TypeFunctionAnyNullable : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        for (const auto & arg : args)
            if (arg.type()->isNullable())
                return Value(Field(UInt64{1}));
        return Value(Field(UInt64{0}));
    }

    [[nodiscard]] std::string name() const override { return "anyNullable"; }
};

/// `concatTuples(T1, T2, ...)` — concatenates the element lists of the given
/// Tuple types and returns a flat Tuple containing all elements in order.
/// Throws if any argument is not a Tuple. Names are preserved when *every*
/// input tuple is named (mixing named and unnamed loses the names, matching
/// the legacy `tupleConcat` behaviour which builds an unnamed result tuple).
class TypeFunctionConcatTuples : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        DataTypes flat_elems;
        Strings flat_names;
        bool all_named = !args.empty();
        for (const auto & arg : args)
        {
            const auto * tuple_type = typeid_cast<const DataTypeTuple *>(arg.type().get());
            if (!tuple_type)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "concatTuples requires Tuple(...), got {}", arg.type()->getName());

            const auto & elems = tuple_type->getElements();
            flat_elems.insert(flat_elems.end(), elems.begin(), elems.end());

            if (tuple_type->hasExplicitNames())
            {
                const auto & names = tuple_type->getElementNames();
                flat_names.insert(flat_names.end(), names.begin(), names.end());
            }
            else
                all_named = false;
        }

        if (all_named && !flat_names.empty())
            return Value(DataTypePtr(make_intrusive<DataTypeTuple>(flat_elems, flat_names)));
        return Value(DataTypePtr(make_intrusive<DataTypeTuple>(flat_elems)));
    }

    [[nodiscard]] std::string name() const override { return "concatTuples"; }
};

/// `makeNullableIfCanBe(T)` — wraps `T` in `Nullable` if `T->canBeInsideNullable()`,
/// otherwise returns `T` unchanged. Used by `arrayElementOrNull` to compute the
/// result type — the Or-Null variant wraps in Nullable only when the element type
/// permits it (Tuple-of-tuple chains, Map, etc. cannot be inside Nullable).
class TypeFunctionMakeNullableIfCanBe : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function makeNullableIfCanBe takes 1 argument");

        const DataTypePtr & type = args.front().type();
        if (type->canBeInsideNullable())
            return Value(makeNullable(type));
        return Value(type);
    }

    [[nodiscard]] std::string name() const override { return "makeNullableIfCanBe"; }
};

/// `mostSubtype(T1, T2, ...)` — finds the most specific common type. Used by
/// `arrayIntersect` to compute the result element type as the type that fits
/// in every input array. When one input is `Nothing` (i.e. `Array(Nothing)`
/// produced by `[]`), the result is `Nothing`, so `arrayIntersect([1], [])` keeps
/// returning `Array(Nothing)`. Otherwise inputs that share no common subtype
/// (e.g. `String` and `UInt8`) throw `NO_COMMON_TYPE`, as the legacy
/// `arrayIntersect` resolver does.
class TypeFunctionMostSubtype : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        DataTypes types;
        types.reserve(args.size());
        for (const auto & arg : args)
        {
            if (isNothing(arg.type()))
                return Value(DataTypePtr(make_intrusive<DataTypeNothing>()));
            types.emplace_back(arg.type());
        }
        return Value(getMostSubtype(types, /* throw_if_result_is_nothing */ true));
    }

    [[nodiscard]] std::string name() const override { return "mostSubtype"; }
};

/// `innermostArrayElement(T)` — for a (possibly nested) Array type, returns the
/// innermost (non-Array) element type. `Array(Array(Int32))` -> `Int32`,
/// `Array(Int32)` -> `Int32`. Throws if `T` is not an Array.
class TypeFunctionInnermostArrayElement : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function innermostArrayElement takes 1 argument");

        DataTypePtr current = args.front().type();
        const auto * array_type = typeid_cast<const DataTypeArray *>(current.get());
        if (!array_type)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "innermostArrayElement requires Array(...), got {}", current->getName());

        while (const auto * inner_array = typeid_cast<const DataTypeArray *>(current.get()))
            current = inner_array->getNestedType();
        return Value(current);
    }

    [[nodiscard]] std::string name() const override { return "innermostArrayElement"; }
};

/// `reverseTuple(T)` — flips the element order of a Tuple, preserving names if
/// the tuple is named. Used by `reverse` to compute the result type when the
/// input is a Tuple. Throws if the input is not a Tuple.
class TypeFunctionReverseTuple : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function reverseTuple takes 1 argument");

        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(args.front().type().get());
        if (!tuple_type)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "reverseTuple requires Tuple(...), got {}", args.front().type()->getName());

        const auto & elems = tuple_type->getElements();
        DataTypes reversed_elems(elems.rbegin(), elems.rend());

        if (tuple_type->hasExplicitNames())
        {
            const auto & names = tuple_type->getElementNames();
            Strings reversed_names(names.rbegin(), names.rend());
            return Value(DataTypePtr(make_intrusive<DataTypeTuple>(reversed_elems, reversed_names)));
        }

        return Value(DataTypePtr(make_intrusive<DataTypeTuple>(reversed_elems)));
    }

    [[nodiscard]] std::string name() const override { return "reverseTuple"; }
};


/// `isFloat32OrSmaller(T)` — `1` if `T` is a floating-point type at most 32 bits
/// wide (i.e. `BFloat16` or `Float32`), otherwise `0`. The `Float64`-promotion
/// rule used by `arrayDistance`, `arrayNorm`, and the cosine/Lp variants is
/// "return `Float32` when the common type is `BFloat16` or `Float32`, else
/// `Float64`" — this predicate is the obvious way to express that branch.
class TypeFunctionIsFloat32OrSmaller : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function isFloat32OrSmaller takes 1 argument");
        const DataTypePtr & type = args.front().type();
        WhichDataType w(type);
        const bool small_float = w.isBFloat16() || w.isFloat32();
        return Value(Field(UInt64{small_float ? 1u : 0u}));
    }

    [[nodiscard]] std::string name() const override { return "isFloat32OrSmaller"; }
};


/// `anyInteger(T1, ...)` — `1` if any argument is a native integer type, otherwise `0`.
class TypeFunctionAnyInteger : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        for (const auto & arg : args)
            if (nativeNumberIsInteger(arg.type()))
                return Value(Field(UInt64{1}));
        return Value(Field(UInt64{0}));
    }

    [[nodiscard]] std::string name() const override { return "anyInteger"; }
};


/// `selectIf(cond, then_value, else_value)` — picks `then_value` when `cond` is a
/// non-zero integer Field, otherwise `else_value`. Useful in arithmetic signatures
/// for cases like `ResultOfBit` where the result width is `64` bits when any operand
/// is floating-point and `maxBits(A, B)` otherwise:
///   `nativeNumber(selectIf(anyFloating(A, B), 64, maxBits(A, B)), anySigned(A, B), 0)`.
class TypeFunctionSelectIf : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 3)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function selectIf takes 3 arguments: (cond, then, else)");
        const UInt64 cond = args[0].field().safeGet<UInt64>();
        return cond ? args[1] : args[2];
    }

    [[nodiscard]] std::string name() const override { return "selectIf"; }
};

/// `lessOrEquals(a, b)`: `1` if the integer Field `a` is not greater than `b`, otherwise `0`.
/// Combined with `selectIf` to pick a result type from a captured size, e.g. for `bitCount` of `FixedString`.
class TypeFunctionLessOrEquals : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type function lessOrEquals takes 2 arguments");
        return Value(Field(static_cast<UInt64>(args[0].field().safeGet<UInt64>() <= args[1].field().safeGet<UInt64>())));
    }

    [[nodiscard]] std::string name() const override { return "lessOrEquals"; }
};


/// IntervalType('week') → DataTypeInterval(Kind::Week). Used by functions that take a
/// constant string naming an interval unit and return an Interval-typed value, such as
/// `toInterval(value, 'day')`.
class TypeFunctionIntervalType : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Wrong number of arguments for type function IntervalType");

        const String name = args.front().field().safeGet<String>();
        IntervalKind kind;
        if (!IntervalKind::tryParseString(Poco::toLower(name), kind))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'{}' doesn't look like an interval unit", name);

        return Value(DataTypePtr(make_intrusive<DataTypeInterval>(kind)));
    }

    [[nodiscard]] std::string name() const override { return "IntervalType"; }
};


/// `aggregateFunctionReturnType(T)` — unwraps a `DataTypeAggregateFunction` and
/// returns the type that the aggregator finalizes to (i.e. the type of
/// `finalizeAggregation(state)`). Throws if `T` is not an aggregate-function state.
class TypeFunctionAggregateFunctionReturnType : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Type function aggregateFunctionReturnType takes 1 argument");
        const auto * af = typeid_cast<const DataTypeAggregateFunction *>(args.front().type().get());
        if (!af)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "aggregateFunctionReturnType requires AggregateFunction(...), got {}",
                args.front().type()->getName());
        return Value(af->getReturnType());
    }

    [[nodiscard]] std::string name() const override { return "aggregateFunctionReturnType"; }
};


/// AggregateFunction('sum', UInt64) → DataTypeAggregateFunction wrapping the sum aggregator
/// over UInt64. Used by functions whose result is an aggregation state typed by both the
/// aggregator name (constant string) and the argument types of the aggregator.
class TypeFunctionAggregateFunctionType : public ITypeFunction
{
public:
    [[nodiscard]] Value apply(const Values & args) const override
    {
        if (args.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Type function AggregateFunction requires at least one argument (aggregator name)");

        const String agg_name = args.front().field().safeGet<String>();

        DataTypes arg_types;
        arg_types.reserve(args.size() - 1);
        for (size_t i = 1; i < args.size(); ++i)
            arg_types.emplace_back(args[i].type());

        Array params;
        AggregateFunctionProperties properties;
        AggregateFunctionPtr func
            = AggregateFunctionFactory::instance().get(agg_name, NullsAction::EMPTY, arg_types, params, properties);

        return Value(DataTypePtr(make_intrusive<DataTypeAggregateFunction>(std::move(func), std::move(arg_types), std::move(params))));
    }

    [[nodiscard]] std::string name() const override { return "AggregateFunction"; }
};


void registerTypeFunctions()
{
    auto & factory = TypeFunctionFactory::instance();

    factory.registerElement<TypeFunctionLeastSupertype>();
    factory.registerElement<TypeFunctionLeastSupertypeOrVariant>();
    factory.registerElement<TypeFunctionArray>();
    factory.registerElement<TypeFunctionTuple>();
    factory.registerElement<TypeFunctionNamedField>();
    factory.registerElement<TypeFunctionMap>();
    factory.registerElement<TypeFunctionFixedString>();
    factory.registerElement<TypeFunctionDateTime>();
    factory.registerElement<TypeFunctionDateTime64>();
    factory.registerElement<TypeFunctionTime64>();
    factory.registerElement<TypeFunctionScaleOf>();
    factory.registerElement<TypeFunctionTimezoneOf>();
    factory.registerElement<TypeFunctionMax>();
    factory.registerElement<TypeFunctionDifference>();
    factory.registerElement<TypeFunctionAdditionMultiplicationResult>();
    factory.registerElement<TypeFunctionArraySumResult>();
    factory.registerElement<TypeFunctionArrayDifferenceResult>();
    factory.registerElement<TypeFunctionRangeResult>();
    factory.registerElement<TypeFunctionDecimal>();
    factory.registerElement<TypeFunctionDateTimeFromScale>();
    factory.registerElement<TypeFunctionTimeFromScale>();
    factory.registerElement<TypeFunctionSizeOfValueInMemory>();
    factory.registerElement<TypeFunctionTypeFromString>();
    factory.registerElement<TypeFunctionSubcolumnTypeOf>();
    factory.registerElement<TypeFunctionNullable>();
    factory.registerElement<TypeFunctionLowCardinality>();
    factory.registerElement<TypeFunctionDictionaryTypeOf>();
    factory.registerElement<TypeFunctionIntervalType>();
    factory.registerElement<TypeFunctionAggregateFunctionType>();
    factory.registerElement<TypeFunctionAggregateFunctionReturnType>();
    factory.registerElement<TypeFunctionRemoveNullable>();
    factory.registerElement<TypeFunctionNull>();
    factory.registerElement<TypeFunctionNativeNumber>();
    factory.registerElement<TypeFunctionMakeSigned>();
    factory.registerElement<TypeFunctionMakeUnsigned>();
    factory.registerElement<TypeFunctionNextLargerNativeBits>();
    factory.registerElement<TypeFunctionMaxBits>();
    factory.registerElement<TypeFunctionMaxSignedBits>();
    factory.registerElement<TypeFunctionMaxUnsignedBits>();
    factory.registerElement<TypeFunctionMaxIntegerBits>();
    factory.registerElement<TypeFunctionMaxFloatingBits>();
    factory.registerElement<TypeFunctionAnySigned>();
    factory.registerElement<TypeFunctionAnyFloating>();
    factory.registerElement<TypeFunctionAnyFloat64>();
    factory.registerElement<TypeFunctionAnyBool>();
    factory.registerElement<TypeFunctionAnyNullable>();
    factory.registerElement<TypeFunctionReverseTuple>();
    factory.registerElement<TypeFunctionConcatTuples>();
    factory.registerElement<TypeFunctionInnermostArrayElement>();
    factory.registerElement<TypeFunctionMostSubtype>();
    factory.registerElement<TypeFunctionMakeNullableIfCanBe>();
    factory.registerElement<TypeFunctionAnyInteger>();
    factory.registerElement<TypeFunctionSelectIf>();
    factory.registerElement<TypeFunctionLessOrEquals>();
    factory.registerElement<TypeFunctionIsFloat32OrSmaller>();

    /// Predicates.
    factory.registerElement<TypeFunctionTuplesHaveSameSize>();
}

}
}
