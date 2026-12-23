#include <cstddef>
#include <memory>
#include <string>
#include <Columns/ColumnString.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsHashing.h>
#include <Functions/IFunction.h>
#include <Functions/icebergCommon.h>
#include <Interpreters/Context.h>
#include <Columns/ColumnsDateTime.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/Types.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeTime64.h>
#include <base/Decimal.h>
#include <base/arithmeticOverflow.h>
#include <base/types.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int BAD_ARGUMENTS;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

/// This function specification https://iceberg.apache.org/spec/#truncate-transform-details
class FunctionIcebergHash final : public IFunction
{

public:
    static inline const char * name = "icebergHash";

    explicit FunctionIcebergHash(ContextPtr)
    {
    }

    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionIcebergHash>(context_);
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 1;
    }

    [[nodiscard]] String getSignatureString() const override { return "(Any) -> Int32"; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        if (arguments.size() != 1)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of arguments for function icebergHash: expected 1 argument");
        auto context = Context::getGlobalContextInstance();

        const auto & column = arguments[0].column;
        const auto & type = arguments[0].type;

        auto result_column = ColumnInt32::create(input_rows_count);
        auto & result_data = result_column->getData();

        WhichDataType which(type);

        if ((which.isInteger() && !which.isNativeInteger()) || which.isDecimal256() || which.isDecimal512())
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                "Type `{}` is not supported by icebergHash: the Iceberg specification only defines hashing "
                "for `int` (32-bit), `long` (64-bit), and `decimal(P,S)` with P <= 38 "
                "(see https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements). "
                "Cast the value to a supported type (e.g. Int64 or Decimal128) if it fits.",
                type->getName());

        if (isBool(type) || which.isNativeInteger() || which.isDate32() || which.isDate())
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto value = column->getInt(i);
                result_data[i] = hashLong(value);
            }
        }
        else if (which.isFloat())
        {
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                auto value = column->getFloat64(i);
                result_data[i] = hashLong(doubleToLongBits(value));
            }
        }
        else if (which.isStringOrFixedString())
        {
            auto murmur_result = FunctionFactory::instance()
                                     .get("murmurHash3_32", context)
                                     ->build(arguments)
                                     ->execute(arguments, make_intrusive<DataTypeUInt32>(), input_rows_count, false);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                result_data[i] = static_cast<Int32>(murmur_result->getUInt(i));
            }
        }
        else if (which.isUUID())
        {
            // Function toUnderType: UUID => toUInt128 doesn't work for some reason so we need to use toUInt128 clickhouse implementation
            ColumnPtr intermediate_representation = FunctionFactory::instance()
                                                        .get("toUInt128", context)
                                                        ->build(arguments)
                                                        ->execute(arguments, make_intrusive<DataTypeUInt128>(), input_rows_count, false);
            const IColumn * wrapper_column = intermediate_representation.get();
            size_t idx_mask = ~size_t(0);
            if (const ColumnConst * const_column = checkAndGetColumn<ColumnConst>(intermediate_representation.get()))
            {
                wrapper_column = &const_column->getDataColumn();
                idx_mask = 0;
            }
            const ColumnVector<UInt128> & uuid_column = checkAndGetColumn<const ColumnVector<UInt128> &>(*wrapper_column);
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                UInt128 value = uuid_column.getData()[i & idx_mask];
                result_data[i] = hashUnderlyingIntBigEndian(value, /*reduce_two_complement*/ false);
            }
        }
        else if (which.isDateTime64())
        {
            const IColumn * wrapper_column = arguments[0].column.get();
            size_t idx_mask = ~size_t(0);
            if (const ColumnConst * const_column = checkAndGetColumn<ColumnConst>(arguments[0].column.get()))
            {
                wrapper_column = &const_column->getDataColumn();
                idx_mask = 0;
            }
            const auto & source_col = checkAndGetColumn<DataTypeDateTime64::ColumnType>(*wrapper_column);
            const ColumnDateTime64 * decimal_column = &source_col;
            chassert(decimal_column != nullptr);
            UInt32 scale = decimal_column->getScale();
            if ((scale != 6) && (scale != 9))
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unsupported scale for DateTime64 in IcebergHash function. Supports only microseconds and nanoseconds.");
            }
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                    DateTime64 value = decimal_column->getElement(i & idx_mask);
                    Int64 value_int = value.convertTo<Int64>();
                    if (scale == 9)
                        value_int = floorDivide(value_int, 1000);
                result_data[i] = hashLong(value_int);
            }
        }
        else if (which.isTime())
        {
            /// Iceberg time: hashLong(microsecsFromMidnight(v)).
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const Int64 seconds = column->getInt(i);
                Int64 microseconds = 0;
                if (common::mulOverflow(seconds, Int64(1'000'000), microseconds))
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Time value {} is out of range for Iceberg time hash (microseconds since midnight)",
                        seconds);
                result_data[i] = hashLong(microseconds);
            }
        }
        else if (which.isTime64())
        {
            /// Iceberg time has microsecond precision only (no time_ns).
            const IColumn * wrapper_column = arguments[0].column.get();
            size_t idx_mask = ~size_t(0);
            if (const ColumnConst * const_column = checkAndGetColumn<ColumnConst>(arguments[0].column.get()))
            {
                wrapper_column = &const_column->getDataColumn();
                idx_mask = 0;
            }
            const auto & source_col = checkAndGetColumn<ColumnTime64>(*wrapper_column);
            const UInt32 scale = source_col.getScale();
            if (scale > 6)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Unsupported scale for Time64 in icebergHash: Iceberg time is microsecond precision only (scale <= 6), got {}",
                    scale);
            }
            const Int64 multiplier = DataTypeTime64::getScaleMultiplier(6 - scale).value;
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                const Int64 ticks = source_col.getElement(i & idx_mask).convertTo<Int64>();
                Int64 microseconds = 0;
                if (common::mulOverflow(ticks, multiplier, microseconds))
                    throw Exception(
                        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                        "Time64 value {} is out of range for Iceberg time hash (microseconds since midnight)",
                        ticks);
                result_data[i] = hashLong(microseconds);
            }
        }
        else if (which.isDecimal())
        {
            const IColumn * wrapper_column = arguments[0].column.get();
            size_t idx_mask = ~size_t(0);
            if (const ColumnConst * const_column = checkAndGetColumn<ColumnConst>(arguments[0].column.get()))
            {
                wrapper_column = &const_column->getDataColumn();
                idx_mask = 0;
            }
            for (size_t i = 0; i < input_rows_count; ++i)
            {
                UInt128 value;
                if (which.isDecimal32())
                {
                    const ColumnDecimal<Decimal32> * decimal_column = typeid_cast<const ColumnDecimal<Decimal32> *>(wrapper_column);
                    value = decimal_column->getElement(i & idx_mask).value;
                }
                else if (which.isDecimal64())
                {
                    const ColumnDecimal<Decimal64> * decimal_column = typeid_cast<const ColumnDecimal<Decimal64> *>(wrapper_column);
                    value = decimal_column->getElement(i & idx_mask).value;
                }
                else if (which.isDecimal128())
                {
                    const ColumnDecimal<Decimal128> * decimal_column = typeid_cast<const ColumnDecimal<Decimal128> *>(wrapper_column);
                    value = decimal_column->getElement(i & idx_mask).value;
                }
                else
                {
                    throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Unsupported data type `{}` for icebergHash", type->getName());
                }
                result_data[i] = hashUnderlyingIntBigEndian(value, /*reduce_two_complement*/ true);
            }
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Unsupported data type `{}` for icebergHash", type->getName());
        }
        return result_column;
    }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// Disable default Variant implementation for compatibility.
    /// Hash values must remain stable, so we don't want the Variant adaptor to change hash computation.
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }

private:
    static Int32 hashLong(Int64 value)
    {
        std::array<char, 8> little_endian_representation{};
        for (char & i : little_endian_representation)
        {
            i = static_cast<unsigned char>(value & 0xFF);
            value >>= 8;
        }
        return MurmurHash3Impl32::apply(little_endian_representation.data(), 8);
    }

    static Int32 hashUnderlyingIntBigEndian(UInt128 value, bool reduce_two_complement)
    {
        std::array<char, 16> big_endian_representation{};
        size_t taken = 1;
        signed char prev = 0;
        for (size_t i = 0; i < 16; ++i)
        {
            signed char c = static_cast<signed char>(value & 0xFF);
            big_endian_representation[i] = c;
            value >>= 8;
            // Take minimum number of bytes to represent the value and sign bit
            if ((i == 0) || ((c != 0) && (c != -1)) || ((c & 0x80) != (prev & 0x80)))
            {
                taken = i + 1;
            }
            prev = c;
        }
        // Take all bytes
        if (!reduce_two_complement)
        {
            taken = 16;
        }
        std::reverse(big_endian_representation.begin(), big_endian_representation.begin() + taken);
        return MurmurHash3Impl32::apply(big_endian_representation.data(), taken);
    }

    static UInt64 doubleToLongBits(Float64 value)
    {
        if (std::isnan(value))
        {
            // Return a canonical NaN representation
            return 0x7ff8000000000000ULL;
        }

        // For other values, use a union to perform the bit-level conversion
        union
        {
            Float64 d;
            UInt64 bits;
        } converter{};

        converter.d = value;
        if (converter.bits == 0x8000000000000000ULL)
        {
            // Handle -0.0 case
            return 0x0000000000000000ULL;
        }
        return converter.bits;
    }
};

REGISTER_FUNCTION(IcebergHash)
{
    FunctionDocumentation::Description description = R"(Implements the logic of the iceberg [hashing transform](https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements))";
    FunctionDocumentation::Syntax syntax = "icebergHash(value)";
    FunctionDocumentation::Arguments arguments =
    {
        {"value", "Source value to take the hash of", {"Integer", "Bool", "Decimal", "Float*", "String", "FixedString", "UUID", "Date", "Time", "Time64", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a 32-bit Murmur3 hash, x86 variant, seeded with 0", {"Int32"}};
    FunctionDocumentation::Examples examples = {{"Example", "SELECT icebergHash(1.0 :: Float32)", "-142385009"}};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Hash;
    FunctionDocumentation::IntroducedIn introduced_in = {25, 5};
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionIcebergHash>(documentation);
}

class FunctionIcebergBucket final : public IFunction
{

public:
    static inline const char * name = "icebergBucket";

    explicit FunctionIcebergBucket(ContextPtr)
    {
    }

    static FunctionPtr create(ContextPtr context_)
    {
        return std::make_shared<FunctionIcebergBucket>(context_);
    }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] size_t getNumberOfArguments() const override
    {
        return 2;
    }

    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0}; }

    /// The bucket-count argument is constant, but that is already enforced by
    /// `getArgumentsThatAreAlwaysConstant` (and validated in `executeImpl`). Do not spell it as
    /// `const` here: when used as an Iceberg partition / sort-order transform, a non-constant
    /// argument should surface the dedicated `BAD_ARGUMENTS` "Invalid iceberg sort order" message
    /// from `parseTransformAndArgument`, not a generic `ILLEGAL_COLUMN` from the signature matcher;
    /// and return-type inference in `ChunkPartitioner` passes a placeholder (non-const) column here.
    [[nodiscard]] String getSignatureString() const override { return "(Any, Any) -> UInt32"; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & /* result_type */, size_t input_rows_count) const override
    {
        if (arguments.size() != 2)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of arguments for function icebergBucket: expected 2 arguments");
        auto value = (*arguments[0].column)[0].safeGet<Int64>();
        if (value <= 0 || value > std::numeric_limits<Int32>::max())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Function IcebergBucket accepts only positive bucket size which is suitable to Int32");

        auto context = Context::getGlobalContextInstance();

        auto iceberg_hash_arguments = {arguments[1]};
        auto iceberg_hash_func = FunctionFactory::instance().get("icebergHash", context)->build(iceberg_hash_arguments);
        auto iceberg_hash_result_type = iceberg_hash_func->getResultType();
        auto iceberg_hash_result = iceberg_hash_func->execute(iceberg_hash_arguments, iceberg_hash_result_type, input_rows_count, false);

        auto iceberg_hash_result_with_type = ColumnWithTypeAndName(iceberg_hash_result, make_intrusive<DataTypeInt32>(), "");
        auto max_int_with_type = ColumnWithTypeAndName(
            make_intrusive<DataTypeInt32>()->createColumnConst(input_rows_count, std::numeric_limits<Int32>::max()),
            make_intrusive<DataTypeInt32>(),
            "");
        auto bitand_result_type = make_intrusive<DataTypeInt32>();
        auto bitand_result = FunctionFactory::instance().get("bitAnd", context)->build({iceberg_hash_result_with_type, max_int_with_type})->execute({iceberg_hash_result_with_type, max_int_with_type}, bitand_result_type, input_rows_count, false);

        ColumnWithTypeAndName bitand_result_with_type(bitand_result, bitand_result_type, "");
        auto modulo_column = ColumnWithTypeAndName(
            make_intrusive<DataTypeUInt32>()->createColumnConst(input_rows_count, static_cast<UInt32>(value)),
            make_intrusive<DataTypeUInt32>(),
            "");
        ColumnsWithTypeAndName modulo_arguments = {bitand_result_with_type, modulo_column};
        auto modulo_func = FunctionFactory::instance().get("positiveModulo", context)->build(modulo_arguments);
        return modulo_func->execute(modulo_arguments, make_intrusive<DataTypeUInt32>(), input_rows_count, false);
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }

    /// Disable default Variant implementation for compatibility.
    /// Hash values must remain stable, so we don't want the Variant adaptor to change hash computation.
    [[nodiscard]] bool useDefaultImplementationForVariant() const override { return false; }
};

REGISTER_FUNCTION(IcebergBucket)
{
    FunctionDocumentation::Description description
        = R"(Implements logic for the [iceberg bucket transform](https://iceberg.apache.org/spec/#bucket-transform-details.))";
    FunctionDocumentation::Syntax syntax = "icebergBucket(N, value)";
    FunctionDocumentation::Arguments arguments =
    {
        {"N", "The number of buckets, modulo.", {"const (U)Int*"}},
        {"value", "The source value to transform.", {"(U)Int*", "Bool", "Decimal", "Float*", "String", "FixedString", "UUID", "Date", "Time", "Time64", "DateTime", "DateTime64"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a 32-bit hash of the source value.", {"Int32"}};
    FunctionDocumentation::Examples examples = {{"Example", "SELECT icebergBucket(5, 1.0 :: Float32)", "4"}};
    FunctionDocumentation::IntroducedIn introduced_in = {25, 5};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionIcebergBucket>(documentation);
}

}
