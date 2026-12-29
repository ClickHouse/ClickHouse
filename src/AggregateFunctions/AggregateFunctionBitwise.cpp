#include <cstring>
#include <memory>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionLookupTable8.h>
#include <AggregateFunctions/Helpers.h>
#include <AggregateFunctions/FactoryHelpers.h>

#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Common/TargetSpecific.h>
#include <base/extended_types.h>
#include <base/sanitizer_defs.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include "config.h"

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/IRBuilder.h>
#    include <DataTypes/Native.h>
#endif


namespace DB
{

struct Settings;

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
}

namespace
{

template <typename T>
struct AggregateFunctionGroupBitOrData
{
    T value = 0;
    static const char * name() { return "groupBitOr"; }
    /// Whether `update` with a value that the state already took leaves it unchanged.
    static constexpr bool ignores_repeated_values = true;
    void update(T x) { value |= x; }
    void ALWAYS_INLINE updateMasked(T x, T keep_mask) { value |= x & keep_mask; }

#if USE_EMBEDDED_COMPILER

    static void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * value_ptr)
    {
        auto type = toNativeType<T>(builder);
        builder.CreateStore(llvm::Constant::getNullValue(type), value_ptr)->setAlignment(llvm::Align(alignof(T)));
    }

    static llvm::Value* compileUpdate(llvm::IRBuilderBase & builder, llvm::Value * lhs, llvm::Value * rhs)
    {
        return builder.CreateOr(lhs, rhs);
    }

#endif
};

template <typename T>
struct AggregateFunctionGroupBitAndData
{
    T value = -1; /// Two's complement arithmetic, sign extension.
    static const char * name() { return "groupBitAnd"; }
    /// Whether `update` with a value that the state already took leaves it unchanged.
    static constexpr bool ignores_repeated_values = true;
    void update(T x) { value &= x; }
    void ALWAYS_INLINE updateMasked(T x, T keep_mask) { value &= x | ~keep_mask; }

#if USE_EMBEDDED_COMPILER

    static void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * value_ptr)
    {
        auto type = toNativeType<T>(builder);
        builder.CreateStore(llvm::Constant::getAllOnesValue(type), value_ptr)->setAlignment(llvm::Align(alignof(T)));
    }

    static llvm::Value* compileUpdate(llvm::IRBuilderBase & builder, llvm::Value * lhs, llvm::Value * rhs)
    {
        return builder.CreateAnd(lhs, rhs);
    }

#endif
};

template <typename T>
struct AggregateFunctionGroupBitXorData
{
    T value = 0;
    static const char * name() { return "groupBitXor"; }
    /// Whether `update` with a value that the state already took leaves it unchanged.
    static constexpr bool ignores_repeated_values = false;
    void update(T x) { value ^= x; }
    void ALWAYS_INLINE updateMasked(T x, T keep_mask) { value ^= x & keep_mask; }

#if USE_EMBEDDED_COMPILER

    static void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * value_ptr)
    {
        auto type = toNativeType<T>(builder);
        builder.CreateStore(llvm::Constant::getNullValue(type), value_ptr)->setAlignment(llvm::Align(alignof(T)));
    }

    static llvm::Value* compileUpdate(llvm::IRBuilderBase & builder, llvm::Value * lhs, llvm::Value * rhs)
    {
        return builder.CreateXor(lhs, rhs);
    }

#endif
};


/// Counts bitwise operation on numbers.
template <typename T, typename Data>
class AggregateFunctionBitwise final : public IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionBitwise<T, Data>>
{
private:
    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    static void NO_INLINE
    ), addManyImpl, MULTITARGET_FUNCTION_BODY((Data & data, const T * __restrict ptr, size_t row_begin, size_t row_end) /// NOLINT
    {
        /// Clang cannot vectorize the loop if the accumulator is not a local variable.
        Data local;
        for (size_t i = row_begin; i < row_end; ++i)
            local.update(ptr[i]);
        data.update(local.value);
    })
    )

    static void addMany(Data & data, const T * __restrict ptr, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyImpl_x86_64_v4(data, ptr, row_begin, row_end);
            return;
        }
#endif

        addManyImpl(data, ptr, row_begin, row_end);
    }

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <bool add_if_zero>
    static void NO_INLINE NO_SANITIZE_UNSIGNED_OVERFLOW
    ), addManyConditionalImpl, MULTITARGET_FUNCTION_BODY((Data & data, const T * __restrict ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end) /// NOLINT
    {
        /// The flag is applied as an arithmetic all-ones/all-zeros mask: unlike a branch or a
        /// ternary select, this form is if-converted and vectorized at the baseline instruction set.
        Data local;
        if constexpr (is_over_big_int<T>)
        {
            /// For wide integers only a mask built with memset is vectorized.
            for (size_t i = row_begin; i < row_end; ++i)
            {
                T keep_mask; /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - fully assigned by the memset below
                std::memset(&keep_mask, -static_cast<int>(!condition_map[i] == add_if_zero), sizeof(T));
                local.updateMasked(ptr[i], keep_mask);
            }
        }
        else
        {
            for (size_t i = row_begin; i < row_end; ++i)
            {
                T keep_mask = T(0) - T(!condition_map[i] == add_if_zero);
                local.updateMasked(ptr[i], keep_mask);
            }
        }
        data.update(local.value);
    })
    )

    template <bool add_if_zero>
    static void addManyConditional(Data & data, const T * __restrict ptr, const UInt8 * __restrict condition_map, size_t row_begin, size_t row_end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyConditionalImpl_x86_64_v4<add_if_zero>(data, ptr, condition_map, row_begin, row_end);
            return;
        }
#endif

        addManyConditionalImpl<add_if_zero>(data, ptr, condition_map, row_begin, row_end);
    }

public:
    explicit AggregateFunctionBitwise(const DataTypePtr & type)
        : IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionBitwise<T, Data>>({type}, {}, createResultType())
    {}

    [[nodiscard]] String getName() const override { return Data::name(); }

    static DataTypePtr createResultType()
    {
        return make_intrusive<DataTypeNumber<T>>();
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    [[nodiscard]] AggregateFunctionRowSelection getRowSelection() const override
    {
        if constexpr (Data::ignores_repeated_values)
            return {.kind = AggregateFunctionRowSelection::Kind::DistinctRows};
        else
            return {};
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        this->data(place).update(assert_cast<const ColumnVector<T> &>(*columns[0]).getData()[row_num]);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const auto & column = assert_cast<const ColumnVector<T> &>(*columns[0]);
        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            addManyConditional<false>(this->data(place), column.getData().data(), flags.data(), row_begin, row_end);
        }
        else
        {
            addMany(this->data(place), column.getData().data(), row_begin, row_end);
        }
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const auto & column = assert_cast<const ColumnVector<T> &>(*columns[0]);
        if (if_argument_pos >= 0)
        {
            /// Merging the two sets of flags into a temporary buffer vectorizes better
            /// than fusing both flags into the accumulation loop.
            const auto * if_flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
            const size_t span = row_end - row_begin;
            auto final_flags = std::make_unique_for_overwrite<UInt8[]>(span);
            for (size_t i = row_begin; i < row_end; ++i)
                final_flags[i - row_begin] = (!null_map[i]) & !!if_flags[i];

            addManyConditional<false>(this->data(place), column.getData().data() + row_begin, final_flags.get(), 0, span);
        }
        else
        {
            addManyConditional<true>(this->data(place), column.getData().data(), null_map, row_begin, row_end);
        }
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).update(this->data(rhs).value);
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(this->data(place).value, buf);
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        readBinaryLittleEndian(this->data(place).value, buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        assert_cast<ColumnVector<T> &>(to).getData().push_back(this->data(place).value);
    }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        auto return_type = this->getResultType();
        return canBeNativeType(*return_type);
    }

    void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        auto * value_ptr = aggregate_data_ptr;
        Data::compileCreate(builder, value_ptr);
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());

        auto * value_ptr = aggregate_data_ptr;
        auto * value = b.CreateLoad(return_type, value_ptr);
        value->setAlignment(llvm::Align(alignof(T)));

        auto * result_value = Data::compileUpdate(builder, value, arguments[0].value);

        b.CreateStore(result_value, value_ptr)->setAlignment(llvm::Align(alignof(T)));
    }

    void compileMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());

        auto * value_dst_ptr = aggregate_data_dst_ptr;
        auto * value_dst = b.CreateLoad(return_type, value_dst_ptr);
        value_dst->setAlignment(llvm::Align(alignof(T)));

        auto * value_src_ptr = aggregate_data_src_ptr;
        auto * value_src = b.CreateLoad(return_type, value_src_ptr);
        value_src->setAlignment(llvm::Align(alignof(T)));

        auto * result_value = Data::compileUpdate(builder, value_dst, value_src);

        b.CreateStore(result_value, value_dst_ptr)->setAlignment(llvm::Align(alignof(T)));
    }

    llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());
        auto * value_ptr = aggregate_data_ptr;

        auto * res = b.CreateLoad(return_type, value_ptr);
        res->setAlignment(llvm::Align(alignof(T)));
        return res;
    }

#endif

};


template <template <typename> class Data>
AggregateFunctionPtr createAggregateFunctionBitwise(const std::string & name, const DataTypes & argument_types, const Array & parameters, const Settings *)
{
    assertNoParameters(name, parameters);
    assertUnary(name, argument_types);

    if (!argument_types[0]->canBeUsedInBitOperations())
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The type {} of argument for aggregate function {} "
                        "is illegal, because it cannot be used in bitwise operations",
                        argument_types[0]->getName(), name);

    AggregateFunctionPtr res(createWithIntegerType<AggregateFunctionBitwise, Data>(*argument_types[0], argument_types[0]));

    if (!res)
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                        "Illegal type {} of argument for aggregate function {}", argument_types[0]->getName(), name);

    return res;
}

}

void registerAggregateFunctionsBitwise(AggregateFunctionFactory & factory);
void registerAggregateFunctionsBitwise(AggregateFunctionFactory & factory)
{
    FunctionDocumentation::Description description_or = R"(
Applies bitwise OR for series of numbers.
    )";
    FunctionDocumentation::Syntax syntax_or = R"(
groupBitOr(expr)
    )";
    FunctionDocumentation::Arguments arguments_or = {
        {"expr", "Expression of `(U)Int*` type.", {"(U)Int*"}}
    };
    FunctionDocumentation::Parameters parameters_or = {};
    FunctionDocumentation::ReturnedValue returned_value_or = {"Returns a value of `(U)Int*` type.", {"(U)Int*"}};
    FunctionDocumentation::Examples examples_or = {
    {
        "Bitwise OR example",
        R"(
CREATE TABLE t (num UInt32) ENGINE = Memory;
INSERT INTO t VALUES (44), (28), (13), (85);

-- Test data:
-- binary     decimal
-- 00101100 = 44
-- 00011100 = 28
-- 00001101 = 13
-- 01010101 = 85

SELECT groupBitOr(num) FROM t;
        )",
        R"(
125
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_or = {1, 1};
    FunctionDocumentation::Category category_or = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_or = {description_or, syntax_or, arguments_or, parameters_or, returned_value_or, examples_or, introduced_in_or, category_or};

    factory.registerFunction("groupBitOr", {createAggregateFunctionBitwise<AggregateFunctionGroupBitOrData>, documentation_or, {.variant_arguments_conversion = VariantArgumentsConversion::All, .ignores_identical_values = true}});

    FunctionDocumentation::Description description = R"(
Applies bitwise AND for series of numbers.
    )";
    FunctionDocumentation::Syntax syntax = R"(
groupBitAnd(expr)
    )";
    FunctionDocumentation::Arguments arguments = {
        {"expr", "Expression of `(U)Int*` type.", {"(U)Int*"}}
    };
    FunctionDocumentation::Parameters parameters = {};
    FunctionDocumentation::ReturnedValue returned_value = {"Returns a value of `(U)Int*` type.", {"(U)Int*"}};
    FunctionDocumentation::Examples examples = {
    {
        "Bitwise AND example",
        R"(
CREATE TABLE t (num UInt32) ENGINE = Memory;
INSERT INTO t VALUES (44), (28), (13), (85);

-- Test data:
-- binary     decimal
-- 00101100 = 44
-- 00011100 = 28
-- 00001101 = 13
-- 01010101 = 85

SELECT groupBitAnd(num) FROM t;
            )",
            R"(
4
            )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation = {description, syntax, arguments, parameters, returned_value, examples, introduced_in, category};

    factory.registerFunction("groupBitAnd", {createAggregateFunctionBitwise<AggregateFunctionGroupBitAndData>, documentation, {.variant_arguments_conversion = VariantArgumentsConversion::All, .ignores_identical_values = true}});

    FunctionDocumentation::Description description_xor = R"(
Applies bitwise XOR for series of numbers.
    )";
    FunctionDocumentation::Syntax syntax_xor = R"(
groupBitXor(expr)
    )";
    FunctionDocumentation::Arguments arguments_xor = {
        {"expr", "Expression of `(U)Int*` type.", {"(U)Int*"}}
    };
    FunctionDocumentation::Parameters parameters_xor = {};
    FunctionDocumentation::ReturnedValue returned_value_xor = {"Returns a value of `(U)Int*` type.", {"(U)Int*"}};
    FunctionDocumentation::Examples examples_xor = {
    {
        "Bitwise XOR example",
        R"(
CREATE TABLE t (num UInt32) ENGINE = Memory;
INSERT INTO t VALUES (44), (28), (13), (85);

-- Test data:
-- binary     decimal
-- 00101100 = 44
-- 00011100 = 28
-- 00001101 = 13
-- 01010101 = 85

SELECT groupBitXor(num) FROM t;
        )",
        R"(
104
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in_xor = {1, 1};
    FunctionDocumentation::Category category_xor = FunctionDocumentation::Category::AggregateFunction;
    FunctionDocumentation documentation_xor = {description_xor, syntax_xor, arguments_xor, parameters_xor, returned_value_xor, examples_xor, introduced_in_xor, category_xor};

    factory.registerFunction("groupBitXor", {createAggregateFunctionBitwise<AggregateFunctionGroupBitXorData>, documentation_xor, {.variant_arguments_conversion = VariantArgumentsConversion::All}});

    /// Aliases for compatibility with MySQL.
    factory.registerAlias("BIT_OR", "groupBitOr", AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("BIT_AND", "groupBitAnd", AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("BIT_XOR", "groupBitXor", AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("bitwise_or_agg", "groupBitOr", AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("bitwise_and_agg", "groupBitAnd", AggregateFunctionFactory::Case::Insensitive);
    factory.registerAlias("bitwise_xor_agg", "groupBitXor", AggregateFunctionFactory::Case::Insensitive);
}

}
