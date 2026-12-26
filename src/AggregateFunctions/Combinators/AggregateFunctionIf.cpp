#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionIf.h>
#include <AggregateFunctions/Combinators/AggregateFunctionNull.h>

#include <Common/InlinedVectorWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeTuple.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

class AggregateFunctionCombinatorIf final : public IAggregateFunctionCombinator
{
public:
    [[nodiscard]] String getName() const override { return "If"; }

    [[nodiscard]] VariantArgumentsOfNestedFunction getVariantArgumentsOfNestedFunction() const override { return VariantArgumentsOfNestedFunction::Forwarded; }

    [[nodiscard]] DataTypes transformArguments(const DataTypes & arguments) const override
    {
        if (arguments.empty())
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Incorrect number of arguments for aggregate function with {} suffix", getName());

        /** The last argument is the condition, and saying only that its type is illegal helps nobody: the
          * most common way to get here is forgetting the condition altogether - `sumIf(x)` - where the
          * argument being blamed is a perfectly good argument of `sum`. Name what the argument is for and
          * what it has to be.
          */
        if (!isUInt8(removeNullable(arguments.back())) && !arguments.back()->onlyNull())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                            "Illegal type {} of the last argument of an aggregate function with the {} "
                            "suffix: the last argument is the condition and must be UInt8. If the condition "
                            "is missing, it goes after the arguments of the aggregate function",
                            arguments.back()->getName(), getName());

        return DataTypes(arguments.begin(), std::prev(arguments.end()));
    }

    [[nodiscard]] AggregateFunctionPtr transformAggregateFunction(
        const AggregateFunctionPtr & nested_function,
        const AggregateFunctionProperties &,
        const DataTypes & arguments,
        const Array & params) const override
    {
        return std::make_shared<AggregateFunctionIf>(nested_function, arguments, params);
    }
};


/** There are two cases: for single argument and variadic.
  * Code for single argument is much more efficient.
  */
template <bool result_is_nullable, bool serialize_flag>
class AggregateFunctionIfNullUnary final
    : public AggregateFunctionNullBase<result_is_nullable, serialize_flag,
        AggregateFunctionIfNullUnary<result_is_nullable, serialize_flag>>
{
private:
    size_t num_arguments;
    bool filter_is_nullable = false;
    bool filter_is_only_null = false;

    /// The name of the nested function, including combinators (i.e. *If)
    ///
    /// getName() from the nested_function cannot be used because in case of *If combinator
    /// with Nullable argument nested_function will point to the function without combinator.
    /// (I.e. sumIf(Nullable, 1) -> sum()), and distributed query processing will fail.
    ///
    /// And nested_function cannot point to the function with *If since
    /// due to optimization in the add() which pass only one column with the result,
    /// and so AggregateFunctionIf::add() cannot be called this way
    /// (it write to the last argument -- num_arguments-1).
    ///
    /// And to avoid extra level of indirection, the name of function is cached:
    ///
    ///     AggregateFunctionIfNullUnary::add -> [ AggregateFunctionIf::add -> ] AggregateFunctionSum::add
    String name;

    using Base = AggregateFunctionNullBase<result_is_nullable, serialize_flag,
        AggregateFunctionIfNullUnary<result_is_nullable, serialize_flag>>;

    bool singleFilter(const IColumn ** columns, size_t row_num) const
    {
        const IColumn * filter_column = columns[num_arguments - 1];

        if (filter_is_nullable)
        {
            const ColumnNullable * nullable_column = assert_cast<const ColumnNullable *>(filter_column);
            filter_column = nullable_column->getNestedColumnPtr().get();

            return assert_cast<const ColumnUInt8 &>(*filter_column).getData()[row_num] && !nullable_column->isNullAt(row_num);
        }

        return assert_cast<const ColumnUInt8 &>(*filter_column).getData()[row_num];
    }

public:
    [[nodiscard]] String getName() const override
    {
        return name;
    }

    AggregateFunctionIfNullUnary(const String & name_, AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : Base(std::move(nested_function_), arguments, params)
        , num_arguments(arguments.size())
        , name(name_)
    {
        if (num_arguments == 0)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Aggregate function {} require at least one argument", getName());

        filter_is_nullable = arguments[num_arguments - 1]->isNullable();
        filter_is_only_null = arguments[num_arguments - 1]->onlyNull();
    }

    template <bool track_input>
    void addImpl(AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena, UInt8 & has_input) const
    {
        if (filter_is_only_null)
            return;

        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const IColumn * nested_column = &column->getNestedColumn();
        if (!column->isNullAt(row_num) && singleFilter(columns, row_num))
        {
            this->setFlag(place);
            if constexpr (track_input)
                this->nested_function->addWithInputPresence(this->nestedPlace(place), &nested_column, row_num, arena, has_input);
            else
                this->nested_function->add(this->nestedPlace(place), &nested_column, row_num, arena);
        }
    }

    void add(AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        UInt8 has_input = 0;
        addImpl<false>(place, columns, row_num, arena, has_input);
    }

    void addWithInputPresence(
        AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena, UInt8 & has_input) const override
    {
        addImpl<true>(place, columns, row_num, arena, has_input);
    }

    void addManyDefaults(AggregateDataPtr __restrict place, const IColumn ** columns, size_t length, Arena * arena) const override
    {
        if (filter_is_only_null)
            return;

        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const IColumn * nested_column = &column->getNestedColumn();
        if (!column->isNullAt(0) && singleFilter(columns, 0))
        {
            this->setFlag(place);
            this->nested_function->addManyDefaults(this->nestedPlace(place), &nested_column, length, arena);
        }
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena * arena,
        ssize_t) const override
    {
        if (filter_is_only_null)
            return;

        const ColumnNullable * column = assert_cast<const ColumnNullable *>(columns[0]);
        const UInt8 * null_map = column->getNullMapRawDataOrZeros();
        const IColumn * columns_param[] = {&column->getNestedColumn()};

        const IColumn * filter_column = columns[num_arguments - 1];

        const UInt8 * filter_values = nullptr;
        const UInt8 * filter_null_map = nullptr;

        if (filter_is_nullable)
        {
            const ColumnNullable * nullable_column = assert_cast<const ColumnNullable *>(filter_column);
            filter_column = nullable_column->getNestedColumnPtr().get();
            /// nullptr if the filter has no null map, which means it has no NULLs.
            if (auto map = nullable_column->tryGetNullMapData())
                filter_null_map = map->data();
        }

        filter_values = assert_cast<const ColumnUInt8 *>(filter_column)->getData().data();

        if (!filter_null_map)
        {
            /// The nested function skips the rows that are NULL or fail the condition at position 1.
            const IColumn * columns_with_filter[] = {columns_param[0], filter_column};

            if (!column->hasNullMap())
            {
                /// No NULLs at all: take the same path as for non-`Nullable` arguments.
                if constexpr (result_is_nullable)
                {
                    if (!countBytesInFilter(filter_values, row_begin, row_end))
                        return;
                    this->setFlag(place);
                }
                this->nested_function->addBatchSinglePlace(
                    row_begin, row_end, this->nestedPlace(place), columns_with_filter, arena, 1);
                return;
            }

            if constexpr (result_is_nullable)
            {
                if (!countBytesInFilterWithNull(assert_cast<const ColumnUInt8 &>(*filter_column).getData(), null_map, row_begin, row_end))
                    return;
                this->setFlag(place);
            }
            this->nested_function->addBatchSinglePlaceNotNull(
                row_begin, row_end, this->nestedPlace(place), columns_with_filter, null_map, arena, 1);
            return;
        }

        /// Combine the 2 flag arrays so we can call a simplified version (one check vs 2)
        /// Note that now the null map will contain 0 if not null and not filtered, or 1 for null or filtered (or both)

        /// Default-init: the loop below fills [row_begin, row_end) and nothing reads the rest.
        auto final_nulls = std::make_unique_for_overwrite<UInt8[]>(row_end);

        for (size_t i = row_begin; i < row_end; ++i)
            final_nulls[i] = (!!null_map[i]) | (!filter_values[i]) | (!!filter_null_map[i]);

        if constexpr (result_is_nullable)
        {
            if (!memoryIsByte(final_nulls.get(), row_begin, row_end, 1))
                this->setFlag(place);
            else
                return; /// No work to do.
        }

        this->nested_function->addBatchSinglePlaceNotNull(
            row_begin,
            row_end,
            this->nestedPlace(place),
            columns_param,
            final_nulls.get(),
            arena,
            -1);
    }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        return canBeNativeType(*this->argument_types.back()) && this->nested_function->isCompilable();
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        const auto & nullable_type = arguments[0].type;
        const auto & nullable_value = arguments[0].value;

        auto * wrapped_value = b.CreateExtractValue(nullable_value, {0});
        auto * is_null_value = b.CreateExtractValue(nullable_value, {1});

        const auto & predicate_type = arguments.back().type;
        auto * predicate_value = arguments.back().value;
        auto * is_predicate_true = nativeBoolCast(b, predicate_type, predicate_value);

        auto * head = b.GetInsertBlock();

        auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
        auto * if_null = llvm::BasicBlock::Create(head->getContext(), "if_null", head->getParent());
        auto * if_not_null = llvm::BasicBlock::Create(head->getContext(), "if_not_null", head->getParent());

        b.CreateCondBr(b.CreateAnd(b.CreateNot(is_null_value), is_predicate_true), if_not_null, if_null);

        b.SetInsertPoint(if_null);
        b.CreateBr(join_block);

        b.SetInsertPoint(if_not_null);

        if constexpr (result_is_nullable)
            b.CreateStore(llvm::ConstantInt::get(b.getInt8Ty(), 1), aggregate_data_ptr);

        auto * aggregate_data_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, this->prefix_size);
        this->nested_function->compileAdd(b, aggregate_data_ptr_with_prefix_size_offset, { ValueWithType(wrapped_value, removeNullable(nullable_type)) });
        b.CreateBr(join_block);

        b.SetInsertPoint(join_block);
    }

#endif

};

template <bool result_is_nullable, bool serialize_flag>
class AggregateFunctionIfNullVariadic final : public AggregateFunctionNullBase<
                                                  result_is_nullable,
                                                  serialize_flag,
                                                  AggregateFunctionIfNullVariadic<result_is_nullable, serialize_flag>>
{
private:
    bool filter_is_only_null = false;

public:

    [[nodiscard]] String getName() const override
    {
        return Base::getName();
    }

    AggregateFunctionIfNullVariadic(AggregateFunctionPtr nested_function_, const DataTypes & arguments, const Array & params)
        : Base(std::move(nested_function_), arguments, params), number_of_arguments(arguments.size())
    {
        if (number_of_arguments == 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Single argument is passed to AggregateFunctionIfNullVariadic");

        if (number_of_arguments > MAX_ARGS)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Maximum number of arguments for aggregate function with Nullable types is {}", toString(MAX_ARGS));

        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            is_nullable[i] = arguments[i]->isNullable();
            if (is_nullable[i])
                ++num_nullable_arguments;
        }

        filter_is_only_null = arguments.back()->onlyNull();
    }

    static bool singleFilter(const IColumn ** columns, size_t row_num, size_t num_arguments)
    {
        return assert_cast<const ColumnUInt8 &>(*columns[num_arguments - 1]).getData()[row_num];
    }

    template <bool track_input>
    void addImpl(AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena, UInt8 & has_input) const
    {
        if (filter_is_only_null)
            return;

        /// This container stores the columns we really pass to the nested function.
        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);

        for (size_t i = 0; i < number_of_arguments; ++i)
        {
            if (is_nullable[i])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[i]);
                if (nullable_col.isNullAt(row_num))
                {
                    /// If at least one column has a null value in the current row,
                    /// we don't process this row.
                    return;
                }
                nested_columns[i] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[i] = columns[i];
        }

        if (singleFilter(nested_columns.data(), row_num, number_of_arguments))
        {
            this->setFlag(place);
            if constexpr (track_input)
                this->nested_function->addWithInputPresence(this->nestedPlace(place), nested_columns.data(), row_num, arena, has_input);
            else
                this->nested_function->add(this->nestedPlace(place), nested_columns.data(), row_num, arena);
        }
    }

    void add(AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena) const override
    {
        UInt8 has_input = 0;
        addImpl<false>(place, columns, row_num, arena, has_input);
    }

    void addWithInputPresence(
        AggregateDataPtr place, const IColumn ** columns, size_t row_num, Arena * arena, UInt8 & has_input) const override
    {
        addImpl<true>(place, columns, row_num, arena, has_input);
    }

    void addBatchSinglePlace(
        size_t row_begin, size_t row_end, AggregateDataPtr __restrict place, const IColumn ** columns, Arena * arena, ssize_t) const final
    {
        if (filter_is_only_null)
            return;

        if (num_nullable_arguments == 1)
        {
            InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);
            const UInt8 * null_map = nullptr;
            for (size_t arg = 0; arg < number_of_arguments; ++arg)
            {
                if (is_nullable[arg])
                {
                    const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[arg]);
                    null_map = nullable_col.getNullMapRawDataOrZeros();
                    nested_columns[arg] = &nullable_col.getNestedColumn();
                }
                else
                    nested_columns[arg] = columns[arg];
            }

            const auto & condition = assert_cast<const ColumnUInt8 &>(*nested_columns[number_of_arguments - 1]).getData();
            if (!countBytesInFilterWithNull(condition, null_map, row_begin, row_end))
                return;

            /// `nested_function` is the -If function, which applies the condition itself.
            this->setFlag(place);
            this->nested_function->addBatchSinglePlaceNotNull(
                row_begin, row_end, this->nestedPlace(place), nested_columns.data(), null_map, arena, -1);
            return;
        }

        /// Default-init: the loops below fill [row_begin, row_end) and nothing reads the rest.
        std::unique_ptr<UInt8[]> final_null_flags = std::make_unique_for_overwrite<UInt8[]>(row_end);
        const size_t filter_column_num = number_of_arguments - 1;

        if (is_nullable[filter_column_num])
        {
            const ColumnNullable * nullable_column = assert_cast<const ColumnNullable *>(columns[filter_column_num]);
            const IColumn & filter_column = nullable_column->getNestedColumn();
            const UInt8 * filter_null_map = nullable_column->getNullMapRawDataOrZeros();
            const UInt8 * filter_values = assert_cast<const ColumnUInt8 &>(filter_column).getData().data();

            for (size_t i = row_begin; i < row_end; i++)
            {
                final_null_flags[i] = (!!filter_null_map[i]) | !filter_values[i];
            }
        }
        else
        {
            const IColumn * filter_column = columns[filter_column_num];
            const UInt8 * filter_values = assert_cast<const ColumnUInt8 *>(filter_column)->getData().data();
            for (size_t i = row_begin; i < row_end; i++)
                final_null_flags[i] = !filter_values[i];
        }

        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);
        for (size_t arg = 0; arg < number_of_arguments; arg++)
        {
            if (is_nullable[arg])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[arg]);
                if (arg != filter_column_num)
                {
                    const UInt8 * col_null_map = nullable_col.getNullMapRawDataOrZeros();
                    for (size_t r = row_begin; r < row_end; r++)
                        final_null_flags[r] |= !!col_null_map[r];
                }
                nested_columns[arg] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[arg] = columns[arg];
        }

        bool at_least_one = !memoryIsByte(final_null_flags.get(), row_begin, row_end, 1);
        if (at_least_one)
        {
            this->setFlag(place);
            this->nested_function->addBatchSinglePlaceNotNull(
                row_begin, row_end, this->nestedPlace(place), nested_columns.data(), final_null_flags.get(), arena, -1);
        }
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena * arena,
        ssize_t) const final
    {
        if (filter_is_only_null)
            return;

        const size_t filter_column_num = number_of_arguments - 1;
        auto final_null_flags = std::make_unique_for_overwrite<UInt8[]>(row_end);
        std::copy(null_map + row_begin, null_map + row_end, final_null_flags.get() + row_begin);

        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);
        for (size_t arg = 0; arg < number_of_arguments; ++arg)
        {
            if (is_nullable[arg])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[arg]);
                if (auto col_null_map_data = nullable_col.tryGetNullMapData())
                {
                    const UInt8 * col_null_map = col_null_map_data->data();
                    for (size_t row = row_begin; row < row_end; ++row)
                        final_null_flags[row] |= col_null_map[row];
                }
                nested_columns[arg] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[arg] = columns[arg];
        }

        const UInt8 * filter_values = assert_cast<const ColumnUInt8 &>(*nested_columns[filter_column_num]).getData().data();
        for (size_t row = row_begin; row < row_end; ++row)
            final_null_flags[row] |= !filter_values[row];

        if (memoryIsByte(final_null_flags.get(), row_begin, row_end, 1))
            return;

        this->setFlag(place);
        this->nested_function->addBatchSinglePlaceNotNull(
            row_begin, row_end, this->nestedPlace(place), nested_columns.data(), final_null_flags.get(), arena, -1);
    }

    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t) const final
    {
        addBatchImpl<false>(row_begin, row_end, places, place_offset, columns, arena);
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t) const final
    {
        addBatchImpl<true>(row_begin, row_end, places, place_offset, columns, arena);
    }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        return canBeNativeType(*this->argument_types.back()) && this->nested_function->isCompilable();
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        size_t arguments_size = arguments.size();

        ValuesWithType wrapped_arguments;
        wrapped_arguments.reserve(arguments_size);

        VectorWithMemoryTracking<llvm::Value * > is_null_values;

        for (size_t i = 0; i < arguments_size; ++i)
        {
            const auto & argument_value = arguments[i].value;
            const auto & argument_type = arguments[i].type;

            if (is_nullable[i])
            {
                auto * wrapped_value = b.CreateExtractValue(argument_value, {0});
                is_null_values.emplace_back(b.CreateExtractValue(argument_value, {1}));
                wrapped_arguments.emplace_back(wrapped_value, removeNullable(argument_type));
            }
            else
            {
                wrapped_arguments.emplace_back(argument_value, argument_type);
            }
        }

        auto * head = b.GetInsertBlock();

        auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
        auto * join_block_after_null_checks = llvm::BasicBlock::Create(head->getContext(), "join_block_after_null_checks", head->getParent());

        auto * values_have_null_ptr = b.CreateAlloca(b.getInt1Ty());
        b.CreateStore(b.getInt1(false), values_have_null_ptr);

        for (auto * is_null_value : is_null_values)
        {
            auto * values_have_null = b.CreateLoad(b.getInt1Ty(), values_have_null_ptr);
            b.CreateStore(b.CreateOr(values_have_null, is_null_value), values_have_null_ptr);
        }

        b.CreateCondBr(b.CreateLoad(b.getInt1Ty(), values_have_null_ptr), join_block, join_block_after_null_checks);

        b.SetInsertPoint(join_block_after_null_checks);

        const auto & predicate_type = arguments.back().type;
        auto * predicate_value = arguments.back().value;
        auto * is_predicate_true = nativeBoolCast(b, predicate_type, predicate_value);

        auto * if_true = llvm::BasicBlock::Create(head->getContext(), "if_true", head->getParent());
        auto * if_false = llvm::BasicBlock::Create(head->getContext(), "if_false", head->getParent());

        b.CreateCondBr(is_predicate_true, if_true, if_false);

        b.SetInsertPoint(if_false);
        b.CreateBr(join_block);

        b.SetInsertPoint(if_true);

        if constexpr (result_is_nullable)
            b.CreateStore(llvm::ConstantInt::get(b.getInt8Ty(), 1), aggregate_data_ptr);

        auto * aggregate_data_ptr_with_prefix_size_offset = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, this->prefix_size);
        this->nested_function->compileAdd(b, aggregate_data_ptr_with_prefix_size_offset, wrapped_arguments);
        b.CreateBr(join_block);

        b.SetInsertPoint(join_block);
    }

#endif

private:
    using Base = AggregateFunctionNullBase<
        result_is_nullable,
        serialize_flag,
        AggregateFunctionIfNullVariadic<result_is_nullable, serialize_flag>>;

    /// The grouped counterpart of `addBatchSinglePlace`: fold the condition and the null maps of the
    /// arguments into one `UInt8` condition and pass the whole batch to the nested `-If`, which reads the
    /// condition from its last argument. Without this, `IAggregateFunctionHelper` calls `add` row by row.
    template <bool places_are_non_null>
    void addBatchImpl(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena) const
    {
        if (filter_is_only_null)
            return;

        const size_t filter_column_num = number_of_arguments - 1;

        /// Only [row_begin, row_end) is filled, and nothing reads the rest.
        auto condition_column = ColumnUInt8::create(row_end);
        auto & condition = condition_column->getData();

        if (is_nullable[filter_column_num])
        {
            const ColumnNullable & nullable_column = assert_cast<const ColumnNullable &>(*columns[filter_column_num]);
            const UInt8 * filter_null_map = nullable_column.getNullMapRawDataOrZeros();
            const UInt8 * filter_values = assert_cast<const ColumnUInt8 &>(nullable_column.getNestedColumn()).getData().data();
            for (size_t i = row_begin; i < row_end; ++i)
                condition[i] = !filter_null_map[i] && filter_values[i];
        }
        else
        {
            const UInt8 * filter_values = assert_cast<const ColumnUInt8 &>(*columns[filter_column_num]).getData().data();
            for (size_t i = row_begin; i < row_end; ++i)
                condition[i] = filter_values[i] != 0;
        }

        InlinedVectorWithMemoryTracking<const IColumn *, 5> nested_columns(number_of_arguments);
        for (size_t arg = 0; arg < filter_column_num; ++arg)
        {
            if (is_nullable[arg])
            {
                const ColumnNullable & nullable_col = assert_cast<const ColumnNullable &>(*columns[arg]);
                const UInt8 * col_null_map = nullable_col.getNullMapRawDataOrZeros();
                for (size_t i = row_begin; i < row_end; ++i)
                    condition[i] &= !col_null_map[i];
                nested_columns[arg] = &nullable_col.getNestedColumn();
            }
            else
                nested_columns[arg] = columns[arg];
        }
        nested_columns[filter_column_num] = condition_column.get();

        /// `add` sets the flag only for a row that reaches the nested function.
        if constexpr (result_is_nullable)
        {
            for (size_t i = row_begin; i < row_end; ++i)
                if (condition[i] && (places_are_non_null || places[i]))
                    this->setFlag(places[i] + place_offset);
        }

        /// `prefix_size` is 0 unless the result is nullable, matching `nestedPlace`.
        if constexpr (places_are_non_null)
            this->nested_function->addBatchWithNonNullPlaces(
                row_begin, row_end, places, place_offset + this->prefix_size, nested_columns.data(), arena, -1);
        else
            this->nested_function->addBatch(
                row_begin, row_end, places, place_offset + this->prefix_size, nested_columns.data(), arena, -1);
    }

    static constexpr size_t MAX_ARGS = 8;
    size_t number_of_arguments = 0;
    std::array<char, MAX_ARGS> is_nullable{};    /// Plain array is better than std::vector due to one indirection less.
    size_t num_nullable_arguments = 0;
};


AggregateFunctionPtr AggregateFunctionIf::getOwnNullAdapter(
    const AggregateFunctionPtr & nested_function, const DataTypes & arguments,
    const Array & params, const AggregateFunctionProperties & properties) const
{
    chassert(!arguments.empty());

    /// Nullability of the last argument (condition) does not affect the nullability of the result (NULL is processed as false).
    /// For other arguments it is as usual (at least one is NULL then the result is NULL if possible).
    bool return_type_is_nullable = !properties.returns_default_when_only_null && getResultType()->canBeInsideNullable()
        && std::any_of(arguments.begin(), arguments.end() - 1, [](const auto & element) { return element->isNullable(); });

    /// After `Nullable(Tuple)` was introduced, Tuple's `canBeInsideNullable` now returns
    /// true, which changed the If-combinator null adapter for Tuple-returning functions:
    ///   - single-arg (IfNullUnary): from `<false, false>` to `<true, true>` (flag byte added).
    ///   - multi-arg (IfNullVariadic): from `<false, false>` to `<true, true>` (flag byte added).
    /// The change below will make sure that the null adapter for Tuple remains `<false, false>` keeping backward compatibility.
    /// This can lead to some inconsistency because now for Tuple-returning aggregate functions we never
    /// serialize the flag byte. But the base variadic Null combinator (applied to multi-argument functions
    /// with at least one Nullable argument) always serializes the flag byte unconditionally.
    /// For example, `simpleLinearRegressionState` will write the flag byte but `simpleLinearRegressionIfState` will not.
    /// This inconsistency predates the introduction of `Nullable(Tuple)`.
    if (return_type_is_nullable && typeid_cast<const DataTypeTuple *>(getResultType().get()))
        return_type_is_nullable = false;

    bool need_to_serialize_flag = return_type_is_nullable || properties.returns_default_when_only_null;
    if (typeid_cast<const DataTypeCustomSimpleAggregateFunction *>(getResultType()->getCustomName()))
        return_type_is_nullable = false;

    if (arguments.size() <= 2 && arguments.front()->isNullable())
    {
        if (return_type_is_nullable)
        {
            return std::make_shared<AggregateFunctionIfNullUnary<true, true>>(nested_function->getName(), nested_func, arguments, params);
        }

        if (need_to_serialize_flag)
            return std::make_shared<AggregateFunctionIfNullUnary<false, true>>(nested_function->getName(), nested_func, arguments, params);
        return std::make_shared<AggregateFunctionIfNullUnary<false, false>>(nested_function->getName(), nested_func, arguments, params);
    }

    if (return_type_is_nullable)
    {
        return std::make_shared<AggregateFunctionIfNullVariadic<true, true>>(nested_function, arguments, params);
    }

    if (need_to_serialize_flag)
        return std::make_shared<AggregateFunctionIfNullVariadic<false, true>>(nested_function, arguments, params);
    return std::make_shared<AggregateFunctionIfNullVariadic<false, false>>(nested_function, arguments, params);
}

void registerAggregateFunctionCombinatorIf(AggregateFunctionCombinatorFactory & factory);
void registerAggregateFunctionCombinatorIf(AggregateFunctionCombinatorFactory & factory)
{
    factory.registerCombinator(std::make_shared<AggregateFunctionCombinatorIf>(), Documentation{
        .description = "Applied as a suffix to an aggregate function name (e.g. `sumIf`), it adds an extra `UInt8` condition argument; only rows for which the condition is non-zero are aggregated.",
        .syntax = "<aggregate_function>If",
        .related = {"Array", "Map"}});
}

}
