#include <Functions/TensorLoop.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Functions/TensorArgument.h>
#include <Functions/TensorEngine.h>
#include <Functions/TensorModel.h>
#include <Functions/TensorOperators.h>
#include <Interpreters/Context.h>
#include <Interpreters/TensorWeightCache.h>
#include <Interpreters/castColumn.h>
#include <Common/CurrentThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <mutex>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

constexpr auto function_name = "tensorLoop";

using State = TensorLoop::State;

/// The graph with the constant tensors. The blocks of a query share it, so that the tensors are copied to the GPU once.
struct LoadedLoop
{
    TensorWeights weights;
    std::optional<TensorModel> model;
    /// Instead of the above, a model that stays in the memory of the GPU for the next queries.
    std::shared_ptr<const TensorModel> kept_model;

    const TensorModel & getModel() const { return kept_model ? *kept_model : *model; }
};

/// Of a captured tensor that can be a shared input.
TensorLayoutPtr tryGetConstantLayout(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape && !shape->hasUnknownSizes() ? std::make_shared<const TensorLayout>(shape->element_type, shape->sizes) : nullptr;
}

bool isArrayOfNumbers(const State & state)
{
    const auto * array = typeid_cast<const DataTypeArray *>(state.type.get());
    return array && WhichDataType(array->getNestedType()).isUInt32();
}

class FunctionTensorLoop final : public IFunctionBase, public ITensorEngineFunction, public std::enable_shared_from_this<FunctionTensorLoop>
{
public:
    FunctionTensorLoop(TensorOperations operations_, TensorLoop loop_, size_t num_arrays_, const ColumnsWithTypeAndName & arguments, DataTypePtr result_type_)
        : operations(std::move(operations_))
        , loop(std::move(loop_))
        , num_arrays(num_arrays_)
        , num_captured(arguments.size() - num_arrays - 1)
        , result_type(std::move(result_type_))
    {
        for (const auto & argument : arguments)
            argument_types.push_back(argument.type);
        for (size_t i = 0; i < num_captured; ++i)
        {
            const auto * constant = arguments[i].column ? typeid_cast<const ColumnConst *>(arguments[i].column.get()) : nullptr;
            constants.push_back(constant && tryGetConstantLayout(arguments[i].type) ? constant->getDataColumnPtr() : nullptr);
        }
        for (size_t i = 0; i < loop.states.size(); ++i)
            if (loop.states[i].isChanged() && isNeeded(i))
                collected.push_back(i);
        /// A graph has at least one output.
        if (collected.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A loop of tensors has no results");
    }

    String getName() const override { return function_name; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return result_type; }
    /// The result can be large and take long to compute.
    bool isSuitableForConstantFolding() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override;

    /// Without the operators that count the steps.
    String getGraphText() const override
    {
        TensorGraphText text;
        for (size_t i = 0; i < argument_types.size(); ++i)
            text.values.push_back(fmt::format("v{}", i));
        formatTensorOperations(operations, loop.element_type, text);
        return fmt::format("(graph (loop steps () (let* ({}) (next) (collect))))", text.bindings);
    }

    ColumnPtr compute(const ColumnsWithTypeAndName & arguments, size_t num_rows) const
    {
        if (num_rows == 0)
            return result_type->createColumn();

        const auto element_data_type = getElementDataType();
        ColumnsWithTypeAndName inputs;
        inputs.emplace_back(getNumberOfSteps(arguments, num_rows), make_intrusive<DataTypeUInt32>(), "steps");
        for (size_t i = 0; i < num_captured; ++i)
        {
            if (constants[i])
                continue;
            const auto & argument = arguments[i];
            if (isNativeNumber(argument.type))
                inputs.emplace_back(castColumn({materialize(argument.column), argument.type, argument.name}, element_data_type), element_data_type, argument.name);
            else
                inputs.emplace_back(materialize(argument.column), argument.type, argument.name);
        }

        for (size_t i : loop.used_arrays)
            inputs.emplace_back(getArray(arguments[num_captured + i]), argument_types[num_captured + i], "elements");
        if (!loop.used_arrays.empty())
        {
            const auto type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt32>());
            inputs.emplace_back(type->createColumn()->cloneResized(num_rows), type, "position");
        }

        const ColumnPtr accumulator = materialize(arguments.back().column);
        const auto * tuple = typeid_cast<const ColumnTuple *>(accumulator.get());
        if (!tuple || tuple->tupleSize() != loop.states.size())
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected column {} of the accumulator of function {}", accumulator->getName(), function_name);
        Columns initial;
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            const auto & state = loop.states[i];
            const auto & column = initial.emplace_back(materialize(tuple->getColumnPtr(i)));
            inputs.emplace_back(state.kind == State::Kind::Number ? addOffset(*column, -state.offset) : column, state.type, "accumulator");
        }

        DataTypes output_types;
        for (size_t i : collected)
        {
            const auto & state = loop.states[i];
            output_types.push_back(state.kind == State::Kind::Array ? state.type : make_intrusive<DataTypeArray>(state.type));
        }
        const auto outputs = runTensorModel(getModel(), inputs, 1, output_types, num_rows);

        Columns results = initial;
        for (size_t i = 0; i < collected.size(); ++i)
        {
            const auto & state = loop.states[collected[i]];
            results[collected[i]] = combine(state, *initial[collected[i]], assert_cast<const ColumnArray &>(*outputs[i]));
        }
        if (loop.result_state)
            return results[*loop.result_state];
        return ColumnTuple::create(std::move(results));
    }

private:
    bool isNeeded(size_t state) const { return !loop.result_state || *loop.result_state == state; }

    DataTypePtr getElementDataType() const
    {
        if (loop.element_type == TypeIndex::Float32)
            return make_intrusive<DataTypeFloat32>();
        return make_intrusive<DataTypeFloat64>();
    }

    static ColumnPtr materialize(const ColumnPtr & column)
    {
        return column->convertToFullColumnIfReplicated()->convertToFullColumnIfConst();
    }

    static ColumnPtr getArray(const ColumnWithTypeAndName & argument) { return materialize(argument.column); }

    static ColumnPtr addOffset(const IColumn & column, UInt32 offset)
    {
        auto result = ColumnUInt32::create();
        auto & data = result->getData();
        const auto & numbers = assert_cast<const ColumnUInt32 &>(column).getData();
        data.resize(numbers.size());
        for (size_t i = 0; i < numbers.size(); ++i)
            data[i] = numbers[i] + offset;
        return result;
    }

    ColumnPtr getNumberOfSteps(const ColumnsWithTypeAndName & arguments, size_t num_rows) const
    {
        auto result = ColumnUInt32::create(num_rows);
        auto & steps = result->getData();
        for (size_t i = 0; i < num_arrays; ++i)
        {
            const auto & argument = arguments[num_captured + i];
            const auto * constant = typeid_cast<const ColumnConst *>(argument.column.get());
            const ColumnPtr column = constant ? constant->getDataColumnPtr() : argument.column->convertToFullColumnIfReplicated();
            const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(column.get());
            const auto * array_column = fixed_array ? nullptr : &assert_cast<const ColumnArray &>(*column);
            for (size_t row = 0; row < num_rows; ++row)
            {
                const size_t size = fixed_array ? fixed_array->getArraySize() : array_column->getOffsets()[constant ? 0 : row]
                        - array_column->getOffsets()[constant ? -1 : static_cast<ssize_t>(row) - 1];
                if (size > std::numeric_limits<UInt32>::max())
                    throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array of {} elements in function arrayFold", size);
                if (i > 0 && steps[row] != size)
                    throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "The arrays passed to arrayFold must have equal size, got {} and {}", steps[row], size);
                steps[row] = static_cast<UInt32>(size);
            }
        }
        return result;
    }

    /// The final values of a state. `outputs` has, for every row, what the steps appended, or the values after every step.
    static ColumnPtr combine(const State & state, const IColumn & initial, const ColumnArray & outputs)
    {
        const auto & offsets = outputs.getOffsets();
        const size_t num_rows = offsets.size();
        if (state.kind != State::Kind::Array)
        {
            auto result = initial.cloneEmpty();
            result->reserve(num_rows);
            for (size_t row = 0; row < num_rows; ++row)
            {
                if (offsets[row] == offsets[static_cast<ssize_t>(row) - 1])
                    result->insertFrom(initial, row);
                else if (state.kind == State::Kind::Number)
                    assert_cast<ColumnUInt32 &>(*result).insertValue(
                        assert_cast<const ColumnUInt32 &>(outputs.getData()).getData()[offsets[row] - 1] + state.offset);
                else
                    result->insertFrom(outputs.getData(), offsets[row] - 1);
            }
            return result;
        }

        const auto & initial_array = assert_cast<const ColumnArray &>(initial);
        const auto & initial_offsets = initial_array.getOffsets();
        const ColumnPtr appended = isArrayOfNumbers(state) ? addOffset(outputs.getData(), state.offset) : outputs.getDataPtr();
        auto data = initial_array.getData().cloneEmpty();
        data->reserve(initial_array.getData().size() + appended->size());
        auto result_offsets = ColumnArray::ColumnOffsets::create();
        for (size_t row = 0; row < num_rows; ++row)
        {
            const ssize_t previous = static_cast<ssize_t>(row) - 1;
            data->insertRangeFrom(initial_array.getData(), initial_offsets[previous], initial_offsets[row] - initial_offsets[previous]);
            data->insertRangeFrom(*appended, offsets[previous], offsets[row] - offsets[previous]);
            result_offsets->insertValue(data->size());
        }
        return ColumnArray::create(std::move(data), std::move(result_offsets));
    }

    using LoadedLoopPtr = std::shared_ptr<const LoadedLoop>;

    /// On a GPU, the model stays with the largest tensor that a scalar subquery got from the cache, so that the next query does not copy
    /// the tensors to the GPU again. All other constants must be such tensors as well or small. `weights` are those of this query.
    static LoadedLoopPtr load(const String & graph, TensorWeights weights)
    {
        const auto create = [&]
        {
            auto result = std::make_unique<LoadedLoop>();
            result->weights = std::move(weights);
            result->model.emplace(function_name, graph, result->weights);
            return result;
        };

        /// On the CPU, a model has rearranged copies of the weights, which the size of the cache does not include.
        const auto query_context = CurrentThread::tryGetQueryContext();
        const auto cache = TensorEngine::uses_gpu && query_context ? query_context->getTensorWeightCache() : nullptr;
        if (!cache)
            return create();

        static constexpr size_t max_copied_bytes = 65536;
        TensorWeightsPtr owner;
        size_t owner_bytes = 0;
        /// The model holds the cached columns, so that no other column can have the address of one of them.
        String key = graph;
        VectorWithMemoryTracking<bool> is_cached;
        for (size_t i = 0; i < weights.weights.size(); ++i)
        {
            const auto & weight = weights.weights[i];
            auto scalar = cache->tryGetScalar(*weights.columns[i]);
            is_cached.push_back(scalar != nullptr);
            if (scalar)
            {
                key.append(reinterpret_cast<const char *>(&weight.data), sizeof(weight.data));
                if (weight.byte_len > owner_bytes)
                {
                    owner = std::move(scalar);
                    owner_bytes = weight.byte_len;
                }
            }
            else if (weight.byte_len <= max_copied_bytes)
                key.append(weight.data, weight.byte_len);
            else
                return create();
        }
        if (!owner)
            return create();

        /// The memory belongs to the server, like the tensors in the cache.
        ServerOwnedMemoryScope model_not_charged_to_the_query;
        auto & last = *owner->last_model;
        /// Released after the lock.
        std::shared_ptr<const TensorModel> previous;
        const std::lock_guard lock(last.mutex);
        if (!last.model || last.graph != key)
        {
            auto result = makeServerOwned<LoadedLoop>();
            result->weights.weights = weights.weights;
            for (size_t i = 0; i < weights.weights.size(); ++i)
            {
                auto & weight = result->weights.weights[i];
                if (is_cached[i])
                {
                    result->weights.columns.push_back(weights.columns[i]);
                    continue;
                }
                auto copy = ColumnUInt8::create();
                copy->getData().insert(weight.data, weight.data + weight.byte_len);
                weight.data = copy->getRawData().data();
                result->weights.columns.push_back(std::move(copy));
            }
            result->model.emplace(function_name, graph, result->weights);
            previous = std::exchange(last.model, std::shared_ptr<const TensorModel>(result, &*result->model));
            last.graph = key;
        }
        auto result = std::make_shared<LoadedLoop>();
        result->kept_model = last.model;
        return result;
    }

    const TensorModel & getModel() const
    {
        const std::lock_guard lock(mutex);
        if (loaded)
            return loaded->getModel();

        TensorWeights weights;
        const auto add_tensor = [&](const ColumnPtr & column, size_t index, const TensorLayoutPtr & layout)
        {
            const TensorArgument tensors(*column, layout);
            weights.weights.push_back({
                .element_type = layout->element_type, .data = tensors.data.data() + index * layout->value_bytes, .byte_len = layout->value_bytes});
            weights.columns.push_back(column);
        };

        const std::string_view element_type_name = loop.element_type == TypeIndex::Float32 ? "Float32" : "Float64";
        TensorGraphText text;
        text.declarations = "(per_row steps UInt32)";
        for (size_t i = 0; i < num_captured; ++i)
        {
            text.values.push_back(fmt::format("v{}", i));
            if (constants[i])
            {
                const auto layout = tryGetConstantLayout(argument_types[i]);
                text.declarations += fmt::format(
                    "(shared v{} {} ({}))", i, layout->element_type == TypeIndex::Int8 ? std::string_view("Int8") : element_type_name, fmt::join(layout->shape, " "));
                add_tensor(constants[i], 0, layout);
            }
            else
                text.declarations += fmt::format("(per_row v{} {})", i, element_type_name);
        }
        /// The arguments of the function that are not used by the operations.
        for (size_t i = 0; i < num_arrays + 1; ++i)
            text.values.emplace_back();

        /// The number of steps before the current one is the size of the state `position`.
        String states;
        for (size_t i : loop.used_arrays)
        {
            text.declarations += fmt::format("(per_row a{} UInt32)", i);
            text.bindings += fmt::format("(x{} (slice a{} 0 (size position 0) 1))", i, i);
        }
        if (!loop.used_arrays.empty())
        {
            text.declarations += "(per_row no_position UInt32)";
            text.bindings += fmt::format("(next_position (concat position x{} 0))", *loop.used_arrays.begin());
            states += "(position no_position)";
        }
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            const auto & state = loop.states[i];
            const bool has_numbers = state.kind == State::Kind::Number || isArrayOfNumbers(state);
            text.declarations += fmt::format("(per_row i{} {})", i, has_numbers ? std::string_view("UInt32") : element_type_name);
            states += fmt::format("(s{} i{})", i, i);
        }
        String next = loop.used_arrays.empty() ? "" : " next_position";
        formatTensorOperations(operations, loop.element_type, text);
        for (const auto & input : text.inputs)
        {
            if (input.constant)
            {
                add_tensor(input.constant->column, input.constant->index, input.constant->layout);
                continue;
            }
            auto indices = ColumnUInt32::create();
            indices->getData().insert(input.indices.begin(), input.indices.end());
            weights.weights.push_back({
                .element_type = TypeIndex::UInt32, .data = indices->getRawData().data(), .byte_len = indices->byteSize()});
            weights.columns.push_back(std::move(indices));
        }

        for (const auto & state : loop.states)
            next += " " + text.values.at(state.next);
        String outputs;
        for (size_t i : collected)
        {
            const auto & state = loop.states[i];
            if (state.kind == State::Kind::Array)
                outputs += " " + text.values.at(state.appended);
            else if (state.kind == State::Kind::Number)
                outputs += fmt::format(" (reshape {} 1)", text.values.at(state.next));
            else
                outputs += fmt::format(" (reshape {} 1 {})", text.values.at(state.next), fmt::join(tryGetTensorLayout(state.type)->shape, " "));
        }
        const String until = loop.until ? fmt::format("(until {})", text.values.at(*loop.until)) : "";
        const String graph = fmt::format(
            "(graph {} (loop steps ({}) (let* ({}) (next{}) {} (collect{}))))", text.declarations, states, text.bindings, next, until, outputs);
        LOG_TRACE(getLogger("TensorEngine"), "The graph of arrayFold: {}", graph);

        loaded = load(graph, std::move(weights));
        return loaded->getModel();
    }

    const TensorOperations operations;
    const TensorLoop loop;
    const size_t num_arrays;
    const size_t num_captured;
    const DataTypePtr result_type;
    DataTypes argument_types;
    /// The captured tensors that are the same in all rows, and null for the other captured values.
    Columns constants;
    /// The states that are outputs of the graph.
    VectorWithMemoryTracking<size_t> collected;

    mutable std::mutex mutex;
    mutable LoadedLoopPtr loaded;
};

class ExecutableFunctionTensorLoop final : public IExecutableFunction
{
public:
    explicit ExecutableFunctionTensorLoop(std::shared_ptr<const FunctionTensorLoop> function_) : function(std::move(function_)) { }

    String getName() const override { return function_name; }
    bool useDefaultImplementationForNulls() const override { return false; }
    /// The default implementation computes a row even for the header of a block, that is, while the query is being planned.
    bool useDefaultImplementationForConstants() const override { return false; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        return function->compute(arguments, input_rows_count);
    }

private:
    const std::shared_ptr<const FunctionTensorLoop> function;
};

ExecutableFunctionPtr FunctionTensorLoop::prepare(const ColumnsWithTypeAndName &) const
{
    return std::make_unique<ExecutableFunctionTensorLoop>(shared_from_this());
}

}

FunctionBasePtr createTensorLoopFunction(
    TensorOperations operations, TensorLoop loop, size_t num_arrays, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
{
    TensorEngine::checkVersion();
    return std::make_shared<FunctionTensorLoop>(std::move(operations), std::move(loop), num_arrays, arguments, result_type);
}

}

#endif
