#include <Functions/TensorEngine.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/TensorModel.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TensorWeightCache.h>
#include <Common/CurrentThread.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <exception>
#include <memory>
#include <utility>

#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

using Shape = VectorWithMemoryTracking<UInt64>;

void checkError(std::string_view function_name, int32_t code, const te_error & error)
{
    TensorEngine::checkError(code, error, function_name, ErrorCodes::BAD_ARGUMENTS);
}

}

TensorModel::TensorModel(std::string_view function_name_, std::string_view graph, const TensorWeights & weights)
    : function_name(function_name_)
{
    te_error error;
    uint64_t count = 0;
    checkError(function_name, te_graph_shared_inputs(graph.data(), graph.size(), nullptr, 0, &count, &error), error);
    if (count != weights.weights.size())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The graph in function {} has {} shared inputs, but there are {} weights",
            function_name, count, weights.weights.size());

    VectorWithMemoryTracking<te_model_result> declared(count);
    if (count)
        checkError(function_name, te_graph_shared_inputs(graph.data(), graph.size(), declared.data(), count, &count, &error), error);

    VectorWithMemoryTracking<te_shared> shared;
    shared.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        const auto & weight = weights.weights[i];
        const auto & type = declared[i];
        /// The blocks of `Q8_0` are bytes in the query.
        const auto stored_type = type.encoding == TE_PLAIN ? TensorEngine::getElementType(type.dtype) : TypeIndex::UInt8;
        if (stored_type != weight.element_type)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The weight {} in function {} has elements of another type than the shared input of the graph",
                i, function_name);
        if (weight.byte_len != type.byte_len)
            throw Exception(
                ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "The weight {} in function {} has {} bytes, but the shape [{}] of the shared input of the graph needs {}",
                i, function_name, weight.byte_len, fmt::join(type.shape, type.shape + type.rank, ","), type.byte_len);
        shared.push_back({
            .descriptor = {.dtype = type.dtype, .encoding = type.encoding, .rank = type.rank, .shape = type.shape},
            .data = weight.data,
            .byte_len = weight.byte_len});
    }
    checkError(function_name, te_model_load(graph.data(), graph.size(), shared.data(), shared.size(), &model, &error), error);
}

TensorModel::~TensorModel()
{
    te_model_release(model);
    TensorEngine::updateGPUWeightBytes();
}

namespace
{

/// The types of the inputs and outputs. The weights can also be blocks of 8-bit numbers.
template <typename F>
void dispatchByElementType(TypeIndex element_type, F && f)
{
    switch (element_type)
    {
        case TypeIndex::Float32: return f(Float32{});
        case TypeIndex::Float64: return f(Float64{});
        case TypeIndex::UInt32: return f(UInt32{});
        case TypeIndex::Int8: return f(Int8{});
        case TypeIndex::Int16: return f(Int16{});
        case TypeIndex::Int32: return f(Int32{});
        case TypeIndex::Int64: return f(Int64{});
        case TypeIndex::UInt8: return f(UInt8{});
        case TypeIndex::UInt16: return f(UInt16{});
        case TypeIndex::UInt64: return f(UInt64{});
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements of a tensor: {}", element_type);
    }
}

/// The type of a tensor: a number inside of a `FixedArray` for every dimension of a known size, and an `Array` for the others.
struct TensorType
{
    TypeIndex element_type;
    /// `TE_UNKNOWN_DIM` for an `Array`.
    Shape shape;

    static TensorType of(const DataTypePtr & type)
    {
        Shape shape;
        DataTypePtr element = type;
        while (true)
        {
            if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element.get()))
            {
                shape.push_back(fixed_array->getArraySize());
                element = fixed_array->getNestedType();
            }
            else if (const auto * array = typeid_cast<const DataTypeArray *>(element.get()))
            {
                shape.push_back(TE_UNKNOWN_DIM);
                element = array->getNestedType();
            }
            else
                return {element->getTypeId(), std::move(shape)};
        }
    }

};

struct TensorDeleter
{
    void operator()(te_tensor * tensor) const { te_tensor_release(tensor); }
};
using TensorPtr = std::unique_ptr<te_tensor, TensorDeleter>;

/// Lets a query be cancelled between the steps of a loop.
class CancellationCheck
{
public:
    explicit CancellationCheck(std::string_view function_name_)
        : function_name(function_name_)
    {
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_status = query_context->getProcessListElementSafe();
    }

    /// Is called by Tensor Engine, so it must not throw.
    static int32_t isCancelled(void * context) noexcept
    {
        auto & self = *static_cast<CancellationCheck *>(context);
        try
        {
            /// Returns false if `timeout_overflow_mode` is `break`. A part of the result would be a wrong one.
            if (self.query_status && !self.query_status->checkTimeLimit())
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded in function {}", self.function_name);
            return 0;
        }
        catch (...)
        {
            self.exception = std::current_exception();
            return 1;
        }
    }

    void rethrowIfCancelled() const
    {
        if (exception)
            std::rethrow_exception(exception);
    }

private:
    const std::string_view function_name;
    QueryStatusPtr query_status;
    std::exception_ptr exception;
};

/// The tensors of an argument. The batches refer to the data of the column, where the elements of consecutive rows are adjacent.
class Input
{
public:
    Input(std::string_view function_name_, const ColumnWithTypeAndName & argument, size_t number_)
        : function_name(function_name_)
        , number(number_)
    {
        const IColumn * column = argument.column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
        {
            is_constant = true;
            column = &column_const->getDataColumn();
        }
        /// For example, a scalar subquery gives a `Nullable` number.
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column))
        {
            if (const auto null_map = column_nullable->tryGetNullMapData(); null_map && std::ranges::contains(*null_map, 1))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} of function {} is NULL", number, function_name);
            column = &column_nullable->getNestedColumn();
        }

        while (true)
        {
            if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(column))
            {
                levels.push_back({.size = fixed_array->getArraySize(), .array = nullptr});
                column = &fixed_array->getData();
            }
            else if (const auto * array = typeid_cast<const ColumnArray *>(column))
            {
                levels.push_back({.size = 0, .array = array});
                has_arrays = true;
                column = &array->getData();
            }
            else
                break;
        }
        dtype = TensorEngine::getDType(column->getDataType());
        element_bytes = column->sizeOfValueIfFixed();
        data = column->getRawData().data();
        shape.resize(levels.size());
    }

    /// The end of the range of rows, starting with `begin`, that have the same shape. The next `makeBatch` is for these rows.
    size_t findRangeEnd(size_t begin, size_t limit)
    {
        readShape(is_constant ? 0 : begin, shape);
        if (is_constant || !has_arrays)
            return limit;

        Shape next(levels.size());
        size_t end = begin + 1;
        for (; end < limit; ++end)
        {
            readShape(end, next);
            if (next != shape)
                break;
        }
        return end;
    }

    te_batch makeBatch(size_t begin, size_t end) const
    {
        const size_t first = is_constant ? 0 : begin;
        const size_t last = is_constant ? 1 : end;
        const size_t elements_begin = getElementsBefore(first);
        return {
            .descriptor = {.dtype = dtype, .encoding = TE_PLAIN, .rank = static_cast<uint32_t>(shape.size()), .shape = shape.data()},
            .data = data + elements_begin * element_bytes,
            .byte_len = (getElementsBefore(last) - elements_begin) * element_bytes,
            .rows = end - begin,
            .is_constant = is_constant,
            .cache_key = nullptr};
    }

private:
    /// A dimension.
    struct Level
    {
        /// Of a `FixedArray`.
        size_t size;
        /// Of an `Array`, otherwise null.
        const ColumnArray * array;
    };

    size_t getElementsBefore(size_t row) const
    {
        for (const auto & level : levels)
            row = level.array ? level.array->getOffsets()[static_cast<ssize_t>(row) - 1] : row * level.size;
        return row;
    }

    /// The arrays of a dimension must have the same size. Otherwise the elements after them would be shifted.
    void readShape(size_t row, Shape & result) const
    {
        size_t begin = row;
        size_t end = row + 1;
        for (size_t dim = 0; dim < levels.size(); ++dim)
        {
            const auto & level = levels[dim];
            if (!level.array)
            {
                result[dim] = level.size;
                begin *= level.size;
                end *= level.size;
                continue;
            }

            const auto offsets = level.array->getOffsets();
            const size_t elements_begin = offsets[static_cast<ssize_t>(begin) - 1];
            const size_t size = begin == end ? 0 : offsets[begin] - elements_begin;
            for (size_t i = begin; i < end; ++i)
                if (offsets[i] - offsets[static_cast<ssize_t>(i) - 1] != size)
                    throw Exception(
                        ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                        "The tensor in argument {} of function {} has arrays of the sizes {} and {} in the dimension {}",
                        number, function_name, size, offsets[i] - offsets[static_cast<ssize_t>(i) - 1], dim + 1);
            result[dim] = size;
            end = begin == end ? elements_begin : offsets[end - 1];
            begin = elements_begin;
        }
    }

    const std::string_view function_name;
    const size_t number;
    bool is_constant = false;
    bool has_arrays = false;
    VectorWithMemoryTracking<Level> levels;
    uint32_t dtype = 0;
    size_t element_bytes = 0;
    const char * data = nullptr;
    /// Of the rows of the current range.
    Shape shape;
};

/// A column of tensors that is being written.
struct Output
{
    Output(std::string_view function_name_, const DataTypePtr & data_type)
        : function_name(function_name_)
        , type(TensorType::of(data_type))
        , offsets(type.shape.size())
    {
        dispatchByElementType(type.element_type, [&]<typename T>(T) { elements = ColumnVector<T>::create(); });
        for (size_t dim = 0; dim < offsets.size(); ++dim)
            if (type.shape[dim] == TE_UNKNOWN_DIM)
                offsets[dim] = ColumnArray::ColumnOffsets::create();
    }

    /// Appends `rows` tensors of one shape. Their elements are to be written to the returned batch.
    te_batch_output append(const te_model_result & result, size_t rows, bool is_last)
    {
        if (result.rank != offsets.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Function {} got a tensor with {} dimensions, expected {}", function_name, result.rank, offsets.size());

        size_t num_arrays = rows;
        for (size_t dim = 0; dim < offsets.size(); ++dim)
        {
            const size_t size = result.shape[dim];
            if (offsets[dim])
            {
                auto & data = offsets[dim]->getData();
                size_t offset = data.empty() ? 0 : data.back();
                for (size_t i = 0; i < num_arrays; ++i)
                    data.push_back(offset += size);
            }
            else if (size != type.shape[dim])
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Function {} got a tensor of the size {} in the dimension {}, expected {}",
                    function_name, size, dim + 1, type.shape[dim]);
            num_arrays *= size;
        }

        te_batch_output batch{
            .descriptor = {.dtype = result.dtype, .encoding = TE_PLAIN, .rank = result.rank, .shape = result.shape},
            .data = nullptr,
            .byte_len = result.byte_len,
            .rows = rows};
        dispatchByElementType(type.element_type, [&]<typename T>(T)
        {
            auto & data = assert_cast<ColumnVector<T> &>(*elements).getData();
            const size_t old_size = data.size();
            const size_t num_elements = result.byte_len / sizeof(T);
            /// Large results usually come at once, so no memory is reserved for more.
            if (is_last)
                data.resize_exact(old_size + num_elements);
            else
                data.resize(old_size + num_elements);
            batch.data = data.data() + old_size;
        });
        return batch;
    }

    ColumnPtr finish()
    {
        ColumnPtr column = std::move(elements);
        for (size_t dim = offsets.size(); dim > 0; --dim)
        {
            if (offsets[dim - 1])
                column = ColumnArray::create(column, std::move(offsets[dim - 1]));
            else
                column = ColumnFixedArray::create(column, type.shape[dim - 1]);
        }
        return column;
    }

    const std::string_view function_name;
    const TensorType type;
    MutableColumnPtr elements;
    /// Null for the dimensions with a `FixedArray`.
    VectorWithMemoryTracking<ColumnArray::ColumnOffsets::MutablePtr> offsets;
};

Columns finish(VectorWithMemoryTracking<Output> & outputs)
{
    Columns columns;
    for (auto & output : outputs)
        columns.push_back(output.finish());
    return columns;
}

/// The sizes of the results are known only after the loop. The values that go from step to step stay in Tensor Engine.
void executeLoop(
    const TensorModel & model, VectorWithMemoryTracking<Input> & inputs, VectorWithMemoryTracking<Output> & outputs, size_t row, bool is_last)
{
    te_error error;
    VectorWithMemoryTracking<TensorPtr> tensors;
    VectorWithMemoryTracking<const te_tensor *> arguments;
    tensors.reserve(inputs.size());
    for (auto & input : inputs)
    {
        /// Checks the shape.
        input.findRangeEnd(row, row + 1);
        const te_batch batch = input.makeBatch(row, row + 1);
        te_tensor * tensor = nullptr;
        checkError(model.getFunctionName(), te_tensor_create(&batch, &tensor, &error), error);
        tensors.emplace_back(tensor);
        arguments.push_back(tensor);
    }

    VectorWithMemoryTracking<te_tensor *> results(outputs.size());
    VectorWithMemoryTracking<TensorPtr> owned_results(outputs.size());
    CancellationCheck check(model.getFunctionName());
    const int32_t code = TensorEngine::recordMemory(te_model_run(
        model.get(), arguments.data(), arguments.size(), results.data(), results.size(),
        CancellationCheck::isCancelled, &check, &error));
    check.rethrowIfCancelled();
    checkError(model.getFunctionName(), code, error);

    for (size_t i = 0; i < results.size(); ++i)
        owned_results[i].reset(results[i]);
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        const te_model_result type = te_tensor_type(results[i]);
        const te_batch_output batch = outputs[i].append(type, 1, is_last);
        checkError(model.getFunctionName(), te_tensor_read(results[i], batch.data, batch.byte_len, &error), error);
    }
}

}

Columns runTensorModel(
    const TensorModel & model, const ColumnsWithTypeAndName & arguments, size_t first_argument, const DataTypes & output_types, size_t num_rows)
{
    VectorWithMemoryTracking<Input> inputs;
    for (size_t i = 0; i < arguments.size(); ++i)
        inputs.emplace_back(model.getFunctionName(), arguments[i], first_argument + i);

    VectorWithMemoryTracking<Output> outputs;
    for (const auto & type : output_types)
        outputs.emplace_back(model.getFunctionName(), type);

    VectorWithMemoryTracking<te_batch> batches(inputs.size());
    VectorWithMemoryTracking<te_descriptor> descriptors(inputs.size());
    VectorWithMemoryTracking<te_model_result> results(outputs.size());
    VectorWithMemoryTracking<te_batch_output> output_batches(outputs.size());

    if (te_model_has_loop(model.get()))
    {
        for (size_t row = 0; row < num_rows; ++row)
            executeLoop(model, inputs, outputs, row, row + 1 == num_rows);
        return finish(outputs);
    }

    /// The rows with the same shapes are computed at once.
    for (size_t begin = 0; begin < num_rows;)
    {
        size_t end = num_rows;
        for (auto & input : inputs)
            end = input.findRangeEnd(begin, end);
        const size_t rows = end - begin;

        for (size_t i = 0; i < inputs.size(); ++i)
        {
            batches[i] = inputs[i].makeBatch(begin, end);
            descriptors[i] = batches[i].descriptor;
        }

        te_error error;
        checkError(
            model.getFunctionName(),
            te_model_resolve(model.get(), descriptors.data(), descriptors.size(), rows, results.data(), results.size(), &error), error);
        for (size_t i = 0; i < outputs.size(); ++i)
            output_batches[i] = outputs[i].append(results[i], rows, end == num_rows);
        checkError(
            model.getFunctionName(),
            TensorEngine::recordMemory(te_model_execute(
                model.get(), batches.data(), batches.size(), output_batches.data(), output_batches.size(), &error)),
            error);
        begin = end;
    }

    return finish(outputs);
}

}

#endif
