#include <Functions/EinsumModel.h>

#if USE_TENSOR_ENGINE

#include <Columns/IColumn.h>
#include <Functions/TensorEngine.h>
#include <Common/Exception.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <limits>
#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

using Indices = EinsumSpec::Indices;

constexpr auto function_name = "einsum";

bool contains(const Indices & indices, size_t index)
{
    return std::find(indices.begin(), indices.end(), index) != indices.end();
}

Indices uniqueIndices(const Indices & indices)
{
    Indices result;
    for (size_t index : indices)
        if (!contains(result, index))
            result.push_back(index);
    return result;
}

size_t productOf(const Indices & indices, const Indices & sizes)
{
    size_t result = 1;
    for (size_t index : indices)
    {
        if (sizes[index] == EinsumSpec::UNKNOWN_SIZE)
            return EinsumSpec::UNKNOWN_SIZE;
        result *= sizes[index];
    }
    return result;
}

/// The indices of the product of the tensors before `next` and the tensor `next`, in the order of the numbers of the indices.
Indices neededIndices(const EinsumSpec & spec, const Indices & current, size_t next)
{
    Indices result;
    for (size_t index = 0; index < spec.numIndices(); ++index)
    {
        if (!contains(current, index) && !contains(spec.inputs[next], index))
            continue;
        bool needed = contains(spec.output, index);
        for (size_t later = next + 1; later < spec.inputs.size() && !needed; ++later)
            needed = contains(spec.inputs[later], index);
        if (needed)
            result.push_back(index);
    }
    return result;
}

/// Writes the bindings of the graph.
class GraphWriter
{
public:
    /// A value of the graph, with a dimension for each of `indices`, or of the shape `[1]` if there are none.
    struct Value
    {
        String name;
        Indices indices;
        bool is_int8 = false;
    };

    GraphWriter(const Indices & sizes_, const String & prefix_, const EinsumGraphOptions & options)
        : sizes(sizes_), prefix(prefix_), broadcast_batch(options.broadcast_batch)
    {
    }

    String bind(const String & expression)
    {
        String name = fmt::format("{}{}", prefix, num_bindings++);
        bindings += fmt::format("({} {})", name, expression);
        return name;
    }

    /// The matrix on the right of a product. With an `Int8` matrix, Tensor Engine would also round the elements on the left to 8 bits,
    /// so the result would be another one than without the graph.
    String arrangeMatrix(const Value & value, const VectorWithMemoryTracking<Indices> & groups)
    {
        const String name = arrange(value, groups);
        return value.is_int8 ? bind(fmt::format("(dequantize {})", name)) : name;
    }

    /// The tensor with a dimension for each of `groups`, which have all its indices: the product of the sizes of the group.
    String arrange(const Value & value, const VectorWithMemoryTracking<Indices> & groups)
    {
        Indices order;
        for (const auto & group : groups)
            order.insert(order.end(), group.begin(), group.end());

        String name = value.name;
        if (order != value.indices)
        {
            Indices permutation;
            for (size_t index : order)
                permutation.push_back(std::find(value.indices.begin(), value.indices.end(), index) - value.indices.begin());
            name = bind(fmt::format("(transpose {} {})", name, fmt::join(permutation, " ")));
        }
        if (shapeOf(groups) != shapeOf(order))
            name = reshape(name, separate(order), groups);
        return name;
    }

    /// The value has a dimension for each group of indices. Tensor Engine infers one unknown size, and can keep a dimension of the value.
    String reshape(const String & name, const VectorWithMemoryTracking<Indices> & from, const VectorWithMemoryTracking<Indices> & to)
    {
        String dimensions;
        size_t num_inferred = 0;
        for (const auto & group : to)
        {
            if (const size_t size = productOf(group, sizes); size != EinsumSpec::UNKNOWN_SIZE)
                dimensions += fmt::format(" {}", size);
            else if (const auto it = std::ranges::find(from, group); it != from.end())
                dimensions += fmt::format(" (size {})", it - from.begin());
            else
            {
                dimensions += " _";
                ++num_inferred;
            }
        }
        is_supported &= num_inferred <= 1;
        return bind(fmt::format("(reshape {}{})", name, dimensions));
    }

    /// Gives a dimension to each of `indices`. The value has one for each of `groups`.
    Value split(const String & name, const VectorWithMemoryTracking<Indices> & groups, Indices indices)
    {
        String value = reshape(name, groups, separate(indices));
        return {std::move(value), std::move(indices)};
    }

    /// Sums over the indices that `is_needed` rejects.
    template <typename F>
    Value reduce(const Value & value, F && is_needed)
    {
        Indices kept;
        Indices summed;
        for (size_t index : value.indices)
            (is_needed(index) ? kept : summed).push_back(index);
        if (summed.empty())
            return value;
        is_supported &= !value.is_int8;
        const String sums = bind(fmt::format("(reduce_sum {} 1)", arrange(value, {kept, summed})));
        return split(sums, {kept}, kept);
    }

    Value multiply(Value a, Value b, const Indices & needed)
    {
        a = reduce(a, [&](size_t index) { return contains(needed, index) || contains(b.indices, index); });
        b = reduce(b, [&](size_t index) { return contains(needed, index) || contains(a.indices, index); });

        Indices batch;
        Indices rows;
        Indices columns;
        Indices summed;
        for (size_t index : a.indices)
        {
            if (!contains(b.indices, index))
                rows.push_back(index);
            else if (contains(needed, index))
                batch.push_back(index);
            else
                summed.push_back(index);
        }
        for (size_t index : b.indices)
            if (!contains(a.indices, index))
                columns.push_back(index);

        /// Tensor Engine would repeat a dimension of the size 1, while different sizes are an error here.
        is_supported &= std::ranges::all_of(batch, [&](size_t index) { return sizes[index] != EinsumSpec::UNKNOWN_SIZE; });

        String product;
        VectorWithMemoryTracking<Indices> product_groups;
        if (!batch.empty())
            product_groups.push_back(batch);
        if (summed.empty())
        {
            is_supported &= !a.is_int8 && !b.is_int8;
            VectorWithMemoryTracking<Indices> a_groups;
            VectorWithMemoryTracking<Indices> b_groups;
            if (!batch.empty() || (rows.empty() && columns.empty()))
            {
                a_groups.push_back(batch);
                b_groups.push_back(batch);
            }
            if (!rows.empty())
            {
                a_groups.push_back(rows);
                b_groups.emplace_back();
                product_groups.push_back(rows);
            }
            if (!columns.empty())
            {
                a_groups.emplace_back();
                b_groups.push_back(columns);
                product_groups.push_back(columns);
            }
            if (product_groups.empty())
                product_groups.emplace_back();
            const String lhs = arrange(a, a_groups);
            product = bind(fmt::format("(mul {} {})", lhs, arrange(b, b_groups)));
        }
        else
        {
            /// The vectors of all rows by a constant matrix are one product of matrices for Tensor Engine, a constant matrix
            /// by the vectors is not.
            if ((columns.empty() && !rows.empty() && !b.is_int8) || a.is_int8)
            {
                std::swap(a, b);
                std::swap(rows, columns);
            }
            is_supported &= !a.is_int8;

            /// The indices of the matrices that `b` consists of.
            Indices repeated;
            if (broadcast_batch && std::ranges::equal(batch, b.indices | std::views::take(batch.size())))
                for (size_t i = batch.size(); i < b.indices.size() && contains(columns, b.indices[i]); ++i)
                    repeated.push_back(b.indices[i]);
            if (!repeated.empty() && repeated.size() < columns.size())
            {
                std::erase_if(columns, [&](size_t index) { return contains(repeated, index); });
                VectorWithMemoryTracking<Indices> a_groups{{}, rows, summed};
                VectorWithMemoryTracking<Indices> b_groups{repeated, summed, columns};
                product_groups.insert(product_groups.end(), {repeated, rows, columns});
                if (!batch.empty())
                {
                    a_groups.insert(a_groups.begin(), batch);
                    b_groups.insert(b_groups.begin(), batch);
                }
                const String lhs = arrange(a, a_groups);
                product = bind(fmt::format("(matmul {} {})", lhs, arrangeMatrix(b, b_groups)));
                Indices result = batch;
                result.insert(result.end(), repeated.begin(), repeated.end());
                result.insert(result.end(), rows.begin(), rows.end());
                result.insert(result.end(), columns.begin(), columns.end());
                return split(product, product_groups, std::move(result));
            }

            VectorWithMemoryTracking<Indices> a_groups{summed};
            VectorWithMemoryTracking<Indices> b_groups{summed, columns};
            if (!rows.empty() || !batch.empty())
            {
                a_groups.insert(a_groups.begin(), rows);
                product_groups.push_back(rows);
            }
            product_groups.push_back(columns);
            if (!batch.empty())
            {
                a_groups.insert(a_groups.begin(), batch);
                b_groups.insert(b_groups.begin(), batch);
            }
            const String lhs = arrange(a, a_groups);
            product = bind(fmt::format("(matmul {} {})", lhs, arrangeMatrix(b, b_groups)));
        }

        Indices result = batch;
        result.insert(result.end(), rows.begin(), rows.end());
        result.insert(result.end(), columns.begin(), columns.end());
        if (shapeOf(product_groups) == shapeOf(result))
            return {product, std::move(result)};
        return split(product, product_groups, std::move(result));
    }

    /// The dimensions of a value with `indices`.
    Indices shapeOf(const Indices & indices) const
    {
        Indices shape;
        for (size_t index : indices)
            shape.push_back(sizes[index]);
        if (shape.empty())
            shape.push_back(1);
        return shape;
    }

    Indices shapeOf(const VectorWithMemoryTracking<Indices> & groups) const
    {
        Indices shape;
        for (const auto & group : groups)
            shape.push_back(productOf(group, sizes));
        return shape;
    }

    /// A group for each index.
    static VectorWithMemoryTracking<Indices> separate(const Indices & indices)
    {
        VectorWithMemoryTracking<Indices> groups;
        for (size_t index : indices)
            groups.push_back({index});
        if (groups.empty())
            groups.emplace_back();
        return groups;
    }

    const String & getBindings() const { return bindings; }
    bool isSupported() const { return is_supported; }

private:
    const Indices & sizes;
    const String & prefix;
    const bool broadcast_batch;
    String bindings;
    size_t num_bindings = 0;
    bool is_supported = true;
};

void checkEngineError(int32_t code, const te_error & error)
{
    /// The types and the sizes are checked before.
    TensorEngine::checkError(code, error, function_name, ErrorCodes::LOGICAL_ERROR);
}

}

bool isEinsumSupported(const EinsumSpec & spec, const Indices & sizes)
{
    if (spec.output.size() > TE_MAX_RANK)
        return false;

    Indices current;
    for (size_t i = 0; i < spec.inputs.size(); ++i)
    {
        const auto & indices = spec.inputs[i];
        if (indices.size() > TE_MAX_RANK)
            return false;
        /// The positions of the elements of a diagonal are `UInt32`.
        if (uniqueIndices(indices).size() != indices.size() && productOf(indices, sizes) > std::numeric_limits<UInt32>::max())
            return false;
        current = i == 0 ? uniqueIndices(indices) : neededIndices(spec, current, i);
        if (current.size() > TE_MAX_RANK)
            return false;
    }
    return true;
}

EinsumGraph makeEinsumGraph(
    const EinsumSpec & spec,
    const Indices & sizes,
    const VectorWithMemoryTracking<String> & input_names,
    const String & prefix,
    const EinsumGraphOptions & options)
{
    EinsumGraph graph;
    GraphWriter writer(sizes, prefix, options);
    const auto is_int8 = [&](size_t input) { return !options.is_int8.empty() && options.is_int8[input]; };
    VectorWithMemoryTracking<GraphWriter::Value> values;

    for (size_t i = 0; i < spec.inputs.size(); ++i)
    {
        const Indices & indices = spec.inputs[i];
        const Indices unique = uniqueIndices(indices);
        if (unique.size() == indices.size())
        {
            values.push_back({input_names[i], indices, is_int8(i)});
            continue;
        }

        /// The stride of a repeated index is the sum of the strides of its dimensions, which takes the diagonal.
        Indices strides(sizes.size(), 0);
        size_t stride = 1;
        for (size_t dim = indices.size(); dim > 0; --dim)
        {
            strides[indices[dim - 1]] += stride;
            stride *= sizes[indices[dim - 1]];
        }
        VectorWithMemoryTracking<UInt32> positions{0};
        for (size_t index : unique)
        {
            VectorWithMemoryTracking<UInt32> next;
            next.reserve(positions.size() * sizes[index]);
            for (UInt32 position : positions)
                for (size_t k = 0; k < sizes[index]; ++k)
                    next.push_back(static_cast<UInt32>(position + k * strides[index]));
            positions = std::move(next);
        }
        const String name = fmt::format("{}d{}", prefix, i);
        values.push_back(writer.split(
            writer.bind(fmt::format("(gather (reshape {} {}) {} 0)", input_names[i], productOf(indices, sizes), name)), {unique}, unique));
        graph.diagonals.push_back({name, std::move(positions)});
    }

    GraphWriter::Value result = std::move(values.front());
    for (size_t next = 1; next < values.size(); ++next)
    {
        const Indices needed = neededIndices(spec, result.indices, next);
        result = writer.multiply(std::move(result), std::move(values[next]), needed);
    }
    result = writer.reduce(result, [&](size_t index) { return contains(spec.output, index); });

    VectorWithMemoryTracking<Indices> output_groups;
    for (size_t index : spec.output)
        output_groups.push_back({index});
    if (output_groups.empty())
        output_groups.emplace_back();
    graph.output = writer.arrange(result, output_groups);
    graph.bindings = writer.getBindings();
    /// The result would be of another type.
    graph.is_supported = writer.isSupported() && !result.is_int8;
    return graph;
}

EinsumModel::EinsumModel(
    const EinsumSpec & spec, const Indices & sizes, TypeIndex element_type_, VectorWithMemoryTracking<ColumnPtr> constants_)
    : element_type(element_type_)
    , constants(std::move(constants_))
{
    TensorEngine::checkVersion();

    const size_t element_bytes = element_type == TypeIndex::Float32 ? sizeof(Float32) : sizeof(Float64);
    const char * const type_name = element_type == TypeIndex::Float32 ? "Float32" : "Float64";

    const auto shape_of = [&](const Indices & indices)
    {
        VectorWithMemoryTracking<UInt64> shape;
        for (size_t index : indices)
            shape.push_back(sizes[index]);
        if (shape.empty())
            shape.push_back(1);
        return shape;
    };

    String declarations;
    VectorWithMemoryTracking<String> names;
    VectorWithMemoryTracking<te_shared> shared;
    /// The shapes are referred to until the model is loaded, or longer.
    inputs.reserve(spec.inputs.size());
    for (size_t i = 0; i < spec.inputs.size(); ++i)
    {
        names.push_back(fmt::format("t{}", i));
        const Input & input = inputs.emplace_back(Input{
            .shape = shape_of(spec.inputs[i]),
            .bytes = productOf(spec.inputs[i], sizes) * element_bytes,
            .is_shared = constants[i] != nullptr});

        declarations += fmt::format("({} {} {} ({}))", input.is_shared ? "shared" : "per_row", names[i], type_name, fmt::join(input.shape, " "));
        if (input.is_shared)
            shared.push_back({
                .descriptor = {.dtype = TensorEngine::getDType(element_type), .encoding = TE_PLAIN, .rank = static_cast<uint32_t>(input.shape.size()), .shape = input.shape.data()},
                .data = constants[i]->getRawData().data(),
                .byte_len = input.bytes});
    }

    graph = makeEinsumGraph(spec, sizes, names, "v");
    VectorWithMemoryTracking<UInt64> diagonal_sizes;
    diagonal_sizes.reserve(graph.diagonals.size());
    for (const auto & diagonal : graph.diagonals)
    {
        diagonal_sizes.push_back(diagonal.positions.size());
        declarations += fmt::format("(shared {} UInt32 ({}))", diagonal.name, diagonal.positions.size());
        shared.push_back({
            .descriptor = {.dtype = TE_UINT32, .encoding = TE_PLAIN, .rank = 1, .shape = &diagonal_sizes.back()},
            .data = diagonal.positions.data(),
            .byte_len = diagonal.positions.size() * sizeof(UInt32)});
    }

    output_shape = shape_of(spec.output);
    output_bytes = productOf(spec.output, sizes) * element_bytes;

    const String text = fmt::format("(graph {} (let* ({}) (output {})))", declarations, graph.bindings, graph.output);
    te_error error;
    checkEngineError(te_model_load(text.data(), text.size(), shared.data(), shared.size(), &model, &error), error);
}

EinsumModel::~EinsumModel()
{
    te_model_release(model);
    TensorEngine::updateGPUWeightBytes();
}

void EinsumModel::execute(const VectorWithMemoryTracking<Operand> & operands, size_t rows, void * output) const
{
    VectorWithMemoryTracking<te_batch> batches;
    for (size_t i = 0; i < inputs.size(); ++i)
    {
        const Input & input = inputs[i];
        if (input.is_shared)
            continue;
        batches.push_back({
            .descriptor = {.dtype = TensorEngine::getDType(element_type), .encoding = TE_PLAIN, .rank = static_cast<uint32_t>(input.shape.size()), .shape = input.shape.data()},
            .data = operands[i].data,
            .byte_len = operands[i].is_constant ? input.bytes : rows * input.bytes,
            .rows = rows,
            .is_constant = operands[i].is_constant,
            .cache_key = nullptr});
    }
    const te_batch_output result{
        .descriptor = {.dtype = TensorEngine::getDType(element_type), .encoding = TE_PLAIN, .rank = static_cast<uint32_t>(output_shape.size()), .shape = output_shape.data()},
        .data = output,
        .byte_len = rows * output_bytes,
        .rows = rows};
    te_error error;
    checkEngineError(TensorEngine::recordMemory(te_model_execute(model, batches.data(), batches.size(), &result, 1, &error)), error);
}

}

#endif
