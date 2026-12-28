#include <Interpreters/ExpressionActions.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/validateColumnType.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/SipHash.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <DataTypes/DataTypeLowCardinality.h>

#include <algorithm>


namespace ProfileEvents
{
    extern const Event FunctionExecute;
    extern const Event CompiledFunctionExecute;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Returns its argument as it is.
class FunctionReducedColumn final : public IFunction
{
public:
    [[nodiscard]] String getName() const override { return "__reducedColumn"; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo &) const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForNothing() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return false; }
    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const override { return false; }
    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t) const override
    {
        return arguments[0].column;
    }
};

}

ColumnFunction::ColumnFunction(
    size_t size,
    FunctionBasePtr function_,
    const ColumnsWithTypeAndName & columns_to_capture,
    bool is_short_circuit_argument_,
    bool is_function_compiled_,
    bool recursively_convert_result_to_full_column_if_low_cardinality_,
    bool allow_lazy_replicated_captures_,
    ShortCircuitArgumentStatisticsPtr short_circuit_argument_statistics_,
    std::optional<size_t> short_circuit_eager_argument_,
    const void * shared_node_)
    : elements_size(size)
    , function(function_)
    , is_short_circuit_argument(is_short_circuit_argument_)
    , recursively_convert_result_to_full_column_if_low_cardinality(recursively_convert_result_to_full_column_if_low_cardinality_)
    , is_function_compiled(is_function_compiled_)
    , allow_lazy_replicated_captures(allow_lazy_replicated_captures_)
    , short_circuit_argument_statistics(std::move(short_circuit_argument_statistics_))
    , short_circuit_eager_argument(short_circuit_eager_argument_)
    , shared_node(shared_node_)
{
    appendArguments(columns_to_capture);
}

MutableColumnPtr ColumnFunction::cloneResized(size_t size) const
{
    ColumnsWithTypeAndName capture = captured_columns;
    for (auto & column : capture)
        column.column = column.column->cloneResized(size);

    return ColumnFunction::create(
        size,
        function,
        capture,
        is_short_circuit_argument,
        is_function_compiled,
        /*recursively_convert_result_to_full_column_if_low_cardinality_=*/ false,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

ColumnPtr ColumnFunction::replicate(OffsetsView offsets) const
{
    if (elements_size != offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets ({}) doesn't match size of column ({})",
                        offsets.size(), elements_size);

    ColumnsWithTypeAndName capture = captured_columns;
    ColumnPtr replication_indexes;
    for (auto & column : capture)
    {
        if (allow_lazy_replicated_captures && isLazyReplicationUseful(column.column))
        {
            /// Wrap the capture into ColumnReplicated instead of physically copying it.
            if (!replication_indexes)
                replication_indexes = convertOffsetsToIndexes(offsets);
            /// All captures share the same indexes column, so that functions inside
            /// the lambda can use the common-indexes fast path
            column.column = ColumnReplicated::create(column.column, replication_indexes);
        }
        else
        {
            column.column = column.column->replicate(offsets);
        }
    }

    size_t replicated_size = 0 == elements_size ? 0 : offsets.back();
    return ColumnFunction::create(
        replicated_size,
        function,
        capture,
        is_short_circuit_argument,
        is_function_compiled,
        /*recursively_convert_result_to_full_column_if_low_cardinality_=*/ false,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

ColumnPtr ColumnFunction::cut(size_t start, size_t length) const
{
    if (start == 0 && length == size())
        return getPtr();
    ColumnsWithTypeAndName capture = captured_columns;
    for (auto & column : capture)
        column.column = column.column->cut(start, length);

    return ColumnFunction::create(
        length,
        function,
        capture,
        is_short_circuit_argument,
        is_function_compiled,
        recursively_convert_result_to_full_column_if_low_cardinality,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

Field ColumnFunction::operator[](size_t n) const
{
    Field res;
    get(n, res);
    return res;
}

void ColumnFunction::get(size_t n, Field & res) const
{
    const size_t tuple_size = captured_columns.size();

    res = Tuple();
    Tuple & res_tuple = res.safeGet<Tuple>();
    res_tuple.reserve(tuple_size);

    for (size_t i = 0; i < tuple_size; ++i)
        res_tuple.push_back((*captured_columns[i].column)[n]);
}

void ColumnFunction::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    size_t size = captured_columns.size();

    if (options.notFull(name_buf))
    {
        if (size > 1)
            name_buf << "(";
        else
            name_buf << "tuple(";
    }

    for (size_t i = 0; i < size; ++i)
    {
        if (options.notFull(name_buf) && i > 0)
            name_buf << ", ";
        captured_columns[i].column->getValueNameImpl(name_buf, n, options);
    }
    if (options.notFull(name_buf))
        name_buf << ")";
}


#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnFunction::insertFrom(const IColumn & src, size_t n)
#else
void ColumnFunction::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    const ColumnFunction & src_func = assert_cast<const ColumnFunction &>(src);

    if (!function->isEqual(*src_func.function))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot insert into ColumnFunction from a column with a different function ({} vs {})",
            function->getName(),
            src_func.function->getName());

    size_t num_captured_columns = captured_columns.size();
    chassert(num_captured_columns == src_func.captured_columns.size());

    for (size_t i = 0; i < num_captured_columns; ++i)
    {
        auto mut_column = IColumn::mutate(std::move(captured_columns[i].column));
        mut_column->insertFrom(*src_func.captured_columns[i].column, n);
        captured_columns[i].column = std::move(mut_column);
    }

    ++elements_size;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnFunction::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnFunction::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    const ColumnFunction & src_func = assert_cast<const ColumnFunction &>(src);

    if (!function->isEqual(*src_func.function))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot concatenate ColumnFunction with a different function ({} vs {})",
            function->getName(),
            src_func.function->getName());

    size_t num_captured_columns = captured_columns.size();
    chassert(num_captured_columns == src_func.captured_columns.size());

    for (size_t i = 0; i < num_captured_columns; ++i)
    {
        auto mut_column = IColumn::mutate(std::move(captured_columns[i].column));
        mut_column->insertRangeFrom(*src_func.captured_columns[i].column, start, length);
        captured_columns[i].column = std::move(mut_column);
    }

    elements_size += length;
}

bool ColumnFunction::structureEquals(const IColumn & rhs) const
{
    const auto * rhs_func = typeid_cast<const ColumnFunction *>(&rhs);
    if (!rhs_func)
        return false;

    /// insertRangeFrom keeps the destination function for all appended rows. Require the same
    /// callable (IFunctionBase::isEqual), not merely the same wrapper typeid — FunctionExpression
    /// and FunctionToFunctionBaseAdaptor each wrap many distinct callables.
    if (!function->isEqual(*rhs_func->function))
        return false;

    if (captured_columns.size() != rhs_func->captured_columns.size())
        return false;

    for (size_t i = 0; i < captured_columns.size(); ++i)
    {
        if (!captured_columns[i].type->equals(*rhs_func->captured_columns[i].type))
            return false;
        if (!captured_columns[i].column->structureEquals(*rhs_func->captured_columns[i].column))
            return false;
    }

    return true;
}

ColumnPtr ColumnFunction::filter(FilterView filt, ssize_t result_size_hint) const
{
    if (elements_size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})",
                        filt.size(), elements_size);

    ColumnsWithTypeAndName capture = captured_columns;
    for (auto & column : capture)
        column.column = column.column->filter(filt, result_size_hint);

    size_t filtered_size = 0;
    if (capture.empty())
    {
        filtered_size = countBytesInFilter(filt);
    }
    else
        filtered_size = capture.front().column->size();

    return ColumnFunction::create(
        filtered_size,
        function,
        capture,
        is_short_circuit_argument,
        is_function_compiled,
        recursively_convert_result_to_full_column_if_low_cardinality,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

void ColumnFunction::filter(FilterView filt)
{
    if (elements_size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})",
                        filt.size(), elements_size);

    for (auto & column : captured_columns)
        column.column->assumeMutable()->filter(filt);

    if (captured_columns.empty())
        elements_size = countBytesInFilter(filt);
    else
        elements_size = captured_columns.front().column->size();
}

void ColumnFunction::expand(FilterView mask, bool inverted)
{
    for (auto & column : captured_columns)
    {
        column.column = column.column->cloneResized(column.column->size());
        column.column->assumeMutable()->expand(mask, inverted);
    }

    elements_size = mask.size();
}

ColumnPtr ColumnFunction::permute(PermutationView perm, size_t limit) const
{
    limit = getLimitForPermutation(size(), perm.size(), limit);

    ColumnsWithTypeAndName capture = captured_columns;
    for (auto & column : capture)
        column.column = column.column->permute(perm, limit);

    return ColumnFunction::create(
        limit,
        function,
        capture,
        is_short_circuit_argument,
        is_function_compiled,
        recursively_convert_result_to_full_column_if_low_cardinality,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

ColumnPtr ColumnFunction::index(const IColumn & indexes, size_t limit) const
{
    ColumnsWithTypeAndName capture = captured_columns;
    for (auto & column : capture)
        column.column = column.column->index(indexes, limit);

    return ColumnFunction::create(
        limit == 0 ? indexes.size() : limit,
        function,
        capture,
        is_short_circuit_argument,
        is_function_compiled,
        recursively_convert_result_to_full_column_if_low_cardinality,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

VectorWithMemoryTracking<MutableColumnPtr> ColumnFunction::scatter(size_t num_columns,
                                                      IColumn::SelectorView selector) const
{
    if (elements_size != selector.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of selector ({}) doesn't match size of column ({})",
                        selector.size(), elements_size);

    VectorWithMemoryTracking<size_t> counts;
    if (captured_columns.empty())
        counts = countColumnsSizeInSelector(num_columns, selector);

    VectorWithMemoryTracking<ColumnsWithTypeAndName> captures(num_columns, captured_columns);

    for (size_t capture = 0; capture < captured_columns.size(); ++capture)
    {
        auto parts = captured_columns[capture].column->scatter(num_columns, selector);
        for (size_t part = 0; part < num_columns; ++part)
            captures[part][capture].column = std::move(parts[part]);
    }

    VectorWithMemoryTracking<MutableColumnPtr> columns;
    columns.reserve(num_columns);
    for (size_t part = 0; part < num_columns; ++part)
    {
        auto & capture = captures[part];
        size_t capture_size = capture.empty() ? counts[part] : capture.front().column->size();
        columns.emplace_back(ColumnFunction::create(
            capture_size,
            function,
            std::move(capture),
            is_short_circuit_argument,
            is_function_compiled,
            recursively_convert_result_to_full_column_if_low_cardinality,
            allow_lazy_replicated_captures,
            short_circuit_argument_statistics,
            short_circuit_eager_argument,
            shared_node));
    }

    return columns;
}

size_t ColumnFunction::byteSize() const
{
    size_t total_size = 0;
    for (const auto & column : captured_columns)
        total_size += column.column->byteSize();

    return total_size;
}

size_t ColumnFunction::byteSizeAt(size_t n) const
{
    size_t total_size = 0;
    for (const auto & column : captured_columns)
        total_size += column.column->byteSizeAt(n);

    return total_size;
}

size_t ColumnFunction::allocatedBytes() const
{
    size_t total_size = 0;
    for (const auto & column : captured_columns)
        total_size += column.column->allocatedBytes();

    return total_size;
}

void ColumnFunction::updateHashWithValue(size_t n, SipHash & hash) const
{
    hash.update(function->getName());
    for (const auto & column : captured_columns)
        column.column->updateHashWithValue(n, hash);
}

void ColumnFunction::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    const size_t n = row_end - row_begin;

    if (captured_columns.empty())
    {
        /// No captures: a single fixed per-row hash (all bits set).
        if (initial)
            for (size_t i = 0; i < n; ++i)
                hash_out[i] = WEAK_HASH32_INITIAL_VALUE;
        else
            for (size_t i = 0; i < n; ++i)
                hash_out[i] = combineWeakHash32(WEAK_HASH32_INITIAL_VALUE, hash_out[i]);
        return;
    }

    if (initial)
    {
        /// Seed with `WEAK_HASH32_INITIAL_VALUE` and chain every capture.
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = WEAK_HASH32_INITIAL_VALUE;
        for (const auto & column : captured_columns)
            column.column->computeHashInto(row_begin, row_end, hash_out, false);
        return;
    }

    /// Non-initial: build the finalized function row hash in a scratch buffer, then combine that
    /// single value into the prior key columns' hash (rather than streaming captures straight into
    /// `hash_out`) so composition stays representation-independent. See IColumn::computeHashInto.
    PaddedPODArray<UInt32> function_hash(n, WEAK_HASH32_INITIAL_VALUE);
    for (const auto & column : captured_columns)
        column.column->computeHashInto(row_begin, row_end, function_hash.data(), false);
    for (size_t i = 0; i < n; ++i)
        hash_out[i] = combineWeakHash32(function_hash[i], hash_out[i]);
}

void ColumnFunction::updateHashFast(SipHash & hash) const
{
    hash.update(function->getName());
    for (const auto & column : captured_columns)
        column.column->updateHashFast(hash);
}

void ColumnFunction::appendArguments(const ColumnsWithTypeAndName & columns)
{
    auto args = function->getArgumentTypes().size();
    auto were_captured = captured_columns.size();
    auto wanna_capture = columns.size();

    if (were_captured + wanna_capture > args)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot capture {} column(s) because function {} has {} arguments{}.",
                        wanna_capture, function->getName(), args,
                        (were_captured ? " and " + toString(were_captured) + " columns have already been captured" : ""));

    for (const auto & column : columns)
        appendArgument(column);
}

void ColumnFunction::appendArgument(const ColumnWithTypeAndName & column)
{
    const auto & argument_types = function->getArgumentTypes();
    auto index = captured_columns.size();
    if (!is_short_circuit_argument && !column.type->equals(*argument_types[index]))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot capture column {} because it has incompatible type: "
                        "got {}, but {} is expected.", argument_types.size(), column.type->getName(), argument_types[index]->getName());

    auto captured_column = column;
    /// Keep replicated captures lazy if allowed: some functions inside the lambda handle
    /// ColumnReplicated arguments themselves
    if (!allow_lazy_replicated_captures)
        captured_column.column = captured_column.column->convertToFullColumnIfReplicated();
    captured_column.column = captured_column.column->convertToFullColumnIfSparse();
    captured_columns.push_back(std::move(captured_column));
}

DataTypePtr ColumnFunction::getResultType() const
{
    if (recursively_convert_result_to_full_column_if_low_cardinality)
        return recursiveRemoveLowCardinality(function->getResultType());

    return function->getResultType();
}

struct ColumnFunction::ReducedColumns
{
    using Key = std::pair<const void *, bool>;

    struct KeyHash
    {
        size_t operator()(const Key & key) const { return (std::hash<const void *>{}(key.first) << 1) | static_cast<size_t>(key.second); }
    };

    UnorderedMapWithMemoryTracking<Key, ColumnWithTypeAndName, KeyHash> columns;

    static Key getKey(const ColumnFunction & column)
    {
        return {column.shared_node, column.recursively_convert_result_to_full_column_if_low_cardinality};
    }

    [[nodiscard]] const ColumnWithTypeAndName * find(const ColumnFunction & column) const
    {
        if (!column.shared_node)
            return nullptr;
        auto it = columns.find(getKey(column));
        return it == columns.end() ? nullptr : &it->second;
    }
};

struct ColumnFunction::ReplacedColumns
{
    UnorderedMapWithMemoryTracking<const IColumn *, ColumnPtr> columns;
};

static constexpr size_t lambda_batch_budget = 8 * 1024 * 1024;
struct CaptureCharge
{
    const IColumn * column = nullptr;
    size_t limit = 0;
    bool variable_slice = false;

    [[nodiscard]] size_t bytesAt(size_t row) const
    {
        if (!variable_slice)
            return std::min(column->byteSizeAt(row), limit);

        /// Arbitrary indexes can repeatedly select the largest contiguous slice.
        /// Slide once per source row. byteSizeAt includes nested offsets and null maps.
        const auto * replicated = typeid_cast<const ColumnReplicated *>(column);
        if (replicated)
            row = replicated->getIndexes().getIndexAt(row);
        const auto & array = assert_cast<const ColumnArray &>(replicated ? *replicated->getNestedColumn() : *column);
        const auto & rows = array.getOffsets();
        const auto & data = array.getData();
        const size_t begin = rows[static_cast<ssize_t>(row) - 1];
        const size_t end = rows[row];
        const size_t count = std::min(limit, end - begin);
        size_t bytes = sizeof(IColumn::Offset);
        size_t largest = bytes;
        for (size_t i = begin; count && i < end; ++i)
        {
            if (i - begin >= count)
                bytes -= data.byteSizeAt(i - count);
            bytes += data.byteSizeAt(i);
            largest = std::max(largest, bytes);
            if (largest > lambda_batch_budget)
                break;
        }
        return largest;
    }
};

using CaptureCharges = VectorWithMemoryTracking<CaptureCharge>;

/// Match direct gathers from a replicated array. Check every
/// use of this input: a second consumer (including a nested lambda) may expand it.
static bool onlyUsedForArrayLookup(
    const FunctionExpression & expression, size_t position, const ColumnsWithTypeAndName & captures, CaptureCharges & charged)
{
    /// ARRAY JOIN may already have supplied indexes. ColumnReplicated::replicate
    /// expands only those indexes. Keep the logical column for per-row charges.
    const auto * column = captures[position].column.get();
    const auto * replicated = typeid_cast<const ColumnReplicated *>(column);
    const auto * array = typeid_cast<const ColumnArray *>(replicated ? replicated->getNestedColumn().get() : column);
    if (!array || typeid_cast<const ColumnMap *>(&array->getData()))
        return false;

    const auto & capture = expression.getCapture();
    if (position >= capture.captured_names.size())
        return false;

    const auto & dag = expression.getAcionsDAG();
    auto is_capture = [&](const ActionsDAG::Node * node)
    {
        return node->type == ActionsDAG::ActionType::INPUT && node->result_name == capture.captured_names[position];
    };
    if (std::ranges::any_of(dag.getOutputs(), is_capture))
        return false;

    /// executeReplicated handles constant and replicated indexes too. Only
    /// the final index type matters, not how the lambda computed it.
    bool found = false;
    for (const auto & node : dag.getNodes())
    {
        /// A short-circuit branch can defer execution and filter its arguments.
        IFunctionBase::ShortCircuitSettings settings;
        if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->isShortCircuit(settings, node.children.size()))
        {
            /// A literal fallback, as in ifNull(slice[1], 0), cannot defer a lookup.
            /// Lambda constants may also appear as inputs. Direct capture uses are checked below.
            for (size_t i = 0; i < node.children.size(); ++i)
                if (!settings.arguments_with_disabled_lazy_execution.contains(i)
                    && node.children[i]->type != ActionsDAG::ActionType::COLUMN
                    && node.children[i]->type != ActionsDAG::ActionType::INPUT)
                    return false;
        }
        if (!std::ranges::any_of(node.children, is_capture))
            continue;
        if (node.type != ActionsDAG::ActionType::FUNCTION || node.children.size() < 2 || !is_capture(node.children[0])
            || !isNativeInteger(node.children[1]->result_type))
            return false;
        const auto name = node.function_base->getName();
        if (name == "arraySlice" && node.children.size() == 3)
        {
            const auto * length = node.children[2];
            const IColumn * size_column = length->column.get();
            /// The analyzer may pass a literal as a constant lambda capture.
            if (length->type == ActionsDAG::ActionType::INPUT)
                for (size_t i = 0; i < capture.captured_names.size() && i < captures.size(); ++i)
                    if (capture.captured_names[i] == length->result_name)
                        size_column = captures[i].column.get();

            if (!isNativeInteger(length->result_type) || !size_column || !size_column->isConst())
                return false;

            /// Each slice materializes an offset and at most the requested number
            /// of elements. Negative lengths can return the entire source row.
            const Int64 count = size_column->getInt(0);
            /// LowCardinality::byteSizeAt charges the decoded dictionary value for each occurrence.
            if (!array->getData().valuesHaveFixedSize())
            {
                charged.emplace_back(column, static_cast<size_t>(count), true);
                found = true;
                continue;
            }
            const size_t element_size = array->getData().sizeOfValueIfFixed();
            if (!element_size)
                return false;
            const size_t limit = (lambda_batch_budget - sizeof(IColumn::Offset)) / element_size;
            const size_t bytes = count < 0 || static_cast<size_t>(count) > limit
                ? lambda_batch_budget + 1 : sizeof(IColumn::Offset) + static_cast<size_t>(count) * element_size;
            charged.emplace_back(column, bytes);
        }
        else if (node.children.size() != 2 || (name != "arrayElement" && name != "arrayElementOrNull"))
            return false;
        else if (array->getData().lowCardinality())
            /// Default LowCardinality conversion decodes the compact array and preserves
            /// replication for executeReplicated. Budget for repeated picks of the largest value.
            charged.emplace_back(column, 1, true);
        found = true;
    }
    return found;
}

ColumnWithTypeAndName ColumnFunction::reduceArrayMapped(
    OffsetsView offsets, const ColumnsWithTypeAndName & arguments, bool dry_run) const
{
    auto evaluate = [dry_run](const ColumnFunction & lambda, OffsetsView batch_offsets, const ColumnsWithTypeAndName & data)
    {
        auto replicated = IColumn::mutate(lambda.replicate(batch_offsets));
        auto & mapped = assert_cast<ColumnFunction &>(*replicated);
        mapped.appendArguments(data);
        return mapped.reduce(dry_run);
    };

    /// A mixed call inside the lambda can materialize even lazy captures. Only
    /// here do we know the actual fan-out, including generated and nested arrays.
    if (dry_run || offsets.size() != size() || offsets.empty() || !offsets.back() || captured_columns.empty())
        return evaluate(*this, offsets, arguments);

    const auto * expression = allow_lazy_replicated_captures ? typeid_cast<const FunctionExpression *>(function.get()) : nullptr;
    CaptureCharges charged;
    for (size_t i = 0; i < captured_columns.size(); ++i)
    {
        const auto & column = captured_columns[i].column;
        if (column->isConst())
            continue;
        const size_t previous_size = charged.size();
        if (expression && (column->isReplicated() || isLazyReplicationUseful(column))
            && onlyUsedForArrayLookup(*expression, i, captured_columns, charged))
            continue;
        /// A mixed consumer requires the full row regardless of traversal order.
        charged.resize(previous_size);
        charged.emplace_back(column.get(), lambda_batch_budget + 1);
    }
    if (charged.empty())
        return evaluate(*this, offsets, arguments);

    constexpr size_t budget = lambda_batch_budget;
    MutableColumnPtr result;
    Offsets local_offsets;
    size_t row = 0;
    size_t begin = 0;
    size_t width = 0;
    while (begin < offsets.back())
    {
        const size_t first_row = row;
        size_t rows = 0;
        size_t end = begin;
        size_t remaining = budget;
        while (row < offsets.size())
        {
            const size_t count = offsets[row] - end;
            if (count)
            {
                /// A split row retains its width until all its elements are consumed.
                if (!width)
                    for (const auto & charge : charged)
                        width += std::min(charge.bytesAt(row), budget + 1 - width);

                if (width && count > remaining / width)
                {
                    /// A single array can span several batches. Only split the
                    /// element-wise evaluation, never the sort or reduction.
                    if (end == begin)
                    {
                        end += std::max<size_t>(1, budget / width);
                        ++rows;
                    }
                    break;
                }
                remaining -= count * width;
                end = offsets[row];
            }
            width = 0;
            ++row;
            ++rows;
        }

        /// Check the lambda body only if we actually need a second batch.
        /// Preserve a single invocation for functions that can observe batching.
        if (!begin)
        {
            if (end == offsets.back() || !function->isDeterministic() || !function->isDeterministicInScopeOfQuery()
                || function->isStateful() || function->hasObservableSideEffects())
                return evaluate(*this, offsets, arguments);
        }

        local_offsets.resize(rows);
        for (size_t i = 0; i < rows; ++i)
            local_offsets[i] = std::min<size_t>(offsets[first_row + i], end) - begin;

        auto captures = cut(first_row, rows);
        auto data = arguments;
        for (auto & arg : data)
            arg.column = arg.column->cut(begin, end - begin);

        auto part = evaluate(assert_cast<const ColumnFunction &>(*captures), local_offsets, data);
        if (!result)
            result = part.type->createColumn();
        result->insertRangeFrom(*part.column->convertToFullColumnIfConst(), 0, end - begin);
        begin = end;
    }
    return {std::move(result), function->getResultType(), {}};
}

ColumnWithTypeAndName ColumnFunction::reduce(bool dry_run) const
{
    ReducedColumns reduced;
    return reduceImpl(dry_run, reduced);
}

ColumnFunction::Replacements ColumnFunction::getReplacements(
    const ColumnsWithTypeAndName & columns, const IFunctionBase & function, const ReducedColumns & reduced, ReplacedColumns & replaced)
{
    IFunction::ShortCircuitSettings settings;
    bool is_short_circuit = function.isShortCircuit(settings, columns.size());
    bool replace_columns = !is_short_circuit || !settings.arguments_are_commutative;

    Replacements res;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const ColumnFunction * column_function = checkAndGetShortCircuitArgument(columns[i].column);
        if (!column_function)
            continue;

        const auto * reduced_column = replace_columns ? reduced.find(*column_function) : nullptr;
        if (reduced_column)
        {
            chassert(reduced_column->column->size() == column_function->elements_size);
            ColumnWithTypeAndName replacement = *reduced_column;
            if (is_short_circuit && !settings.arguments_with_disabled_lazy_execution.contains(i))
                replacement.column = ColumnFunction::create(
                    column_function->elements_size,
                    std::make_shared<FunctionToFunctionBaseAdaptor>(
                        std::make_shared<FunctionReducedColumn>(), DataTypes{reduced_column->type}, reduced_column->type),
                    ColumnsWithTypeAndName{*reduced_column},
                    /*is_short_circuit_argument_=*/ true,
                    /*is_function_compiled_=*/ false,
                    /*recursively_convert_result_to_full_column_if_low_cardinality_=*/ false,
                    column_function->allow_lazy_replicated_captures);
            else if (is_short_circuit)
                replacement.column = replacement.column->convertToFullColumnIfReplicated();
            res.emplace_back(i, std::move(replacement));
            continue;
        }

        auto it = replaced.columns.find(column_function);
        if (it == replaced.columns.end())
        {
            ColumnPtr replaced_function;
            auto inner = getReplacements(column_function->captured_columns, *column_function->function, reduced, replaced);
            if (!inner.empty())
            {
                ColumnsWithTypeAndName capture = column_function->captured_columns;
                applyReplacements(capture, std::move(inner));
                replaced_function = ColumnFunction::create(
                    column_function->elements_size,
                    column_function->function,
                    capture,
                    column_function->is_short_circuit_argument,
                    column_function->is_function_compiled,
                    column_function->recursively_convert_result_to_full_column_if_low_cardinality,
                    column_function->allow_lazy_replicated_captures,
                    column_function->short_circuit_argument_statistics,
                    column_function->short_circuit_eager_argument,
                    column_function->shared_node);
            }
            it = replaced.columns.emplace(column_function, std::move(replaced_function)).first;
        }

        if (it->second)
            res.emplace_back(i, ColumnWithTypeAndName{it->second, columns[i].type, ""});
    }
    return res;
}

void ColumnFunction::applyReplacements(ColumnsWithTypeAndName & columns, Replacements && replacements)
{
    for (auto & [i, replacement] : replacements)
    {
        columns[i].column = std::move(replacement.column);
        columns[i].type = std::move(replacement.type);
    }
}

ColumnWithTypeAndName ColumnFunction::reduceImpl(bool dry_run, ReducedColumns & reduced, bool keep_replicated) const
{
    if (const auto * reduced_column = reduced.find(*this))
    {
        chassert(reduced_column->column->size() == elements_size);
        auto result = *reduced_column;
        if (!keep_replicated)
            result.column = result.column->convertToFullColumnIfReplicated();
        return result;
    }

    auto args = function->getArgumentTypes().size();
    auto captured = captured_columns.size();

    if (args != captured)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot call function {} because is has {} "
                        "arguments but {} columns were captured.",
                        function->getName(), toString(args), toString(captured));

    ColumnsWithTypeAndName columns = captured_columns;
    /// Arguments of lazy executed function can also be lazy executed.
    if (is_short_circuit_argument)
    {
        IFunction::ShortCircuitSettings settings;
        /// We shouldn't execute all arguments if this function is short circuit,
        /// because it will handle lazy executed arguments by itself.
        /// Execute only arguments with disabled lazy execution.
        /// A function with commutative arguments can have another argument chosen to be executed first.
        if (function->isShortCircuit(settings, args))
        {
            if (short_circuit_eager_argument)
                settings.arguments_with_disabled_lazy_execution = {*short_circuit_eager_argument};

            for (size_t i : settings.arguments_with_disabled_lazy_execution)
            {
                if (const ColumnFunction * arg = checkAndGetShortCircuitArgument(columns[i].column))
                    columns[i] = arg->reduceImpl(dry_run, reduced);
            }

            /// The lazy executed arguments run on a subset of these rows, so the columns reduced on all of them can be reused.
            if (!reduced.columns.empty())
            {
                ReplacedColumns replaced;
                applyReplacements(columns, getReplacements(columns, *function, reduced, replaced));
            }
        }
        else
        {
            for (auto & col : columns)
            {
                if (const ColumnFunction * arg = checkAndGetShortCircuitArgument(col.column))
                    col = arg->reduceImpl(dry_run, reduced, /*keep_replicated=*/ true);
            }
        }
    }

    ColumnWithTypeAndName res{nullptr, function->getResultType(), ""};

    ExpressionActions::checkQueryCancellationIfRequested();

    ProfileEvents::increment(ProfileEvents::FunctionExecute);
    if (is_function_compiled)
        ProfileEvents::increment(ProfileEvents::CompiledFunctionExecute);

    /// Sibling lazy arguments can independently filter or compact the same indexes.
    /// Restore sharing only when the complete row mappings and nested sizes agree.
    if (is_short_circuit_argument && columns.size() > 1)
    {
        const ColumnReplicated * first = nullptr;
        for (auto & argument : columns)
        {
            const auto * replicated = typeid_cast<const ColumnReplicated *>(argument.column.get());
            if (!replicated)
                continue;
            if (!first)
            {
                first = replicated;
                continue;
            }
            const auto & indexes = replicated->getIndexesColumn();
            const auto & common = first->getIndexesColumn();
            if (indexes != common && replicated->getNestedColumn()->size() == first->getNestedColumn()->size()
                && indexes->getDataType() == common->getDataType() && indexes->getRawData() == common->getRawData())
                argument.column = ColumnReplicated::create(replicated->getNestedColumn(), common);
        }
    }

    /// Filtering a lazy branch removes indexes, but its nested values may still
    /// contain invalid arguments from rows skipped by the short-circuit mask.
    if (is_short_circuit_argument && std::ranges::any_of(columns, [](const auto & arg) { return arg.column->isReplicated(); }))
    {
        Columns compact;
        compact.reserve(columns.size());
        for (const auto & arg : columns)
            compact.push_back(arg.column);
        compactReplicatedColumns(compact);
        for (size_t i = 0; i < columns.size(); ++i)
            columns[i].column = std::move(compact[i]);
    }

    res.column = function->execute(columns, res.type, elements_size, dry_run);
    /// A nested ordinary function can execute on the distinct rows before replication.
    /// Materialize only for consumers that need a full column, including on cache hits.
    if (!keep_replicated || recursively_convert_result_to_full_column_if_low_cardinality)
        res.column = res.column->convertToFullColumnIfReplicated();

    const auto * replicated = typeid_cast<const ColumnReplicated *>(res.column.get());
    if (!columnMatchesType(replicated ? *replicated->getNestedColumn() : *res.column, *res.type))
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unexpected return type from {}. Expected {}. Got {}",
            function->getName(),
            res.type->getName(),
            res.column->getName());
    if (recursively_convert_result_to_full_column_if_low_cardinality)
    {
        res.column = recursiveRemoveLowCardinality(res.column);
        res.type = recursiveRemoveLowCardinality(res.type);
    }

    if (shared_node)
        reduced.columns.emplace(ReducedColumns::getKey(*this), res);
    return res;
}

ColumnPtr ColumnFunction::recursivelyConvertResultToFullColumnIfLowCardinality() const
{
    return ColumnFunction::create(
        elements_size,
        function,
        captured_columns,
        is_short_circuit_argument,
        is_function_compiled,
        /*recursively_convert_result_to_full_column_if_low_cardinality_=*/ true,
        allow_lazy_replicated_captures,
        short_circuit_argument_statistics,
        short_circuit_eager_argument,
        shared_node);
}

void ColumnFunction::forEachMutableSubcolumn(MutableColumnCallback callback)
{
    for (auto & column : captured_columns)
    {
        WrappedPtr wrapped = column.column;
        callback(wrapped);
        column.column = std::move(wrapped).detach();
    }
}

void ColumnFunction::forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback)
{
    for (auto & column : captured_columns)
    {
        auto & mutable_column = column.column->assumeMutableRef();
        callback(mutable_column);
        mutable_column.forEachMutableSubcolumnRecursively(callback);
    }
}

void ColumnFunction::forEachSubcolumn(ColumnCallback callback) const
{
    for (const auto & column : captured_columns)
        callback(column.column);
}

void ColumnFunction::forEachSubcolumnRecursively(RecursiveColumnCallback callback) const
{
    for (const auto & column : captured_columns)
    {
        callback(*column.column);
        column.column->forEachSubcolumnRecursively(callback);
    }
}

const ColumnFunction * checkAndGetShortCircuitArgument(const ColumnPtr & column)
{
    const auto * column_function = typeid_cast<const ColumnFunction *>(column.get());
    if (column_function && column_function->isShortCircuitArgument())
        return column_function;
    return nullptr;
}

}
