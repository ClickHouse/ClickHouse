#include <Columns/ColumnConst.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Compression/CompressionCodecQuantized.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <Common/Exception.h>
#include <Common/VectorQuantizer.h>
#include <Common/typeid_cast.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/productQuantization.h>
#include <Functions/vectorQuantization.h>
#include <IO/ReadSettings.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinLazyColumnsStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <limits>
#include <ranges>
#include <unordered_set>

namespace DB::Setting
{
    extern const SettingsFloat vector_search_index_fetch_multiplier;
    extern const SettingsBool vector_search_quantized_codes_with_rescoring;
    extern const SettingsBool vector_search_use_quantized_codes;
    extern const SettingsBool vector_search_lazy_materialization_after_rescoring;
}

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_SETTING_VALUE;
    extern const int LOGICAL_ERROR;
}
}

namespace DB::QueryPlanOptimizations
{

/// "Quantized-codes" brute-force vector search optimization.
///
/// This is the brute-force counterpart of the vector-similarity-index optimization in useVectorSearch.cpp. It targets
/// tables that do NOT have a vector similarity index but DO have a vector column carrying a `Quantized(...)` codec, which
/// stores a compact quantized companion stream exposed as the subcolumn `<column>.quantized`. The codes are tiny (e.g.
/// 12 bytes) compared to the full-precision vector (e.g. 960 * 4 bytes), so we can rank cheaply over the codes first and
/// only read the heavy vector for the survivors.
///
/// For a query of the form
///     SELECT [...] FROM tab WHERE [...] ORDER BY L2Distance(vec, ref) LIMIT k
/// we rewrite the plan into a two-stage "shortlist then rescore":
///
///     LimitStep (k)                                            [outer: final top-k]
///       SortingStep (L2Distance(vec, ref) ASC)
///         ExpressionStep (_distance := L2Distance(vec, ref))   [rescore against full precision]
///           LimitStep (k')                                     [inner: shortlist, k' = k * fetch_multiplier]
///             SortingStep (_approx ASC)
///               ExpressionStep (_approx := quantizeDistance(vec.quantized, ref, ...))  [approximate, codes only]
///                 (FilterStep)                                 [the WHERE/PREWHERE predicate]
///                   ReadFromMergeTree (..., vec.quantized)     [reads the small codes subcolumn]
///
/// We do NOT defer the heavy vector column here. The general lazy-materialization optimization
/// (optimizeLazyMaterialization2) runs after this pass and fires on the inner LimitStep (k' <=
/// query_plan_max_limit_for_lazy_materialization), automatically reading `vec` only for the k' shortlisted rows. The
/// outer stage then rescores those k' rows against the full-precision vector and returns the exact top-k.
/// With `vector_search_lazy_materialization_after_rescoring`, the plan is first split on the outer LimitStep, so the other
/// returned columns are read for the final k rows only, and the shortlist is built on the main branch of that split.
/// With `vector_search_quantized_codes_with_rescoring = 0`, there is no shortlist: the original sort ranks by `_approx`.
namespace
{

/// If the storage column `search_column` carries a `Quantize(...)` codec, return its parameters.
/// Also returns the element type of the search column through `element_type`.
std::optional<QuantizedCodecParams> findQuantizeCodecParams(
    const ReadFromMergeTree & read_step, const String & search_column, DataTypePtr & element_type)
{
    for (const auto & column : read_step.getStorageMetadata()->getColumns())
    {
        if (column.name != search_column)
            continue;
        const auto * array_type = typeid_cast<const DataTypeArray *>(column.type.get());
        auto params = tryExtractQuantizedCodecParams(column.codec);
        if (!params || !array_type)
            return {};
        element_type = array_type->getNestedType();
        return params;
    }
    return {};
}

constexpr auto returned_columns_row_index_name = "__vector_search_row_index";

/// Brute-force vector search over a vector column carrying a `Quantized(...)` codec: rewrite ORDER BY distance LIMIT
/// into a two-stage shortlist (over the quantized codes subcolumn) + rescore (against the full-precision vector).
bool rewriteToShortlist(
    QueryPlan::Node * limit_node, QueryPlan & query_plan, QueryPlan::Nodes & nodes,
    const Optimization::ExtraSettings & settings, const QueryPlanOptimizationSettings & optimization_settings,
    bool split_returned_columns)
{
    /// Expect this query plan (same shape as the index optimization's first pass):
    /// LimitStep -> SortingStep -> ExpressionStep -> (optional FilterStep) -> ReadFromMergeTree

    const size_t max_limit_for_lazy_materialization = optimization_settings.max_limit_for_lazy_materialization;
    auto * limit_step = typeid_cast<LimitStep *>(limit_node->step.get());
    if (!limit_step || limit_node->children.size() != 1)
        return false;

    QueryPlan::Node * sorting_node = limit_node->children.front();
    auto * sorting_step = typeid_cast<SortingStep *>(sorting_node->step.get());
    if (!sorting_step || sorting_step->getType() != SortingStep::Type::Full || sorting_node->children.size() != 1)
        return false;

    QueryPlan::Node * expression_node = sorting_node->children.front();
    auto * expression_step = typeid_cast<ExpressionStep *>(expression_node->step.get());
    if (!expression_step || expression_node->children.size() != 1)
        return false;

    /// Descend through the chain of Expression/Filter steps between the rescore expression and the read until we reach
    /// ReadFromMergeTree. The chain holds the WHERE predicate - either as a FilterStep, or (when moved to PREWHERE) as
    /// a rename ExpressionStep with the actual filter inside the reader. We collect the chain so we can splice the
    /// shortlist ABOVE all of it: this way every filter prefilters the approximate ranking. The codes subcolumn is then
    /// propagated up through the chain (the steps would otherwise drop it as an unknown column).
    VectorWithMemoryTracking<QueryPlan::Node *> chain_nodes; /// ordered top (just below the rescore expression) to bottom (just above read)
    QueryPlan::Node * read_node = expression_node->children.front();
    ReadFromMergeTree * read_step = nullptr;
    while (true)
    {
        read_step = typeid_cast<ReadFromMergeTree *>(read_node->step.get());
        if (read_step)
            break;
        if (!typeid_cast<ExpressionStep *>(read_node->step.get()) && !typeid_cast<FilterStep *>(read_node->step.get()))
            return false;
        if (read_node->children.size() != 1)
            return false;
        chain_nodes.push_back(read_node);
        read_node = read_node->children.front();
    }

    /// Leave the vector-similarity-index path alone: if the first pass claimed this read for the index, do not engage
    /// the codes optimization. (PREWHERE is fine - it prefilters inside the reader.)
    /// A parallel-replicas read is rewritten too: each replica shortlists below its own LIMIT before the initiator merges.
    if (read_step->getVectorSearchParameters().has_value())
        return false;

    /// The two-stage rewrite (shortlist over quantized codes + exact rescore) is an approximate search, so it is opt-in:
    /// by default an ORDER BY distance LIMIT on a Quantize-coded column runs as an exact full-precision scan. Only engage
    /// when the user asks for it via `vector_search_use_quantized_codes`.
    if (!read_step->getContext()->getSettingsRef()[Setting::vector_search_use_quantized_codes])
        return false;

    /// The shortlist uses internal functions (`__quantizeDistance`/`__productQuantizationDistance`) that are not registered in
    /// FunctionFactory, so a remote node could not deserialize the plan: do not rewrite the plan the initiator serializes.
    /// Each plan fragment is re-optimized with this setting off, so the shortlist is still built inside a fragment.
    if (settings.make_distributed_plan)
        return false;

    /// Number of rows the final top-k needs (includes any OFFSET).
    const size_t n = limit_step->getLimitForSorting();
    if (n == 0 || n > settings.max_limit_for_vector_search_queries)
        return false;

    /// The inner shortlist LimitStep is plain. WITH TIES (rows tied with the boundary distance) and read-till-end
    /// (totals / exact_rows_before_limit) semantics would be violated if the approximate stage dropped those rows
    /// before the original limit sees them, so do not rewrite in those cases.
    if (limit_step->withTies() || limit_step->alwaysReadTillEnd())
        return false;

    /// Read the ORDER BY clause: it must be a single distance_function(vec, reference_vector).
    const auto & sort_description = sorting_step->getSortDescription();
    if (sort_description.size() != 1)
        return false;
    const String & sort_column = sort_description.front().column_name;

    const ActionsDAG & expression = expression_step->getExpression();
    /// A row-changing action (e.g. arrayJoin) in this expression expands rows before the sort/limit. Splicing the inner
    /// shortlist limit below it would cut rows before the expansion and change the result cardinality, so bail out.
    if (expression.hasArrayJoin())
        return false;
    const ActionsDAG::Node * sort_column_node = expression.tryFindInOutputs(sort_column);
    if (sort_column_node == nullptr || sort_column_node->type != ActionsDAG::ActionType::FUNCTION)
        return false;

    const String & function_name = sort_column_node->function_base->getName();
    /// dotProduct is intentionally unsupported: the codes path ranks ascending by a distance.
    if (function_name != "L2Distance" && function_name != "cosineDistance")
        return false;
    const int sort_direction = sort_description.front().direction;
    if (sort_direction != 1)
        return false;
    const bool is_l2 = function_name == "L2Distance";

    /// Extract the search column and the reference vector from distance_function(vec, [reference_vector]).
    VectorWithMemoryTracking<Float64> reference_vector;
    String search_column;
    for (const auto * child : sort_column_node->children)
    {
        if (child->type == ActionsDAG::ActionType::ALIAS)
        {
            const auto * search_column_node = child->children.at(0);
            if (search_column_node->type == ActionsDAG::ActionType::INPUT)
                search_column = search_column_node->result_name;
        }
        else if (child->type == ActionsDAG::ActionType::INPUT)
        {
            search_column = child->result_name;
        }
        else if (child->type == ActionsDAG::ActionType::COLUMN)
        {
            const auto * data_type_array = typeid_cast<const DataTypeArray *>(child->result_type.get());
            if (data_type_array == nullptr)
                continue;
            /// An integer literal such as `[105, 119, 97]` is an Array(UInt8), Array(Int8) or wider integer array.
            const auto & nested = data_type_array->getNestedType();
            if (!isFloat(nested) && !isNativeInteger(nested))
                continue;

            Field field = child->column->getField();
            if (field.getType() != Field::Types::Array)
                continue;
            for (const auto & value : field.safeGet<Array>())
            {
                if (value.getType() == Field::Types::Float64)
                    reference_vector.push_back(value.safeGet<Float64>());
                else if (value.getType() == Field::Types::UInt64)
                    reference_vector.push_back(static_cast<Float64>(value.safeGet<UInt64>()));
                else if (value.getType() == Field::Types::Int64)
                    reference_vector.push_back(static_cast<Float64>(value.safeGet<Int64>()));
                else
                    return false;
            }
        }
    }

    if (search_column.empty() || reference_vector.empty())
        return false;

    /// The search column must carry a `Quantize(...)` codec; its parameters describe the codes subcolumn. Resolve the
    /// name to the exact storage column first. It is either already a storage column - including a genuinely dotted one,
    /// such as a `Nested` component `n.vec` or even `n.values.id` - or it carries the table qualifier which the analyzer
    /// prepends (`__table1.vec`). Peel the leading component only when it is a proven qualifier, i.e. when the full name
    /// is not a column of this table while the remainder is. Peeling based on the codec lookup alone would turn
    /// `n.values.id` into `values.id` and, if that column happens to carry the codec, rank the shortlist by a different
    /// vector column instead of leaving the query exact. Same rule as in `useVectorSearch.cpp`.
    const auto & storage_columns = read_step->getStorageMetadata()->getColumns();
    auto is_storage_column = [&storage_columns](const String & column_name)
    {
        return storage_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, column_name);
    };

    if (!is_storage_column(search_column) && search_column.contains('.'))
    {
        const String unqualified = search_column.substr(search_column.find('.') + 1);
        if (is_storage_column(unqualified))
            search_column = unqualified;
    }

    DataTypePtr element_type;
    auto params = findQuantizeCodecParams(*read_step, search_column, element_type);
    if (!params)
        return false;

    /// The stored codes of an Array(UInt8) column were computed from shifted elements, shift the reference vector the same way.
    if (WhichDataType(element_type).isUInt8() && quantizedCodecShiftsUInt8(params->method))
        for (auto & value : reference_vector)
            value -= static_cast<Float64>(QUANTIZED_CODEC_UINT8_SHIFT);

    /// The rewrite introduces internal columns named `__quantize_*` (the approximate-distance sort key and the constant
    /// function arguments). Blocks permit duplicate column names, so if a column with such a name already flows into the
    /// shortlist the sort key could bind to the user column (or the header build could throw on a type mismatch). Bail
    /// to the exact path on any collision rather than rewrite against an ambiguous header.
    for (const auto & col : expression_node->children.front()->step->getOutputHeader()->getColumnsWithTypeAndName())
        if (col.name.starts_with("__quantize_"))
            return false;
    /// Lazy materialization moves columns of the read to a lazy read that adds them back above the LIMIT.
    for (const auto & name : read_step->getColumnsReadLazily())
        if (name.starts_with("__quantize_"))
            return false;

    const String codes_column = search_column + "." + SerializationQuantizedVector::subcolumn_name;
    const String & method = params->method;
    const UInt64 dimensions = params->dimensions;
    const UInt64 bits = params->bits;
    /// The trained `product` method also needs the per-part codebook subcolumn, and ranks with `productQuantizationDistance`.
    const bool is_pq = method == "product";
    const String codebook_column = search_column + "." + SerializationQuantizedVector::product_quantization_subcolumn_name;

    /// ClickHouse lets a physical dotted column shadow a subcolumn (`ColumnsDescription::tryGetColumn` returns the
    /// physical column first). If the table also declares a physical column named like one of these companions - e.g.
    /// `vec Array(Float32) CODEC(Quantize(...))` alongside a physical `vec.quantized` - then resolving the codes/codebook
    /// column by name below would bind that physical column instead of the companion subcolumn and rank the shortlist on
    /// unrelated bytes (silently, when the widths happen to match). Leave the query exact in that case: the same
    /// fall-back-to-exact this rewrite already takes wherever it cannot apply cleanly.
    if (storage_columns.has(codes_column) || (is_pq && storage_columns.has(codebook_column)))
        return false;

    /// `rabitq`/`turboquant` are cosine-only estimators (they drop the vector norm). For an L2Distance query their
    /// shortlist ranks by the angle and the exact rescore ranks by L2Distance. The final distances are exact, but the
    /// recall depends on how much the vector norms vary: a true L2-nearest row can be missing from the shortlist if its
    /// norm differs much from that of the reference vector. For normalized vectors, both rankings are the same.
    const bool is_l2_shortlist = is_l2 && (is_pq || VectorQuantizer::supportsL2(method));

    /// Shortlist size k' = k * fetch_multiplier, clamped so that the inner LimitStep stays eligible for lazy
    /// materialization of the heavy vector column.
    auto context = read_step->getContext();
    const bool with_rescoring = context->getSettingsRef()[Setting::vector_search_quantized_codes_with_rescoring];
    if (!with_rescoring && is_l2 && !is_l2_shortlist)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Method '{}' of the Quantized codec of column {} cannot estimate L2Distance. "
            "Set vector_search_quantized_codes_with_rescoring = 1", method, search_column);
    /// The codes of a shifted `UInt8` column estimate the distance between the shifted vectors, which is a different cosine.
    if (!with_rescoring && !is_l2 && WhichDataType(element_type).isUInt8() && quantizedCodecShiftsUInt8(method))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Method '{}' of the Quantized codec of column {} cannot estimate cosineDistance over Array(UInt8). "
            "Set vector_search_quantized_codes_with_rescoring = 1", method, search_column);

    const float fetch_multiplier = with_rescoring ? context->getSettingsRef()[Setting::vector_search_index_fetch_multiplier] : 1.0f;
    /// Reject the same invalid values as the vector-similarity-index path (see MergeTreeIndexVectorSimilarity.cpp), so
    /// `vector_search_index_fetch_multiplier` means the same thing on both access paths instead of silently collapsing
    /// (non-finite / non-positive) or inflating (huge / overflowing) the shortlist.
    static constexpr double MAX_FETCH_MULTIPLIER = 1000.0;
    if (!std::isfinite(fetch_multiplier) || fetch_multiplier <= 0.0f
        || static_cast<double>(fetch_multiplier) > MAX_FETCH_MULTIPLIER
        || !std::isfinite(static_cast<double>(fetch_multiplier) * static_cast<double>(n)))
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "Setting 'vector_search_index_fetch_multiplier' must be greater than 0.0 and less than {}", MAX_FETCH_MULTIPLIER);
    size_t k_prime = n;
    if (fetch_multiplier > 1.0f)
    {
        /// Compare the product with the range of size_t while it is still a double: for a LIMIT close to the maximum of
        /// UInt64 the product exceeds that range, and the conversion of such a value is undefined behavior (the same fix
        /// as in the vector-similarity-index path).
        const double scaled_limit = static_cast<double>(n) * static_cast<double>(fetch_multiplier);
        k_prime = (scaled_limit >= static_cast<double>(std::numeric_limits<size_t>::max()))
            ? std::numeric_limits<size_t>::max()
            : static_cast<size_t>(scaled_limit);
    }
    if (max_limit_for_lazy_materialization != 0)
        k_prime = std::min(k_prime, max_limit_for_lazy_materialization);
    k_prime = std::max(k_prime, n);

    /// The rewrite adds columns to the read step and to each step of the chain. These steps keep the order of the
    /// columns of one name, so the names connect each expression to its new input. So the names must connect them now.
    const auto reads_by_names = [](const QueryPlan::Node * node)
    {
        if (const auto * chain_expression = typeid_cast<const ExpressionStep *>(node->step.get()))
            return chain_expression->readsByNames();
        return typeid_cast<const FilterStep &>(*node->step).readsByNames();
    };
    if (!expression_step->readsByNames() || !std::ranges::all_of(chain_nodes, reads_by_names))
        return false;

    /// All checks passed - rewrite the plan.

    /// 0. Move the wide returned columns to a lazy read above the final LIMIT (it costs a round of reads of its own).
    auto are_wide_columns = [&](const Names & columns)
    {
        static constexpr size_t min_uncompressed_bytes_per_row = 64;
        /// Without a cache, that round waits for object storage requests, which narrower columns do not pay back.
        static constexpr size_t min_uncompressed_bytes_per_row_without_cache = 1000;

        const auto read_settings = context->getReadSettings();
        bool any_part_without_cache = false;

        /// Compact parts do not know their column sizes from memory, so only the other parts are measured.
        size_t rows = 0;
        size_t bytes = 0;
        for (const auto & part : read_step->getParts())
        {
            const auto & storage = part.data_part->getDataPartStorage();
            if (storage.isStoredOnRemoteDisk() && !read_settings.read_through_distributed_cache
                && !(read_settings.enable_filesystem_cache && storage.getCacheName().has_value()))
                any_part_without_cache = true;

            const auto sizes = part.data_part->getColumnAndSubcolumnSizes(
                columns, storage_columns, /*with_columns=*/ true, /*only_from_memory=*/ true);
            if (!sizes)
                continue;
            size_t part_bytes = 0;
            for (const auto & [name, size] : *sizes)
                part_bytes += size.data_uncompressed;
            if (part_bytes == 0)
                continue;
            rows += part.data_part->rows_count;
            bytes += part_bytes;
        }
        if (rows == 0)
            return false;
        return bytes >= (any_part_without_cache ? min_uncompressed_bytes_per_row_without_cache : min_uncompressed_bytes_per_row) * rows;
    };

    if (split_returned_columns && k_prime > n && optimization_settings.optimize_lazy_materialization
        && context->getSettingsRef()[Setting::vector_search_lazy_materialization_after_rescoring]
        && optimizeLazyMaterialization2(
            *limit_node, query_plan, nodes, optimization_settings, settings, max_limit_for_lazy_materialization,
            returned_columns_row_index_name, are_wide_columns))
    {
        /// The main branch is the first input of `JoinLazyColumnsStep`, below the expressions over the lazily read columns.
        QueryPlan::Node * node = limit_node;
        while (typeid_cast<ExpressionStep *>(node->step.get()) && node->children.size() == 1)
            node = node->children.front();

        if (!typeid_cast<JoinLazyColumnsStep *>(node->step.get()) || node->children.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected JoinLazyColumnsStep in the plan split at the final LIMIT");

        /// The split merges the expressions of the chain, which can show that the vector is computed from the stored column.
        /// The codes do not describe it then, and the query stays exact.
        rewriteToShortlist(node->children.front(), query_plan, nodes, settings, optimization_settings, /*split_returned_columns=*/ false);
        return true;
    }

    /// 1. Pull the codes subcolumn (and, for the trained `product` method, the per-part codebook subcolumn) into the read
    /// list.
    VectorWithMemoryTracking<String> extra_columns{codes_column};
    if (is_pq)
        extra_columns.push_back(codebook_column);
    for (const auto & extra_column : extra_columns)
        read_step->addReadColumn(extra_column);

    /// 2. Propagate the extra subcolumns up through the filter/rename chain (bottom-up), so they are available where we
    /// splice the shortlist (above all filters). Each Expression/Filter step would otherwise drop them.
    SharedHeader child_output = read_step->getOutputHeader();
    for (auto * chain_node : chain_nodes | std::views::reverse)
    {
        auto * chain_expression = typeid_cast<ExpressionStep *>(chain_node->step.get());
        auto * chain_filter = typeid_cast<FilterStep *>(chain_node->step.get());

        if (chain_expression || chain_filter)
        {
            /// Nothing declines between the take and the replacement.
            auto chain_dag = chain_expression ? chain_expression->takeExpression().dag : chain_filter->takeExpression().dag;
            for (const auto & extra_column : extra_columns)
            {
                if (chain_dag.tryFindInOutputs(extra_column))
                    continue;
                const auto & extra_type = child_output->getByName(extra_column).type;
                const auto & extra_input = chain_dag.addInput(extra_column, extra_type);
                chain_dag.getOutputs().push_back(&extra_input);
            }

            auto chain_actions = BoundActions::bindByNames(std::move(chain_dag), *child_output);
            if (chain_expression)
                chain_expression->replaceExpression(child_output, std::move(chain_actions));
            else
                /// The new outputs are after the filter column.
                chain_filter->replaceExpression(child_output, std::move(chain_actions), chain_filter->getFilterOutput());
        }
        else
            chain_node->step->updateInputHeader(child_output);
        child_output = chain_node->step->getOutputHeader();
    }

    /// `child_output` is now the header just below the splice point (top of the chain, or the read if no chain), with
    /// the codes subcolumn carried through.
    SharedHeader inner_input_header = child_output;
    QueryPlan::Node * inner_child_node = chain_nodes.empty() ? read_node : chain_nodes.front();

    /// 3. Build the approximate-distance expression: `quantizeDistance` for the data-independent methods, or
    ///    `productQuantizationDistance` (with the per-part codebook) for the trained `product` method.
    static constexpr auto approx_column_name = "__quantize_approx_distance";
    ActionsDAG approx_dag(inner_input_header->getColumnsWithTypeAndName());
    const auto & code_node = approx_dag.findInOutputs(codes_column);

    auto reference_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeFloat64>());
    Array reference_field_array;
    reference_field_array.reserve(reference_vector.size());
    for (Float64 value : reference_vector)
        reference_field_array.emplace_back(value);
    const auto & reference_node = approx_dag.addColumn(
        reference_type->createColumnConst(1, Field(reference_field_array)), reference_type, "__quantize_reference");

    auto string_type = make_intrusive<DataTypeString>();
    const auto & method_node = approx_dag.addColumn(
        string_type->createColumnConst(1, Field(method)), string_type, "__quantize_method");

    auto uint64_type = make_intrusive<DataTypeUInt64>();
    const auto & dimensions_node = approx_dag.addColumn(
        uint64_type->createColumnConst(1, Field(dimensions)), uint64_type, "__quantize_dimensions");
    const auto & bits_node = approx_dag.addColumn(
        uint64_type->createColumnConst(1, Field(bits)), uint64_type, "__quantize_bits");

    auto uint8_type = make_intrusive<DataTypeUInt8>();
    const auto & is_l2_node = approx_dag.addColumn(
        uint8_type->createColumnConst(1, Field(static_cast<UInt64>(is_l2_shortlist ? 1 : 0))), uint8_type, "__quantize_is_l2");

    const ActionsDAG::Node * approx_node = nullptr;
    if (is_pq)
    {
        /// _approx := __pqDistance(vec.quantized, vec.pq_codebook, ref, dim, m, nbits, is_l2). The codebook is read as a
        /// per-part broadcast column; `bits` carries nbits for the `product` method. `__productQuantizationDistance` is an internal function
        /// built directly (not resolved through FunctionFactory) so it is not exposed as a public SQL function.
        const auto & codebook_node = approx_dag.findInOutputs(codebook_column);
        const auto & m_node = approx_dag.addColumn(
            uint64_type->createColumnConst(1, Field(static_cast<UInt64>(params->m))), uint64_type, "__quantize_m");
        ActionsDAG::NodeRawConstPtrs distance_arguments{
            &code_node, &codebook_node, &reference_node, &dimensions_node, &m_node, &bits_node, &is_l2_node};
        approx_node = &approx_dag.addFunction(createInternalFunctionPQDistanceResolver(), std::move(distance_arguments), approx_column_name);
    }
    else
    {
        /// _approx := __quantizeDistance(vec.quantized, ref, method, dim, bits, is_l2) (internal function, see above).
        ActionsDAG::NodeRawConstPtrs distance_arguments{
            &code_node, &reference_node, &method_node, &dimensions_node, &bits_node, &is_l2_node};
        approx_node = &approx_dag.addFunction(createInternalFunctionQuantizeDistanceResolver(), std::move(distance_arguments), approx_column_name);
    }
    approx_dag.getOutputs().push_back(approx_node);

    /// The codes column (and, for pq, the per-part codebook) are inputs to the distance function. Drop them from the
    /// outputs so they are not carried into - and materialized by - the SortingStep. This is critical for pq, whose
    /// codebook is a large FixedString broadcast as a ColumnConst: the MergeSortingTransform would otherwise expand it
    /// to one full copy per buffered row, exhausting memory on a wide-vector corpus. The nodes stay in the DAG as
    /// consumed inputs (the distance function above still references them).
    /// Exception: keep a companion subcolumn that the rescore expression still consumes - e.g. `SELECT vec.quantized
    /// ... ORDER BY distance LIMIT` selects it - otherwise the rescore above the shortlist would lose its input.
    UnorderedSetWithMemoryTracking<std::string_view> needed_above;
    for (const auto * input : expression.getInputs())
        needed_above.insert(input->result_name);
    std::erase_if(approx_dag.getOutputs(), [&](const ActionsDAG::Node * node)
    {
        const bool is_companion = node->result_name == codes_column || (is_pq && node->result_name == codebook_column);
        return is_companion && !needed_above.contains(node->result_name);
    });

    /// 4. Allocate the inner shortlist nodes (expression -> sorting -> limit), bottom-up so headers chain correctly.
    auto & inner_expression_node = nodes.emplace_back();
    inner_expression_node.step = std::make_unique<ExpressionStep>(inner_input_header, std::move(approx_dag));
    if (with_rescoring)
        inner_expression_node.step->setStepDescription("quantized shortlist approximate distance");
    else
        inner_expression_node.step->setStepDescription("quantized codes approximate distance");
    inner_expression_node.children = {inner_child_node};

    if (!with_rescoring)
    {
        /// Replace the distance node in place: all its consumers get the approximate distance, and the header is unchanged.
        const auto & approx_header = inner_expression_node.step->getOutputHeader();
        /// Nothing declines between the take and the replacement. The nodes keep their addresses.
        ActionsDAG rescore_expression = expression_step->takeExpression().dag;
        const ActionsDAG::Node * converted = &rescore_expression.addInput(approx_column_name, approx_header->getByName(approx_column_name).type);
        if (is_l2)
        {
            /// The estimators return the squared L2 distance, slightly negative for a near match due to rounding.
            auto float32_type = make_intrusive<DataTypeFloat32>();
            const auto & zero_node = rescore_expression.addColumn(float32_type->createColumnConst(1, Field(0.0)), float32_type, "__quantize_zero");
            converted = &rescore_expression.addFunction(FunctionFactory::instance().get("greatest", context), {converted, &zero_node}, {});
            converted = &rescore_expression.addFunction(FunctionFactory::instance().get("sqrt", context), {converted}, {});
        }
        if (!converted->result_type->equals(*sort_column_node->result_type))
            converted = &rescore_expression.addCast(*converted, sort_column_node->result_type, {}, context);
        const_cast<ActionsDAG::Node &>(*sort_column_node) = ActionsDAG::createAlias(*converted, sort_column_node->result_name);

        /// Keep the inputs, so that an unused one is not passed through.
        rescore_expression.removeUnusedActions(/*allow_remove_inputs=*/false);
        expression_node->children = {&inner_expression_node};
        expression_step->replaceExpression(approx_header, BoundActions::bindByNames(std::move(rescore_expression), *approx_header));
        if (settings.remove_unused_columns)
            removeUnusedColumns(*expression_node, RemoveUnusedColumnsMode::Local);
        return true;
    }

    SortDescription approx_sort_description;
    approx_sort_description.emplace_back(approx_column_name, approx_column_name, /*direction=*/1, /*nulls_direction=*/1);

    auto & inner_sorting_node = nodes.emplace_back();
    inner_sorting_node.step = std::make_unique<SortingStep>(
        inner_expression_node.step->getOutputHeader(), approx_sort_description, k_prime, sorting_step->getSettings());
    inner_sorting_node.step->setStepDescription("quantized shortlist sort");
    inner_sorting_node.children = {&inner_expression_node};

    auto & inner_limit_node = nodes.emplace_back();
    inner_limit_node.step = std::make_unique<LimitStep>(inner_sorting_node.step->getOutputHeader(), k_prime, /*offset=*/0);
    inner_limit_node.step->setStepDescription("quantized shortlist limit");
    inner_limit_node.children = {&inner_sorting_node};

    /// 5. Discard the approximate-distance column at the top of the shortlist. Nothing above consumes it, and an
    /// unconsumed input is carried through to the block, which would widen the rescore expression's output by one
    /// trailing column while every step above the splice keeps the width it was created with. Listing every shortlist
    /// column as an input is what makes them consumed, so only the columns kept as outputs survive.
    ActionsDAG discard_approx_dag;
    SharedHeader shortlist_header = inner_limit_node.step->getOutputHeader();
    VectorWithMemoryTracking<const ActionsDAG::Node *> shortlist_inputs;
    shortlist_inputs.reserve(shortlist_header->columns());
    for (const auto & shortlist_column : *shortlist_header)
        shortlist_inputs.push_back(&discard_approx_dag.addInput(shortlist_column.name, shortlist_column.type));
    for (size_t pos = 0; pos < shortlist_header->columns(); ++pos)
        if (shortlist_header->getByPosition(pos).name != approx_column_name)
            discard_approx_dag.getOutputs().push_back(shortlist_inputs[pos]);

    auto discard_approx_step = std::make_unique<ExpressionStep>(shortlist_header, std::move(discard_approx_dag));
    discard_approx_step->setStepDescription("quantized shortlist discard approximate distance");

    auto & discard_approx_node = nodes.emplace_back();
    discard_approx_node.step = std::move(discard_approx_step);
    discard_approx_node.children = {&inner_limit_node};

    /// 6. Splice the shortlist above the whole filter/rename chain (between the rescore expression and the chain top).
    /// The rescore expression keeps its output header because the extra codes columns are consumed by it and the
    /// approximate distance was discarded above. The general lazy-materialization pass will later defer the heavy
    /// vector column on the inner LimitStep (descending through the chain's Expression/Filter steps), so `vec` is
    /// read only for the k' shortlisted rows.
    expression_node->children = {&discard_approx_node};
    const auto & rescore_input_header = discard_approx_node.step->getOutputHeader();
    expression_step->replaceExpression(
        rescore_input_header, BoundActions::bindByNames(expression_step->takeExpression().dag, *rescore_input_header));

    return true;
}

}

bool optimizeVectorSearchWithQuantizedCodes(
    QueryPlan::Node & /*root*/, Stack & stack, QueryPlan & query_plan, QueryPlan::Nodes & nodes,
    const Optimization::ExtraSettings & settings, const QueryPlanOptimizationSettings & optimization_settings)
{
    return rewriteToShortlist(stack.back().node, query_plan, nodes, settings, optimization_settings, /*split_returned_columns=*/ true);
}

}
