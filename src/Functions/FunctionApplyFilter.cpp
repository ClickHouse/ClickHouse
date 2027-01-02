#include <memory>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Interpreters/Context.h>
#include <Interpreters/BloomFilter.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <IO/WriteHelpers.h>
#include <Common/CurrentThread.h>
#include <Common/FunctionDocumentation.h>
#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
    extern const Event RuntimeFilterLookupsBeforeBuildFinished;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Converts the mask of a filter to the result type, which is `LowCardinality(UInt8)` for a `LowCardinality` key.
ColumnPtr toResultType(const ColumnPtr & mask, const DataTypePtr & result_type)
{
    const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(result_type.get());
    if (!low_cardinality_type)
        return mask;

    if (const auto * mask_const = typeid_cast<const ColumnConst *>(mask.get()))
        return result_type->createColumnConst(mask->size(), mask_const->getField());

    const auto * mask_column = typeid_cast<const ColumnUInt8 *>(mask.get());
    if (!mask_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter returned a mask of unexpected column {}", mask->getName());

    /// The dictionary is {0, 1}, so the mask is the column of indexes.
    auto dictionary = DataTypeLowCardinality::createColumnUnique(*low_cardinality_type->getDictionaryType());
    const size_t index_of_true = dictionary->uniqueInsert(Field(UInt64(1)));
    chassert(index_of_true == 1);
#if defined(DEBUG_OR_SANITIZER_BUILD)
    for (const auto value : mask_column->getData())
        chassert(value <= index_of_true);
#endif

    return ColumnLowCardinality::create(ColumnPtr(std::move(dictionary)), mask, /*is_shared=*/false);
}

}

/// Special function for JOIN runtime filtering
/// Syntax: __applyFilter(filter_id, key)
/// - filter_id: a String const whose VALUE is the per-plan-build rendezvous id under which the
///   runtime filter is registered in the query-context `IRuntimeFilterLookup`; the build side
///   registers under the same id. Its DAG result NAME is the STABLE structural id
///   (`_runtime_filter_<hash>`), which is what travels into EXPLAIN and the plan-step hash. The const
///   is marked `is_deterministic_constant=false`, so the cache-key paths skip its (volatile) VALUE
///   while still keying on the stable NAME — the id can therefore be serialized for distributed
///   propagation without destabilising plan hashes.
/// - key: Value of any type that is checked to be present in the filter.
/// An empty id (e.g. a placeholder/inert plan) makes the function pass all rows.
/// Returns false if the key should be filtered.
class FunctionApplyFilter final : public IFunction
{
public:
    static constexpr auto name = "__applyFilter";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionApplyFilter>(true); }

    explicit FunctionApplyFilter(bool passes_key_as_is_)
        : passes_key_as_is(passes_key_as_is_)
    {
    }

    [[nodiscard]] String getName() const override { return name; }

    [[nodiscard]] bool isVariadic() const override { return false; }
    [[nodiscard]] bool isInjective(const ColumnsWithTypeAndName &) const override { return false; }

    /// A runtime filter's result is not a pure function of its arguments — it depends on the
    /// dynamically built filter, which differs between executions of the same plan (e.g. recursive
    /// CTE iterations or materialized-view blocks). `isDeterministic() == false` keeps it out of
    /// the query condition cache (which keys on the now-deterministic filter expression and would
    /// otherwise serve a stale per-granule result to a later execution with different keys). We
    /// keep `isDeterministicInScopeOfQuery() == true` so the filter can still be pushed into
    /// PREWHERE: within a single read the built filter is fixed, so the predicate is stable there.
    [[nodiscard]] bool isDeterministic() const override { return false; }

    [[nodiscard]] bool isSuitableForConstantFolding() const override { return false; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return false; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 2; }

    [[nodiscard]] String getSignatureString() const override
    {
        return "(String, Any) -> UInt8";
    }

    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic() const override
    {
        return make_intrusive<DataTypeUInt8>();
    }

    [[nodiscard]] bool useDefaultImplementationForNulls() const override { return false; }

    /// The filter gets the key column as it is, so that its statistics count rows.
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return !passes_key_as_is; }
    [[nodiscard]] bool useDefaultImplementationForLowCardinalityColumns() const override { return !passes_key_as_is; }
    [[nodiscard]] bool useDefaultImplementationForSparseColumns() const override { return !passes_key_as_is; }
    [[nodiscard]] bool useDefaultImplementationForReplicatedColumns() const override { return !passes_key_as_is; }

    /// The result type stays `LowCardinality(UInt8)` for a `LowCardinality` key, because it is in serialized plans.
    using IFunction::getReturnTypeImpl;
    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (passes_key_as_is && hasLowCardinalityTypes(arguments))
        {
            FunctionToOverloadResolverAdaptor resolver(std::make_shared<FunctionApplyFilter>(false));
            return resolver.getReturnType(arguments);
        }

        return IFunction::getReturnTypeImpl(arguments);
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        auto mask = applyFilter(arguments, input_rows_count);
        return toResultType(mask, result_type);
    }

private:
    /// False only in the instance that deduces the result type.
    const bool passes_key_as_is;

    [[nodiscard]] ColumnPtr applyFilter(const ColumnsWithTypeAndName & arguments, size_t input_rows_count) const
    {
        /// The rendezvous id is the VALUE of the const first argument (set at plan build, the same id
        /// the build side registers under). An empty id means an inert/placeholder filter: all rows pass.
        String filter_id;
        if (const auto * id_const = checkAndGetColumnConst<ColumnString>(arguments[0].column.get()))
            filter_id = id_const->getValue<String>();
        else if (const auto * id_column = checkAndGetColumn<ColumnString>(arguments[0].column.get()); id_column && !id_column->empty())
            filter_id = String(id_column->getDataAt(0));

        if (filter_id.empty())
            return DataTypeUInt8().createColumnConst(input_rows_count, true);

        auto query_context = CurrentThread::tryGetQueryContext();
        if (!query_context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Query context is not available for {}", getName());
        auto filter_lookup = query_context->getRuntimeFilterLookup();
        if (!filter_lookup)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter lookup was not initialized");

        /// Look up the filter by the rendezvous id; if it has not been registered yet, all rows pass.
        auto filter = filter_lookup->find(filter_id);
        if (!filter)
            return DataTypeUInt8().createColumnConst(input_rows_count, true);

        /// A registered filter may still be building: it becomes findable after the first build
        /// stream registers it, but is ready only after the last stream merges. The join itself
        /// keeps the result correct, so the block passes through unfiltered; count it so the
        /// window is observable.
        if (!filter->isReady())
        {
            ProfileEvents::increment(ProfileEvents::RuntimeFilterLookupsBeforeBuildFinished);
            filter->recordLookupBeforeReady(input_rows_count);
            return DataTypeUInt8().createColumnConst(input_rows_count, true);
        }

        const auto & data_column = arguments[1];

        return filter->find(data_column);
    }

    /// The answer "all rows pass" can change between blocks, so a header must not declare it as a constant.
    /// A constant false is final: the filter is built and empty.
    [[nodiscard]] ColumnPtr executeImplDryRun(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        auto result = executeImpl(arguments, result_type, input_rows_count);
        return isColumnConst(*result) && result->getBool(0) ? result->convertToFullColumnIfConst() : result;
    }
};

REGISTER_FUNCTION(FilterContains)
{
    factory.registerFunction<FunctionApplyFilter>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS, FunctionFactory::Case::Sensitive);
}

}
