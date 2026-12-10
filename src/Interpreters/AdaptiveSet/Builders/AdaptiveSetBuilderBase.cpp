#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/DiskSet/DiskSet.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

AdaptiveSetBuilderBase::AdaptiveSetBuilderBase(SetPtr set_, FingerprintEncoding encoding_, size_t max_build_workers_)
    : set(std::move(set_))
    , encoding(std::move(encoding_))
    , log(getLogger("AdaptiveSetBuilder"))
    , max_build_workers(max_build_workers_)
{
}

size_t AdaptiveSetBuilderBase::numBuildStages() const
{
    return form_build ? form_build->numStages() : 0;
}

size_t AdaptiveSetBuilderBase::numBuildWorkers(size_t stage) const
{
    return std::min(form_build->numWorkers(stage), max_build_workers);
}

bool AdaptiveSetBuilderBase::buildNext(size_t stage)
{
    return form_build->buildNext(stage);
}

void AdaptiveSetBuilderBase::finishInput()
{
    input_finished.store(true, std::memory_order_release);
    form_build = chooseFormBuild();
}

void AdaptiveSetBuilderBase::publish()
{
    if (!input_finished.load(std::memory_order_relaxed))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The adaptive build of a set is published before its input finished");

    std::optional<AdaptiveSetKeys> keys = form_build ? form_build->finish() : std::nullopt;
    if (keys)
    {
        auto adaptive_set = std::make_unique<AdaptiveSet>(encoding, std::move(*keys));
        LOG_TRACE(log, "The set holds its {} keys as {}", adaptive_set->getTotalRowCount(), form_build->name());
        set->finishWithAdaptiveSet(std::move(adaptive_set));
    }
    else
    {
        LOG_TRACE(log, "The set holds its keys as the empty table of the set");
        set->finishWithoutAdaptiveSet(/*received_rows=*/total_key_bytes.load(std::memory_order_relaxed) != 0);
    }
    form_build.reset();
}

const TemporaryDataOnDiskScope * AdaptiveSetBuilderBase::getSpillScope() const
{
    return set->getSpillScope();
}

ColumnPtr AdaptiveSetBuilderBase::getSingleKeyColumnValues(const IColumn & column)
{
    if (const auto * sparse = typeid_cast<const ColumnSparse *>(&column))
    {
        /// The values start with the default value, which is a key only when a row holds it.
        const ColumnPtr & values = sparse->getValuesPtr();
        if (sparse->getNumberOfDefaultRows())
            return getSingleKeyColumnValues(*values);
        return getSingleKeyColumnValues(*values->cut(1, values->size() - 1));
    }
    if (const auto * replicated = typeid_cast<const ColumnReplicated *>(&column))
    {
        /// The rows of the nested column that no index references are not keys.
        const ColumnPtr & nested = replicated->getNestedColumn();
        const auto used_rows = replicated->getIndexes().buildUsedRowsFilter(nested->size());
        if (used_rows)
            return getSingleKeyColumnValues(*nested->filter(*used_rows, /*result_size_hint=*/-1));
        return getSingleKeyColumnValues(*nested);
    }
    ColumnPtr materialized = column.convertToFullIfWrapped();
    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(materialized.get()))
        return low_cardinality->getMinimalDictionary(0, materialized->size());
    return materialized;
}

ColumnPtr AdaptiveSetBuilderBase::computeFingerprints(const Columns & columns) const
{
    SetKeyColumns holder;
    const ConstNullMapPtr null_map = columns.size() == 1
        ? set->prepareKeyColumns({getSingleKeyColumnValues(*columns.front())}, holder)
        : set->prepareKeyColumns(columns, holder);
    return encoding.computeFingerprints(holder.key_columns, holder.key_columns.front()->size(), null_map);
}

}
