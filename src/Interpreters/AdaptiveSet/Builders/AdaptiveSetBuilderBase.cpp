#include <Interpreters/AdaptiveSet/Builders/AdaptiveSetBuilderBase.h>

#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/DiskSet/DiskSet.h>
#include <Processors/Chunk.h>
#include <Common/logger_useful.h>

#include <mutex>


namespace DB
{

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

void AdaptiveSetBuilderBase::consume(size_t stream, Chunk chunk)
{
    if (chunk.getNumRows())
        received_rows.store(true, std::memory_order_relaxed);
    consumeImpl(stream, std::move(chunk));
}

void AdaptiveSetBuilderBase::finishInput()
{
    {
        std::lock_guard lock(memory_report_mutex);
        input_finished = true;
    }
    form_build = chooseFormBuild();
}

void AdaptiveSetBuilderBase::publish()
{
    chassert(input_finished);

    std::optional<AdaptiveSetKeys> keys = form_build ? form_build->finish() : std::nullopt;
    if (keys)
    {
        auto adaptive_set = std::make_unique<AdaptiveSet>(encoding, std::move(*keys));
        LOG_TRACE(log, "The set holds its {} keys as {}", adaptive_set->getTotalRowCount(), form_build->name());
        set->finishWithAdaptiveSet(std::move(adaptive_set), form_build->takeDistinctFingerprints());
    }
    else
    {
        LOG_TRACE(log, "The set holds its keys as the empty table of the set");
        set->finishWithoutAdaptiveSet(received_rows.load(std::memory_order_relaxed));
    }
    form_build.reset();
    releaseStreams();
}

const TemporaryDataOnDiskScope * AdaptiveSetBuilderBase::getSpillScope() const
{
    return set->getSpillScope();
}

std::optional<NullMapView> AdaptiveSetBuilderBase::prepareChunkKeys(const Columns & columns, SetKeyColumns & holder) const
{
    if (columns.size() == 1)
        return set->prepareKeyColumns({columns.front()->getValuesWithoutPositions()}, holder);
    return set->prepareKeyColumns(columns, holder);
}

ColumnPtr AdaptiveSetBuilderBase::computeFingerprints(const Columns & columns, FingerprintEncoding::RepeatSkipping * repeat_skipping) const
{
    SetKeyColumns holder;
    const std::optional<NullMapView> null_map = prepareChunkKeys(columns, holder);
    return encoding.computeFingerprints(holder.key_columns, holder.key_columns.front()->size(), null_map, repeat_skipping);
}

}
