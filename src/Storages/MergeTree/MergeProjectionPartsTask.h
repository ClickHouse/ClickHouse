#pragma once

#include <Parsers/StorageID.h>
#include <Storages/MergeTree/MergeProjectionsIndexesTask.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeProgress.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/ProjectionsDescription.h>

namespace DB
{

class MergeProjectionPartsTask : public MergeProjectionsIndexesTask
{
public:
    MergeProjectionPartsTask(
        String name_,
        MergeTreeData::MutableDataPartsVector && parts_,
        const ProjectionDescription & projection_,
        size_t & block_num_,
        ContextPtr context_,
        TableLockHolder * table_lock_holder_,
        MergeTreeDataMergerMutator * mutator_,
        MergeListEntry * merge_entry_,
        time_t time_of_merge_,
        MergeTreeData::MutableDataPartPtr new_data_part_,
        ReservationSharedPtr space_reservation_,
        MergeListElement * parent_merge_list_element_ = nullptr)
        : name(std::move(name_))
        , projection(projection_)
        , block_num(block_num_)
        , context(context_)
        , table_lock_holder(table_lock_holder_)
        , mutator(mutator_)
        , merge_entry(merge_entry_)
        , time_of_merge(time_of_merge_)
        , new_data_part(new_data_part_)
        , space_reservation(space_reservation_)
        , parent_merge_list_element(parent_merge_list_element_)
        , log(getLogger("MergeProjectionPartsTask"))
        {
            LOG_DEBUG(log, "Selected {} projection_parts from {} to {}", parts_.size(), parts_.front()->name, parts_.back()->name);
            metadata_for_merge = getMetadataForMerge(parts_);
            level_parts[current_level] = std::move(parts_);
        }

    void addToChecksums(MergeTreeDataPartChecksums &) override {}
    MutableDataPartsVector extractTemporaryParts() override;
    [[nodiscard]] String getProjectionName() const override { return name; }

    void cancel() noexcept override
    {
        /// FIXME: See `executeHere` from MergeTask.h called in executeStep
    }
    bool executeStep() override;

private:
    [[nodiscard]] UInt64 countPartsInAllLevels() const;
    void updatePartsRemaining(UInt64 in_flight = 0);
    [[nodiscard]] StorageMetadataPtr getMetadataForMerge(const MergeTreeData::MutableDataPartsVector & parts) const;

    String name;
    const ProjectionDescription & projection;
    StorageMetadataPtr metadata_for_merge;
    size_t & block_num;

    ContextPtr context;
    TableLockHolder * table_lock_holder;
    MergeTreeDataMergerMutator * mutator;
    MergeListEntry * merge_entry;
    time_t time_of_merge;

    MergeTreeData::MutableDataPartPtr new_data_part;
    ReservationSharedPtr space_reservation;
    MergeListElement * parent_merge_list_element;

    LoggerPtr log;

    std::map<size_t, MergeTreeData::MutableDataPartsVector> level_parts;
    size_t current_level = 0;
    size_t next_level = 1;

    /// TODO(nikitamikhaylov): make this constant a setting
    static constexpr size_t max_parts_to_merge_in_one_level = 10;
};

using MergeProjectionPartsTaskPtr = std::unique_ptr<MergeProjectionPartsTask>;

}
