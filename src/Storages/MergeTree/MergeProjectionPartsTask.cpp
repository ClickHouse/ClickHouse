#include <Storages/MergeTree/MergeProjectionPartsTask.h>
#include <Storages/MergeTree/MergeList.h>

#include <Disks/IDiskTransaction.h>

namespace DB
{

MergeTreeData::MutableDataPartsVector MergeProjectionPartsTask::extractTemporaryParts()
{
    MergeTreeData::MutableDataPartsVector tmp_parts_to_remove;
    for (auto && [level, parts] : std::exchange(level_parts, {}))
        tmp_parts_to_remove.append_range(std::move(parts));

    return tmp_parts_to_remove;
}

UInt64 MergeProjectionPartsTask::countPartsInAllLevels() const
{
    UInt64 total = 0;
    for (const auto & [_, parts] : level_parts)
        total += parts.size();
    return total;
}

void MergeProjectionPartsTask::updatePartsRemaining(UInt64 in_flight)
{
    if (parent_merge_list_element)
        parent_merge_list_element->current_projection_parts_remaining.store(
            countPartsInAllLevels() + in_flight, std::memory_order_relaxed);
}

bool MergeProjectionPartsTask::executeStep()
{
    auto & current_level_parts = level_parts[current_level];
    auto & next_level_parts = level_parts[next_level];

    MergeTreeData::MutableDataPartsVector selected_parts;
    while (selected_parts.size() < max_parts_to_merge_in_one_level && !current_level_parts.empty())
    {
        selected_parts.push_back(std::move(current_level_parts.back()));
        current_level_parts.pop_back();
    }

    if (selected_parts.empty())
    {
        if (next_level_parts.empty())
        {
            LOG_WARNING(log, "There is no projection parts merged");

            /// Task is finished
            return false;
        }
        current_level = next_level;
        ++next_level;
        updatePartsRemaining();
    }
    else if (selected_parts.size() == 1)
    {
        if (next_level_parts.empty())
        {
            LOG_DEBUG(log, "Merged a projection part in level {}", current_level);
            selected_parts[0]->renameTo(projection.name + ".proj", true);
            selected_parts[0]->setName(projection.name);
            selected_parts[0]->is_temp = false;
            selected_parts[0]->temp_projection_block_number.reset();
            new_data_part->addProjectionPart(name, std::move(selected_parts[0]));

            /// Task is finished
            return false;
        }

        LOG_DEBUG(log, "Forwarded part {} in level {} to next level", selected_parts[0]->name, current_level);
        next_level_parts.push_back(std::move(selected_parts[0]));
        updatePartsRemaining();
    }
    else if (selected_parts.size() > 1)
    {
        // Generate a unique part name
        ++block_num;
        auto projection_future_part = std::make_shared<FutureMergedMutatedPart>();
        MergeTreeData::DataPartsVector const_selected_parts(selected_parts.begin(), selected_parts.end());
        /// The read-back merge's part format is decided from the same frozen settings snapshot the merge
        /// that produced these temporary parts priced its reservation against (see below), so a concurrent
        /// ALTER ... MODIFY SETTING of the wide-part thresholds cannot turn the read-back part Wide behind
        /// the reservation's back.
        projection_future_part->assign(std::move(const_selected_parts), /*patch_parts_=*/ {}, &projection, base_data_settings);
        ++block_num;
        projection_future_part->name = fmt::format("{}_{}", projection.name, block_num);
        projection_future_part->part_info = {"all", 0, 0, 0};

        MergeTreeData::MergingParams projection_merging_params;
        projection_merging_params.mode = MergeTreeData::MergingParams::Ordinary;
        if (projection.type == ProjectionDescription::Type::Aggregate)
            projection_merging_params.mode = MergeTreeData::MergingParams::Aggregating;

        LOG_DEBUG(log, "Merged {} parts in level {} to {}", selected_parts.size(), current_level, projection_future_part->name);

        auto child_merge_list_element = std::make_unique<MergeListElement>((*merge_entry)->table_id, projection_future_part, context);

        if (parent_merge_list_element)
        {
            parent_merge_list_element->current_projection_parts_merging.store(selected_parts.size(), std::memory_order_relaxed);
            updatePartsRemaining(selected_parts.size());
            child_merge_list_element->parent_progress = &parent_merge_list_element->current_projection_progress;
        }

        /// The read-back merge of the temporary projection parts runs with the same frozen table settings
        /// snapshot as the merge that produced them (the nested MergeTask applies the projection's own
        /// WITH SETTINGS on top), so it cannot pick up a concurrent ALTER ... MODIFY SETTING either.
        auto tmp_part_merge_task = mutator->mergePartsToTemporaryPart(
            projection_future_part,
            projection.metadata,
            base_data_settings,
            merge_entry,
            std::move(child_merge_list_element),
            *table_lock_holder,
            time_of_merge,
            context,
            space_reservation,
            false, // TODO Do we need deduplicate for projections
            {},
            false, // no cleanup
            projection_merging_params,
            NO_TRANSACTION_PTR,
            /*mutations_snapshot=*/ nullptr,
            &projection,
            new_data_part.get(),
            ".tmp_proj");

        next_level_parts.push_back(executeHere(tmp_part_merge_task));

        if (parent_merge_list_element)
        {
            parent_merge_list_element->current_projection_parts_merging.store(0, std::memory_order_relaxed);
            parent_merge_list_element->current_projection_progress.store(0, std::memory_order_relaxed);
        }

        /// FIXME (alesapin) we should use some temporary storage for this,
        /// not commit each subprojection part
        next_level_parts.back()->getDataPartStorage().commitTransaction();
        next_level_parts.back()->is_temp = true;
        next_level_parts.back()->temp_projection_block_number = block_num;

        updatePartsRemaining();
    }

    /// Need execute again
    return true;
}

}
