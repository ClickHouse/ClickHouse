#include <Processors/QueryPlan/Profiling/Capture/PlanIndexStats.h>
#include <Processors/QueryPlan/Profiling/Render/PlanJSONKeys.h>

#include <memory>


namespace DB
{

const char * toString(PlanIndexType type)
{
    switch (type)
    {
        case PlanIndexType::None:
            return "None";
        case PlanIndexType::MinMax:
            return "Min-Max";
        case PlanIndexType::Partition:
            return "Partition";
        case PlanIndexType::Statistics:
            return "Statistics";
        case PlanIndexType::PrimaryKey:
            return "PrimaryKey";
        case PlanIndexType::Skip:
            return "Skip";
        case PlanIndexType::PrimaryKeyExpand:
            return "PrimaryKeyExpand";
        case PlanIndexType::NonIntersectingSplit:
            return "NonIntersectingSplit";
        case PlanIndexType::LowCardinalityDictionary:
            return "LowCardinalityDictionary";
    }
}

std::string_view toString(MarkRanges::SearchAlgorithm search_algorithm)
{
    switch (search_algorithm)
    {
        case MarkRanges::SearchAlgorithm::BinarySearch:
            return "binary search";
        case MarkRanges::SearchAlgorithm::GenericExclusionSearch:
            return "generic exclusion search";
        default:
            return "";
    }
}

JSONBuilder::ItemPtr indexStatsToJSON(const PlanIndexStats & index_stats, bool with_addresses)
{
    if (index_stats.empty())
        return nullptr;

    /// Nothing was applied, so there is nothing to show.
    if (index_stats.size() == 1 && index_stats.front().type == PlanIndexType::None)
        return nullptr;

    auto indexes_array = std::make_unique<JSONBuilder::JSONArray>();

    for (size_t i = 0; i < index_stats.size(); ++i)
    {
        const auto & stat = index_stats[i];
        if (stat.type == PlanIndexType::None)
            continue;

        auto index_map = std::make_unique<JSONBuilder::JSONMap>();

        index_map->add(PlanJSONKeys::type, toString(stat.type));

        if (!stat.name.empty())
            index_map->add(PlanJSONKeys::name, stat.name);

        if (!stat.description.empty())
            index_map->add(PlanJSONKeys::description, stat.description);

        if (!stat.used_keys.empty())
        {
            auto keys_array = std::make_unique<JSONBuilder::JSONArray>();

            for (const auto & used_key : stat.used_keys)
                keys_array->add(used_key);

            index_map->add(PlanJSONKeys::keys, std::move(keys_array));
        }

        if (!stat.condition.empty())
            index_map->add(PlanJSONKeys::condition, stat.condition);

        auto search_algorithm = toString(stat.search_algorithm);
        if (!search_algorithm.empty())
            index_map->add(PlanJSONKeys::search_algorithm, search_algorithm);

        /// What the index started from is what the one before it left, so the first has no "initial".
        if (i)
            index_map->add(PlanJSONKeys::initial_parts, index_stats[i - 1].num_parts_after);
        index_map->add(PlanJSONKeys::selected_parts, stat.num_parts_after);

        if (i)
            index_map->add(PlanJSONKeys::initial_granules, index_stats[i - 1].num_granules_after);
        index_map->add(PlanJSONKeys::selected_granules, stat.num_granules_after);

        if (!stat.distributed.empty())
        {
            auto distributed_index_array = std::make_unique<JSONBuilder::JSONArray>();

            for (const auto & node_stat : stat.distributed)
            {
                auto node_stat_map = std::make_unique<JSONBuilder::JSONMap>();
                if (with_addresses)
                    node_stat_map->add(PlanJSONKeys::address, node_stat.address);
                node_stat_map->add(PlanJSONKeys::parts_send, node_stat.num_parts_send);
                node_stat_map->add(PlanJSONKeys::parts_received, node_stat.num_parts_received);
                node_stat_map->add(PlanJSONKeys::granules_send, node_stat.num_granules_send);
                node_stat_map->add(PlanJSONKeys::granules_received, node_stat.num_granules_received);
                distributed_index_array->add(std::move(node_stat_map));
            }

            index_map->add(PlanJSONKeys::distributed, std::move(distributed_index_array));
        }

        indexes_array->add(std::move(index_map));
    }

    return indexes_array;
}

JSONBuilder::ItemPtr projectionStatsToJSON(const PlanProjectionStats & projection_stats)
{
    if (projection_stats.empty())
        return nullptr;

    auto projections_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & stat : projection_stats)
    {
        auto projection_map = std::make_unique<JSONBuilder::JSONMap>();
        projection_map->add(PlanJSONKeys::name, stat.name);

        if (!stat.description.empty())
            projection_map->add(PlanJSONKeys::description, stat.description);

        if (!stat.condition.empty())
            projection_map->add(PlanJSONKeys::condition, stat.condition);

        auto search_algorithm = toString(stat.search_algorithm);
        if (!search_algorithm.empty())
            projection_map->add(PlanJSONKeys::search_algorithm, search_algorithm);

        projection_map->add(PlanJSONKeys::selected_parts, stat.selected_parts);
        projection_map->add(PlanJSONKeys::selected_marks, stat.selected_marks);
        projection_map->add(PlanJSONKeys::selected_ranges, stat.selected_ranges);
        projection_map->add(PlanJSONKeys::selected_rows, stat.selected_rows);
        projection_map->add(PlanJSONKeys::filtered_parts, stat.filtered_parts);

        projections_array->add(std::move(projection_map));
    }

    return projections_array;
}

}
