#include <Interpreters/TableJoin.h>

#include <Common/Exception.h>
#include <base/types.h>
#include <Common/StringUtils.h>
#include <Interpreters/ActionsDAG.h>

#include <Core/Block.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <Common/logger_useful.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>

#include <Dictionaries/DictionaryStructure.h>

#include <Interpreters/ExternalDictionariesLoader.h>

#include <Parsers/ASTFunction.h>

#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageJoin.h>

#include <algorithm>
#include <string>
#include <type_traits>
#include <vector>
#include <ranges>

#include <DataTypes/DataTypeLowCardinality.h>

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForJoin;
}

namespace ProfileEvents
{
    extern const Event ExternalJoinCompressedBytes;
    extern const Event ExternalJoinUncompressedBytes;
    extern const Event ExternalJoinWritePart;
}

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_join_right_table_sorting;
    extern const SettingsUInt64 cross_join_min_bytes_to_compress;
    extern const SettingsUInt64 cross_join_min_rows_to_compress;
    extern const SettingsUInt64 default_max_bytes_in_join;
    extern const SettingsJoinAlgorithm join_algorithm;
    extern const SettingsUInt64 join_on_disk_max_files_to_merge;
    extern const SettingsUInt64 join_output_by_rowlist_perkey_rows_threshold;
    extern const SettingsOverflowMode join_overflow_mode;
    extern const SettingsUInt64 join_to_sort_maximum_table_rows;
    extern const SettingsUInt64 join_to_sort_minimum_perkey_rows;
    extern const SettingsBool join_use_nulls;
    extern const SettingsUInt64 max_bytes_in_join;
    extern const SettingsUInt64 max_joined_block_size_rows;
    extern const SettingsUInt64 max_joined_block_size_bytes;
    extern const SettingsUInt64 max_rows_in_join;
    extern const SettingsBool parallel_non_joined_rows_processing;
    extern const SettingsUInt64 partial_merge_join_left_table_buffer_bytes;
    extern const SettingsUInt64 partial_merge_join_rows_in_right_blocks;
    extern const SettingsString temporary_files_codec;
    extern const SettingsBool enable_lazy_columns_replication;
    extern const SettingsBool enable_software_prefetch_in_join;
    extern const SettingsHashJoinAmacMode enable_amac_in_hash_join;
    extern const SettingsBool legacy_join_size_limits_trigger_spilling;
    extern const SettingsUInt64 max_bytes_before_external_join;
    extern const SettingsDouble max_bytes_ratio_before_external_join;
    extern const SettingsHashJoinLayout hash_join_layout;
    extern const SettingsBool enable_join_fixed_hash_table_conversion;
    extern const SettingsBool enable_join_key_only_hash_tables;
    extern const SettingsBool enable_robin_hood_hash_for_joins;
    extern const SettingsBool enable_robin_hood_hash_under_memory_pressure;
    extern const SettingsBool join_runtime_filter_from_fixed_hash_table;
    extern const SettingsBool enable_packed_string_keys_in_hash_join;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

namespace
{

struct BothSidesTag {};
struct LeftSideTag {};
struct RightSideTag {};

template <typename SideTag = BothSidesTag, typename OnExpr, typename Func>
bool forAllKeys(OnExpr & expressions, Func callback)
{
    static_assert(std::is_same_v<SideTag, BothSidesTag> ||
                  std::is_same_v<SideTag, LeftSideTag> ||
                  std::is_same_v<SideTag, RightSideTag>);

    for (auto & expr : expressions)
    {
        if constexpr (std::is_same_v<SideTag, BothSidesTag>)
            chassert(expr.key_names_left.size() == expr.key_names_right.size());

        size_t sz = !std::is_same_v<SideTag, RightSideTag> ? expr.key_names_left.size() : expr.key_names_right.size();
        for (size_t i = 0; i < sz; ++i)
        {
            bool cont = false;
            if constexpr (std::is_same_v<SideTag, BothSidesTag>)
                cont = callback(expr.key_names_left[i], expr.key_names_right[i]);
            if constexpr (std::is_same_v<SideTag, LeftSideTag>)
                cont = callback(expr.key_names_left[i]);
            if constexpr (std::is_same_v<SideTag, RightSideTag>)
                cont = callback(expr.key_names_right[i]);

            if (!cont)
                return false;
        }
    }
    return true;
}

}

std::string TableJoin::formatClauses(const TableJoin::Clauses & clauses, bool short_format)
{
    std::vector<std::string> res;
    for (const auto & clause : clauses)
        res.push_back("[" + clause.formatDebug(short_format) + "]");
    return fmt::format("{}", fmt::join(res, "; "));
}

String TableJoin::JoinOnClause::formatPretty(const ExplainFormatSettings & settings) const
{
    std::vector<std::string> parts;
    parts.reserve(key_names_left.size() + 2);

    for (size_t i = 0; i < key_names_left.size(); ++i)
    {
        String left = QueryPlanFormat::formatColumnPretty(key_names_left[i], settings.pretty_names);
        String right = QueryPlanFormat::formatColumnPretty(key_names_right[i], settings.pretty_names);
        bool null_safe = nullsafe_compare_key_indexes.contains(i);
        parts.push_back(fmt::format("{} {} {}", left, null_safe ? "<=>" : "=", right));
    }

    const auto & [left_cond, right_cond] = condColumnNames();
    if (!left_cond.empty())
        parts.push_back(QueryPlanFormat::formatColumnPretty(left_cond, settings.pretty_names));
    if (!right_cond.empty())
        parts.push_back(QueryPlanFormat::formatColumnPretty(right_cond, settings.pretty_names));

    return fmt::format("{}", fmt::join(parts, " AND "));
}

std::string TableJoin::formatClausesPretty(const TableJoin::Clauses & clauses, const ExplainFormatSettings & settings)
{
    if (clauses.empty())
        return "";

    if (clauses.size() == 1)
        return clauses[0].formatPretty(settings);

    std::vector<std::string> res;
    for (const auto & clause : clauses)
    {
        auto formatted = clause.formatPretty(settings);
        bool needs_parens = clause.keysCount() > 1
            || !clause.condColumnNames().first.empty()
            || !clause.condColumnNames().second.empty();
        if (needs_parens)
            res.push_back("(" + formatted + ")");
        else
            res.push_back(formatted);
    }
    return fmt::format("{}", fmt::join(res, " OR "));
}

TableJoin::TableJoin(
    const Settings & settings, JoinAnalyzeMode analyze_mode_, VolumePtr tmp_volume_, TemporaryDataOnDiskScopePtr tmp_data_)
    : size_limits(SizeLimits{settings[Setting::max_rows_in_join], settings[Setting::max_bytes_in_join], settings[Setting::join_overflow_mode]})
    , default_max_bytes(settings[Setting::default_max_bytes_in_join])
    , join_use_nulls(settings[Setting::join_use_nulls])
    , cross_join_min_rows_to_compress(settings[Setting::cross_join_min_rows_to_compress])
    , cross_join_min_bytes_to_compress(settings[Setting::cross_join_min_bytes_to_compress])
    , max_joined_block_rows(settings[Setting::max_joined_block_size_rows])
    , max_joined_block_bytes(settings[Setting::max_joined_block_size_bytes])
    , join_algorithms(settings[Setting::join_algorithm])
    , partial_merge_join_rows_in_right_blocks(settings[Setting::partial_merge_join_rows_in_right_blocks])
    , partial_merge_join_left_table_buffer_bytes(settings[Setting::partial_merge_join_left_table_buffer_bytes])
    , max_files_to_merge(settings[Setting::join_on_disk_max_files_to_merge])
    , temporary_files_codec(settings[Setting::temporary_files_codec])
    , output_by_rowlist_perkey_rows_threshold(settings[Setting::join_output_by_rowlist_perkey_rows_threshold])
    , sort_right_minimum_perkey_rows(settings[Setting::join_to_sort_minimum_perkey_rows])
    , sort_right_maximum_table_rows(settings[Setting::join_to_sort_maximum_table_rows])
    , allow_join_sorting(settings[Setting::allow_join_right_table_sorting])
    , enable_lazy_columns_replication(settings[Setting::enable_lazy_columns_replication])
    , enable_software_prefetch_in_join(settings[Setting::enable_software_prefetch_in_join])
    , enable_amac_in_hash_join(settings[Setting::enable_amac_in_hash_join])
    , legacy_join_size_limits_trigger_spilling(settings[Setting::legacy_join_size_limits_trigger_spilling])
    , max_bytes_before_external_join(JoinSettings::getMaxBytesBeforeExternalJoin(
          settings[Setting::max_bytes_before_external_join],
          settings[Setting::max_bytes_ratio_before_external_join]))
    , hash_join_layout(settings[Setting::hash_join_layout])
    , enable_join_fixed_hash_table_conversion(settings[Setting::enable_join_fixed_hash_table_conversion])
    , enable_join_key_only_hash_tables(settings[Setting::enable_join_key_only_hash_tables])
    , enable_robin_hood_hash_for_joins(settings[Setting::enable_robin_hood_hash_for_joins])
    , enable_robin_hood_hash_under_memory_pressure(settings[Setting::enable_robin_hood_hash_under_memory_pressure])
    , join_runtime_filter_from_fixed_hash_table(settings[Setting::join_runtime_filter_from_fixed_hash_table])
    , enable_packed_string_keys_in_hash_join(settings[Setting::enable_packed_string_keys_in_hash_join])
    , tmp_volume(tmp_volume_)
    , tmp_data(tmp_data_)
    , analyze_mode(analyze_mode_)
{
}

TableJoin::TableJoin(const JoinSettings & settings, bool join_use_nulls_, VolumePtr tmp_volume_, TemporaryDataOnDiskScopePtr tmp_data_)
    : size_limits(SizeLimits{settings.max_rows_in_join, settings.max_bytes_in_join, settings.join_overflow_mode})
    , default_max_bytes(settings.default_max_bytes_in_join)
    , join_use_nulls(join_use_nulls_)
    , cross_join_min_rows_to_compress(settings.cross_join_min_rows_to_compress)
    , cross_join_min_bytes_to_compress(settings.cross_join_min_bytes_to_compress)
    , max_joined_block_rows(settings.max_joined_block_size_rows)
    , max_joined_block_bytes(settings.max_joined_block_size_bytes)
    , joined_block_split_single_row(settings.joined_block_split_single_row)
    , parallel_non_joined_rows_processing(settings.parallel_non_joined_rows_processing)
    , join_algorithms(settings.join_algorithms)
    , partial_merge_join_rows_in_right_blocks(settings.partial_merge_join_rows_in_right_blocks)
    , partial_merge_join_left_table_buffer_bytes(settings.partial_merge_join_left_table_buffer_bytes)
    , max_files_to_merge(settings.join_on_disk_max_files_to_merge)
    , temporary_files_codec(settings.temporary_files_codec)
    , temporary_files_buffer_size(settings.temporary_files_buffer_size)
    , output_by_rowlist_perkey_rows_threshold(settings.join_output_by_rowlist_perkey_rows_threshold)
    , sort_right_minimum_perkey_rows(settings.join_to_sort_minimum_perkey_rows)
    , sort_right_maximum_table_rows(settings.join_to_sort_maximum_table_rows)
    , allow_join_sorting(settings.allow_experimental_join_right_table_sorting)
    , enable_lazy_columns_replication(settings.enable_lazy_columns_replication)
    , enable_software_prefetch_in_join(settings.enable_software_prefetch_in_join)
    , enable_amac_in_hash_join(settings.enable_amac_in_hash_join)
    , legacy_join_size_limits_trigger_spilling(settings.legacy_join_size_limits_trigger_spilling)
    , max_bytes_before_external_join(settings.getEffectiveMaxBytesBeforeExternalJoin())
    , hash_join_layout(settings.hash_join_layout)
    , enable_join_fixed_hash_table_conversion(settings.enable_join_fixed_hash_table_conversion)
    , enable_join_key_only_hash_tables(settings.enable_join_key_only_hash_tables)
    , enable_robin_hood_hash_for_joins(settings.enable_robin_hood_hash_for_joins)
    , enable_robin_hood_hash_under_memory_pressure(settings.enable_robin_hood_hash_under_memory_pressure)
    , join_runtime_filter_from_fixed_hash_table(settings.join_runtime_filter_from_fixed_hash_table)
    , enable_packed_string_keys_in_hash_join(settings.enable_packed_string_keys_in_hash_join)
    , tmp_volume(tmp_volume_)
    , tmp_data(tmp_data_)
    , analyze_mode(settings.join_analyze_mode)
{
}

TableJoin::TableJoin(SizeLimits limits, bool use_nulls, JoinKind kind, JoinStrictness strictness, const Names & key_names_right)
    : size_limits(limits)
    , default_max_bytes(0)
    , join_use_nulls(use_nulls)
    , join_algorithms({JoinAlgorithm::DEFAULT})
{
    clauses.emplace_back().key_names_right = key_names_right;
    table_join.kind = kind;
    table_join.strictness = strictness;
}


JoinKind TableJoin::kind() const
{
    if (join_operator)
        return join_operator->kind;
    return table_join.kind;
}

void TableJoin::setKind(JoinKind kind)
{
    if (join_operator)
        join_operator->kind = kind;
    table_join.kind = kind;
}

JoinStrictness TableJoin::strictness() const
{
    if (join_operator)
        return join_operator->strictness;
    return table_join.strictness;
}

bool TableJoin::hasUsing() const
{
    if (join_operator)
        return false;
    return table_join.using_expression_list != nullptr;
}

bool TableJoin::hasOn() const
{
    if (join_operator)
        return true;
    return table_join.on_expression != nullptr;
}

void TableJoin::resetKeys()
{
    clauses.clear();
}

void TableJoin::resetCollected()
{
    clauses.clear();
    columns_from_joined_table.clear();
    columns_added_by_join.clear();
    columns_from_left_table.clear();
    result_columns_from_left_table.clear();
    original_names.clear();
    renames.clear();
}

void TableJoin::addUsingKey(const ASTPtr & ast)
{
    addKey(ast->getColumnName(), renamedRightColumnName(ast->getAliasOrColumnName()));
}

void TableJoin::addDisjunct()
{
    clauses.emplace_back();

    if (getStorageJoin() && clauses.size() > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "StorageJoin with ORs is not supported");
}

void TableJoin::addOnKeys(ASTPtr & left_table_ast, ASTPtr & right_table_ast, bool null_safe_comparison)
{
    addKey(left_table_ast->getColumnName(), right_table_ast->getAliasOrColumnName(), null_safe_comparison);
    right_key_aliases[right_table_ast->getColumnName()] = right_table_ast->getAliasOrColumnName();
}

/// @return how many times right key appears in ON section.
size_t TableJoin::rightKeyInclusion(const String & name) const
{
    if (hasUsing())
        return 0;

    size_t count = 0;
    for (const auto & clause : clauses)
        count += std::count(clause.key_names_right.begin(), clause.key_names_right.end(), name);
    return count;
}

void TableJoin::setInputColumns(NamesAndTypesList left_output_columns, NamesAndTypesList right_output_columns)
{
    columns_from_left_table = std::move(left_output_columns);
    columns_from_joined_table = std::move(right_output_columns);
}

const NamesAndTypesList & TableJoin::getOutputColumns(JoinTableSide side) const
{
    if (side == JoinTableSide::Left)
        return result_columns_from_left_table;
    return columns_added_by_join;
}

void TableJoin::deduplicateAndQualifyColumnNames(const NameSet & left_table_columns, const String & right_table_prefix)
{
    NameSet joined_columns;
    NamesAndTypesList dedup_columns;

    for (auto & column : columns_from_joined_table)
    {
        if (joined_columns.contains(column.name))
            continue;

        joined_columns.insert(column.name);

        dedup_columns.push_back(column);
        auto & inserted = dedup_columns.back();

        if (left_table_columns.contains(column.name))
            inserted.name = right_table_prefix + column.name;

        original_names[inserted.name] = column.name;
        if (inserted.name != column.name)
            renames[column.name] = inserted.name;
    }

    columns_from_joined_table.swap(dedup_columns);
}

String TableJoin::getOriginalName(const String & column_name) const
{
    auto it = original_names.find(column_name);
    if (it != original_names.end())
        return it->second;
    return column_name;
}

NameSet TableJoin::requiredRightKeys() const
{
    NameSet required;
    forAllKeys<RightSideTag>(clauses, [this, &required](const auto & name)
    {
        auto rename = renamedRightColumnName(name);
        for (const auto & column : columns_added_by_join)
            if (rename == column.name)
                required.insert(name);
        return true;
    });
    return required;
}

Block TableJoin::getRequiredRightKeys(const Block & right_table_keys, std::vector<String> & keys_sources) const
{
    NameSet required_keys = requiredRightKeys();
    Block required_right_keys;
    if (required_keys.empty())
        return required_right_keys;

    forAllKeys(clauses, [&](const auto & left_key_name, const auto & right_key_name)
    {
        if (required_keys.contains(right_key_name) && !required_right_keys.has(right_key_name))
        {
            auto right_key = right_table_keys.getByName(right_key_name);

            /// A promoted key must be Nullable so an unmatched-left row fills NULL rather than the
            /// storage default, which `firstNonDefault` would then prefer over the left NULL.
            /// A matched row cannot have a NULL left key here, so matched values are unchanged.
            if ((using_promoted_right_keys.contains(right_key_name)
                 || using_promoted_right_keys.contains(renamedRightColumnName(right_key_name)))
                && isLeftOrFull(kind())
                && !isNullableOrLowCardinalityNullable(right_key.type) && JoinCommon::canBecomeNullable(right_key.type))
            {
                auto left_key = columns_from_left_table.tryGetByName(left_key_name);
                if (left_key && isNullableOrLowCardinalityNullable(left_key->type))
                {
                    right_key.type = JoinCommon::convertTypeToNullable(right_key.type);
                    right_key.column = nullptr;
                }
            }

            required_right_keys.insert(right_key);
            keys_sources.push_back(left_key_name);
        }
        return true;
    });
    return required_right_keys;
}

void TableJoin::setUsedColumns(const Names & column_names)
{
    std::unordered_map<std::string_view, NamesAndTypesList::const_iterator> left_columns_idx;
    std::unordered_map<std::string_view, size_t> left_columns_max_count;
    for (auto it = columns_from_left_table.begin(); it != columns_from_left_table.end(); ++it)
    {
        left_columns_idx[it->name] = it;
        ++left_columns_max_count[it->name];
    }

    std::unordered_map<std::string_view, NamesAndTypesList::const_iterator> right_columns_idx;
    std::unordered_map<std::string_view, size_t> right_columns_max_count;
    for (auto it = columns_from_joined_table.begin(); it != columns_from_joined_table.end(); ++it)
    {
        right_columns_idx[it->name] = it;
        ++right_columns_max_count[it->name];
    }

    /// `column_names` may contain duplicates (e.g., from `ActionsDAG::getRequiredColumnsNames`
    /// when the DAG has multiple input nodes with the same name). We must not add more entries
    /// to `result_columns_from_left_table` / `columns_added_by_join` than actually exist
    /// in the input columns, otherwise `HashJoin::getNonJoinedBlocks` will see a count mismatch.
    std::unordered_map<std::string_view, size_t> left_seen_count;
    std::unordered_map<std::string_view, size_t> right_seen_count;

    for (const auto & column_name : column_names)
    {
        if (auto lit = left_columns_idx.find(column_name); lit != left_columns_idx.end())
        {
            size_t & seen_count = left_seen_count[column_name];
            ++seen_count;
            if (seen_count <= left_columns_max_count[column_name])
                setUsedColumn(*lit->second, JoinTableSide::Left);
        }
        else if (auto rit = right_columns_idx.find(column_name); rit != right_columns_idx.end())
        {
            size_t & seen_count = right_seen_count[column_name];
            ++seen_count;
            if (seen_count <= right_columns_max_count[column_name])
                setUsedColumn(*rit->second, JoinTableSide::Right);
        }
        else
            throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                "Column '{}' not found in JOIN, left columns: [{}], right columns: [{}]", column_name,
                fmt::join(columns_from_left_table | std::views::transform([](const auto & col) { return col.name; }), ", "),
                fmt::join(columns_from_joined_table | std::views::transform([](const auto & col) { return col.name; }), ", "));
    }
}

void TableJoin::setUsedColumn(const NameAndTypePair & joined_column, JoinTableSide side)
{
    if (side == JoinTableSide::Left)
        result_columns_from_left_table.push_back(joined_column);
    else
        columns_added_by_join.push_back(joined_column);
}

void TableJoin::addJoinedColumn(const NameAndTypePair & joined_column)
{
    setUsedColumn(joined_column, JoinTableSide::Right);
}

bool TableJoin::sameStrictnessAndKind(JoinStrictness strictness_, JoinKind kind_) const
{
    if (strictness_ == strictness() && kind_ == kind())
        return true;

    /// Compatibility: old ANY INNER == new SEMI LEFT
    if (strictness_ == JoinStrictness::Semi && isLeft(kind_) &&
        strictness() == JoinStrictness::RightAny && isInner(kind()))
        return true;
    if (strictness() == JoinStrictness::Semi && isLeft(kind()) &&
        strictness_ == JoinStrictness::RightAny && isInner(kind_))
        return true;

    return false;
}

bool TableJoin::oneDisjunct() const
{
    return clauses.size() == 1 && !clauses.front().isEmpty();
}

void TableJoin::setStorageJoin(std::shared_ptr<const IKeyValueEntity> storage)
{
    right_kv_storage = storage;
}

void TableJoin::setStorageJoin(std::shared_ptr<StorageJoin> storage)
{
    right_storage_join = storage;
}

String TableJoin::renamedRightColumnName(const String & name) const
{
    if (const auto it = renames.find(name); it != renames.end())
        return it->second;
    return name;
}

String TableJoin::renamedRightColumnNameWithAlias(const String & name) const
{
    auto renamed = renamedRightColumnName(name);
    if (const auto it = right_key_aliases.find(renamed); it != right_key_aliases.end())
        return it->second;
    return renamed;
}

void TableJoin::setRename(const String & from, const String & to)
{
    renames[from] = to;
}

void TableJoin::addKey(const String & left_name, const String & right_name, bool null_safe_comparison)
{
    clauses.back().addKey(left_name, right_name, null_safe_comparison);
}

static void addJoinConditionWithAnd(ASTPtr & current_cond, const ASTPtr & new_cond)
{
    if (current_cond == nullptr)
        /// no conditions, set new one
        current_cond = new_cond;
    else if (const auto * func = current_cond->as<ASTFunction>(); func && func->name == "and")
        /// already have `and` in condition, just add new argument
        func->arguments->children.push_back(new_cond);
    else
        /// already have some conditions, unite it with `and`
        current_cond = makeASTOperator("and", current_cond, new_cond);
}

void TableJoin::addJoinCondition(const ASTPtr & ast, bool is_left)
{
    auto & cond_ast = is_left ? clauses.back().on_filter_condition_left : clauses.back().on_filter_condition_right;
    LOG_TRACE(getLogger("TableJoin"), "Adding join condition for {} table: {} -> {}",
              (is_left ? "left" : "right"), ast ? ast->formatForLogging() : "NULL", cond_ast ? cond_ast->formatForLogging() : "NULL");
    addJoinConditionWithAnd(cond_ast, ast);
}

std::unordered_map<String, String> TableJoin::leftToRightKeyRemap() const
{
    std::unordered_map<String, String> left_to_right_key_remap;
    if (hasUsing())
    {
        const auto & required_right_keys = requiredRightKeys();
        forAllKeys(clauses, [&](const auto & left_key_name, const auto & right_key_name)
        {
            if (!required_right_keys.contains(right_key_name))
                left_to_right_key_remap[left_key_name] = right_key_name;
            return true;
        });
    }
    return left_to_right_key_remap;
}

Names TableJoin::getAllNames(JoinTableSide side) const
{
    Names res;
    auto func = [&res](const auto & name) { res.emplace_back(name); return true; };
    if (side == JoinTableSide::Left)
        forAllKeys<LeftSideTag>(clauses, func);
    else
        forAllKeys<RightSideTag>(clauses, func);
    return res;
}

void TableJoin::assertHasOneOnExpr() const
{
    if (!oneDisjunct())
    {
        std::vector<String> text;
        for (const auto & onexpr : clauses)
            text.push_back(onexpr.formatDebug());
        throw DB::Exception(ErrorCodes::LOGICAL_ERROR, "Expected to have only one join clause, got {}: [{}], query: '{}'",
                            clauses.size(), fmt::join(text, " | "), table_join.formatForErrorMessage());
    }
}

void TableJoin::resetToCross()
{
    this->resetKeys();
    this->table_join.kind = JoinKind::Cross;
}

bool TableJoin::isEnabledAlgorithm(const std::vector<JoinAlgorithm> & join_algorithms, JoinAlgorithm val)
{
    /// join_algorithm = 'default' has a hard-coded meaning as 'direct,hash' (it was deprecated with v24.12)
    bool join_algorithm_is_default = std::ranges::find(join_algorithms, JoinAlgorithm::DEFAULT) != join_algorithms.end();
    constexpr auto default_algorithms = std::array<JoinAlgorithm, 3>{JoinAlgorithm::DEFAULT, JoinAlgorithm::HASH, JoinAlgorithm::DIRECT};
    if (join_algorithm_is_default && std::ranges::find(default_algorithms, val) != default_algorithms.end())
        return true;
    return std::ranges::find(join_algorithms, val) != join_algorithms.end();
}

void TableJoin::swapSides()
{
    for (auto & clause : clauses)
    {
        std::swap(clause.key_names_left, clause.key_names_right);
        std::swap(clause.on_filter_condition_left, clause.on_filter_condition_right);
        std::swap(clause.analyzer_left_filter_condition_column_name, clause.analyzer_right_filter_condition_column_name);
    }

    std::swap(columns_from_left_table, columns_from_joined_table);
    std::swap(result_columns_from_left_table, columns_added_by_join);

    JoinKind updated_kind = reverseJoinKind(kind());
    setKind(updated_kind);
}

TemporaryDataOnDiskScopePtr TableJoin::getTempDataOnDisk()
{
    if (!tmp_data)
        return nullptr;
    return tmp_data->childScope({
        .current_metric = CurrentMetrics::TemporaryFilesForJoin,
        .bytes_compressed = ProfileEvents::ExternalJoinCompressedBytes,
        .bytes_uncompressed = ProfileEvents::ExternalJoinUncompressedBytes,
        .num_files = ProfileEvents::ExternalJoinWritePart,
        .spilled_to_disk_operator = "join"}, temporary_files_buffer_size, temporary_files_codec);
}

bool allowHashJoinCacheKeys(
    const std::vector<JoinAlgorithm> & join_algorithms,
    JoinKind kind,
    bool is_special_storage,
    bool one_disjunct)
{
    if (!TableJoin::isEnabledAlgorithm(join_algorithms, JoinAlgorithm::HASH))
        return false;
    if (kind != JoinKind::Left && kind != JoinKind::Inner
        && kind != JoinKind::Right && kind != JoinKind::Full)
        return false;
    if (is_special_storage || !one_disjunct)
        return false;
    return true;
}

Float64 TableJoin::getRightHashKeyAvgBytes() const
{
    if (clauses.size() != 1)
        return 0;

    const auto & clause = clauses.front();
    /// The last key of an `ASOF` join is not in the hash table.
    const size_t hash_keys = clause.keysCount() - (strictness() == JoinStrictness::Asof);
    if (hash_keys != 1 || right_columns_computed.contains(clause.key_names_right.front()))
        return 0;
    return getRightColumnAvgBytes(clause.key_names_right.front());
}

bool TableJoin::preferParallelHashLayout(
    HashJoinLayout layout, std::optional<UInt64> rhs_size_estimation, UInt64 parallel_hash_join_threshold) const
{
    if (!(isInnerOrLeft(kind()) || isRightOrFull(kind())) || isSpecialStorage())
        return false;

    switch (layout)
    {
        case HashJoinLayout::SERIAL:
            return false;
        case HashJoinLayout::PARALLEL:
            return true;
        case HashJoinLayout::AUTO:
            return !rhs_size_estimation || *rhs_size_estimation >= parallel_hash_join_threshold;
    }
    UNREACHABLE();
}
}
