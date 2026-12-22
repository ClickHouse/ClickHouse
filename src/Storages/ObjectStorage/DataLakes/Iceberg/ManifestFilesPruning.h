#pragma once
#include "config.h"


#include <Parsers/IAST_fwd.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SchemaProcessor.h>
#include <Storages/KeyDescription.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/ManifestFile.h>
#include <base/defines.h>

#include <compare>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <tuple>
#include <utility>


namespace DB::Iceberg
{

enum class PruningReturnStatus
{
    NOT_PRUNED,
    PARTITION_PRUNED,
    MIN_MAX_INDEX_PRUNED
};

}

#if USE_AVRO

namespace DB::Iceberg
{

struct ProcessedManifestFileEntry;

DB::ASTPtr getASTFromTransform(const String & transform_name_src, const String & column_name, bool source_is_binary);

struct PartitionKeyFromSpec
{
    PartitionSpecification partition_specification;
    std::optional<DB::KeyDescription> key_description;
};

/// With keep_nullable the key columns keep the Nullable type of an optional source column.
PartitionKeyFromSpec buildPartitionKeyFromSpec(
    const Poco::JSON::Array::Ptr & partition_specification_json,
    Int32 schema_id,
    const IcebergSchemaProcessor & schema_processor,
    DB::ContextPtr context,
    bool keep_nullable = false);

/// Java and iceberg-rust compute `truncate[W]` of an `int` in 32 bits: a truncated value below INT32_MIN is stored plus 2^32, while
/// `icebergTruncate` returns it as `Int64`. A column promoted to `long` keeps these values; no `long` value truncates to one of them.
/// For W > 2^30 Java's `(x % W) + W` also overflows and stores the same key for some x that truncate to 0, so it is not `exact`.
struct Int32TruncateWraparound
{
    size_t tuple_index;
    Int64 stored;
    Int64 value;
    bool exact;
};

std::vector<Int32TruncateWraparound> getInt32TruncateWraparounds(
    const PartitionSpecification & partition_specification, const IcebergSchemaProcessor & schema_processor, Int32 schema_id);

/// Older ClickHouse versions recorded `leftUTF8(value, W)` for `truncate[W]` of a `binary` value. It has at most W code points as
/// `leftUTF8` counts them, and a code point takes at least one byte. `restore` cuts only such a value that is longer than W bytes.
/// Its first W bytes are the value of the spec. A value of at most W bytes is the value of the spec already.
struct BinaryTruncate
{
    size_t tuple_index;
    size_t width;

    void restore(DB::Field & value) const;
};

std::vector<BinaryTruncate> getBinaryTruncates(
    const PartitionSpecification & partition_specification, const IcebergSchemaProcessor & schema_processor, Int32 schema_id);

/// NOTE: tricky part to support RENAME column.
/// Takes ActionDAG representation of user's WHERE expression and
/// renames columns to their original numeric ID's in iceberg.
std::unique_ptr<DB::ActionsDAG> renameFilterDagColumnsToFieldIds(
    const IcebergSchemaProcessor & schema_processor,
    Int32 current_schema_id,
    Int32 target_schema_id,
    const DB::ActionsDAG * source_dag,
    std::vector<Int32> & used_columns_in_filter,
    std::unordered_map<Int32, DB::NameAndTypePair> & row_lineage_columns_in_filter);

/// Prune specific data files based on manifest content
class ManifestFilesPruner
{
private:
    const IcebergSchemaProcessor & schema_processor;
    Int32 current_schema_id;
    Int32 initial_schema_id;
    const DB::KeyDescription * partition_key = nullptr;
    std::optional<DB::KeyCondition> partition_key_condition;
    std::vector<Int32TruncateWraparound> int32_truncate_wraparounds;
    std::vector<BinaryTruncate> binary_truncates;
    /// The same key over Nullable inputs, for a partition tuple that holds NULL.
    std::optional<DB::KeyDescription> nullable_partition_key;
    std::optional<DB::KeyCondition> nullable_partition_key_condition;

    std::unordered_map<Int32, DB::KeyCondition> min_max_key_conditions;
    /// Float bounds exclude NaN, so these are used for a data file unless its `nan_value_counts` proves the column has none.
    std::unordered_map<Int32, DB::KeyCondition> nan_relaxed_min_max_key_conditions;
    std::unordered_map<Int32, DB::NameAndTypePair> row_lineage_columns;
    std::unordered_map<Int32, DB::DataTypePtr> min_max_column_types;
    /// Field ids whose manifest bounds, null counts and partition values may not describe the values a read returns.
    std::unordered_set<Int32> columns_with_unreliable_statistics;

public:
    /// `partition_key_` may be nullptr and must outlive the pruner.
    /// `name_mapping` is the table property `schema.name-mapping.default`, nullptr when absent.
    /// `require_ready_sets` makes `IN` conditions whose sets are not built yet unknown instead of building them.
    ManifestFilesPruner(
        const IcebergSchemaProcessor & schema_processor_,
        Int32 current_schema_id_,
        Int32 initial_schema_id_,
        const DB::ActionsDAG * filter_dag,
        const DB::KeyDescription * partition_key_,
        const PartitionSpecification & partition_specification,
        const DB::IcebergNameMapping * name_mapping,
        DB::ContextPtr context,
        bool require_ready_sets = false);

    [[nodiscard]] PruningReturnStatus canBePruned(const ProcessedManifestFileEntryPtr & entry, const std::unordered_map<Int32, DB::Range> & entry_hyperrectangles) const;

    [[nodiscard]] const std::unordered_map<Int32, DB::DataTypePtr> & getMinMaxColumnTypes() const { return min_max_column_types; }
};

/// Identifies the manifest's partition specification and schema metadata.
struct ManifestPrunerCacheKey
{
    Int32 partition_spec_id;
    String partition_specification_header;
    Int32 manifest_schema_id;
    String schema_header;

    auto operator<=>(const ManifestPrunerCacheKey & other) const
    {
        return std::tie(partition_spec_id, partition_specification_header, manifest_schema_id, schema_header)
            <=> std::tie(other.partition_spec_id, other.partition_specification_header, other.manifest_schema_id, other.schema_header);
    }
};

/// Pruners shared by the manifest iterators of one scan walk.
/// The cache is scoped to one IcebergIterator, so its filter, schema processor and table schema are common.
/// Pruners are never erased; returned pointers remain valid for the lifetime of this cache.
class SharedManifestFilesPruners
{
public:
    using Factory = std::function<std::unique_ptr<ManifestFilesPruner>(const DB::KeyDescription * partition_key)>;

    const ManifestFilesPruner * getOrCreate(
        const ManifestPrunerCacheKey & key,
        Int32 resolved_schema_id,
        const std::shared_ptr<const DB::KeyDescription> & partition_key,
        const Factory & factory);

private:
    struct Entry
    {
        /// The pruner stores a raw pointer to this description, so it must outlive the pruner.
        std::shared_ptr<const DB::KeyDescription> partition_key;
        std::unique_ptr<ManifestFilesPruner> pruner;
    };

    std::mutex mutex;
    std::map<std::pair<ManifestPrunerCacheKey, Int32>, Entry> pruners TSA_GUARDED_BY(mutex);
};

}

#endif
