#include <config.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueSettings.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueTableMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueuePostProcessor.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/ColumnsDescription.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/SipHash.h>


namespace DB
{

namespace ObjectStorageQueueSetting
{
    extern const ObjectStorageQueueSettingsObjectStorageQueueAction after_processing;
    extern const ObjectStorageQueueSettingsUInt64 buckets;
    extern const ObjectStorageQueueSettingsString last_processed_path;
    extern const ObjectStorageQueueSettingsObjectStorageQueueMode mode;
    extern const ObjectStorageQueueSettingsObjectStorageQueueBucketingMode bucketing_mode;
    extern const ObjectStorageQueueSettingsObjectStorageQueuePartitioningMode partitioning_mode;
    extern const ObjectStorageQueueSettingsString partition_regex;
    extern const ObjectStorageQueueSettingsString partition_component;
    extern const ObjectStorageQueueSettingsBool use_hive_partitioning;
    extern const ObjectStorageQueueSettingsUInt64 loading_retries;
    extern const ObjectStorageQueueSettingsUInt64 processing_threads_num;
    extern const ObjectStorageQueueSettingsUInt64 tracked_files_limit;
    extern const ObjectStorageQueueSettingsUInt64 tracked_file_ttl_sec;
    extern const ObjectStorageQueueSettingsUInt64 failed_files_ttl_sec;

}

namespace ErrorCodes
{
    extern const int METADATA_MISMATCH;
    extern const int BAD_ARGUMENTS;
}

namespace
{
    ObjectStorageQueueMode modeFromString(const std::string & mode)
    {
        if (mode == "ordered")
            return ObjectStorageQueueMode::ORDERED;
        if (mode == "unordered")
            return ObjectStorageQueueMode::UNORDERED;
        if (mode == "exclusive")
            return ObjectStorageQueueMode::EXCLUSIVE;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected ObjectStorageQueue mode: {}", mode);
    }

    void validateMode(const std::string & mode)
    {
        if (mode != "ordered" && mode != "unordered" && mode != "exclusive")
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected ObjectStorageQueue mode: {}", mode);
    }
}


ObjectStorageQueueTableMetadata::ObjectStorageQueueTableMetadata(
    const ObjectStorageQueueSettings & engine_settings,
    const ColumnsDescription & columns_,
    const std::string & format_,
    const Source & source)
    : format_name(format_)
    , columns(columns_.toString(true))
    , mode(engine_settings[ObjectStorageQueueSetting::mode].toString())
    , last_processed_path(engine_settings[ObjectStorageQueueSetting::last_processed_path])
    , bucketing_mode(engine_settings[ObjectStorageQueueSetting::bucketing_mode].toString())
    , partitioning_mode(
          engine_settings[ObjectStorageQueueSetting::use_hive_partitioning]
              ? "hive"
              : engine_settings[ObjectStorageQueueSetting::partitioning_mode].toString())
    , partition_regex(engine_settings[ObjectStorageQueueSetting::partition_regex])
    , partition_component(engine_settings[ObjectStorageQueueSetting::partition_component])
    , after_processing(engine_settings[ObjectStorageQueueSetting::after_processing])
    , loading_retries(engine_settings[ObjectStorageQueueSetting::loading_retries])
    , tracked_files_limit(engine_settings[ObjectStorageQueueSetting::tracked_files_limit])
    , tracked_files_ttl_sec(engine_settings[ObjectStorageQueueSetting::tracked_file_ttl_sec])
    , failed_files_ttl_sec(engine_settings[ObjectStorageQueueSetting::failed_files_ttl_sec])
    , buckets(engine_settings[ObjectStorageQueueSetting::buckets])
    , source_hash(source.getHash())
{
    processing_threads_num_changed = engine_settings[ObjectStorageQueueSetting::processing_threads_num].changed;
    if (!processing_threads_num_changed && engine_settings[ObjectStorageQueueSetting::processing_threads_num] <= 1)
        processing_threads_num = std::max<uint32_t>(getNumberOfCPUCoresToUse(), 16);
    else
        processing_threads_num = engine_settings[ObjectStorageQueueSetting::processing_threads_num];

    failed_files_ttl_sec_changed = engine_settings[ObjectStorageQueueSetting::failed_files_ttl_sec].changed;

    // Validate regex partitioning configuration
    if (partitioning_mode == "regex")
    {
        if (partition_regex.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "partition_regex must be specified when using partitioning_mode='regex'");
        if (partition_component.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "partition_component must be specified when using partitioning_mode='regex'");
    }

    if (bucketing_mode == "partition" && partitioning_mode == "none")
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "bucketing_mode='partition' requires partitioning_mode to be set to 'hive' or 'regex'");
    }
}

String ObjectStorageQueueTableMetadata::toString() const
{
    Poco::JSON::Object json;
    json.set("after_processing", actionToString(after_processing.load()));
    json.set("mode", mode);
    json.set("tracked_files_limit", tracked_files_limit.load());
    json.set("tracked_files_ttl_sec", tracked_files_ttl_sec.load());
    json.set("failed_files_ttl_sec", failed_files_ttl_sec.load());
    json.set("processing_threads_num", processing_threads_num.load());
    json.set("buckets", buckets.load());
    json.set("format_name", format_name);
    json.set("columns", columns);
    json.set("last_processed_file", last_processed_path);
    json.set("loading_retries", loading_retries.load());
    json.set("bucketing_mode", bucketing_mode);
    json.set("partitioning_mode", partitioning_mode);
    json.set("partition_regex", partition_regex);
    json.set("partition_component", partition_component);
    json.set("source_hash", source_hash);

    std::ostringstream oss; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    oss.exceptions(std::ios::failbit);
    Poco::JSON::Stringifier::stringify(json, oss);
    return oss.str();
}

ObjectStorageQueueAction ObjectStorageQueueTableMetadata::actionFromString(const std::string & action)
{
    if (action == "keep")
        return ObjectStorageQueueAction::KEEP;
    if (action == "delete")
        return ObjectStorageQueueAction::DELETE;
    if (action == "move")
        return ObjectStorageQueueAction::MOVE;
    if (action == "tag")
        return ObjectStorageQueueAction::TAG;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected ObjectStorageQueue action: {}", action);
}

std::string ObjectStorageQueueTableMetadata::actionToString(ObjectStorageQueueAction action)
{
    switch (action)
    {
        case ObjectStorageQueueAction::DELETE:
            return "delete";
        case ObjectStorageQueueAction::KEEP:
            return "keep";
        case ObjectStorageQueueAction::MOVE:
            return "move";
        case ObjectStorageQueueAction::TAG:
            return "tag";
    }
}

ObjectStorageQueueMode ObjectStorageQueueTableMetadata::getMode() const
{
    return modeFromString(mode);
}

ObjectStorageQueueBucketingMode ObjectStorageQueueTableMetadata::getBucketingMode() const
{
    if (bucketing_mode == "path")
        return ObjectStorageQueueBucketingMode::PATH;
    if (bucketing_mode == "partition")
        return ObjectStorageQueueBucketingMode::PARTITION;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected ObjectStorageQueue bucketing mode: {}", bucketing_mode);
}

ObjectStorageQueuePartitioningMode ObjectStorageQueueTableMetadata::getPartitioningMode() const
{
    if (partitioning_mode == "none")
        return ObjectStorageQueuePartitioningMode::NONE;
    if (partitioning_mode == "hive")
        return ObjectStorageQueuePartitioningMode::HIVE;
    if (partitioning_mode == "regex")
        return ObjectStorageQueuePartitioningMode::REGEX;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected ObjectStorageQueue partitioning mode: {}", partitioning_mode);
}

template <typename T>
static auto getOrDefault(
    const Poco::JSON::Object::Ptr & json,
    const std::string & setting,
    const std::string & compatibility_prefix,
    const T & default_value)
{
    if (!compatibility_prefix.empty() && json->has(compatibility_prefix + setting))
        return json->getValue<T>(compatibility_prefix + setting);

    if (json->has(setting))
        return json->getValue<T>(setting);

    return default_value;
}

ObjectStorageQueueTableMetadata::ObjectStorageQueueTableMetadata(const Poco::JSON::Object::Ptr & json)
    : format_name(json->getValue<String>("format_name"))
    , columns(json->getValue<String>("columns"))
    , mode(json->getValue<String>("mode"))
    , last_processed_path(getOrDefault<String>(json, "last_processed_file", "s3queue_", ""))
    , bucketing_mode(getOrDefault<String>(json, "bucketing_mode", "", "path"))
    , partitioning_mode(getOrDefault<String>(json, "partitioning_mode", "", "none"))
    , partition_regex(getOrDefault<String>(json, "partition_regex", "", ""))
    , partition_component(getOrDefault<String>(json, "partition_component", "", ""))
    , after_processing(actionFromString(json->getValue<String>("after_processing")))
    , loading_retries(getOrDefault(json, "loading_retries", "", 10ULL))
    , processing_threads_num(getOrDefault(json, "processing_threads_num", "s3queue_", 1ULL))
    , tracked_files_limit(getOrDefault(json, "tracked_files_limit", "s3queue_", 0ULL))
    , tracked_files_ttl_sec(getOrDefault(json, "tracked_files_ttl_sec", "", getOrDefault(json, "tracked_file_ttl_sec", "s3queue_", 0ULL)))
    , buckets(getOrDefault(json, "buckets", "", 0ULL))
    , source_hash(getOrDefault<String>(json, "source_hash", "", ""))
{
    validateMode(mode);

    /// Metadata written before `failed_files_ttl_sec` existed has no such key, and those tables had
    /// their `/failed` set trimmed by `tracked_file_ttl_sec`. Inheriting that value keeps their
    /// behaviour across an upgrade without the user having to set the new setting.
    ///
    /// Computed here rather than in the initialiser list on purpose: reading `tracked_files_ttl_sec`
    /// while initialising `failed_files_ttl_sec` is only safe because of the order the two happen to
    /// be declared in, and reordering the declarations would silently read an uninitialised atomic.
    /// In the body both are already initialised, whatever that order is.
    failed_files_ttl_sec = getOrDefault(json, "failed_files_ttl_sec", "", tracked_files_ttl_sec.load());
}

ObjectStorageQueueTableMetadata ObjectStorageQueueTableMetadata::parse(const String & metadata_str)
{
    Poco::JSON::Parser parser;
    auto json = parser.parse(metadata_str).extract<Poco::JSON::Object::Ptr>();
    return ObjectStorageQueueTableMetadata(json);
}

String ObjectStorageQueueTableMetadata::Source::getHash() const
{
    if (empty())
        return {};

    /// With the lengths, bucket `ab` with path `c/*` and bucket `a` with path `bc/*` have different hashes.
    SipHash hash;
    for (const auto & part : {type, endpoint, bucket, path_pattern})
    {
        hash.update(part.size());
        hash.update(part);
    }
    return getHexUIntLowercase(hash.get128());
}

void ObjectStorageQueueTableMetadata::adjustFromKeeper(const ObjectStorageQueueTableMetadata & from_zk)
{
    auto log = getLogger("ObjectStorageQueueTableMetadata");
    if (processing_threads_num != from_zk.processing_threads_num)
    {
        const auto message = PreformattedMessage::create(
            "Using `processing_threads_num` from keeper: {} (local: {})",
            from_zk.processing_threads_num.load(), processing_threads_num.load());

        if (processing_threads_num_changed)
            LOG_WARNING(log, message);
        else
            LOG_TRACE(log, message);

        processing_threads_num = from_zk.processing_threads_num.load();
    }

    if (failed_files_ttl_sec != from_zk.failed_files_ttl_sec)
    {
        if (!failed_files_ttl_sec_changed)
        {
            /// Legacy table: local value was never explicitly set, inherit from Keeper
            auto log = getLogger("ObjectStorageQueueTableMetadata");
            LOG_TRACE(log, "Using `failed_files_ttl_sec` from keeper: {} (local: {})",
                from_zk.failed_files_ttl_sec.load(), failed_files_ttl_sec.load());
            failed_files_ttl_sec = from_zk.failed_files_ttl_sec.load();
        }
        /// else: user explicitly set it locally, let checkImmutableFieldsEquals throw METADATA_MISMATCH
    }

    /// `ALTER TABLE ... MODIFY SETTING buckets` of any table on the `keeper_path` migrates a queue with at most one
    /// bucket in Keeper, so the definition of such a queue may lag the `buckets` stored in Keeper.
    if (modeFromString(mode) == ObjectStorageQueueMode::ORDERED && buckets != from_zk.buckets && getBucketsNum() <= 1)
    {
        LOG_WARNING(log, "Using `buckets` from keeper: {} (local: {})", from_zk.buckets.load(), buckets.load());
        buckets = from_zk.buckets.load();
    }
}

void ObjectStorageQueueTableMetadata::checkEquals(const ObjectStorageQueueTableMetadata & from_zk) const
{
    checkImmutableFieldsEquals(from_zk);
}

void ObjectStorageQueueTableMetadata::checkImmutableFieldsEquals(const ObjectStorageQueueTableMetadata & from_zk) const
{
    if (after_processing != from_zk.after_processing)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs "
            "in action after processing. Stored in ZooKeeper: {}, local: {}",
            DB::toString(from_zk.after_processing.load()),
            DB::toString(after_processing.load()));

    if (mode != from_zk.mode)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in engine mode. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.mode,
            mode);

    if (!from_zk.source_hash.empty() && source_hash != from_zk.source_hash)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in source (storage type, endpoint, bucket or path)");

    if (bucketing_mode != from_zk.bucketing_mode)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in bucketing mode. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.bucketing_mode,
            bucketing_mode);

    if (partitioning_mode != from_zk.partitioning_mode)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in partitioning mode. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.partitioning_mode,
            partitioning_mode);

    if (partition_regex != from_zk.partition_regex)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in partition_regex. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.partition_regex,
            partition_regex);

    if (partition_component != from_zk.partition_component)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in partition_component. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.partition_component,
            partition_component);

    /// `tracked_files_ttl_sec` is also what expires `/failed` in ordered mode, so replicas of every
    /// mode must agree on it, as they did before `failed_files_ttl_sec` was added.
    if (tracked_files_ttl_sec != from_zk.tracked_files_ttl_sec)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in `tracked_files_ttl_sec`. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.tracked_files_ttl_sec.load(),
            tracked_files_ttl_sec.load());

    if (modeFromString(mode) == ObjectStorageQueueMode::UNORDERED)
    {
        if (tracked_files_limit != from_zk.tracked_files_limit)
            throw Exception(
                ErrorCodes::METADATA_MISMATCH,
                "Existing table metadata in ZooKeeper differs in `tracked_files_limit`. "
                "Stored in ZooKeeper: {}, local: {}",
                from_zk.tracked_files_limit.load(),
                tracked_files_limit.load());

        if (failed_files_ttl_sec != from_zk.failed_files_ttl_sec)
            throw Exception(
                ErrorCodes::METADATA_MISMATCH,
                "Existing table metadata in ZooKeeper differs in `failed_files_ttl_sec`. "
                "Stored in ZooKeeper: {}, local: {}",
                from_zk.failed_files_ttl_sec.load(),
                failed_files_ttl_sec.load());
    }

    if (format_name != from_zk.format_name)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in format name. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.format_name,
            format_name);

    if (last_processed_path != from_zk.last_processed_path)
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in last processed path. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.last_processed_path,
            last_processed_path);

    if (modeFromString(mode) == ObjectStorageQueueMode::ORDERED)
    {
        if (buckets != from_zk.buckets)
        {
            throw Exception(
                ErrorCodes::METADATA_MISMATCH,
                "Existing table metadata in ZooKeeper differs in buckets setting. "
                "Stored in ZooKeeper: {}, local: {}",
                from_zk.buckets.load(), buckets.load());
        }

        if (getBucketsNum() != from_zk.getBucketsNum())
        {
            throw Exception(
                ErrorCodes::METADATA_MISMATCH,
                "Existing table metadata in ZooKeeper differs in processing buckets. "
                "Stored in ZooKeeper: {}, local: {}",
                from_zk.getBucketsNum(), getBucketsNum());
        }

        /// `tracked_files_limit` also gates `/failed` cleanup in ordered mode (see
        /// sweep_failed_by_limit in ObjectStorageQueueMetadata.cpp, which applies to
        /// any non-exclusive mode), so - like in unordered mode above - replicas must
        /// agree on it: otherwise failed-node eviction timing would depend on which
        /// replica happens to win the cleanup lock race, not on shared Keeper metadata.
        if (tracked_files_limit != from_zk.tracked_files_limit)
            throw Exception(
                ErrorCodes::METADATA_MISMATCH,
                "Existing table metadata in ZooKeeper differs in `tracked_files_limit`. "
                "Stored in ZooKeeper: {}, local: {}",
                from_zk.tracked_files_limit.load(),
                tracked_files_limit.load());
    }

    /// Different versions serialize the same columns to a different text: the redundant parentheses
    /// the user has written around a column `DEFAULT`, `CODEC` or `TTL` expression were kept by some
    /// versions and are suppressed now (`IAST::FormatSettings::ignore_redundant_parentheses`),
    /// so when the texts differ, compare the columns structurally before rejecting.
    if (columns != from_zk.columns
        && ColumnsDescription::parse(columns) != ColumnsDescription::parse(from_zk.columns))
        throw Exception(
            ErrorCodes::METADATA_MISMATCH,
            "Existing table metadata in ZooKeeper differs in columns. "
            "Stored in ZooKeeper: {}, local: {}",
            from_zk.columns,
            columns);
}

}
