#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <Common/filesystemHelpers.h>
#include <Common/Macros.h>
#include <Common/logger_useful.h>
#include <Common/parseGlobs.h>
#include <Common/re2.h>
#include <Core/UUID.h>
#include <Databases/DatabaseReplicatedHelpers.h>
#include <Core/LogsLevel.h>
#include <Disks/IO/AsynchronousBoundedReadBuffer.h>
#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Disks/IO/getThreadPoolReader.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Disks/DiskFromAST.h>
#include <Disks/IDisk.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/NumberedFileName.h>
#include <Storages/ObjectStorage/Utils.h>
#include <Common/FullyQualifiedObjectPath.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <IO/ReadBuffer.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <Poco/UUIDGenerator.h>
#include <base/scope_guard.h>
#include <Common/ObjectStorageKey.h>
#include <base/pathToString.h>
#include <boost/algorithm/string/predicate.hpp>

#include "config.h"
#include <Databases/IDatabase.h>
#if USE_AZURE_BLOB_STORAGE
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#endif
#if USE_AWS_S3
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int AMBIGUOUS_COLUMN_NAME;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_COMPILE_REGEXP;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace DataLakeStorageSetting
{
    extern const DataLakeStorageSettingsBool paimon_incremental_read;
    extern const DataLakeStorageSettingsString paimon_keeper_path;
    extern const DataLakeStorageSettingsString paimon_replica_name;
}

std::optional<String> checkAndGetNewFileOnInsertIfNeeded(
    const IObjectStorage & object_storage,
    const StorageObjectStorageConfiguration & configuration,
    const StorageObjectStorageQuerySettings & settings,
    const String & key,
    const NumberedFileNames & numbered_keys,
    size_t & sequence_number,
    WrittenPathReservations & reservations,
    const std::function<void(const String & new_key)> & check_new_key)
{
    if (settings.truncate_on_insert)
    {
        /// A truncating insert overwrites the starting key by its very contract, but not while another insert into
        /// this table is writing it: both would keep the starting key, and once they roll over into the numbered keys,
        /// which are reserved one by one, they would get disjoint tails. The insert that is committed last would win
        /// only the starting object, and the table would read the numbered objects of both - a mix of two rewrites
        /// rather than one of them. The reservation also makes a concurrent insert with `*_create_new_file_on_insert`
        /// step aside from the key while the object is not there yet. The caller does it before deleting anything.
        /// The caller has already reserved the raw key of the table, which is the starting key of a split truncating insert.
        if (!reservations.holds(key) && !reservations.tryReserveStartingPath(key))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Object in bucket {} with key {} is being written by a concurrent insert into the table, "
                "and cannot be overwritten with {}_truncate_on_insert until that insert is over",
                configuration.getNamespace(), key, configuration.getTypeName());
        return std::nullopt;
    }

    /// The starting key is free when the object is not there and no other insert into this table is writing it:
    /// the object appears only when that insert is committed, and until then the reservation is the only thing
    /// that tells the two inserts apart - without it both would write the same key, and one would lose its rows.
    /// With `*_create_new_file_on_insert`, a key committed by a previous insert into this table is taken even if the object
    /// storage does not report it yet, and the insert steps aside from it. A plain insert asks only the object storage:
    /// the key stays committed for a while after the insert, and the object can be deleted in the meantime, e.g. through
    /// another table or by an external client - a plain insert would then refuse to write a key that is free.
    ///
    /// The key is reserved before the existence is checked: otherwise another insert could reserve it, write and commit
    /// its object, and release the reservation between the check and the reservation of this insert, which would then
    /// overwrite that object. A concurrent insert commits the key before it releases the reservation, so once this insert
    /// holds the reservation, the check sees the object of any insert that has been writing the key.
    bool object_exists = false;
    if (reservations.tryReserveStartingPath(key))
    {
        object_exists = (settings.create_new_file_on_insert && configuration.isPathCommittedByInsert(key))
            || object_storage.exists(StoredObject(key));
        if (!object_exists)
            return std::nullopt;
        reservations.release(key);
    }

    if (settings.create_new_file_on_insert)
    {
        String new_key;
        do
        {
            new_key = numbered_keys.getName(sequence_number);
            ++sequence_number;
            if (check_new_key)
                check_new_key(new_key);
        }
        /// A key is free when the object is not there and no other insert into this table is writing it.
        while (object_storage.exists(StoredObject(new_key)) || !reservations.tryReserve(new_key));

        return new_key;
    }

    if (!object_exists)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Object in bucket {} with key {} is being written by a concurrent insert into the table. "
            "If you want to overwrite it, enable setting {}_truncate_on_insert, if you "
            "want to create a new file on each insert, enable setting {}_create_new_file_on_insert",
            configuration.getNamespace(), key, configuration.getTypeName(), configuration.getTypeName());

    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Object in bucket {} with key {} already exists. "
        "If you want to overwrite it, enable setting {}_truncate_on_insert, if you "
        "want to create a new file on each insert, enable setting {}_create_new_file_on_insert",
        configuration.getNamespace(), key, configuration.getTypeName(), configuration.getTypeName());
}

String getNextKeyForSplittingBySize(
    const IObjectStorage & object_storage,
    const StorageObjectStorageConfiguration & configuration,
    const StorageObjectStorageQuerySettings & settings,
    const NumberedFileNames & numbered_keys,
    size_t & sequence_number,
    WrittenPathReservations & reservations,
    const std::function<void(const String & new_key)> & check_new_key)
{
    while (true)
    {
        String new_key = numbered_keys.getName(sequence_number);
        ++sequence_number;
        /// A numbered key can be outside the grant of the writer, e.g. `data.1.tsv` for `data.tsv`.
        if (check_new_key)
            check_new_key(new_key);

        /// A truncating insert overwrites the numbered keys of the previous inserts into this key - but only when
        /// the numbered sequence is unambiguously its own. `*_create_new_file_on_insert` declares the numbered keys
        /// a shared namespace where an insert steps aside from the keys taken by someone else, and where nothing is
        /// removed by number for the same reason (see `removeStaleSplitObjectsByNumber`). The objects this table has
        /// written itself are removed before the rewrite starts, so a key that is still taken when the rewrite rolls
        /// over into it belongs to someone else, and is stepped over rather than overwritten.
        const bool key_is_free
            = (settings.truncate_on_insert && !settings.create_new_file_on_insert) || !object_storage.exists(StoredObject(new_key));

        /// A key that another insert into this table is writing right now is skipped whatever the settings are:
        /// its object is not there yet, so nothing tells it apart from a free key, and both inserts would write it.
        if (key_is_free && reservations.tryReserve(new_key))
            return new_key;

        if (!key_is_free)
        {
            /// The name is already taken: either skip it and try the next number, or refuse to write.
            if (!settings.create_new_file_on_insert)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Object in bucket {} with key {} already exists, but it is needed to continue writing the data split by size. "
                    "If you want to overwrite it, enable setting {}_truncate_on_insert, if you want to skip the taken names, "
                    "enable setting {}_create_new_file_on_insert",
                    configuration.getNamespace(), new_key, configuration.getTypeName(), configuration.getTypeName());
        }
    }
}

/// The cleanup reserves a key for the time it checks and removes its object, like a writer does for the time
/// it writes it. Checking for a reservation without taking one would leave a window between the check and the
/// removal, in which a concurrent insert could reserve the key, commit its object and go on writing the next one -
/// and the cleanup would then remove the object of an insert that is not over. Returns false when another insert
/// into the table is writing the key right now: it holds the reservation of every key it has generated until it
/// is over, also of the keys it has already committed and published.
static bool tryReserveStaleKeyForRemoval(StorageObjectStorageConfiguration & configuration, const String & stale_key, const LoggerPtr & log)
{
    /// The key may be published or committed already - this is what the cleanup removes - so it is reserved
    /// against the concurrent writers only, like the starting key of an insert.
    if (configuration.tryReserveStartingPathForWrite(stale_key))
        return true;
    LOG_INFO(log, "Kept the object {}: it is being written by a concurrent insert into the table", stale_key);
    return false;
}

void removeStaleSplitObjects(
    IObjectStorage & object_storage,
    StorageObjectStorageConfiguration & configuration,
    const std::vector<String> & stale_keys,
    const std::function<void(const String &)> & on_removed,
    const LoggerPtr & log)
{
    for (const auto & stale_key : stale_keys)
    {
        /// The truncating insert cannot reuse a key that a running insert is writing either -
        /// `tryReservePathForWrite` refuses a reserved key - so it steps over it.
        if (!tryReserveStaleKeyForRemoval(configuration, stale_key, log))
            continue;
        /// The key is released only after it has been retired from the list of the paths, so that a concurrent
        /// insert cannot take it while the table still lists it.
        SCOPE_EXIT({ configuration.releasePathReservedForWrite(stale_key); });

        object_storage.removeObjectIfExists(StoredObject(stale_key));
        /// Logged here rather than left to the object storage: `S3` and `Azure` log the objects they delete, `HDFS` and `Local` do not.
        LOG_INFO(log, "Removed the object {} written by a previous insert into the table", stale_key);
        on_removed(stale_key);
    }
}

/// The numbered keys are not attributed to a particular table - the storage keeps no metadata about the objects
/// it has written. The removal is done only when the numbered keys are unambiguously overwritten by this insert
/// anyway: a truncating insert that is split by size claims the whole numbered sequence of the key, while
/// `*_create_new_file_on_insert` lets an insert step over the keys taken by someone else, and then it is not
/// known which of the objects belong to this table - nothing is deleted in that case.
void removeStaleSplitObjectsByNumber(
    IObjectStorage & object_storage,
    StorageObjectStorageConfiguration & configuration,
    const NumberedFileNames & numbered_keys,
    bool create_new_file_on_insert,
    const LoggerPtr & log,
    const std::function<void(const String & key)> & check_key)
{
    if (create_new_file_on_insert)
        return;

    size_t sequence_number = 1;
    while (true)
    {
        String stale_key = numbered_keys.getName(sequence_number);
        ++sequence_number;
        /// The key is checked before it is looked up, so that neither the existence of an object outside the grant
        /// of the writer is disclosed, nor the object is removed.
        if (check_key)
            check_key(stale_key);

        /// See `removeStaleSplitObjects`. The object of a key that is being written may or may not be there yet,
        /// so the probing goes on past it.
        if (!tryReserveStaleKeyForRemoval(configuration, stale_key, log))
            continue;
        SCOPE_EXIT({ configuration.releasePathReservedForWrite(stale_key); });

        /// A key committed by a previous insert into this table names an object, even if the object storage
        /// does not report it yet. Its key is dropped along with the object, so that the rewrite can take it again.
        if (!configuration.isPathCommittedByInsert(stale_key) && !object_storage.exists(StoredObject(stale_key)))
            break;

        object_storage.removeObjectIfExists(StoredObject(stale_key));
        configuration.forgetPathCommittedByInsert(stale_key);
        /// A concurrent insert into the same table may have published this key after the caller has looked at the
        /// list of the paths. It is retired while it is still reserved here, so that the table does not go on
        /// listing a key whose object is gone.
        configuration.retirePath(stale_key);
        LOG_INFO(log, "Removed the stale object {} of a previous insert split by size, overwritten by a truncating insert", stale_key);
    }
}

void resolveSchemaAndFormat(
    ColumnsDescription & columns,
    std::string & format,
    ObjectStoragePtr object_storage,
    const StorageObjectStorageConfigurationPtr & configuration,
    const std::optional<FormatSettings> & format_settings,
    std::string & sample_path,
    const ContextPtr & context)
{
    if (format == "auto")
    {
        if (configuration->isDataLakeConfiguration())
        {
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Format must be already specified for {} storage.",
                configuration->getTypeName());
        }
    }

    if (columns.empty())
    {
        if (configuration->isDataLakeConfiguration())
        {
            auto table_structure = configuration->tryGetTableStructureFromMetadata(context);
            if (table_structure)
                columns = table_structure.value();
        }

        if (columns.empty())
        {
            if (format == "auto")
            {
                std::tie(columns, format) = StorageObjectStorage::resolveSchemaAndFormatFromData(
                    object_storage, configuration, format_settings, sample_path, context);
            }
            else
            {
                chassert(!format.empty());
                columns = StorageObjectStorage::resolveSchemaFromData(object_storage, configuration, format_settings, sample_path, context);
            }
        }
    }
    else if (format == "auto")
    {
        format = StorageObjectStorage::resolveFormatFromData(object_storage, configuration, format_settings, sample_path, context);
    }

    validateSupportedColumns(columns, *configuration);
}

void validateSupportedColumns(
    ColumnsDescription & columns,
    const StorageObjectStorageConfiguration & configuration)
{
    if (!columns.hasOnlyOrdinary())
    {
        /// We don't allow special columns.
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Special columns like MATERIALIZED, ALIAS or EPHEMERAL are not supported for {} storage.",
            configuration.getTypeName());
    }
}

CompressionMethod chooseCompressionMethodForRead(
    RelativePathWithMetadata & object,
    const IObjectStorage & object_storage,
    std::unique_ptr<ReadBuffer> & read_buf,
    const std::string & file_name,
    const std::string & compression_hint)
{
    const auto compression_method = chooseCompressionMethod(file_name, compression_hint);

    /// GCS decompressive transcoding removes only the `Content-Encoding: gzip` layer of an object, so only the `gzip`
    /// implied by the file extension may be the one already undone by the server. Other compression of the file
    /// (e.g. `data.csv.bz2` stored with `Content-Encoding: gzip`) stays, and an explicit `compression_hint` is always
    /// applied, so the remaining compression can still be requested.
    const bool is_inferred_from_file_name = compression_hint.empty() || boost::iequals(compression_hint, "auto");
    if (compression_method != CompressionMethod::Gzip || !is_inferred_from_file_name)
        return compression_method;

    /// The `skip_object_metadata` placeholder says nothing about the object, so ask the storage.
    if (object.metadata && !object.metadata->is_fetched && !object.metadata->is_from_table_records
        && object_storage.getType() == ObjectStorageType::S3)
        object.metadata = getObjectMetadataForRead(object_storage, object, /*with_tags=*/ false);

    if (!object.metadata || !object.metadata->is_server_side_decompressed)
        return compression_method;

    /// The server already removed one `gzip` layer while serving the object. The file under it may be gzip-compressed
    /// itself (stored as `gzip(gzip(data))`), and nothing in the headers says so, so look at the served bytes:
    /// only a stream that starts with the gzip magic number is decompressed again.
    /// https://cloud.google.com/storage/docs/transcoding#using_gzip_on_compressed_objects
    if (read_buf->eof() || static_cast<unsigned char>(*read_buf->position()) != 0x1f)
        return CompressionMethod::None;

    if (read_buf->available() >= 2)
        return static_cast<unsigned char>(read_buf->position()[1]) == 0x8b ? CompressionMethod::Gzip : CompressionMethod::None;

    /// `eof` guarantees only one byte in the buffer, so the second byte of the magic number may be in the next one.
    /// Consume the first byte to load it, and put the consumed byte back in front of the rest of the stream.
    read_buf->ignore();
    const bool is_gzip = !read_buf->eof() && static_cast<unsigned char>(*read_buf->position()) == 0x8b;
    read_buf = std::make_unique<ConcatReadBuffer>(std::make_unique<ReadBufferFromOwnString>(std::string_view("\x1f", 1)), std::move(read_buf));
    return is_gzip ? CompressionMethod::Gzip : CompressionMethod::None;
}

std::optional<String> tryGetHivePartitioningSamplePathOfFileNameGlobs(const StorageObjectStorageConfiguration & configuration)
{
    const auto path = configuration.getRawPath();
    if (configuration.getType() == ObjectStorageType::Web
        || path.hasPartitionWildcard() || path.hasSchemaHashWildcard() || containsOnlyEnumGlobs(path.path))
        return std::nullopt;

    auto matches_file_name_only = [](const String & pattern, size_t start)
    {
        /// In `makeRegexpPatternFromGlobs` a `*` that follows another `*`, with only `?` between them, matches '/'.
        String globs = pattern.substr(start);
        std::erase(globs, '?');
        if (globs.contains('/') || globs.contains("**"))
            return false;

        re2::RE2 matcher(makeRegexpPatternFromGlobs(pattern));
        if (!matcher.ok())
            throw Exception(ErrorCodes::CANNOT_COMPILE_REGEXP, "Cannot compile regex from glob ({}): {}", pattern, matcher.error());
        return true;
    };

    const size_t first_glob_pos = path.path.find_first_of("*?{");
    if (first_glob_pos == std::string::npos || !matches_file_name_only(path.path, first_glob_pos))
        return std::nullopt;

    /// In `*.zip :: *.csv` the entire suffix is part of the file name. A member in a subdirectory
    /// can contribute partition keys, so keep sampling a real entry in that case.
    if (configuration.isArchive() && !matches_file_name_only(configuration.getPathInArchive(), 0))
        return std::nullopt;

    return path.path;
}

void validateLakeSchemaColumnNames(const NamesAndTypesList & schema, std::string_view lake_name)
{
    size_t position = 0;
    for (const auto & column : schema)
    {
        if (column.name.empty())
            throw Exception(
                ErrorCodes::AMBIGUOUS_COLUMN_NAME,
                "Column name in {} table schema cannot be empty (field at position {})",
                lake_name, position);
        ++position;
    }
}

std::string joinPathUnderPrefix(const std::string & prefix, const std::string & path)
{
    if (prefix.empty())
        return path;

    std::string key = path;
    if (key.starts_with("/"))
        key.erase(0, 1);
    /// The values are object storage keys, not filesystem paths: join them in string space, so
    /// the separator stays a forward slash and the bytes stay UTF-8 on every host.
    return appendObjectStorageKeySegment(prefix, key);
}

std::optional<std::string> relativizePathUnderPrefix(const std::string & prefix, const std::string & path)
{
    if (prefix.empty())
        return path;

    /// The inverse of `appendObjectStorageKeySegment`, in string space for the same reason as
    /// `joinPathUnderPrefix`: `std::filesystem` would treat `\` in a key as a separator on Windows.
    if (!path.starts_with(prefix))
        return std::nullopt;

    if (prefix.ends_with('/'))
        return path.substr(prefix.size());

    if (path.size() > prefix.size() && path[prefix.size()] == '/')
        return path.substr(prefix.size() + 1);

    return std::nullopt;
}

std::string formatObjectPath(
    const StorageObjectStorageConfiguration & configuration, const std::string & path, bool include_connection_info)
{
    if (configuration.supportsFullyQualifiedPaths())
    {
        if (const auto qualified = trySplitFullyQualifiedObjectPath(path))
        {
            const std::string object_namespace(qualified->object_namespace);
            return joinPathUnderPrefix(
                include_connection_info ? configuration.getDataSourceDescriptionForNamespace(object_namespace) : object_namespace,
                std::string(qualified->key));
        }
    }

    return joinPathUnderPrefix(
        include_connection_info ? configuration.getDataSourceDescription() : configuration.getNamespace(), path);
}

Strings candidateKeysUnderPrefix(const std::string & prefix, const std::string & path)
{
    auto maybe_relative_path = relativizePathUnderPrefix(prefix, path);
    if (!maybe_relative_path)
        return {};

    auto relative_path = std::move(*maybe_relative_path);
    if (prefix.empty() || relative_path.empty() || relative_path.starts_with("/"))
        return {std::move(relative_path)};

    /// A key that keeps a leading separator renders to the same value as the same key without it,
    /// so both spellings are possible originals of `path`.
    Strings candidates;
    candidates.push_back("/" + relative_path);
    candidates.push_back(std::move(relative_path));
    return candidates;
}

ASTs::iterator getFirstKeyValueArgument(ASTs & args)
{
    ASTs::iterator first_key_value_arg_it = args.end();
    for (auto it = args.begin(); it != args.end(); ++it)
    {
        const auto * function_ast = (*it)->as<ASTFunction>();
        if (function_ast && function_ast->name == "equals")
        {
             if (first_key_value_arg_it == args.end())
                first_key_value_arg_it = it;
        }
        else if (first_key_value_arg_it != args.end())
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Expected positional arguments to go before key-value arguments");
        }
    }
    return first_key_value_arg_it;
}

std::unordered_map<std::string, Field> parseKeyValueArguments(const ASTs & function_args, ContextPtr context)
{
    std::unordered_map<std::string, Field> key_value_args;
    for (const auto & arg : function_args)
    {
        const auto * function_ast = arg->as<ASTFunction>();
        if (!function_ast || function_ast->name != "equals")
            continue;

        auto * args_expr = assert_cast<ASTExpressionList *>(function_ast->arguments.get());
        auto & children = args_expr->children;
        if (children.size() != 2)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Key value argument is incorrect: expected 2 arguments, got {}",
                children.size());
        }

        auto key_literal = evaluateConstantExpressionOrIdentifierAsLiteral(children[0], context);
        auto value_literal = evaluateConstantExpressionOrIdentifierAsLiteral(children[1], context);

        auto arg_name_value = key_literal->as<ASTLiteral>()->value;
        if (arg_name_value.getType() != Field::Types::Which::String)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected string as credential name");

        auto arg_name = arg_name_value.safeGet<String>();
        auto arg_value = value_literal->as<ASTLiteral>()->value;

        auto inserted = key_value_args.emplace(arg_name, arg_value).second;
        if (!inserted)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate key value argument: {}", arg_name);
    }
    return key_value_args;
}

ParseFromDiskResult parseFromDisk(ASTs args, bool with_structure, ContextPtr context, const fs::path & prefix)
{
    if (args.size() > 3 + with_structure)
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Storage requires {} arguments maximum.",
            2 + with_structure);

    std::unordered_map<std::string_view, size_t> engine_args_to_idx;

    if (with_structure)
    {
        if (args.size() > 3)
            engine_args_to_idx = {{"path", 0}, {"format", 1}, {"structure", 2}, {"compression_method", 3}};
        else if (args.size() > 2)
            engine_args_to_idx = {{"path", 0}, {"format", 1}, {"structure", 2}};
        else if (args.size() > 1)
            engine_args_to_idx = {{"path", 0}, {"structure", 1}};
        else if (!args.empty())
            engine_args_to_idx = {{"path", 0}};
    }
    else if (args.size() > 2)
        engine_args_to_idx = {{"path", 0}, {"format", 1}, {"compression_method", 2}};
    else if (args.size() > 1)
        engine_args_to_idx = {{"path", 0}, {"format", 1}};
    else if (!args.empty())
        engine_args_to_idx = {{"path", 0}};

    ASTs key_value_asts;
    if (auto first_key_value_arg_it = getFirstKeyValueArgument(args);
        first_key_value_arg_it != args.end())
    {
        key_value_asts = ASTs(first_key_value_arg_it, args.end());
    }

    auto key_value_args = parseKeyValueArguments(key_value_asts, context);

    ParseFromDiskResult result;
    if (auto path_value = getFromPositionOrKeyValue<String>("path", args, engine_args_to_idx, key_value_args);
        path_value.has_value())
    {
        result.path_suffix = path_value.value();
        if (result.path_suffix.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty path is not allowed");

        if (result.path_suffix.starts_with('/') || !pathStartsWith(prefix / fs::path(result.path_suffix), prefix))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Path suffixes starting with '.' or '..' and absolute paths are not allowed. Please specify relative path");
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Path should be specified as first argument or via `path = <path/to/data>` key value argument");

    if (auto format_value = getFromPositionOrKeyValue<String>("format", args, engine_args_to_idx, key_value_args);
        format_value.has_value())
    {
        result.format = format_value.value();
    }

    if (auto structure_value = getFromPositionOrKeyValue<String>("structure", args, engine_args_to_idx, key_value_args);
        structure_value.has_value())
    {
        result.structure = structure_value.value();
    }

    if (auto compression_method_value = getFromPositionOrKeyValue<String>("compression_method", args, engine_args_to_idx, key_value_args);
        compression_method_value.has_value())
    {
        result.compression_method = compression_method_value.value();
    }
    return result;
}

void expandPaimonKeeperMacrosIfNeeded(
    const StorageFactory::Arguments & args,
    const DataLakeStorageSettingsPtr & storage_settings)
{
    if (!storage_settings)
        return;

    const auto incremental_read_enabled = (*storage_settings)[DataLakeStorageSetting::paimon_incremental_read].changed
        && (*storage_settings)[DataLakeStorageSetting::paimon_incremental_read].value;

    const auto has_keeper_path = (*storage_settings)[DataLakeStorageSetting::paimon_keeper_path].changed
        && !(*storage_settings)[DataLakeStorageSetting::paimon_keeper_path].value.empty();
    const auto has_replica_name = (*storage_settings)[DataLakeStorageSetting::paimon_replica_name].changed
        && !(*storage_settings)[DataLakeStorageSetting::paimon_replica_name].value.empty();

    if (!incremental_read_enabled)
        return;

    auto * settings_query = args.storage_def->settings;
    if (!settings_query)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Paimon incremental read requires SETTINGS with paimon_keeper_path and paimon_replica_name");

    if (!has_keeper_path || !has_replica_name)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "To use Paimon incremental read both paimon_keeper_path and paimon_replica_name must be specified");

    auto keeper_path = (*storage_settings)[DataLakeStorageSetting::paimon_keeper_path].value;
    auto replica_name = (*storage_settings)[DataLakeStorageSetting::paimon_replica_name].value;

    auto context = args.getContext();
    const auto is_on_cluster = args.getLocalContext()->isDDLOrOnClusterInternal();
    const auto is_replicated_database = is_on_cluster
        && DatabaseCatalog::instance().getDatabase(args.table_id.database_name)->getEngineName() == "Replicated";
    /// Unlike ReplicatedMergeTree (which uses the stricter is_on_cluster || is_replicated_database ||
    /// query.attach || query.has_uuid pattern in TableZnodeInfo::resolve), Paimon's keeper_path stores
    /// per-table incremental read state and does not require cross-replica path consistency.
    /// Using hasUUID() allows {uuid} expansion in Atomic databases, which is essential to guarantee
    /// unique keeper paths — especially after DROP + re-CREATE of the same table name.
    const auto allow_uuid_macro = args.table_id.hasUUID();

    if (!expectsExistingState(args.mode))
    {
        Macros::MacroExpansionInfo info;
        info.expand_special_macros_only = true;
        info.table_id = args.table_id;
        info.table_id.uuid = UUIDHelpers::Nil;

        keeper_path = context->getMacros()->expand(keeper_path, info);
        info.level = 0;
        replica_name = context->getMacros()->expand(replica_name, info);

        settings_query->changes.setSetting("paimon_keeper_path", keeper_path);
        settings_query->changes.setSetting("paimon_replica_name", replica_name);
    }

    Macros::MacroExpansionInfo info;
    info.table_id = args.table_id;
    if (is_replicated_database)
    {
        auto database = DatabaseCatalog::instance().getDatabase(args.table_id.database_name);
        info.replica = getReplicatedDatabaseReplicaName(database);
    }
    if (!allow_uuid_macro)
        info.table_id.uuid = UUIDHelpers::Nil;
    keeper_path = context->getMacros()->expand(keeper_path, info);

    info.level = 0;
    info.table_id.uuid = UUIDHelpers::Nil;
    replica_name = context->getMacros()->expand(replica_name, info);

    // Keep DataLakeStorageSettings in sync so DataLakeConfiguration consumers
    // (e.g. PaimonMetadata) see the expanded values.
    (*storage_settings)[DataLakeStorageSetting::paimon_keeper_path].value = keeper_path;
    (*storage_settings)[DataLakeStorageSetting::paimon_replica_name].value = replica_name;

    settings_query->changes.setSetting("paimon_keeper_path", keeper_path);
    settings_query->changes.setSetting("paimon_replica_name", replica_name);
}

namespace Setting
{
extern const SettingsUInt64 max_download_buffer_size;
extern const SettingsBool use_cache_for_count_from_files;
extern const SettingsString filesystem_cache_name;
extern const SettingsUInt64 filesystem_cache_boundary_alignment;
}

void checkSessionMayUseServerIdentity([[maybe_unused]] const IObjectStorage & object_storage, [[maybe_unused]] const ContextPtr & context)
{
#if USE_AZURE_BLOB_STORAGE
    if (object_storage.getType() == ObjectStorageType::Azure)
        object_storage.getAzureBlobStorageConnectionParams()->checkSessionMayUseServerIdentity(
            context->shouldRestrictUserQueryS3Credentials());
#endif
#if USE_AWS_S3
    if (const auto * s3_object_storage = dynamic_cast<const S3ObjectStorage *>(&object_storage))
        s3_object_storage->checkSessionMayUseServerCredentials(context);
#endif
}

void checkSessionMayUseServerIdentityIgnoringSharedFlag(
    const IObjectStorage & object_storage, const ContextPtr & context)
{
#if USE_AZURE_BLOB_STORAGE
    if (object_storage.getType() == ObjectStorageType::Azure)
        object_storage.getAzureBlobStorageConnectionParams()->checkSessionMayUseServerIdentityIgnoringSharedFlag(
            context->shouldRestrictUserQueryS3Credentials());
#else
    UNUSED(object_storage, context);
#endif
}


DiskPtr getDiskForDataLake(const String & disk_name, const ContextPtr & context, bool is_replayed_definition)
{
    if (!Context::getGlobalContextInstance()->getAllowedDisksForTableEngines().contains(disk_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Disk '{}' is not allowed for usage in storage engines. The list of allowed disks is defined by server setting "
            "`allowed_disks_for_table_engines`", disk_name);

    auto disk = context->getDisk(disk_name);
    if (!is_replayed_definition)
        DiskFromAST::ensureDiskIsAllowed(disk, context, /* check_remote_hosts */ true);
    return disk;
}

}
