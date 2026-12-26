#pragma once

#include <Core/UUID.h>
#include <Formats/FormatSchemaFile.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/CacheBase.h>
#include <Common/Logger.h>
#include <Common/SharedMutex.h>
#include <Common/callOnce.h>

#include <filesystem>
#include <functional>
#include <memory>

namespace DB
{

class FormatSchemaInfo;

/// A schema parsed by the parser of a format. It is not changed after the parse, so it can be shared.
class IParsedFormatSchema
{
public:
    virtual ~IParsedFormatSchema() = default;
};

using ParsedFormatSchemaPtr = std::shared_ptr<const IParsedFormatSchema>;

class IFormatSchemaParser
{
public:
    virtual ~IFormatSchemaParser() = default;

    [[nodiscard]] virtual String getFormatName() const = 0;
    /// Whether the schema is parsed for one message, so that the message is a part of the key of the parsed schema.
    [[nodiscard]] virtual bool parsesOneMessage() const { return false; }
    [[nodiscard]] virtual bool withEnvelope() const { return false; }

    /// Adds every file it reads to `files`, with its state before it is read.
    virtual ParsedFormatSchemaPtr parse(const FormatSchemaInfo & info, FormatSchemaFiles & files) const = 0;
};

/// The format schemas of a server: the results of the schema queries of `format_schema_source = 'query'`,
/// stored as files in the `__cache__` subdirectory of `format_schema_path`, and the parsed schemas of all sources.
/// A parsed schema is parsed again when a file that its parse has read is changed or removed.
/// Each of the two keeps at most `max_entries` entries (0 means no limit), the least recently used ones are evicted.
class FormatSchemaCache
{
public:
    inline static const String DIRECTORY_NAME = "__cache__";

    FormatSchemaCache(const String & format_schema_path, size_t max_entries);

    /// Returns the cached result of `query` for `user`, or the result of `load`, which is then cached.
    /// `load` runs without the lock.
    String getQueryResult(const String & query, const UUID & user, const std::function<String()> & load);

    ParsedFormatSchemaPtr getParsedSchema(const FormatSchemaInfo & info, const IFormatSchemaParser & parser);

    /// Removes everything, and every file of the cache directory.
    void clear();
    /// Removes the query results, and every file of the cache directory.
    void clearQueryResults();
    void clearParsedSchemas(const String & format);

    /// A hex hash of the content.
    static String hashContent(const String & content);
    /// A hex sample of the first bytes of `hashing_content`, then a hash of `key_salt` and `hashing_content`.
    static String getFileName(const String & hashing_content, const String & extension, const String & key_salt = "");

private:
    /// The paths of the files of the query results by their names.
    class QueryResultFiles : public CacheBase<String, String>
    {
    public:
        explicit QueryResultFiles(size_t max_entries);

        /// The path of the file that the last `set` has evicted. The caller of `set` deletes the file.
        MappedPtr evicted;

    private:
        void onEntryRemoval(size_t weight_loss, const MappedPtr & mapped) override;
    };

    struct ParsedSchemaKey
    {
        String format;
        String schema_directory;
        /// The path of the schema file, or a hash of the schema text.
        String source;
        bool source_is_content = false;
        String message_name;
        bool with_envelope = false;

        bool operator==(const ParsedSchemaKey & other) const = default;
    };

    struct ParsedSchemaKeyHash
    {
        size_t operator()(const ParsedSchemaKey & key) const;
    };

    struct ParsedSchemaEntry
    {
        ParsedFormatSchemaPtr schema;
        FormatSchemaFiles files;
    };

    void loadDirectory() TSA_REQUIRES(mutex);
    void setQueryResult(const String & name, const std::filesystem::path & file) TSA_REQUIRES(mutex);
    void removeFiles() TSA_REQUIRES(mutex);
    void store(const std::filesystem::path & file, const String & content) TSA_REQUIRES(mutex);

    const std::filesystem::path directory;
    OnceFlag directory_loaded;
    /// Orders the lookups, the stores and the removals of the files of the query results.
    SharedMutex mutex;
    /// It is changed only under the exclusive lock, so a file found under the shared lock is not removed.
    QueryResultFiles query_results;
    CacheBase<ParsedSchemaKey, ParsedSchemaEntry, ParsedSchemaKeyHash> parsed_schemas;
    const LoggerPtr log;
};

/// Returns the schema parsed by `parser`, from the format schema cache of the server when there is one.
ParsedFormatSchemaPtr getParsedFormatSchema(const FormatSchemaInfo & info, const IFormatSchemaParser & parser);

}
