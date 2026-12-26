#include <Formats/FormatSchemaCache.h>

#include <Formats/FormatSchemaInfo.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <boost/algorithm/hex.hpp>
#include <Common/Hex.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/SharedLockGuard.h>
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>

#include <fcntl.h>

#include <limits>
#include <mutex>

#include "config.h"

namespace DB
{

namespace fs = std::filesystem;

namespace
{

bool filesAreUnchanged(const FormatSchemaFiles & files)
{
    for (const auto & file : files)
    {
        auto current = FormatSchemaFile::stat(file.path);
        if (!current || current->modification_time != file.modification_time || current->size != file.size)
            return false;
    }
    return true;
}

}

FormatSchemaCache::QueryResultFiles::QueryResultFiles(size_t max_entries)
    : CacheBase("LRU", CurrentMetrics::end(), CurrentMetrics::end(), std::numeric_limits<size_t>::max(), max_entries, DEFAULT_SIZE_RATIO)
{
}

void FormatSchemaCache::QueryResultFiles::onEntryRemoval(size_t /*weight_loss*/, const MappedPtr & mapped)
{
    /// It is called under the lock of the cache, so it must not throw. A `set` evicts at most one file.
    chassert(!evicted);
    evicted = mapped;
}

FormatSchemaCache::FormatSchemaCache(const String & format_schema_path, size_t max_entries)
    : directory(fs::path(format_schema_path) / DIRECTORY_NAME)
    , query_results(max_entries)
    , parsed_schemas(
          "LRU",
          CurrentMetrics::end(),
          CurrentMetrics::end(),
          std::numeric_limits<size_t>::max(),
          max_entries,
          decltype(parsed_schemas)::DEFAULT_SIZE_RATIO)
    , log(getLogger("FormatSchemaCache"))
{
}

String FormatSchemaCache::getQueryResult(const String & query, const UUID & user, const std::function<String()> & load)
{
    callOnce(directory_loaded, [&]
    {
        std::lock_guard lock(mutex);
        loadDirectory();
    });

    /// The query is access-checked only when it is executed, so an entry stored for one user must not be served to another one.
    const auto name = getFileName(query, /*extension=*/"", toString(user));
    const auto file = directory / name;
    {
        SharedLockGuard lock(mutex);
        if (query_results.get(name) && fs::exists(file))
        {
            LOG_DEBUG(log, "Cached file exists '{}' for query '{}', skip querying schema", file.string(), query);
            ReadBufferFromFile in(pathToGenericString(file));
            String content;
            readStringUntilEOF(content, in);
            return content;
        }
    }

    String content = load();
    std::lock_guard lock(mutex);
    store(file, content);
    setQueryResult(name, file);
    return content;
}

void FormatSchemaCache::loadDirectory()
{
    if (!fs::exists(directory))
        return;

    /// The files left by a previous run count as well, the oldest first.
    VectorWithMemoryTracking<std::pair<fs::file_time_type, fs::path>> files;
    for (const auto & entry : fs::directory_iterator(directory))
    {
        if (entry.is_regular_file() && entry.path().extension() != ".tmp")
            files.emplace_back(entry.last_write_time(), entry.path());
    }
    ::sort(files.begin(), files.end());

    for (const auto & [_, file] : files)
        setQueryResult(pathToGenericString(file.filename()), file);
}

void FormatSchemaCache::setQueryResult(const String & name, const fs::path & file)
{
    query_results.set(name, std::make_shared<String>(pathToGenericString(file)));
    if (auto evicted = std::exchange(query_results.evicted, nullptr))
        fs::remove(pathFromString(*evicted));
}

void FormatSchemaCache::store(const fs::path & file, const String & content)
{
    LOG_INFO(log, "Storing schema to {}", file.string());
    fs::create_directories(directory);

    /// Another process can share the directory, so the temporary name is unique and the file appears atomically.
    auto temp = file;
    temp += "." + getRandomASCIIString(8) + ".tmp";
    SCOPE_EXIT({
        std::error_code ec;
        fs::remove(temp, ec);
    });

    WriteBufferFromFile out(pathToGenericString(temp), content.size(), O_WRONLY | O_CREAT | O_EXCL);
    writeString(content, out);
    out.next();
    out.sync();
    out.close();
    fs::rename(temp, file);
}

ParsedFormatSchemaPtr FormatSchemaCache::getParsedSchema(const FormatSchemaInfo & info, const IFormatSchemaParser & parser)
{
    const auto & content = info.schemaContent();
    const ParsedSchemaKey key{
        .format = parser.getFormatName(),
        .schema_directory = info.schemaDirectory(),
        .source = content ? hashContent(*content) : info.schemaPath(),
        .source_is_content = content.has_value(),
        .message_name = parser.parsesOneMessage() ? info.messageName() : String{},
        .with_envelope = parser.withEnvelope(),
    };

    auto parse = [&]
    {
        auto entry = std::make_shared<ParsedSchemaEntry>();
        entry->schema = parser.parse(info, entry->files);
        return entry;
    };

    auto [cached, produced] = parsed_schemas.getOrSet(key, parse);
    auto entry = std::move(cached);
    if (!produced && !filesAreUnchanged(entry->files))
    {
        LOG_DEBUG(log, "A file of the {} schema '{}' has changed, parsing it again", key.format, info.schemaPath());
        parsed_schemas.removeIfMatches(key, [&](const auto & resident) { return resident == entry; });
        entry = parsed_schemas.getOrSet(key, parse).first;
    }
    return entry->schema;
}

void FormatSchemaCache::clear()
{
    std::lock_guard lock(mutex);
    query_results.clear();
    parsed_schemas.clear();
    removeFiles();
}

void FormatSchemaCache::clearQueryResults()
{
    std::lock_guard lock(mutex);
    query_results.clear();
    removeFiles();
}

void FormatSchemaCache::clearParsedSchemas(const String & format)
{
    parsed_schemas.remove([&](const ParsedSchemaKey & key, const auto &) { return key.format == format; });
}

void FormatSchemaCache::removeFiles()
{
    if (!fs::exists(directory))
        return;

    size_t count = 0;
    for (const auto & entry : fs::directory_iterator(directory))
    {
        if (entry.is_regular_file())
        {
            fs::remove(entry.path());
            ++count;
        }
    }
    LOG_INFO(log, "Cleared format schema cache files {}", count);
}

size_t FormatSchemaCache::ParsedSchemaKeyHash::operator()(const ParsedSchemaKey & key) const
{
    SipHash hash;
    hash.update(key.format);
    hash.update(key.schema_directory);
    hash.update(key.source);
    hash.update(key.source_is_content);
    hash.update(key.message_name);
    hash.update(key.with_envelope);
    return hash.get64();
}

String FormatSchemaCache::hashContent(const String & content)
{
#if USE_SSL
    String content_hash_hex;
    auto hash = encodeSHA256(content);
    content_hash_hex.resize(hash.size() * 2);
    boost::algorithm::hex(hash.begin(), hash.end(), content_hash_hex.data());
    return content_hash_hex;
#else
    return getHexUIntLowercase(sipHash64(content));
#endif
}

String FormatSchemaCache::getFileName(const String & hashing_content, const String & extension, const String & key_salt)
{
    String content_hash_hex = hashContent(key_salt + hashing_content);

    static constexpr size_t CONTENT_SAMPLE_MAX_LEN = 32;
    size_t content_sample_len = std::min(CONTENT_SAMPLE_MAX_LEN, hashing_content.size());

    String content_sample;
    content_sample.resize(content_sample_len * 2);
    boost::algorithm::hex(hashing_content.begin(), hashing_content.begin() + content_sample_len, content_sample.data());

    if (extension.empty())
        return fmt::format("{}-{}", content_sample, content_hash_hex);
    else
        return fmt::format("{}-{}.{}", content_sample, content_hash_hex, extension);
}

ParsedFormatSchemaPtr getParsedFormatSchema(const FormatSchemaInfo & info, const IFormatSchemaParser & parser)
{
    /// A generated schema is a temporary file with a random name, and it can fail the schema inference: it is not cached.
    if (!info.isGenerated())
        if (auto context = Context::getGlobalContextInstance())
            return context->getFormatSchemaCache()->getParsedSchema(info, parser);

    FormatSchemaFiles files;
    return parser.parse(info, files);
}

}
