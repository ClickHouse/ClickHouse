#include <Formats/FormatSchemaCache.h>

#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <base/pathToString.h>
#include <base/scope_guard.h>
#include <boost/algorithm/hex.hpp>
#include <Common/Hex.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/SharedLockGuard.h>
#include <Common/SipHash.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>

#include <fcntl.h>

#include <mutex>

#include "config.h"

namespace DB
{

namespace fs = std::filesystem;

FormatSchemaCache::FormatSchemaCache(const String & format_schema_path)
    : directory(fs::path(format_schema_path) / DIRECTORY_NAME)
    , log(getLogger("FormatSchemaCache"))
{
}

String FormatSchemaCache::getOrSet(const String & query, const UUID & user, const std::function<String()> & load)
{
    /// The query is access-checked only when it is executed, so an entry stored for one user must not be served to another one.
    const auto file = directory / getFileName(query, /*extension=*/"", toString(user));
    {
        SharedLockGuard lock(mutex);
        if (fs::exists(file))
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
    return content;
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

void FormatSchemaCache::clear()
{
    std::lock_guard lock(mutex);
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

String FormatSchemaCache::getFileName(const String & hashing_content, const String & extension, const String & key_salt)
{
    const String salted_content = key_salt + hashing_content;
#if USE_SSL
    String content_hash_hex;
    auto hash = encodeSHA256(salted_content);
    content_hash_hex.resize(hash.size() * 2);
    boost::algorithm::hex(hash.begin(), hash.end(), content_hash_hex.data());
#else
    String content_hash_hex = getHexUIntLowercase(sipHash64(salted_content));
#endif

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

}
