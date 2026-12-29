#include <Interpreters/FileCache/FileCacheKey.h>

#include <Common/Hex.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Core/UUID.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

FileCacheKey::FileCacheKey(const UInt128 & key_)
    : key(key_)
{
}

std::string FileCacheKey::toString() const
{
    return getHexUIntLowercase(key);
}

FileCacheKey FileCacheKey::random()
{
    return FileCacheKey(UUIDHelpers::generateV4().toUnderType());
}

FileCacheKey FileCacheKey::fromPath(const std::string & path)
{
    return FileCacheKey(sipHash128(path.data(), path.size()));
}

FileCacheKey FileCacheKey::fromObject(const std::string & storage_hash, const std::string & path, const std::string & content_token)
{
    /// `path` is always set, while `storage_hash` and `content_token` can be empty.
    chassert(!path.empty());

    SipHash hash;
    hash.update(storage_hash);
    hash.update(path);
    hash.update(content_token);
    return FileCacheKey(hash.get128());
}

FileCacheKey FileCacheKey::fromKey(const UInt128 & key)
{
    return FileCacheKey(key);
}

FileCacheKey FileCacheKey::fromKeyString(const std::string & key_str)
{
    if (key_str.size() != KEY_STRING_SIZE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid cache key hex: {}", key_str);
    return FileCacheKey(unhexUInt<UInt128>(key_str.data()));
}

}
