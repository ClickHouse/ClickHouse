#pragma once

#include <Common/CacheLine.h>
#include <base/types.h>

#include <atomic>
#include <utility>


namespace Poco::Util
{
class AbstractConfiguration;
class LayeredConfiguration;
}

namespace DB
{

namespace ConfigVersionDetail
{

/// The whole cache line belongs to the version: every query reads it, so nothing that is written may share the line.
struct alignas(CH_CACHE_LINE_SIZE) Holder
{
    /// Starts from 1, so that zero means "nothing has been read yet" in `ConfigCachedValue`.
    std::atomic<UInt64> version{1};
};

/// It is defined in `ConfigVersion.cpp` and not here: an object that is defined in a header is one object per shared
/// object, not one per process, when the visibility is hidden (`-Wunique-object-duplication`).
/// `constinit` says that it has no dynamic initialization, so that reading it is a plain load and not a call.
extern constinit Holder holder;

}

/// The version of the live server configuration: a number that is incremented every time the configuration is
/// replaced, that is, by `replaceLiveConfig` on every config reload and in `Context::setConfig`. Changes of single
/// keys in place (the server does that only for `logger.*`) are not counted.
///
/// It lets a hot path keep a value derived from the configuration and read the configuration again only after
/// a reload. Reading the configuration takes its mutex and walks the XML tree, which is too much to do for every query.
///
/// The order of operations is what makes it correct:
/// - the writer replaces the configuration first and increments the version after that;
/// - the reader gets the version first, reads the configuration after that, and remembers the version it got.
/// Then a reader that sees the new version also sees the new configuration, and a reader that has paired
/// the old version with a value of the new configuration only reads the same value once more on its next call.
inline UInt64 getConfigVersion()
{
    return ConfigVersionDetail::holder.version.load(std::memory_order_acquire);
}

/// Call it after the live configuration has been replaced, never before.
/// A layer of the `Poco::Util::LayeredConfiguration` is replaced with `replaceLiveConfig`, which calls it.
inline void incrementConfigVersion()
{
    ConfigVersionDetail::holder.version.fetch_add(1, std::memory_order_release);
}

/// Replaces the layer `label` of the live configuration, as `Poco::Util::LayeredConfiguration::replace` does, and
/// increments the version after that. Use it instead of calling `replace` on the live configuration directly:
/// a replacement that does not increment the version leaves every `ConfigCachedValue` with a value of the old one.
void replaceLiveConfig(
    Poco::Util::LayeredConfiguration & config,
    const String & label,
    Poco::Util::AbstractConfiguration * new_config,
    int priority,
    bool shared);

/// A value derived from the server configuration, read again only when the configuration has been replaced.
/// It is not thread-safe: make it `thread_local`, then the version and the value are always consistent with
/// each other and the hot path writes nothing that is shared.
template <typename T>
class ConfigCachedValue
{
public:
    /// `load` reads the value from the configuration. It is called on the first call and after every reload.
    template <typename Load>
    const T & get(Load && load)
    {
        const UInt64 version = getConfigVersion();
        if (version != seen_version)
        {
            value = std::forward<Load>(load)();
            seen_version = version;
        }
        return value;
    }

private:
    UInt64 seen_version = 0;
    T value{};
};

}
