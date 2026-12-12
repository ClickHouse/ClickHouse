#include <Common/Config/ConfigVersion.h>

#include <Poco/Util/LayeredConfiguration.h>


namespace DB
{

namespace ConfigVersionDetail
{

constinit Holder holder;

}

void replaceLiveConfig(
    Poco::Util::LayeredConfiguration & config,
    const String & label,
    Poco::Util::AbstractConfiguration * new_config,
    int priority,
    bool shared)
{
    config.replace(label, new_config, priority, shared);
    /// After the replacement, see `getConfigVersion`.
    incrementConfigVersion();
}

}
