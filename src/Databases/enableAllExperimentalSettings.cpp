#include <Compression/CompressionFactory.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <Interpreters/Context.h>

namespace DB
{

/*
 * Enables all settings that allow the use of experimental, deprecated, or potentially unsafe features
 * in a CREATE query. This function is used in DatabaseReplicated::recoverLostReplica() to create tables
 * when the original settings used to create the table are not available.
 *
 * These are the settings marked as `FEATURE_GATE` in `Settings.cpp` and the settings that gate compression codecs.
 */

void enableAllExperimentalSettings(ContextMutablePtr context)
{
    context->setSetting("allow_experimental_query_plan_cache", 1);
    for (const auto & name : CompressionCodecFactory::instance().getGateSettingNames())
        context->setSetting(name, 1);
    for (const auto & name : Settings::getFeatureGateNames())
        context->setSetting(name, 1);
}

}
