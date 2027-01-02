#pragma once

#include <Formats/FormatSettings.h>
#include <IO/ConnectionTimeouts.h>

#include <functional>

namespace DB
{

ConnectionTimeouts getSchemaRegistryTimeouts(const FormatSettings::SchemaRegistryTimeouts & timeouts);
std::function<void()> makeSchemaRegistryTimeLimitCheck();

}
