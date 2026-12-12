#pragma once

#include "config.h"

#if USE_PROTOBUF

#include <Formats/ProtobufSchemas.h>

namespace DB
{

/// Fetch and compile one Protobuf schema and its references from a Confluent-compatible registry.
ProtobufSchemas::FileDescriptorHolder getProtobufSchemaFromRegistry(const String & registry_url, UInt32 id);
void clearProtobufSchemaRegistryCache();

}

#endif
