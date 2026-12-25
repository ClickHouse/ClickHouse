#pragma once

#include <Core/MergeTreeSerializationEnums.h>

/// ISerialization::StreamFileNameSettings, defined here so that it can be used without including ISerialization.h.

namespace DB
{

struct MergeTreeSettings;
struct SerializationInfoSettings;

struct SerializationStreamFileNameSettings
{
    SerializationStreamFileNameSettings() = default;
    /// An existing part's `info_settings` decides the naming scheme; the table setting applies
    /// only to a part being written now.
    explicit SerializationStreamFileNameSettings(
        const MergeTreeSettings & merge_tree_settings, const SerializationInfoSettings * info_settings = nullptr);

    bool escape_variant_substreams = true;
    bool share_nested_offsets = true;
    MergeTreeSubstreamNamingVersion substream_naming_version = MergeTreeSubstreamNamingVersion::BASIC;
};

}
