#include <DataTypes/Serializations/SerializationInfoSettings.h>

#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>

namespace DB
{

SerializationInfoSettings::SerializationInfoSettings(
    double ratio_of_defaults_for_sparse_,
    bool choose_kind_,
    bool compute_exact_num_defaults_,
    MergeTreeSerializationInfoVersion version_,
    MergeTreeStringSerializationVersion string_serialization_version_,
    MergeTreeNullableSerializationVersion nullable_serialization_version_,
    MergeTreeMapSerializationVersion map_serialization_version_,
    bool propagate_types_serialization_versions_to_nested_types_)
    : ratio_of_defaults_for_sparse(ratio_of_defaults_for_sparse_)
    , choose_kind(choose_kind_)
    , compute_exact_num_defaults(compute_exact_num_defaults_)
    , version(version_)
    , string_serialization_version(string_serialization_version_)
    , nullable_serialization_version(nullable_serialization_version_)
    , map_serialization_version(map_serialization_version_)
    , propagate_types_serialization_versions_to_nested_types(propagate_types_serialization_versions_to_nested_types_)
{
    /// New type specialized serialization version is valid only when using MergeTreeSerializationInfoVersion::WITH_TYPES.
    /// For older versions, it is automatically defaulted to preserve compatibility.
    /// This includes `propagate_types_serialization_versions_to_nested_types`, which older versions cannot persist.
    if (version < MergeTreeSerializationInfoVersion::WITH_TYPES)
    {
        string_serialization_version = MergeTreeStringSerializationVersion::SINGLE_STREAM;
        nullable_serialization_version = MergeTreeNullableSerializationVersion::BASIC;
        map_serialization_version = MergeTreeMapSerializationVersion::BASIC;
        propagate_types_serialization_versions_to_nested_types = false;
    }
}

void SerializationInfoSettings::tryDowngradeToBasic()
{
    /// WITH_TYPES only carries type-specialized settings and can be omitted when
    /// all of them are default. Later versions may carry independent metadata.
    if (version != MergeTreeSerializationInfoVersion::WITH_TYPES)
        return;

    bool no_specialization = string_serialization_version == MergeTreeStringSerializationVersion::SINGLE_STREAM
        && nullable_serialization_version == MergeTreeNullableSerializationVersion::BASIC
        && map_serialization_version == MergeTreeMapSerializationVersion::BASIC
        && !propagate_types_serialization_versions_to_nested_types;

    if (no_specialization)
        version = MergeTreeSerializationInfoVersion::BASIC;
}

bool SerializationInfoSettings::canUseSparseSerialization(const IDataType & type) const
{
    if (type.isNullable())
    {
        if (nullable_serialization_version == MergeTreeNullableSerializationVersion::BASIC)
            return false;

        /// Skip support for sparse serialization of Nullable(Tuple) for now
        if (const auto * nullable_type = assert_cast<const DataTypeNullable *>(&type))
        {
            if (isTuple(nullable_type->getNestedType()))
                return false;
        }
    }

    return type.supportsSparseSerialization();
}

bool SerializationInfoSettings::canUseAdaptiveStrings(const IDataType & type) const
{
    WhichDataType which(type);
    return which.isString() || which.isTuple()
        || (propagate_types_serialization_versions_to_nested_types && (which.isNullable() || which.isArray() || which.isMap()));
}

bool SerializationInfoSettings::hasAdaptiveStrings(const IDataType & type) const
{
    checkStackSize();
    if (string_serialization_version != MergeTreeStringSerializationVersion::ADAPTIVE
        || type.getCustomSerialization() || !canUseAdaptiveStrings(type))
        return false;
    if (isString(type))
        return true;
    for (size_t i = 0; i < type.getNumberOfChildren(); ++i)
        if (hasAdaptiveStrings(*type.getChild(i)))
            return true;
    return false;
}

SerializationInfoSettings SerializationInfoSettings::withoutAdaptiveStrings() const
{
    auto res = *this;
    if (res.string_serialization_version == MergeTreeStringSerializationVersion::ADAPTIVE)
        res.string_serialization_version = MergeTreeStringSerializationVersion::WITH_SIZE_STREAM;
    return res;
}

void SerializationInfoSettings::updateHash(SipHash & hash) const
{
    hash.update(ratio_of_defaults_for_sparse);
    hash.update(choose_kind);
    hash.update(compute_exact_num_defaults);
    hash.update(static_cast<int>(version));
    hash.update(static_cast<int>(string_serialization_version));
    hash.update(static_cast<int>(nullable_serialization_version));
    hash.update(static_cast<int>(map_serialization_version));
    hash.update(propagate_types_serialization_versions_to_nested_types);
}

SerializationInfoSettings SerializationInfoSettings::enableAllSupportedSerializations(bool with_string_size_stream)
{
    SerializationInfoSettings settings;
    settings.version = MergeTreeSerializationInfoVersion::WITH_TYPES;
    settings.nullable_serialization_version = MergeTreeNullableSerializationVersion::ALLOW_SPARSE;
    if (with_string_size_stream)
    {
        settings.string_serialization_version = MergeTreeStringSerializationVersion::WITH_SIZE_STREAM;
        settings.propagate_types_serialization_versions_to_nested_types = true;
    }
    return settings;
}

}
