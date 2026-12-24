#include <Storages/MergeTree/UniqueKey/UniqueKeyProbe.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyProbeSimple.h>

#include <Core/SettingsEnums.h>
#include <Common/Exception.h>

#include <algorithm>
#include <memory>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

EncodedKeyBatch::EncodedKeyBatch(std::vector<std::string_view> keys_)
    : keys(std::move(keys_))
{
    if (keys.empty())
        return;
    const auto [min_it, max_it] = std::minmax_element(keys.begin(), keys.end());
    min_key = *min_it;
    max_key = *max_it;
}

UniqueKeyProbePtr makeUniqueKeyProbe(
    UniqueKeyProbeImplementation impl,
    ProbeTargetsSupplier supplier,
    Names unique_key_column_names,
    size_t max_encoded_size)
{
    switch (impl)
    {
        case UniqueKeyProbeImplementation::Auto:
        case UniqueKeyProbeImplementation::Simple:
            return std::make_unique<UniqueKeyProbeSimple>(
                std::move(supplier), std::move(unique_key_column_names), max_encoded_size);
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown UNIQUE KEY probe implementation: {}", static_cast<int>(impl));
}

}
