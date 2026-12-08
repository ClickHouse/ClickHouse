#pragma once

#include <optional>
#include <base/types.h>

namespace DB
{

class Field;

}


namespace DB
{

class IReadBufferMetadataProvider
{
public:
    virtual ~IReadBufferMetadataProvider() = default;

    /// Return metadata identified by name, if supported by the buffer.
    [[nodiscard]] virtual std::optional<Field> getMetadata(const String & name) const = 0;
};

}
