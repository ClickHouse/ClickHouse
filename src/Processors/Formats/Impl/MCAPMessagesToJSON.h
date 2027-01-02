#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <base/types.h>

namespace DB
{

class ColumnDynamic;
class DataTypeObject;

/// `fields` are those of a nested message, also inside of an array or a map.
struct MCAPField
{
    String name;
    VectorWithMemoryTracking<MCAPField> fields;
};

using MCAPFields = VectorWithMemoryTracking<MCAPField>;

/// Makes `JSON` from tuples without a text in between, so the fields keep their types.
class MCAPMessagesToJSON
{
public:
    explicit MCAPMessagesToJSON(bool escape_dots_in_keys_) : escape_dots_in_keys(escape_dots_in_keys_) {}

    static const DataTypePtr & getType();

    /// `message_fields` are the names of the tuple elements. `nulls` marks the rows with empty objects.
    [[nodiscard]] MutableColumnPtr
    convert(const ColumnPtr & messages, const DataTypePtr & type, const MCAPFields & message_fields, const ColumnPtr & nulls) const;

private:
    struct Map;

    struct Fields
    {
        /// Paths with `Dynamic` values.
        VectorWithMemoryTracking<std::pair<String, ColumnPtr>> values;
        VectorWithMemoryTracking<Map> maps;
    };

    struct Map
    {
        String path;
        ColumnPtr keys;
        ColumnPtr offsets;
        /// Their paths continue the path of the key: empty for a scalar, `.x` for the field `x` of a message.
        Fields values;
    };

    struct PathValue
    {
        String path;
        const ColumnDynamic * column = nullptr;
        size_t row = 0;
    };

    using PathValues = VectorWithMemoryTracking<PathValue>;

    const bool escape_dots_in_keys;

    void addMessage(
        const DataTypeObject & object_type, const String & prefix, const DataTypePtr & type, const MCAPFields & message_fields,
        const ColumnPtr & column, const ColumnPtr & nulls, Fields & fields) const;
    /// `message_fields` is empty for scalars.
    void addValue(
        const DataTypeObject & object_type, const String & path, DataTypePtr type, const MCAPFields & message_fields,
        ColumnPtr column, ColumnPtr nulls, Fields & fields) const;
    void addMap(
        const DataTypeObject & object_type, const String & path, const DataTypePtr & type, const MCAPFields & message_fields,
        const ColumnPtr & column, Fields & fields) const;

    static MutableColumnPtr makeObjects(const DataTypeObject & object_type, Fields fields, size_t num_rows);
    static void addMapValues(const Map & map, const String & prefix, size_t row, PathValues & values);
};

}
