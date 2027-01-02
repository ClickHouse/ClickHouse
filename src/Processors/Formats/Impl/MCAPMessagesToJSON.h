#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <base/types.h>

namespace DB
{

class ColumnDynamic;
class DataTypeObject;

/// A field of a message, with the fields of the message that is its value or an element of its array or map.
struct MCAPField
{
    String name;
    VectorWithMemoryTracking<MCAPField> fields;
};

using MCAPFields = VectorWithMemoryTracking<MCAPField>;

/// Makes a column of the type JSON from messages that were read into a tuple. The fields become paths and keep their types.
/// An array of messages becomes an array of the type JSON, and every key of a map becomes a path.
class MCAPMessagesToJSON
{
public:
    explicit MCAPMessagesToJSON(bool escape_dots_in_keys_) : escape_dots_in_keys(escape_dots_in_keys_) {}

    static const DataTypePtr & getType();

    /// `message_fields` has the names for the elements of the tuple. `nulls` has 1 for the rows whose objects are empty.
    [[nodiscard]] MutableColumnPtr
    convert(const ColumnPtr & messages, const DataTypePtr & type, const MCAPFields & message_fields, const ColumnPtr & nulls) const;

private:
    struct Map;

    /// The fields of a message type with the fields of its nested messages.
    struct Fields
    {
        /// The path and the values of each field in the type Dynamic.
        VectorWithMemoryTracking<std::pair<String, ColumnPtr>> values;
        VectorWithMemoryTracking<Map> maps;
    };

    struct Map
    {
        String path;
        ColumnPtr keys;
        ColumnPtr offsets;
        /// A value that is not a message has one field with an empty path.
        Fields values;
    };

    /// A value for one row of an object.
    struct PathValue
    {
        String path;
        const ColumnDynamic * column = nullptr;
        size_t row = 0;
    };

    using PathValues = VectorWithMemoryTracking<PathValue>;

    const bool escape_dots_in_keys;

    /// `message_fields` is empty if the values have no messages.
    void addFields(
        const DataTypeObject & object_type, const String & path, DataTypePtr type, const MCAPFields & message_fields,
        ColumnPtr column, ColumnPtr nulls, Fields & fields) const;
    void addMap(
        const DataTypeObject & object_type, const String & path, const DataTypePtr & type, const MCAPFields & message_fields,
        const ColumnPtr & column, Fields & fields) const;

    static MutableColumnPtr makeObjects(const DataTypeObject & object_type, Fields fields, size_t num_rows);
    static void addMapValues(const Map & map, const String & path, size_t row, PathValues & values);
};

}
