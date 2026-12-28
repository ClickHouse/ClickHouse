#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <DataTypes/Serializations/ISerialization.h>

namespace DB
{

class IColumn;
class WriteBuffer;

/// Writes messages that were read into a named tuple as JSON objects. A field that is NULL is left out.
class MCAPJSONWriter
{
public:
    /// The paths of the arrays that are null because of their size, for one message.
    using OmittedPaths = VectorWithMemoryTracking<std::string_view>;

    /// The strings in `binary_fields`, which has their paths, are written in base64.
    MCAPJSONWriter(const DataTypePtr & type, const NameSet & binary_fields);

    void write(const IColumn & messages, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths) const;

private:
    struct Node
    {
        enum class Kind : UInt8
        {
            Tuple,
            Array,
            Map,
            Float32,
            Float64,
            String,
            Binary,
            Other,
        };

        Kind kind = Kind::Other;
        /// The name of the field as a JSON string with a colon after it.
        String key;
        /// The names of the fields with dots between them. The elements of an array and the values of a map have the path of it.
        String path;
        SerializationPtr serialization;
        /// The fields of a tuple, the elements of an array, or the values of a map.
        VectorWithMemoryTracking<Node> children;
    };

    Node root;

    static Node makeNode(const DataTypePtr & type, String path, const NameSet & binary_fields);
    static void writeNode(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths);
    static void writeTuple(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths);
    static void writeArray(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths);
    static void writeMap(const Node & node, const IColumn & column, size_t row, WriteBuffer & out, OmittedPaths & omitted_paths);
    static void writeOmitted(const Node & node, WriteBuffer & out, OmittedPaths & omitted_paths);
};

}
