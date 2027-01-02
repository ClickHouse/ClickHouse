#pragma once

#include <base/types.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <string_view>
#include <utility>


namespace DB
{

/// A node of a YAML document.
/// A node that aliases refer to is shared by them, so the nodes form a directed acyclic graph.
struct YAMLNode
{
    enum class Type : uint8_t
    {
        Null,
        Scalar,
        Sequence,
        Map,
    };

    Type type = Type::Null;

    /// The value of a scalar, with the escapes and the line folding applied.
    String scalar;

    /// The items of a sequence.
    VectorWithMemoryTracking<const YAMLNode *> items;

    /// The pairs of a mapping in the order of the document. Duplicate keys are kept.
    VectorWithMemoryTracking<std::pair<const YAMLNode *, const YAMLNode *>> pairs;

    /// The number of nodes, the bytes of the scalars and the number of nested collections in the tree of this node,
    /// with every alias expanded.
    UInt64 expanded_size = 1;
    UInt64 expanded_bytes = 0;
    UInt64 expanded_depth = 0;

    [[nodiscard]] bool isNull() const { return type == Type::Null; }
    [[nodiscard]] bool isScalar() const { return type == Type::Scalar; }
    [[nodiscard]] bool isSequence() const { return type == Type::Sequence; }
    [[nodiscard]] bool isMap() const { return type == Type::Map; }
};

/// A YAML document parsed from text: the subset of YAML 1.2 that configuration files use.
///
/// Supported: block and flow mappings and sequences, plain, single quoted and double quoted scalars,
/// literal and folded block scalars with chomping and indentation indicators, comments, anchors and aliases,
/// merge keys (`<<`), tags (ignored, except that a tagged empty or `null` node is a string and the merge tag),
/// directives (only `%TAG` is used, to resolve the merge tag),
/// the markers of the start and the end of a document.
/// The scalars are not typed: `null`, `~` and an empty node are null, everything else is a string.
///
/// Not supported, with an exception: explicit keys (`?`), keys that are collections, empty keys,
/// more than one document with content, other encodings than UTF-8, a NUL byte, tabs in indentation.
///
/// Every document that `yaml-cpp` (used by the earlier versions) accepted gives the same values, or an exception:
/// the scalars are read with its algorithm, also where it differs from the YAML specification,
/// and the forms that it read with a surprising meaning or refused are refused.
///
/// Protected from malicious input: the nesting depth is limited, also through aliases, and so are the number of nodes
/// and the bytes of scalars that aliases add; an alias cannot refer to a node that contains it.
class YAMLDocument
{
public:
    /// Throws `CANNOT_PARSE_YAML` (or `TOO_DEEP_RECURSION`) when the text is not valid or not supported.
    /// The message starts with `error_prefix`, and tells the line and the column of the error.
    YAMLDocument(std::string_view text, std::string_view error_prefix);

    /// The same, but converts the line breaks in place, so that the text is not copied, and frees it after parsing.
    YAMLDocument(StringWithMemoryTracking && text, std::string_view error_prefix);

    YAMLDocument(const YAMLDocument &) = delete;
    YAMLDocument & operator=(const YAMLDocument &) = delete;

    [[nodiscard]] const YAMLNode & root() const { return *root_node; }

    static constexpr UInt64 max_depth = 500;
    /// The characters of an implicit mapping key, from its anchor or tag to the `:`.
    static constexpr UInt64 max_implicit_key_length = 1024;
    /// Also the limit of the pairs that merge keys copy.
    static constexpr UInt64 max_nodes_from_aliases = 1'000'000;
    static constexpr UInt64 max_bytes_from_aliases = 64 * 1024 * 1024;
    /// The size of the text, and the number of nodes in the text without the aliases expanded.
    static constexpr UInt64 max_text_size = 128 * 1024 * 1024;
    static constexpr UInt64 max_nodes = 16'000'000;

private:
    void parse(std::string_view text, std::string_view error_prefix);

    /// A deque does not move its elements, so the nodes can point to each other.
    DequeWithMemoryTracking<YAMLNode> nodes;
    const YAMLNode * root_node = nullptr;
};

/// Reads a YAML file whole into memory that the memory tracker limits.
/// Throws `CANNOT_OPEN_FILE` if it cannot be read, and `CANNOT_PARSE_YAML` if it is larger than `YAMLDocument::max_text_size`.
StringWithMemoryTracking readYAMLFile(const String & path);

}
