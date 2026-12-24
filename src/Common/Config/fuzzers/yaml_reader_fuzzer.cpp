#include <Common/Config/YAMLParser.h>
#include <Common/Config/YAMLReader.h>
#include <Common/Exception.h>

#include <Poco/Exception.h>

#include <string>


/// Parses arbitrary bytes as a YAML document and converts it into the XML tree of a configuration.
/// Whatever the input is, nothing may be read or written outside of the buffers, and the tree with the aliases
/// expanded must stay within the limits of the reader.

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

/// Counts the nodes of the tree with the aliases expanded.
void walk(const DB::YAMLNode & node, UInt64 depth, UInt64 & count)
{
    ++count;
    if (depth >= DB::YAMLDocument::max_depth)
        __builtin_trap();
    for (const auto * item : node.items)
        walk(*item, depth + 1, count);
    for (const auto & [key, value] : node.pairs)
    {
        walk(*key, depth + 1, count);
        walk(*value, depth + 1, count);
    }
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    std::string text(reinterpret_cast<const char *>(data), size);
    try
    {
        DB::YAMLDocument document(text, "fuzz");
        UInt64 count = 0;
        walk(document.root(), 1, count);
        if (count != document.root().expanded_size)
            __builtin_trap();

        DB::YAMLParser::parseString(text);
    }
    catch (const Poco::Exception &)
    {
        /// `DB::Exception`, and the exceptions of the XML tree, such as an overflow of its pool of names.
    }
    return 0;
}
