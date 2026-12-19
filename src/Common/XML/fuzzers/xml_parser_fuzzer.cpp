#include <Common/XML/Parser.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>


/** Parses arbitrary bytes as an XML document, with and without namespaces.
  * The parser is given the document as a whole and in pieces of various sizes:
  * what it reports must not depend on the pieces, and a piece of character data must not be empty.
  * Whatever the input is, nothing may be read or written outside of the buffers.
  */

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

using namespace DB::XML;

/// Writes down everything that the parser reports. The adjacent pieces of character data are joined.
class Recorder final : public IHandler
{
public:
    std::string result;
    bool has_empty_characters = false;

    void startElement(const Name & name, std::span<const Attribute> attributes) override
    {
        add('<', name.qualified_name, name.namespace_uri, name.local_name);
        for (const auto & attribute : attributes)
        {
            add('@', attribute.name.qualified_name, attribute.name.namespace_uri, attribute.name.local_name);
            add('=', attribute.value);
        }
    }

    void endElement(const Name & name) override { add('>', name.qualified_name, name.namespace_uri, name.local_name); }

    void characters(std::string_view text) override
    {
        has_empty_characters |= text.empty();
        if (!in_characters)
            result += 'T';
        in_characters = true;
        result += text;
    }

    void processingInstruction(std::string_view target, std::string_view data) override { add('?', target, data); }
    void comment(std::string_view text) override { add('!', text); }
    void startCDATA() override { add('['); }
    void endCDATA() override { add(']'); }
    void startDocumentType(std::string_view name, std::string_view public_id, std::string_view system_id) override
    {
        add('D', name, public_id, system_id);
    }
    void endDocumentType() override { add('d'); }
    void startPrefixMapping(std::string_view prefix, std::string_view uri) override { add('N', prefix, uri); }
    void endPrefixMapping(std::string_view prefix) override { add('n', prefix); }

    template <typename... Strings>
    void add(char kind, Strings... strings)
    {
        in_characters = false;
        result += kind;
        /// A zero byte cannot be in what the parser reports, so it separates the strings.
        ((result += strings, result += '\0'), ...);
    }

private:
    bool in_characters = false;
};

/// Returns the document in pieces: their sizes are taken from a list in a cycle.
class PiecewiseInput final : public IInput
{
public:
    PiecewiseInput(std::string_view data_, std::vector<size_t> sizes_) : data(data_), sizes(std::move(sizes_)) { }

    size_t read(char * to, size_t size) override
    {
        size_t count = std::min({size, data.size(), sizes[index % sizes.size()]});
        ++index;
        /// `memcpy` must not get a null pointer, which is what an empty document has.
        if (count)
            memcpy(to, data.data(), count);
        data.remove_prefix(count);
        return count;
    }

private:
    std::string_view data;
    std::vector<size_t> sizes;
    size_t index = 0;
};

/// A single-byte encoding for the documents that declare the encoding "x-fuzz".
bool findEncoding(std::string_view name, SingleByteEncoding & encoding)
{
    if (name != "x-fuzz")
        return false;
    for (char32_t byte = 0; byte < encoding.size(); ++byte)
        encoding[byte] = byte < 0x80 ? byte : (byte == 0xFF ? invalid_code_point : 0x380 + byte);
    return true;
}

std::string parse(IInput & input, bool namespaces)
{
    Recorder recorder;
    Parser parser(input, recorder, {.namespaces = namespaces, .unknown_encoding_handler = findEncoding});
    try
    {
        parser.parse();
        recorder.add('.');
    }
    catch (const Exception & e)
    {
        recorder.add('E', std::string_view(e.what()), std::to_string(e.position.line), std::to_string(e.position.column));
    }

    if (recorder.has_empty_characters)
        abort();
    return recorder.result;
}

}

int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    /// The first two bytes choose the sizes of the pieces.
    if (size < 2)
        return 0;
    size_t first_size = static_cast<size_t>(data[0]) + 1;
    size_t second_size = static_cast<size_t>(data[1]) + 1;
    std::string_view document(reinterpret_cast<const char *>(data + 2), size - 2);

    for (bool namespaces : {false, true})
    {
        MemoryInput whole(document);
        std::string expected = parse(whole, namespaces);

        for (const auto & sizes : {std::vector<size_t>{1}, std::vector<size_t>{first_size}, std::vector<size_t>{first_size, second_size}})
        {
            PiecewiseInput pieces(document, sizes);
            if (parse(pieces, namespaces) != expected)
                abort();
        }
    }

    return 0;
}
