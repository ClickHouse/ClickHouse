#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <azure/storage/common/internal/xml_wrapper.hpp>
#include <Poco/SAX/AttributesImpl.h>
#include <Poco/XML/XMLWriter.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/XML/Parser.h>

#include <utility>


namespace DB::ErrorCodes
{
    extern const int CANNOT_PARSE_TEXT;
    extern const int LOGICAL_ERROR;
}

namespace Azure::Storage::_internal
{

void XmlGlobalInitialize()
{
}

void XmlGlobalDeinitialize()
{
}

/// The SDK pulls one node at a time. Keep only the nodes of one tag (including its
/// attributes and the end of an empty element) and the text immediately before it.
struct XmlReader::XmlReaderContext final : DB::XML::IHandler
{
    explicit XmlReaderContext(std::string_view data)
        : input(data)
        , parser(input, *this)
    {
    }

    DB::XML::MemoryInput input;
    DB::XML::Parser parser;
    DB::VectorWithMemoryTracking<XmlNode> nodes;
    size_t next = 0;
    std::string text;

    void startElement(const DB::XML::Name & name, std::span<const DB::XML::Attribute> attributes) override
    {
        nodes.emplace_back(XmlNodeType::StartTag, std::string(name.qualified_name));
        for (const auto & attribute : attributes)
            nodes.emplace_back(XmlNodeType::Attribute, std::string(attribute.name.qualified_name), std::string(attribute.value));
    }

    void endElement(const DB::XML::Name &) override
    {
        nodes.emplace_back(XmlNodeType::EndTag);
    }

    /// The SDK assigns each text node to a field. Join fragments split at references and input buffer boundaries.
    void characters(std::string_view value) override
    {
        text += value;
    }
};

XmlReader::XmlReader(const char * data, size_t length)
    : m_context(std::make_unique<XmlReaderContext>(std::string_view(data, length)))
{
}

XmlReader::XmlReader(XmlReader &&) noexcept = default;
XmlReader & XmlReader::operator=(XmlReader &&) noexcept = default;
XmlReader::~XmlReader() = default;

XmlNode XmlReader::Read()
{
    auto & context = *m_context;
    if (context.next == context.nodes.size())
    {
        context.nodes.clear();
        context.next = 0;
        bool has_tag = false;
        try
        {
            has_tag = context.parser.parseNextTag();
        }
        catch (const DB::XML::Exception & e)
        {
            throw DB::Exception(DB::ErrorCodes::CANNOT_PARSE_TEXT,
                "Cannot parse an XML response of Azure Blob Storage: {}, at line {}, column {}",
                DB::XML::getErrorMessage(e.code), e.position.line, e.position.column);
        }
        if (!has_tag)
            return XmlNode{XmlNodeType::End};

        /// As in the SDK, skip whitespace-only nodes between tags.
        if (context.text.find_first_not_of(" \t\r\n") != std::string::npos)
            return XmlNode{XmlNodeType::Text, {}, std::exchange(context.text, {})};
        context.text.clear();
    }
    auto & next_node = context.nodes[context.next];
    ++context.next;
    return std::move(next_node);
}

struct XmlWriter::XmlWriterContext
{
    std::string document;
    Poco::XML::XMLWriter writer{document, Poco::XML::XMLWriter::WRITE_XML_DECLARATION};
    DB::VectorWithMemoryTracking<Poco::XML::XMLString> elements;
    Poco::XML::AttributesImpl attributes;
    bool pending_start = false;
};

XmlWriter::XmlWriter()
    : m_context(std::make_unique<XmlWriterContext>())
{
    m_context->writer.startDocument();
}

XmlWriter::XmlWriter(XmlWriter &&) noexcept = default;
XmlWriter & XmlWriter::operator=(XmlWriter &&) noexcept = default;
XmlWriter::~XmlWriter() = default;

void XmlWriter::Write(XmlNode node)
{
    using Poco::XML::toXMLString;

    auto & context = *m_context;
    auto & writer = context.writer;
    auto & elements = context.elements;

    /// The SDK sends attributes after the start tag. `Poco::XML::XMLWriter` takes them together.
    if (node.Type == XmlNodeType::Attribute)
    {
        if (!context.pending_start)
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Azure XML attribute without a start tag");
        context.attributes.addAttribute({}, {}, toXMLString(node.Name), "CDATA", toXMLString(node.Value));
        return;
    }

    if (context.pending_start)
    {
        writer.startElement({}, {}, elements.back(), context.attributes);
        context.attributes.clear();
        context.pending_start = false;
    }

    if (node.Type == XmlNodeType::StartTag)
    {
        if (node.HasValue)
            writer.dataElement({}, {}, toXMLString(node.Name), toXMLString(node.Value));
        else
        {
            elements.emplace_back(node.Name);
            context.pending_start = true;
        }
    }
    else if (node.Type == XmlNodeType::EndTag)
    {
        if (elements.empty())
            throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Azure XML end tag without a start tag");
        writer.endElement({}, {}, elements.back());
        elements.pop_back();
    }
    else if (node.Type == XmlNodeType::Text)
        writer.characters(toXMLString(node.Value));
    else if (node.Type == XmlNodeType::End)
        writer.endDocument();
    else
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unknown Azure XML node type");
}

std::string XmlWriter::GetDocument()
{
    return m_context->document;
}

}

#endif
