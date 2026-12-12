#include <IO/AWS/XML.h>

#if USE_AWS_S3

#include <Common/Exception.h>

#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/Node.h>
#include <Poco/SAX/SAXException.h>
#include <Poco/XML/XMLException.h>


namespace DB::ErrorCodes
{
    extern const int AWS_ERROR;
}

namespace DB::AWS::XML
{

DocumentPtr tryParse(const String & text)
{
    if (text.empty())
        return {};

    try
    {
        Poco::XML::DOMParser parser;
        /// Neither external entities nor DTDs are loaded: this is the default of the parser.
        return parser.parseMemory(text.data(), text.size());
    }
    catch (const Poco::XML::XMLException &)
    {
        return {};
    }
}

DocumentPtr parse(const String & text)
{
    try
    {
        Poco::XML::DOMParser parser;
        return parser.parseMemory(text.data(), text.size());
    }
    catch (const Poco::XML::XMLException & e)
    {
        throw Exception(ErrorCodes::AWS_ERROR, "Cannot parse the XML response: {}", e.displayText());
    }
}

const Node * getRoot(const DocumentPtr & document)
{
    return document ? document->documentElement() : nullptr;
}

String getName(const Node * node)
{
    if (!node)
        return {};
    /// The strings of the XML library have an allocator of their own.
    std::string_view name = node->nodeName();
    if (size_t pos = name.find(':'); pos != std::string_view::npos)
        name.remove_prefix(pos + 1);
    return String(name);
}

static bool hasName(const Node * node, std::string_view name)
{
    std::string_view node_name = node->nodeName();
    if (node_name == name)
        return true;
    /// With a namespace prefix.
    return node_name.size() > name.size() + 1 && node_name.ends_with(name) && node_name[node_name.size() - name.size() - 1] == ':';
}

const Node * getChild(const Node * node, std::string_view name)
{
    if (!node)
        return nullptr;
    for (const Node * child = node->firstChild(); child; child = child->nextSibling())
        if (child->nodeType() == Node::ELEMENT_NODE && hasName(child, name))
            return child;
    return nullptr;
}

VectorWithMemoryTracking<const Node *> getChildren(const Node * node, std::string_view name)
{
    VectorWithMemoryTracking<const Node *> res;
    if (!node)
        return res;
    for (const Node * child = node->firstChild(); child; child = child->nextSibling())
        if (child->nodeType() == Node::ELEMENT_NODE && hasName(child, name))
            res.push_back(child);
    return res;
}

VectorWithMemoryTracking<const Node *> getChildren(const Node * node)
{
    VectorWithMemoryTracking<const Node *> res;
    if (!node)
        return res;
    for (const Node * child = node->firstChild(); child; child = child->nextSibling())
        if (child->nodeType() == Node::ELEMENT_NODE)
            res.push_back(child);
    return res;
}

String getText(const Node * node)
{
    if (!node)
        return {};
    const auto text = node->innerText();
    return String(text.data(), text.size());
}

String getChildText(const Node * node, std::string_view name)
{
    return getText(getChild(node, name));
}

void appendEscaped(String & out, std::string_view text)
{
    for (char c : text)
    {
        switch (c)
        {
            case '&': out += "&amp;"; break;
            case '<': out += "&lt;"; break;
            case '>': out += "&gt;"; break;
            case '"': out += "&quot;"; break;
            case '\'': out += "&apos;"; break;
            /// A line feed and a carriage return in the text would be normalized by the parser of the service.
            case '\n': out += "&#xA;"; break;
            case '\r': out += "&#xD;"; break;
            default: out += c;
        }
    }
}

void appendElement(String & out, std::string_view name, std::string_view value)
{
    out += '<';
    out += name;
    out += '>';
    appendEscaped(out, value);
    out += "</";
    out += name;
    out += '>';
}

}

#endif
