#include <Common/Config/YAMLParser.h>
#include <Common/Config/YAMLReader.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/scope_guard.h>

#include <Poco/DOM/Document.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/NamedNodeMap.h>
#include <Poco/DOM/NodeList.h>
#include <Poco/DOM/Text.h>

using namespace Poco::XML;

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_YAML;
}

namespace
{
    /// A prefix symbol in yaml key
    /// We add attributes to nodes by using a prefix symbol in the key part.
    /// Currently we use @ as a prefix symbol. Note, that @ is reserved
    /// by YAML standard, so we need to write a key-value pair like this: "@attribute": attr_value
    const char YAML_ATTRIBUTE_PREFIX = '@';

    /// The bytes of the names and the values, and the number of nodes and attribute operations,
    /// of the XML that a YAML configuration converts into. A key is repeated for every item of a sequence, and aliases
    /// repeat their nodes, so a small file could convert into much more XML.
    constexpr UInt64 max_xml_bytes = 64 * 1024 * 1024;
    constexpr UInt64 max_xml_nodes = 2'000'000;

    /// The text of a key or a value: a scalar, or `null` for a null node.
    String asString(const YAMLNode & node)
    {
        if (node.isNull())
            return "null";
        if (!node.isScalar())
            throw Exception(ErrorCodes::CANNOT_PARSE_YAML,
                            "YAMLParser has encountered node with key "
                            "or value which cannot be represented as string and cannot continue parsing");
        return node.scalar;
    }

    /// Builds the XML tree of a YAML document.
    /// Poco appends a child after a walk over the siblings, so the children of every element are collected first
    /// and inserted in the reverse order before the first child, which takes constant time.
    class XMLBuilder
    {
    public:
        explicit XMLBuilder(Poco::XML::Document & document_)
            : document(document_)
        {
        }

        void build(const YAMLNode & root_yaml)
        {
            /// The document has no listeners, and every mutation event would walk over the ancestors of the node.
            document.suspendEvents();
            SCOPE_EXIT(document.resumeEvents());

            Element & document_element = elements.emplace_back();
            document_element.node = &document;
            Element & root = appendElement(document_element, "clickhouse");
            if (root_yaml.isSequence())
            {
                /// A YAML document whose root is a sequence is a special case. `processNode` represents a
                /// sequence by repeating the *parent* element for every item after the first (see the
                /// `Sequence` case), so here it would clone the synthetic `clickhouse` root and append
                /// several root elements to the document. `XMLUtils::getRootNode` then returns only the
                /// first of them, silently dropping every item but the first. Splice each item directly
                /// under the single synthetic root instead.
                for (const auto * item : root_yaml.items)
                    processNode(*item, root);
            }
            else
            {
                processNode(root_yaml, root);
            }

            /// The parents are before their children in `elements`, so every inserted child has no children yet.
            for (auto & element : elements)
            {
                for (auto it = element.children.rbegin(); it != element.children.rend(); ++it)
                    element.node->insertBefore(*it, element.node->firstChild());
                element.children.clear();
            }
        }

    private:
        struct Element
        {
            /// An element, or the document.
            Poco::XML::Node * node = nullptr;
            Element * parent = nullptr;
            VectorWithMemoryTracking<Poco::AutoPtr<Poco::XML::Node>> children;
            bool has_text = false;
            size_t attributes = 0;
        };

        Poco::XML::Document & document;
        /// A deque does not move its elements, so they can point to their parents.
        DequeWithMemoryTracking<Element> elements;
        UInt64 bytes = 0;
        UInt64 nodes = 0;

        void count(UInt64 node_operations, UInt64 node_bytes)
        {
            nodes += node_operations;
            bytes += node_bytes;
            if (nodes > max_xml_nodes)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_YAML,
                    "The YAML configuration converts into more than {} XML nodes and attribute operations",
                    max_xml_nodes);
            if (bytes > max_xml_bytes)
                throw Exception(
                    ErrorCodes::CANNOT_PARSE_YAML,
                    "The YAML configuration converts into more than {} bytes of XML names and values",
                    max_xml_bytes);
        }

        Element & appendElement(Element & parent, const Poco::XML::XMLString & name)
        {
            count(1, name.size());
            Poco::AutoPtr<Poco::XML::Element> xml_element = document.createElement(name);
            Element & element = elements.emplace_back();
            element.node = xml_element.get();
            element.parent = &parent;
            parent.children.emplace_back(xml_element);
            return element;
        }

        void appendText(Element & parent, const String & value)
        {
            count(1, value.size());
            /// Owned before it is added, so that it is freed if adding throws.
            Poco::AutoPtr<Poco::XML::Text> text = document.createTextNode(toXMLString(value));
            parent.children.emplace_back(text);
            parent.has_text = true;
        }

        /// A new element with the same name after the element, as for the items of a sequence.
        Element & cloneElement(const Element & original)
        {
            return appendElement(*original.parent, original.node->nodeName());
        }

        void processNode(const YAMLNode & node, Element & parent_element)
        {
            switch (node.type)
            {
                case YAMLNode::Type::Scalar:
                {
                    appendText(parent_element, node.scalar);
                    break;
                }

                /// For sequences we repeat the parent xml node. For example,
                /// seq:
                ///     - val1
                ///     - val2
                /// is converted into the following xml:
                /// <seq>val1</seq>
                /// <seq>val2</seq>
                ///
                /// A sequence of mappings is converted in the same way:
                /// seq:
                ///     - k1: val1
                ///       k2: val2
                ///     - k3: val3
                /// is converted into the following xml:
                /// <seq><k1>val1</k1><k2>val2</k2></seq>
                /// <seq><k3>val3</k3></seq>
                case YAMLNode::Type::Sequence:
                {
                    for (size_t i = 0; i < node.items.size(); ++i)
                    {
                        const auto & child_node = *node.items[i];
                        if (i > 0)
                        {
                            /// Create a new parent node with same tag for each child node
                            processNode(child_node, cloneElement(parent_element));
                        }
                        else
                        {
                            /// Map, so don't recreate the parent node but add directly
                            processNode(child_node, parent_element);
                        }
                    }
                    break;
                }

                case YAMLNode::Type::Map:
                {
                    for (const auto & [key_node, value_node] : node.pairs)
                    {
                        String key = asString(*key_node);
                        bool is_attribute = (key.starts_with(YAML_ATTRIBUTE_PREFIX) && value_node->isScalar());
                        if (is_attribute)
                        {
                            /// Setting an attribute walks over the attributes of the element.
                            count(1 + parent_element.attributes, key.size() - 1 + value_node->scalar.size());
                            ++parent_element.attributes;
                            /// we use substr(1) here to remove YAML_ATTRIBUTE_PREFIX from key
                            auto attribute_name = key.substr(1);
                            static_cast<Poco::XML::Element *>(parent_element.node)
                                ->setAttribute(toXMLString(attribute_name), toXMLString(value_node->scalar));
                        }
                        else
                        {
                            if (key == "#text" && value_node->isScalar())
                            {
                                if (parent_element.has_text)
                                    throw Exception(ErrorCodes::CANNOT_PARSE_YAML,
                                                    "YAMLParser has encountered node with several text nodes "
                                                    "and cannot continue parsing of the file");
                                appendText(parent_element, value_node->scalar);
                            }
                            else
                            {
                                processNode(*value_node, appendElement(parent_element, toXMLString(key)));
                            }
                        }
                    }
                    break;
                }

                case YAMLNode::Type::Null: break;
            }
        }
    };

    Poco::AutoPtr<Poco::XML::Document> buildXMLFromYAMLNode(const YAMLNode & node_yml)
    {
        Poco::AutoPtr<Poco::XML::Document> xml = new Document;
        XMLBuilder(*xml).build(node_yml);
        return xml;
    }
}

Poco::AutoPtr<Poco::XML::Document> YAMLParser::parse(const String & path)
{
    YAMLDocument document(readYAMLFile(path), fmt::format("Unable to parse YAML configuration file {}", path));
    return buildXMLFromYAMLNode(document.root());
}

Poco::AutoPtr<Poco::XML::Document> YAMLParser::parseString(const String & yaml)
{
    YAMLDocument document(yaml, "Unable to parse YAML configuration from a string");
    return buildXMLFromYAMLNode(document.root());
}

}
