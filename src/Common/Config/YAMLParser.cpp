#include "config.h"
#include <Common/Config/YAMLParser.h>
#include <Common/Exception.h>
#include <base/pathToString.h>

#include <fstream>

namespace DB::ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_PARSE_YAML;
}

#if USE_YAML_CPP


#include <Poco/DOM/Document.h>
#include <Poco/DOM/NodeList.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/NamedNodeMap.h>
#include <Poco/DOM/Text.h>

#include <yaml-cpp/yaml.h>

using namespace Poco::XML;

namespace DB
{

namespace
{
    /// A prefix symbol in yaml key
    /// We add attributes to nodes by using a prefix symbol in the key part.
    /// Currently we use @ as a prefix symbol. Note, that @ is reserved
    /// by YAML standard, so we need to write a key-value pair like this: "@attribute": attr_value
    const char YAML_ATTRIBUTE_PREFIX = '@';

    Poco::AutoPtr<Poco::XML::Element> cloneXMLNode(const Poco::XML::Element & original_node)
    {
        Poco::AutoPtr<Poco::XML::Element> clone_node = original_node.ownerDocument()->createElement(original_node.nodeName());
        original_node.parentNode()->appendChild(clone_node);
        return clone_node;
    }

    void processNode(const YAML::Node & node, Poco::XML::Element & parent_xml_node)
    {
        auto * xml_document = parent_xml_node.ownerDocument();
        switch (node.Type())
        {
            case YAML::NodeType::Scalar:
            {
                std::string value = node.as<std::string>();
                Poco::AutoPtr<Poco::XML::Text> xml_value = xml_document->createTextNode(toXMLString(value));
                parent_xml_node.appendChild(xml_value);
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
            case YAML::NodeType::Sequence:
            {
                size_t i = 0;
                for (auto it = node.begin(); it != node.end(); ++it, ++i)
                {
                    const auto & child_node = *it;

                    bool need_clone_parent_xml_node = (i > 0);

                    if (need_clone_parent_xml_node)
                    {
                        /// Create a new parent node with same tag for each child node
                        processNode(child_node, *cloneXMLNode(parent_xml_node));
                    }
                    else
                    {
                        /// Map, so don't recreate the parent node but add directly
                        processNode(child_node, parent_xml_node);
                    }
                }
                break;
            }

            case YAML::NodeType::Map:
            {
                for (const auto & key_value_pair : node)
                {
                    const auto & key_node = key_value_pair.first;
                    const auto & value_node = key_value_pair.second;
                    std::string key = key_node.as<std::string>();
                    bool is_attribute = (key.starts_with(YAML_ATTRIBUTE_PREFIX) && value_node.IsScalar());
                    if (is_attribute)
                    {
                        /// we use substr(1) here to remove YAML_ATTRIBUTE_PREFIX from key
                        auto attribute_name = key.substr(1);
                        std::string value = value_node.as<std::string>();
                        parent_xml_node.setAttribute(toXMLString(attribute_name), toXMLString(value));
                    }
                    else
                    {
                        if (key == "#text" && value_node.IsScalar())
                        {
                            for (Node * child_node = parent_xml_node.firstChild(); child_node; child_node = child_node->nextSibling())
                                if (child_node->nodeType() == Node::TEXT_NODE)
                                    throw Exception(ErrorCodes::CANNOT_PARSE_YAML,
                                                    "YAMLParser has encountered node with several text nodes "
                                                    "and cannot continue parsing of the file");
                            std::string value = value_node.as<std::string>();
                            Poco::AutoPtr<Poco::XML::Text> xml_value = xml_document->createTextNode(toXMLString(value));
                            parent_xml_node.appendChild(xml_value);
                        }
                        else
                        {
                            Poco::AutoPtr<Poco::XML::Element> xml_key = xml_document->createElement(toXMLString(key));
                            parent_xml_node.appendChild(xml_key);
                            processNode(value_node, *xml_key);
                        }
                    }
                }
                break;
            }

            case YAML::NodeType::Null: break;
            case YAML::NodeType::Undefined:
            {
                throw Exception(ErrorCodes::CANNOT_PARSE_YAML,
                                "YAMLParser has encountered node with undefined type and cannot continue parsing "
                                "of the file");
            }
        }
    }
}


namespace
{
    Poco::AutoPtr<Poco::XML::Document> buildXMLFromYAMLNode(const YAML::Node & node_yml, Poco::XML::NamePool * name_pool)
    {
        Poco::AutoPtr<Poco::XML::Document> xml = new Document(name_pool);
        Poco::AutoPtr<Poco::XML::Element> root_node = xml->createElement("clickhouse");
        xml->appendChild(root_node);
        try
        {
            if (node_yml.IsSequence())
            {
                /// A YAML document whose root is a sequence is a special case. `processNode` represents a
                /// sequence by repeating the *parent* element for every item after the first (see the
                /// `Sequence` case), so here it would clone the synthetic `clickhouse` root and append
                /// several root elements to the document. `XMLUtils::getRootNode` then returns only the
                /// first of them, silently dropping every item but the first. Splice each item directly
                /// under the single synthetic root instead.
                for (auto it = node_yml.begin(); it != node_yml.end(); ++it)
                {
                    const auto & item = *it;
                    processNode(item, *root_node);
                }
            }
            else
            {
                processNode(node_yml, *root_node);
            }
        }
        catch (const YAML::TypedBadConversion<std::string>&)
        {
            throw Exception(ErrorCodes::CANNOT_PARSE_YAML,
                            "YAMLParser has encountered node with key "
                            "or value which cannot be represented as string and cannot continue parsing");
        }
        return xml;
    }
}

Poco::AutoPtr<Poco::XML::Document> YAMLParser::parse(const String & path, Poco::XML::NamePool * name_pool)
{
    /// Not `YAML::LoadFile`: it opens the file by the narrow byte string, which on Windows goes
    /// through the active code page and so misses any path outside it. Opening the stream
    /// ourselves through `pathFromString` keeps the path UTF-8 end to end.
    std::ifstream file(pathFromString(path));
    if (!file.is_open())
        throw Exception(ErrorCodes::CANNOT_OPEN_FILE, "Unable to open YAML configuration file {}", path);
    YAML::Node node_yml;
    try
    {
        node_yml = YAML::Load(file);
    }
    catch (const YAML::ParserException& e)
    {
        /// yaml-cpp cannot parse the file because its contents are incorrect
        throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "Unable to parse YAML configuration file {}, {}", path, e.what());
    }
    return buildXMLFromYAMLNode(node_yml, name_pool);
}

Poco::AutoPtr<Poco::XML::Document> YAMLParser::parseString(const String & yaml, Poco::XML::NamePool * name_pool)
{
    YAML::Node node_yml;
    try
    {
        node_yml = YAML::Load(yaml);
    }
    catch (const YAML::ParserException & e)
    {
        /// yaml-cpp cannot parse the string because its contents are incorrect
        throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "Unable to parse YAML configuration from a string, {}", e.what());
    }
    return buildXMLFromYAMLNode(node_yml, name_pool);
}

}
#else

namespace DB
{

Poco::AutoPtr<Poco::XML::Document> DummyYAMLParser::parse(const String & path, Poco::XML::NamePool *)
{
    throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "Unable to parse YAML configuration file {} without usage of yaml-cpp library", path);
}

Poco::AutoPtr<Poco::XML::Document> DummyYAMLParser::parseString(const String & /*yaml*/, Poco::XML::NamePool *)
{
    throw Exception(ErrorCodes::CANNOT_PARSE_YAML, "Unable to parse YAML configuration without usage of yaml-cpp library");
}

}

#endif
