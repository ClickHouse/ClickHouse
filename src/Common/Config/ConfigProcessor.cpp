#include <base/clickhouseGetEnv.h>
#include <base/pathToString.h>
#include "config.h"
#include <Common/Config/ConfigProcessor.h>
#include <Common/Config/YAMLParser.h>

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <algorithm>
#include <functional>
#include <filesystem>
#include <boost/algorithm/string.hpp>
#include <Poco/DOM/Text.h>
#include <Poco/DOM/Attr.h>
#include <Poco/DOM/Comment.h>
#include <Poco/DOM/DOMBuilder.h>
#include <Poco/SAX/InputSource.h>
#include <Poco/XML/FileInput.h>
#include <Poco/XML/XMLWriter.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Poco/NumberParser.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperNodeCache.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/StringUtils.h>
#include <Common/Exception.h>
#include <Common/XMLUtils.h>
#include <Common/logger_useful.h>
#include <base/errnoToString.h>
#include <base/sort.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>

#include <fstream>

#if USE_SSL
#include <IO/BufferWithOwnMemory.h>
#include <Compression/ICompressionCodec.h>
#include <Compression/CompressionCodecEncrypted.h>
#include <boost/algorithm/hex.hpp>
#endif

#define PREPROCESSED_SUFFIX "-preprocessed"

namespace fs = std::filesystem;

using namespace Poco::XML;

namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_DOESNT_EXIST;
    extern const int CANNOT_LOAD_CONFIG;
    extern const int TOO_DEEP_RECURSION;
#if USE_SSL
    extern const int BAD_ARGUMENTS;
#endif
}

/// Escape special XML characters in a string so it can be safely embedded as text content in an XML document.
///
/// Uses the text/attribute-value escaping, which also escapes '>'. Escaping '>' is not optional here:
/// the XML grammar (the `CharData` production) forbids the literal sequence `]]>` in character data,
/// so a value such as `]]>` would otherwise produce `<from_env>]]></from_env>`, which the parser
/// rejects as not well-formed before the substitution is read. Escaping '>' turns `]]>` into `]]&gt;`,
/// which parses and decodes back to the exact original bytes. The extra escaping of `"` and `'` is
/// harmless for text content — they round-trip to the same characters.
///
/// A carriage return is additionally emitted as the numeric character reference `&#13;`. XML end-of-line
/// handling (XML 1.0, section 2.11) rewrites a literal `\r` or the sequence `\r\n` to a single `\n` when
/// the synthetic `<from_env>`/`<from_zk>` document is reparsed. That would silently corrupt a literal
/// substitution — for example a multi-line secret or a setting copied with Windows line endings. A
/// character reference is resolved after end-of-line normalization, so `&#13;` round-trips to the exact
/// original `\r` byte.
///
/// Limitation: the escaped value must still be valid XML 1.0 text. Control characters that XML 1.0
/// cannot represent at all — `0x00`–`0x08`, `0x0B`, `0x0C`, `0x0E`–`0x1F` (XML 1.0, section 2.2; they
/// are forbidden even as numeric character references, section 4.1) — are passed through verbatim and
/// rejected by the parser when the synthetic document is reparsed. No escaping scheme can carry them
/// through XML, so the documented contract is "exact bytes for any XML-1.0-legal text", not "any bytes".
static std::string escapeForXMLText(std::string_view s)
{
    WriteBufferFromOwnString buf;
    writeXMLStringForTextElementOrAttributeValue(s, buf);
    std::string escaped = buf.str();

    /// `writeXMLStringForTextElementOrAttributeValue` does not escape '\r', so do it here to keep the
    /// exact original bytes across the reparse. Any '\r' remaining in `escaped` is a genuine carriage
    /// return from the input: the escaping above only emits the entities `&lt; &amp; &gt; &quot; &apos;`
    /// and copies every other byte verbatim.
    if (!escaped.contains('\r'))
        return escaped;

    std::string result;
    result.reserve(escaped.size() + 4);
    for (char c : escaped)
    {
        if (c == '\r')
            result += "&#13;";
        else
            result += c;
    }
    return result;
}

/// For cutting preprocessed path to this base
[[clang::no_destroy]] static std::string main_config_path;


bool ConfigProcessor::isPreprocessedFile(const std::string & path)
{
    return endsWith(pathToString(pathFromString(path).stem()), PREPROCESSED_SUFFIX);
}


ConfigProcessor::ConfigProcessor(
    const std::string & path_,
    bool throw_on_bad_incl_,
    bool log_to_console,
    const Substitutions & substitutions_,
    bool throw_on_bad_include_from_)
    : path(path_)
    , throw_on_bad_incl(throw_on_bad_incl_)
    , throw_on_bad_include_from(throw_on_bad_include_from_)
    , substitutions(substitutions_)
    /// We need larger name pool to allow to support vast amount of users in users.xml files for ClickHouse.
    /// Size is prime because Poco::XML::NamePool uses bad (inefficient, low quality)
    ///  hash function internally, and its size was prime by default.
    , name_pool(new Poco::XML::NamePool(65521))
    , dom_parser(name_pool)
{
    if (log_to_console && !hasLogger("ConfigProcessor"))
    {
        channel_ptr = new Poco::ConsoleChannel;
        log = createLogger("ConfigProcessor", channel_ptr.get(), Poco::Message::PRIO_TRACE);
    }
    else
    {
        log = getLogger("ConfigProcessor");
    }
}

[[clang::no_destroy]] static std::unordered_map<std::string, std::string_view> embedded_configs;

void ConfigProcessor::registerEmbeddedConfig(const std::string & name, std::string_view content)
{
    embedded_configs[name] = content;
}


/// Vector containing the name of the element and a sorted list of attribute names and values
/// (except substitution and substitution-format attributes, and "remove" and "replace" attributes).
/// Serves as a unique identifier of the element contents for comparison.
using ElementIdentifier = std::vector<std::string>;

using NamedNodeMapPtr = Poco::AutoPtr<Poco::XML::NamedNodeMap>;
/// NOTE getting rid of iterating over the result of Node.childNodes() call is a good idea
/// because accessing the i-th element of this list takes O(i) time.
using NodeListPtr = Poco::AutoPtr<Poco::XML::NodeList>;

static ElementIdentifier getElementIdentifier(Node * element)
{
    const NamedNodeMapPtr attrs = element->attributes();
    std::vector<std::pair<std::string, std::string>> attrs_kv;
    for (const Node * node = attrs->item(0); node; node = node->nextSibling())
    {
        const auto & name = node->nodeName();
        const auto * subst_name_pos = std::find(ConfigProcessor::SUBSTITUTION_ATTRS.begin(), ConfigProcessor::SUBSTITUTION_ATTRS.end(), name);
        if (name == "replace" || name == "remove" || name == "yaml" ||
            subst_name_pos != ConfigProcessor::SUBSTITUTION_ATTRS.end())
            continue;
        attrs_kv.emplace_back(name, node->nodeValue());
    }
    ::sort(attrs_kv.begin(), attrs_kv.end());

    ElementIdentifier res;
    res.emplace_back(element->nodeName());
    for (const auto & attr : attrs_kv)
    {
        res.push_back(attr.first);
        res.push_back(attr.second);
    }

    return res;
}

static Node * getRootNode(Document * document)
{
    return XMLUtils::getRootNode(document);
}

static size_t firstNonWhitespacePos(std::string_view s)
{
    return s.find_first_not_of(" \t\n\r");
}

static bool allWhitespace(std::string_view s)
{
    return firstNonWhitespacePos(s) == std::string::npos;
}

/// An empty or whitespace-only file: there is nothing to merge from it.
/// `ReadBufferFromFile` throws on a read error, which `std::ifstream` would report as a plain end of file.
static bool isBlankFile(const std::string & path)
{
    ReadBufferFromFile in(path);
    std::string contents;
    readStringUntilEOF(contents, in);
    return allWhitespace(contents);
}

static void deleteAttributesRecursive(Node * root)
{
    const NodeListPtr children = root->childNodes();
    std::vector<Node *> children_to_delete;

    for (Node * child = children->item(0); child; child = child->nextSibling())
    {
        if (child->nodeType() == Node::ELEMENT_NODE)
        {
            Element & child_element = dynamic_cast<Element &>(*child);

            if (child_element.hasAttribute("replace"))
                child_element.removeAttribute("replace");

            if (child_element.hasAttribute("remove"))
                children_to_delete.push_back(child);
            else
                deleteAttributesRecursive(child);
        }
    }

    for (auto * child : children_to_delete)
    {
        root->removeChild(child);
    }
}

static size_t getMaxDepth(const Node * node)
{
    size_t max_depth = 0;
    for (const Node * child = node->firstChild(); child; child = child->nextSibling())
        if (child->nodeType() == Node::ELEMENT_NODE)
            max_depth = std::max(max_depth, getMaxDepth(child) + 1);
    return max_depth;
}

static void mergeAttributes(Element & config_element, Element & with_element)
{
    auto * with_element_attributes = with_element.attributes();

    for (decltype(with_element_attributes->length()) i = 0; i < with_element_attributes->length(); ++i)
    {
        auto * attr = with_element_attributes->item(i);
        config_element.setAttribute(attr->nodeName(), attr->getNodeValue());
    }

    with_element_attributes->release();
}

#if USE_SSL

std::string ConfigProcessor::encryptValue(const std::string & codec_name, const std::string & value)
{
    EncryptionMethod encryption_method = toEncryptionMethod(codec_name);
    CompressionCodecEncrypted codec(encryption_method);

    Memory<> memory;
    memory.resize(codec.getCompressedReserveSize(static_cast<UInt32>(value.size())));
    auto bytes_written = codec.compress(value.data(), static_cast<UInt32>(value.size()), memory.data());
    std::string encrypted_value(memory.data(), bytes_written);
    std::string hex_value;
    /// NOLINTNEXTLINE(clang-analyzer-core.StackAddressEscape)
    boost::algorithm::hex(encrypted_value.begin(), encrypted_value.end(), std::back_inserter(hex_value));
    return hex_value;
}

Poco::XML::XMLString ConfigProcessor::decryptValue(std::string_view codec_name, std::string_view value)
{
    EncryptionMethod encryption_method = toEncryptionMethod(codec_name);
    CompressionCodecEncrypted codec(encryption_method);

    std::string encrypted_value;

    try
    {
        boost::algorithm::unhex(value, std::back_inserter(encrypted_value));
    }
    catch (const std::exception &)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read encrypted text, check for valid characters [0-9a-fA-F] and length");
    }

    if (encrypted_value.size() < ICompressionCodec::getHeaderSize())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read encrypted text, it is shorter than the header of the codec");

    UInt32 decrypted_size = codec.readDecompressedBlockSize(encrypted_value.data());
    if (decrypted_size > encrypted_value.size() - ICompressionCodec::getHeaderSize())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read encrypted text, the declared size is larger than the value");

    Poco::XML::XMLString decrypted_value;
    decrypted_value.resize(decrypted_size);
    codec.decompress(encrypted_value.data(), static_cast<UInt32>(encrypted_value.size()), decrypted_value.data());
    return decrypted_value;
}

void ConfigProcessor::decryptRecursive(Poco::XML::Node * config_root)
{
    for (Node * node = config_root->firstChild(); node; node = node->nextSibling())
    {
        if (node->nodeType() == Node::ELEMENT_NODE)
        {
            Element & element = dynamic_cast<Element &>(*node);
            if (element.hasAttribute("encrypted_by"))
            {
                const NodeListPtr children = element.childNodes();
                if (children->length() != 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Encrypted node {} cannot contain nested elements", node->nodeName());

                Node * text_node = node->firstChild();
                if (text_node->nodeType() != Node::TEXT_NODE)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Encrypted node {} should have text node", node->nodeName());

                auto encrypted_by = element.getAttribute("encrypted_by");
                text_node->setNodeValue(decryptValue(encrypted_by, text_node->getNodeValue()));
            }
            decryptRecursive(node);
        }
    }
}

void ConfigProcessor::decryptEncryptedElements(LoadedConfig & loaded_config)
{
    Node * config_root = getRootNode(loaded_config.preprocessed_xml.get());
    decryptRecursive(config_root);
    loaded_config.configuration = new Poco::Util::XMLConfiguration(loaded_config.preprocessed_xml);
}

bool ConfigProcessor::hasNodeWithAttribute(Poco::XML::Node * config_root, const Poco::XML::XMLString & attribute_name)
{
    for (Node * node = config_root->firstChild(); node != nullptr; node = node->nextSibling())
    {
        if (node->nodeType() != Node::ELEMENT_NODE)
            continue;

        if (dynamic_cast<Element &>(*node).hasAttribute(attribute_name) || hasNodeWithAttribute(node, attribute_name))
            return true;
    }
    return false;
}

bool ConfigProcessor::hasNodeWithNameAndChildNodeWithAttribute(Poco::XML::Node * config_root, std::string_view node_name, const Poco::XML::XMLString & attribute_name)
{
    for (Node * node = config_root->firstChild(); node != nullptr; node = node->nextSibling())
    {
        if (node->nodeType() != Node::ELEMENT_NODE)
            continue;

        if ((node_name == node->nodeName() && hasNodeWithAttribute(node, attribute_name)) || hasNodeWithNameAndChildNodeWithAttribute(node, node_name, attribute_name))
            return true;
    }
    return false;
}

bool ConfigProcessor::hasNodeWithNameAndChildNodeWithAttribute(LoadedConfig & loaded_config, std::string_view node_name, const Poco::XML::XMLString & attribute_name)
{
    return hasNodeWithNameAndChildNodeWithAttribute(loaded_config.preprocessed_xml.get(), node_name, attribute_name);
}

#endif

void ConfigProcessor::hideRecursive(Poco::XML::Node * config_root)
{
    for (Node * node = config_root->firstChild(); node;)
    {
        Node * next_node = node->nextSibling();
        if (node->nodeType() == Node::ELEMENT_NODE)
        {
            Element & element = dynamic_cast<Element &>(*node);
            if (element.hasAttribute("hide_in_preprocessed") && Poco::NumberParser::parseBool(fromXMLString(element.getAttribute("hide_in_preprocessed"))))
            {
                config_root->removeChild(node);
            } else
                hideRecursive(node);
        }
        node = next_node;
    }
}


void ConfigProcessor::mergeRecursive(XMLDocumentPtr config, Node * config_root, const Node * with_root)
{
    const NodeListPtr with_nodes = with_root->childNodes();
    using ElementsByIdentifier = std::multimap<ElementIdentifier, Node *>;
    ElementsByIdentifier config_element_by_id;
    for (Node * node = config_root->firstChild(); node;)
    {
        Node * next_node = node->nextSibling();
        /// Remove text from the original config node.
        if (node->nodeType() == Node::TEXT_NODE && !allWhitespace(node->getNodeValue()))
        {
            config_root->removeChild(node);
        }
        else if (node->nodeType() == Node::ELEMENT_NODE)
        {
            config_element_by_id.insert(ElementsByIdentifier::value_type(getElementIdentifier(node), node));
        }
        node = next_node;
    }

    Node * next_with_node = nullptr;
    for (Node * with_node = with_nodes->item(0); with_node; with_node = next_with_node)
    {
        next_with_node = with_node->nextSibling();
        bool merged = false;
        bool remove = false;
        if (with_node->nodeType() == Node::ELEMENT_NODE)
        {
            Element & with_element = dynamic_cast<Element &>(*with_node);
            remove = with_element.hasAttribute("remove");
            bool replace = with_element.hasAttribute("replace");

            if (remove && replace)
                throw Poco::Exception(fmt::format("both remove and replace attributes set for element <{}>", with_node->nodeName()));

            ElementsByIdentifier::iterator it = config_element_by_id.find(getElementIdentifier(with_node));

            if (it != config_element_by_id.end())
            {
                Node * config_node = it->second;
                config_element_by_id.erase(it);

                if (remove)
                {
                    config_root->removeChild(config_node);
                }
                else if (replace)
                {
                    NodePtr new_node = config->importNode(with_node, true);
                    config_root->replaceChild(new_node, config_node);
                }
                else
                {
                    Element & config_element = dynamic_cast<Element &>(*config_node);

                    /// Remove substitution attributes from the merge target node if source node already has a value
                    bool source_has_value = with_element.hasChildNodes();
                    if (source_has_value)
                        for (const auto & attr_name: SUBSTITUTION_ATTRS)
                            config_element.removeAttribute(attr_name);

                    mergeAttributes(config_element, with_element);
                    mergeRecursive(config, config_node, with_node);
                }
                merged = true;
            }
        }
        if (!merged && !remove)
        {
            /// Since we didn't find a pair to this node in default config, we will paste it as is.
            /// But it may have some child nodes which have attributes like "replace" or "remove".
            /// They are useless in preprocessed configuration.
            deleteAttributesRecursive(with_node);
            NodePtr new_node = config->importNode(with_node, true);
            config_root->appendChild(new_node);
        }
    }
}

bool ConfigProcessor::merge(XMLDocumentPtr config, XMLDocumentPtr with)
{
    Node * config_root = getRootNode(config.get());
    Node * with_root = getRootNode(with.get());

    const auto & config_root_node_name = config_root->nodeName();
    const auto & merged_root_node_name = with_root->nodeName();

    /// For compatibility, we treat 'yandex' and 'clickhouse' equivalent.
    /// See https://clickhouse.com/blog/en/2021/clickhouse-inc/

    if (config_root_node_name != merged_root_node_name
        && !((config_root_node_name == "yandex" || config_root_node_name == "clickhouse")
            && (merged_root_node_name == "yandex" || merged_root_node_name == "clickhouse")))
    {
        if (config_root_node_name != "clickhouse" && config_root_node_name != "yandex")
            return false;

        throw Poco::Exception(fmt::format("Root element doesn't have the corresponding root element as the config file."
            " It must be <{}>", config_root->nodeName()));
    }

    mergeRecursive(config, config_root, with_root);
    return true;
}

void ConfigProcessor::doIncludesRecursive(
    XMLDocumentPtr config,
    XMLDocumentPtr include_from,
    const Substitutions & substitutions,
    bool throw_on_bad_incl,
    Poco::XML::DOMParser & dom_parser,
    const LoggerPtr & log,
    Node * node,
    zkutil::ZooKeeperNodeCache * zk_node_cache,
    const Coordination::EventPtr & zk_changed_event,
    std::unordered_set<std::string> * contributing_zk_paths,
    size_t depth)
{
    if (node->nodeType() == Node::TEXT_NODE)
    {
        for (const auto & substitution : substitutions)
        {
            auto value = node->nodeValue();

            bool replace_occurred = false;
            size_t pos = 0;
            while ((pos = value.find(substitution.first)) != std::string::npos)
            {
                value.replace(pos, substitution.first.length(), substitution.second);
                replace_occurred = true;
            }

            if (replace_occurred)
                node->setNodeValue(value);
        }
    }

    if (node->nodeType() != Node::ELEMENT_NODE)
        return;

    /// An element is visited again after each of its substitutions, so the recursion can be deeper than the document.
    if (depth >= 2 * DOMBuilder::MAX_DEPTH)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
            "Elements and substitutions are nested deeper than {} levels at element <{}>, probably a substitution includes itself",
            2 * DOMBuilder::MAX_DEPTH, node->nodeName());

    std::map<std::string, const Node *> attr_nodes;
    NamedNodeMapPtr attributes = node->attributes();
    size_t substs_count = 0;
    for (const auto & attr_name : SUBSTITUTION_ATTRS)
    {
        const auto * subst = attributes->getNamedItem(attr_name);
        attr_nodes[attr_name] = subst;
        substs_count += static_cast<size_t>(subst != nullptr);
    }

    if (substs_count > 1) /// only one substitution is allowed
        throw Poco::Exception(fmt::format("More than one substitution attribute is set for element <{}>", node->nodeName()));

    if (node->nodeName() == "include")
    {
        if (node->hasChildNodes())
            throw Poco::Exception("<include> element must have no children");
        if (substs_count == 0)
            throw Poco::Exception("No substitution attributes set for element <include>, must have exactly one");
    }

    /// Replace the original contents, not add to it.
    bool replace = attributes->getNamedItem("replace");
    /// Merge with the original contents
    bool merge = attributes->getNamedItem("merge");
    const auto * yaml_attr = attributes->getNamedItem("yaml");

    if (yaml_attr)
    {
        if (!attr_nodes["from_zk"] || node->nodeName() != "include")
            throw Poco::Exception("Attribute 'yaml' is allowed only on <include from_zk=...>");

        if (yaml_attr->getNodeValue() != "true")
            throw Poco::Exception("Attribute 'yaml' for <include from_zk=...> must be 'true'");
    }

    bool included_something = false;

    auto process_include = [&](const Node * include_attr, const std::function<const Node * (const Poco::XML::XMLString &)> & get_node, const char * error_msg)
    {
        const auto & name = include_attr->getNodeValue();
        const Node * node_to_include = get_node(name);
        if (!node_to_include)
        {
            if (attributes->getNamedItem("optional"))
                node->parentNode()->removeChild(node);
            else if (throw_on_bad_incl)
                throw Poco::Exception(fmt::format("{}{}", error_msg, name));
            else
            {
                if (node->nodeName() == "include")
                    node->parentNode()->removeChild(node);

                LOG_WARNING(log, "{}{}", error_msg, name);
            }
        }
        else
        {
            if (node->nodeName() == "include")
            {
                if (merge)
                {
                    /// Recursively replace existing nodes in merge mode
                    if (node_to_include->hasChildNodes())
                    {
                        NodePtr new_node = config->importNode(const_cast<Node *>(node_to_include), true);
                        mergeRecursive(config, node->parentNode(), new_node);
                    }
                }
                else  /// Append to existing node by default
                {
                    const NodeListPtr children = node_to_include->childNodes();
                    Node * next_child = nullptr;
                    for (Node * child = children->item(0); child; child = next_child)
                    {
                        next_child = child->nextSibling();
                        NodePtr new_node = config->importNode(child, true);
                        node->parentNode()->insertBefore(new_node, node);
                    }
                }

                node->parentNode()->removeChild(node);
            }
            else
            {
                Element & element = dynamic_cast<Element &>(*node);

                for (const auto & attr_name : SUBSTITUTION_ATTRS)
                    element.removeAttribute(attr_name);

                if (replace)
                {
                    while (Node * child = node->firstChild())
                        node->removeChild(child);

                    element.removeAttribute("replace");
                }

                const NodeListPtr children = node_to_include->childNodes();
                Node * next_child = nullptr;
                for (Node * child = children->item(0); child; child = next_child)
                {
                    next_child = child->nextSibling();
                    NodePtr new_node = config->importNode(child, true);
                    node->appendChild(new_node);
                }

                const NamedNodeMapPtr from_attrs = node_to_include->attributes();
                Node * next_attr = nullptr;
                for (Node * attr = from_attrs->item(0); attr; attr = next_attr)
                {
                    next_attr = attr->nextSibling();
                    NodePtr new_attr = config->importNode(attr, true);
                    element.setAttributeNode(dynamic_cast<Attr *>(new_attr.get()));
                }

                included_something = true;
            }
        }
    };

    if (attr_nodes["incl"]) // we have include subst
    {
        auto get_incl_node = [&](const Poco::XML::XMLString & name)
        {
            return include_from ? getRootNode(include_from.get())->getNodeByPath(name) : nullptr;
        };

        process_include(attr_nodes["incl"], get_incl_node, "Include not found: ");
    }

    if (attr_nodes["from_zk"]) /// we have zookeeper subst
    {
        /// only allow substitution for nodes with no value and without "replace"
        if (node->hasChildNodes() && !replace)
            throw Poco::Exception(fmt::format("Element <{}> has value and does not have 'replace' attribute, can't process from_zk substitution", node->nodeName()));

        if (contributing_zk_paths)
            contributing_zk_paths->emplace(attr_nodes["from_zk"]->getNodeValue());

        if (zk_node_cache)
        {
            XMLDocumentPtr zk_document;
            auto get_zk_node = [&](const Poco::XML::XMLString & name) -> const Node *
            {
                zkutil::ZooKeeperNodeCache::ZNode znode = zk_node_cache->get(fromXMLString(name), zk_changed_event);
                if (!znode.exists)
                    return nullptr;

                /// Unlike `from_env` (which is always plain text), the contents of a ZooKeeper
                /// node may be a whole subtree. The format is autodetected the same way as for
                /// configuration files, based on whether the value begins with '<':
                ///
                ///  - A value that begins with '<' is parsed as an XML fragment. This is how a
                ///    subtree is spliced into ANY element, both a structural `<include from_zk=.../>`
                ///    and an ordinary container such as `<profiles from_zk=.../>` or
                ///    `<http_handlers from_zk=.../>`. This is kept for backward compatibility:
                ///    earlier versions always interpreted a `from_zk` value as XML.
                ///  - A value that does not begin with '<' is parsed as a YAML subtree only for
                ///    `<include from_zk="..." yaml="true"/>`. This explicitly opts in to YAML
                ///    parsing wherever the generic `<include>` form is used, including inside a
                ///    leaf element; it must not be used for a literal secret or setting. In a build
                ///    without `yaml-cpp` (`ENABLE_YAML_CPP=0`, so `USE_YAML_CPP` is 0), an opted-in
                ///    YAML substitution reports that YAML parsing is unavailable.
                ///  - Any other value that does not begin with '<' is kept as literal text using
                ///    its exact original bytes. YAML autodetection is deliberately NOT applied
                ///    here, even for an ordinary container element such as
                ///    `<profiles from_zk=.../>`: such an element may just as well be a leaf holding
                ///    a scalar — for example `<password from_zk=.../>` or `<some_setting from_zk=.../>`
                ///    — whose exact bytes must be preserved. So a non-`<` value is never reinterpreted
                ///    by the YAML parser: a value such as `abc: def` is not turned into an
                ///    `<abc>def</abc>` sub-element, and `abc # rotated` keeps its `# rotated` suffix
                ///    instead of being treated as a YAML comment. To splice a subtree into an ordinary
                ///    element, provide it as XML (a value beginning with '<'). XML special characters
                ///    (for example `&`, `<` or `>`) are escaped the same way as for `from_env`, so a
                ///    literal value can contain any XML-1.0-representable text (see the note on
                ///    `escapeForXMLText` about control characters that XML cannot represent).
                const size_t pos = firstNonWhitespacePos(znode.contents);
                if (pos != std::string::npos && std::string_view(znode.contents)[pos] == '<')
                {
                    /// Enclose the contents into a fake <from_zk> tag to allow pure text substitutions.
                    zk_document = dom_parser.parseString(fmt::format("<from_zk>{}</from_zk>", znode.contents));
                }
                else if (yaml_attr)
                {
                    /// An explicitly opted-in YAML subtree is expanded the same way as a
                    /// configuration file. Parsing errors intentionally propagate: `yaml="true"`
                    /// identifies this as a structural substitution rather than a leaf value.
                    /// `DummyYAMLParser::parseString` reports that YAML parsing is unavailable in
                    /// builds without `yaml-cpp`, instead of silently treating the subtree as text.
                    zk_document = YAMLParser::parseString(String(znode.contents));
                }
                else
                {
                    /// A leaf value, ordinary element, or an `<include>` without the explicit
                    /// YAML opt-in: keep the value as literal text using its exact original bytes.
                    /// A subtree must be provided as XML or use `<include ... yaml="true"/>`.
                    zk_document = dom_parser.parseString("<from_zk>" + escapeForXMLText(znode.contents) + "</from_zk>");
                }
                return getRootNode(zk_document.get());
            };

            process_include(attr_nodes["from_zk"], get_zk_node, "Could not get ZooKeeper node: ");
        }
    }

    if (attr_nodes["from_env"]) /// we have env subst
    {
        /// only allow substitution for nodes with no value and without "replace"
        if (node->hasChildNodes() && !replace)
            throw Poco::Exception(fmt::format("Element <{}> has value and does not have 'replace' attribute, can't process from_env substitution", node->nodeName()));

        XMLDocumentPtr env_document;
        auto get_env_node = [&](const Poco::XML::XMLString & name) -> const Node *
        {
            const char * env_val = clickhouseGetEnv(name.c_str());
            if (env_val == nullptr)
                return nullptr;

            if (node->nodeName() == "include")
            {
                /// Keep the established `<include from_env=.../>` behavior: its value is an XML
                /// fragment whose children are spliced into the parent element. Direct `from_env`
                /// substitutions remain literal text, so an XML-looking scalar is not reinterpreted.
                env_document = dom_parser.parseString("<from_env>" + std::string{env_val} + "</from_env>");
            }
            else
            {
                /// A direct environment substitution is always a plain-text value. Escape XML
                /// special characters so the scalar remains literal even when it resembles XML.
                env_document = dom_parser.parseString("<from_env>" + escapeForXMLText(env_val) + "</from_env>");
            }

            return getRootNode(env_document.get());
        };

        process_include(attr_nodes["from_env"], get_env_node, "Env variable is not set: ");
    }

    if (included_something)
        doIncludesRecursive(
            config, include_from, substitutions, throw_on_bad_incl,
            dom_parser, log, node, zk_node_cache, zk_changed_event, contributing_zk_paths, depth + 1);
    else
    {
        NodeListPtr children = node->childNodes();
        Node * next_child = nullptr;
        for (Node * child = children->item(0); child; child = next_child)
        {
            next_child = child->nextSibling();
            doIncludesRecursive(
                config, include_from, substitutions, throw_on_bad_incl,
                dom_parser, log, child, zk_node_cache, zk_changed_event, contributing_zk_paths, depth + 1);
        }
    }
}

ConfigProcessor::Files ConfigProcessor::getConfigMergeFiles(const std::string & config_path)
{
    Files files;

    fs::path merge_dir_path = pathFromString(config_path);
    std::set<fs::path> merge_dirs;

    /// Add path_to_config/config_name.d dir
    merge_dir_path.replace_extension("d");
    merge_dirs.insert(merge_dir_path);
    /// Add path_to_config/conf.d dir
    merge_dir_path.replace_filename("conf.d");
    merge_dirs.insert(merge_dir_path);

    for (const fs::path & merge_dir_name : merge_dirs)
    {
        if (!fs::exists(merge_dir_name) || !fs::is_directory(merge_dir_name))
            continue;

        for (fs::directory_iterator it(merge_dir_name); it != fs::directory_iterator(); ++it)
        {
            fs::path path(it->path());
            std::string extension = pathToString(path.extension());
            std::string base_name = pathToString(path.stem());

            boost::algorithm::to_lower(extension);

            // Skip non-config and temporary files
            if (fs::is_regular_file(path)
                    && (extension == ".xml" || extension == ".conf" || extension == ".yaml" || extension == ".yml")
                    && !startsWith(base_name, "."))
                files.push_back(pathToString(it->path()));
        }
    }

    /// `std::string` ordering is lexicographical, so files from each merge directory are processed by name.
    /// Sorting the complete paths also makes the order deterministic if multiple merge directories are present.
    ::sort(files.begin(), files.end());

    return files;
}

/// The file is opened by its path as it is: if the parser opened it by the system identifier,
/// Poco would normalize `..` in the path lexically, which differs from how the kernel resolves it after a symlink.
static XMLDocumentPtr parseXMLFile(const std::string & config_path, Poco::XML::DOMParser & dom_parser)
{
    Poco::XML::FileInput input(config_path);
    Poco::XML::InputSource source(input);
    source.setSystemId(toXMLString(config_path));
    return dom_parser.parse(&source);
}

XMLDocumentPtr ConfigProcessor::parseConfig(const std::string & config_path, Poco::XML::DOMParser & dom_parser)
{
    fs::path p = pathFromString(config_path);
    std::string extension = pathToString(p.extension());
    boost::algorithm::to_lower(extension);

    /// `parseXMLFile` hands the path to `Poco::XML::FileInput` as a narrow string, but that is fine
    /// even on Windows: it interprets a narrow path as UTF-8 and opens the file through the wide API.
    if (extension == ".xml")
        return parseXMLFile(config_path, dom_parser);
    if (extension == ".yaml" || extension == ".yml")
        return YAMLParser::parse(config_path);

    /// Suppose non regular file parsed as XML, such as pipe: /dev/fd/X (regardless it has .xml extension or not)
    if (!fs::is_regular_file(p))
        return parseXMLFile(config_path, dom_parser);

    /// If the regular file begins with < it might be XML, otherwise it might be YAML.
    bool maybe_xml = false;
    {
        std::ifstream file(p);
        if (!file.is_open())
            throw Exception(ErrorCodes::CANNOT_LOAD_CONFIG, "Unknown format of '{}' config", config_path);

        std::string line;
        while (std::getline(file, line))
        {
            const size_t pos = firstNonWhitespacePos(line);

            if (pos < line.size() && '<' == line[pos])
            {
                maybe_xml = true;
                break;
            }
            if (pos != std::string::npos)
                break;
        }
    }
    if (maybe_xml)
        return parseXMLFile(config_path, dom_parser);
    return YAMLParser::parse(config_path);
}

XMLDocumentPtr ConfigProcessor::processConfig(
    bool * has_zk_includes,
    zkutil::ZooKeeperNodeCache * zk_node_cache,
    const Coordination::EventPtr & zk_changed_event,
    bool is_config_changed)
{
    if (is_config_changed)
        LOG_DEBUG(log, "Processing configuration file '{}'.", path);

    XMLDocumentPtr config;

    if (fs::exists(pathFromString(path)))
    {
        config = parseConfig(path, dom_parser);
    }
    else
    {
        /// When we can use a config embedded in the binary.
        if (auto it = embedded_configs.find(path); it != embedded_configs.end())
        {
            if (is_config_changed)
                LOG_DEBUG(log, "There is no file '{}', will use embedded config.", path);
            config = dom_parser.parseMemory(it->second.data(), it->second.size());
        }
        else
            throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Configuration file {} doesn't exist and there is no embedded config", path);
    }

    std::vector<std::string> contributing_files;
    contributing_files.push_back(path);

    for (auto & merge_file : getConfigMergeFiles(path))
    {
        try
        {
            if (isBlankFile(merge_file))
            {
                LOG_WARNING(log, "Skipping configuration file '{}' because it is empty.", merge_file);
                continue;
            }

            if (is_config_changed)
                LOG_DEBUG(log, "Merging configuration file '{}'.", merge_file);

            XMLDocumentPtr with;
            with = parseConfig(merge_file, dom_parser);
            if (!merge(config, with))
            {
                LOG_DEBUG(
                    log, "Merging bypassed - configuration file '{}' "
                    "doesn't belong to configuration '{}' - merging root node name '{}' doesn't match '{}'",
                    merge_file, path, getRootNode(with.get())->nodeName(), getRootNode(config.get())->nodeName());
                continue;
            }

            contributing_files.push_back(merge_file);
        }
        catch (Exception & e)
        {
            e.addMessage("while merging config '" + path + "' with '" + merge_file + "'");
            throw;
        }
        catch (Poco::Exception & e)
        {
            throw Poco::Exception("Failed to merge config with '" + merge_file + "': " + e.displayText());
        }
    }

    std::unordered_set<std::string> contributing_zk_paths;

    try
    {
        Node * node = getRootNode(config.get())->getNodeByPath("include_from");
        std::string include_from_path;
        if (node)
        {
            /// if we include_from env or zk.
            doIncludesRecursive(
                config, nullptr, substitutions, throw_on_bad_incl, dom_parser, log,
                node, zk_node_cache, zk_changed_event, &contributing_zk_paths);

            include_from_path = node->innerText();
        }

        /// When --try is passed and the include_from file is missing, drop the path so that
        /// processIncludes does not try to parse it. We must still call processIncludes
        /// because it also performs from_env/from_zk/incl substitutions on the rest of the
        /// config; skipping it would silently strip those values (issue #101704).
        if (!throw_on_bad_include_from && !include_from_path.empty() && !fs::exists(pathFromString(include_from_path)))
        {
            LOG_WARNING(log, "File {} (from 'include_from') does not exist. Ignoring.", include_from_path);
            include_from_path.clear();
        }

        processIncludes(
            config,
            substitutions,
            include_from_path,
            throw_on_bad_incl,
            dom_parser,
            log,
            &contributing_zk_paths,
            &contributing_files,
            zk_node_cache,
            zk_changed_event);
    }
    catch (Exception & e)
    {
        e.addMessage("while preprocessing config '" + path + "'");
        throw;
    }
    catch (Poco::Exception & e)
    {
        throw Poco::Exception("Failed to preprocess config '" + path + "': " + e.displayText(), e);
    }

    if (has_zk_includes)
        *has_zk_includes = !contributing_zk_paths.empty();

    WriteBufferFromOwnString comment;
    comment <<     " This file was generated automatically.\n";
    comment << "     Do not edit it: it is likely to be discarded and generated again before it's read next time.\n";
    comment << "     Files used to generate this file:";
    for (const std::string & contributing_file : contributing_files)
    {
        comment << "\n       " << contributing_file;
    }
    if (zk_node_cache && !contributing_zk_paths.empty())
    {
        comment << "\n     ZooKeeper nodes used to generate this file:";
        for (const std::string & contributing_zk_path : contributing_zk_paths)
            comment << "\n       " << contributing_zk_path;
    }

    comment << "      ";
    NodePtr new_node = config->createTextNode("\n\n");
    config->insertBefore(new_node, config->firstChild());
    new_node = config->createComment(toXMLString(comment.str()));
    config->insertBefore(new_node, config->firstChild());

    return config;
}

void ConfigProcessor::processIncludes(
    XMLDocumentPtr & config,
    const Substitutions & substitutions,
    const std::string & include_from_path,
    bool throw_on_bad_incl,
    Poco::XML::DOMParser & dom_parser,
    const LoggerPtr & log,
    std::unordered_set<std::string> * contributing_zk_paths,
    std::vector<std::string> * contributing_files,
    zkutil::ZooKeeperNodeCache * zk_node_cache,
    const Coordination::EventPtr & zk_changed_event)
{
    XMLDocumentPtr include_from;
    if (!include_from_path.empty())
    {
        LOG_DEBUG(log, "Including configuration file '{}'.", include_from_path);

        include_from = parseConfig(include_from_path, dom_parser);
        if (contributing_files)
            contributing_files->push_back(include_from_path);
    }

    doIncludesRecursive(
        config, include_from, substitutions, throw_on_bad_incl, dom_parser, log,
        getRootNode(config.get()), zk_node_cache, zk_changed_event, contributing_zk_paths);

    /// The preprocessed configuration is read back with the same limit.
    if (getMaxDepth(config.get()) > DOMBuilder::MAX_DEPTH)
        throw Exception(ErrorCodes::TOO_DEEP_RECURSION,
            "The configuration has more than {} nested elements after substitutions", DOMBuilder::MAX_DEPTH);
}

ConfigProcessor::LoadedConfig ConfigProcessor::loadConfig(bool allow_zk_includes, bool is_config_changed)
{
    bool has_zk_includes = false;
    XMLDocumentPtr config_xml = processConfig(&has_zk_includes, nullptr, nullptr, is_config_changed);

    if (has_zk_includes && !allow_zk_includes)
        throw Poco::Exception("Error while loading config '" + path + "': from_zk includes are not allowed");

    ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

    return LoadedConfig{configuration, has_zk_includes, /* loaded_from_preprocessed = */ false, config_xml, path};
}

ConfigProcessor::LoadedConfig ConfigProcessor::loadConfigWithZooKeeperIncludes(
    zkutil::ZooKeeperNodeCache * zk_node_cache,
    const Coordination::EventPtr & zk_changed_event,
    bool fallback_to_preprocessed,
    bool is_config_changed)
{
    XMLDocumentPtr config_xml;
    bool has_zk_includes = false;
    bool processed_successfully = false;
    try
    {
        auto component_guard = Coordination::setCurrentComponent("ConfigProcessor::loadConfigWithZooKeeperIncludes");
        if (zk_node_cache)
            zk_node_cache->sync();
        config_xml = processConfig(&has_zk_includes, zk_node_cache, zk_changed_event, is_config_changed);
        processed_successfully = true;
    }
    catch (const Poco::Exception & ex)
    {
        if (!fallback_to_preprocessed)
            throw;

        const auto * zk_exception = dynamic_cast<const Coordination::Exception *>(ex.nested());
        if (!zk_exception)
            throw;

        LOG_WARNING(log, "Error while processing from_zk config includes: {}. Config will be loaded from preprocessed file: {}", zk_exception->message(), preprocessed_path);

        config_xml = parseXMLFile(preprocessed_path, dom_parser);
    }

    ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

    return LoadedConfig{configuration, has_zk_includes, !processed_successfully, config_xml, path};
}

XMLDocumentPtr ConfigProcessor::hideElements(XMLDocumentPtr xml_tree)
{
    /// Create a copy of XML Document because hiding elements from preprocessed_xml document
    /// also influences on configuration which has a pointer to preprocessed_xml document.

    XMLDocumentPtr xml_tree_copy = new Poco::XML::Document(name_pool);

    for (Node * node = xml_tree->firstChild(); node; node = node->nextSibling())
    {
        NodePtr new_node = xml_tree_copy->importNode(node, true);
        xml_tree_copy->appendChild(new_node);
    }
    Node * new_config_root = getRootNode(xml_tree_copy.get());
    hideRecursive(new_config_root);

    return xml_tree_copy;
}

void ConfigProcessor::savePreprocessedConfig(LoadedConfig & loaded_config, std::string preprocessed_dir
#if USE_SSL
    , bool skip_zk_encryption_keys
#endif
)
{
    try
    {
        if (preprocessed_path.empty())
        {
            fs::path preprocessed_configs_path("preprocessed_configs/");
            /// The name of the preprocessed file: the path of the config, relative to the directory of the main
            /// config if it is under it, made a single name.
            auto new_path = loaded_config.config_path;
#if defined(OS_WINDOWS)
            /// `main_config_path` has `/` there as well, while the path of the config is as it was given.
            std::replace(new_path.begin(), new_path.end(), '\\', '/');
#endif
            if (new_path.starts_with(main_config_path))
                new_path.erase(0, main_config_path.size());
            std::replace(new_path.begin(), new_path.end(), '/', '_');
#if defined(OS_WINDOWS)
            /// The colon of a drive. With it or with a backslash left in the name, the name is still a path, and an
            /// absolute one (`D:/dir/config.xml`) replaces the directory that it is appended to below: the
            /// preprocessed config was written over the config itself.
            std::replace(new_path.begin(), new_path.end(), ':', '_');
#endif

            /// If we have config file in YAML format, the preprocessed config will inherit .yaml extension
            /// but will contain config in XML format, so some tools like clickhouse extract-from-config won't work
            new_path = pathToString(pathFromString(new_path).replace_extension(".xml"));

            if (preprocessed_dir.empty())
            {
                if (!loaded_config.configuration->has("path"))
                {
                    // Will use current directory
                    fs::path parent_path = pathFromString(loaded_config.config_path).parent_path();
                    preprocessed_dir = pathToString(parent_path);
                    fs::path fs_new_path = pathFromString(new_path);
                    fs_new_path.replace_filename(pathFromString(pathToString(fs_new_path.stem()) + PREPROCESSED_SUFFIX + pathToString(fs_new_path.extension())));
                    new_path = pathToString(fs_new_path);
                }
                else
                {
                    fs::path loaded_config_path = pathFromString(loaded_config.configuration->getString("path"));
                    preprocessed_dir = pathToString(loaded_config_path / preprocessed_configs_path);
                }
            }
            else
            {
                fs::path preprocessed_dir_path = pathFromString(preprocessed_dir);
                preprocessed_dir = pathToString(preprocessed_dir_path / preprocessed_configs_path);
            }

            preprocessed_path = pathToString(pathFromString(preprocessed_dir) / pathFromString(new_path));
            auto preprocessed_path_parent = pathFromString(preprocessed_path).parent_path();
            if (!preprocessed_path_parent.empty())
                fs::create_directories(preprocessed_path_parent);
        }
        DOMWriter writer;
        writer.setNewLine("\n");
        writer.setIndent("    ");
        writer.setOptions(Poco::XML::XMLWriter::PRETTY_PRINT);
        XMLDocumentPtr preprocessed_xml_without_hidden_elements = hideElements(loaded_config.preprocessed_xml);
        writer.writeNode(preprocessed_path, preprocessed_xml_without_hidden_elements);
        LOG_DEBUG(log, "Saved preprocessed configuration to '{}'.", preprocessed_path);
    }
    catch (Poco::Exception & e)
    {
        LOG_WARNING(log, "Couldn't save preprocessed config to {}: {}", preprocessed_path, e.displayText());
    }

#if USE_SSL
    decryptConfig(loaded_config, skip_zk_encryption_keys);
#endif
}

void ConfigProcessor::decryptConfig(LoadedConfig & loaded_config [[maybe_unused]], bool skip_zk_encryption_keys [[maybe_unused]])
{
#if USE_SSL
    /* Some callers (e.g. during very early server startup) will not have access to Zookeeper. Such callers can specify `skip_zk_encryption_keys = false`
    (but they will not be able to decrypt encrypted elements). If there are no `encryption_codecs` tags with `from_zk` attributes, we can decrypt anyways.

    Config example we process here:
    <clickhouse>
      <encryption_codecs>
        <aes_128_gcm_siv>
            <key_hex>00112233445566778899aabbccddeeff</key_hex>
        </aes_128_gcm_siv>
      </encryption_codecs>
      <max_table_size_to_drop encrypted_by="AES_128_GCM_SIV">96260000000B0000000000E8FE3C087CED2205A5071078B29FD5C3B97F824911DED3217E980C</max_table_size_to_drop>
    </clickhouse>

    Config example we do not process here:
    <clickhouse>
      <encryption_codecs>
        <aes_128_gcm_siv>
            <key_hex from_zk="/clickhouse/aes128_key_hex"/>
        </aes_128_gcm_siv>
      </encryption_codecs>
      <max_table_size_to_drop encrypted_by="AES_128_GCM_SIV">96260000000B0000000000E8FE3C087CED2205A5071078B29FD5C3B97F824911DED3217E980C</max_table_size_to_drop>
    </clickhouse>
    */
    constexpr auto encryption_codecs_key = "encryption_codecs";
    if (!skip_zk_encryption_keys || !hasNodeWithNameAndChildNodeWithAttribute(loaded_config, encryption_codecs_key, "from_zk"))
    {
        CompressionCodecEncrypted::Configuration::instance().load(*loaded_config.configuration, encryption_codecs_key);
        decryptEncryptedElements(loaded_config);
    }
#endif
}

void ConfigProcessor::setConfigPath(const std::string & config_path)
{
    main_config_path = config_path;
    if (!main_config_path.ends_with('/'))
        main_config_path += '/';
}

}
