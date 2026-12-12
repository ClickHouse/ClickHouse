#include <Common/Config/ConfigHelper.h>
#include <Poco/AutoPtr.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/Text.h>
#include <Poco/XML/XMLString.h>

#include <gtest/gtest.h>


using namespace DB;

TEST(Common, ConfigWithDotInKeys)
{
    std::string xml(R"CONFIG(<clickhouse>
    <foo.bar>1</foo.bar>
</clickhouse>)CONFIG");

    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);

    /// directly
    EXPECT_EQ(ConfigHelper::getBool(*config, "foo.bar", false, false), false);
    EXPECT_EQ(ConfigHelper::getBool(*config, "foo\\.bar", false, false), true);

    /// via keys()
    Poco::Util::AbstractConfiguration::Keys keys;
    config->keys("", keys);
    ASSERT_EQ(1, keys.size());
    ASSERT_EQ("foo\\.bar", keys[0]);
}

namespace
{

Poco::AutoPtr<Poco::XML::Element> appendElement(Poco::XML::Element & parent, const std::string & name, const std::string & value)
{
    auto * document = parent.ownerDocument();
    Poco::AutoPtr<Poco::XML::Element> element = document->createElement(Poco::XML::toXMLString(name));
    if (!value.empty())
    {
        Poco::AutoPtr<Poco::XML::Text> text = document->createTextNode(Poco::XML::toXMLString(value));
        element->appendChild(text);
    }
    parent.appendChild(element);
    return element;
}

}

/// A dot, an opening square bracket, and a backslash have a special meaning in a key, so the names
/// returned by `keys` are escaped with a backslash, and the backslash itself is escaped as well.
/// A name with a backslash or a square bracket cannot be written in XML, but it appears when the document
/// is built from YAML or from a query (such as a definition of a disk), so the document is built by hand here.
TEST(Common, ConfigWithSpecialCharactersInKeys)
{
    using Poco::Util::XMLConfiguration;

    const std::vector<std::pair<std::string, std::string>> names_and_keys =
    {
        {"plain", "plain"},
        {"a.b", R"(a\.b)"},
        {R"(a\b)", R"(a\\b)"},
        /// If the backslash was not escaped, the key of this name would be `a\\.b`,
        /// which reads as the element `b` inside the element `a\`.
        {R"(a\.b)", R"(a\\\.b)"},
        {R"(a\\b)", R"(a\\\\b)"},
        /// Not the second element named `a`.
        {"a[1]", R"(a\[1])"},
        {"a[b", R"(a\[b)"},
        {R"(\)", R"(\\)"},
        {".", R"(\.)"},
        {"[", R"(\[)"},
        {R"(a\)", R"(a\\)"},
        {"a.", R"(a\.)"},
        {".a", R"(\.a)"},
        {"a..b", R"(a\.\.b)"},
        {R"(\[.\)", R"(\\\[\.\\)"},
    };

    Poco::AutoPtr<Poco::XML::Document> document = new Poco::XML::Document;
    Poco::AutoPtr<Poco::XML::Element> root = document->createElement(Poco::XML::toXMLString("clickhouse"));
    document->appendChild(root);

    for (const auto & [name, key] : names_and_keys)
    {
        EXPECT_EQ(key, XMLConfiguration::escapeKey(name));
        EXPECT_EQ(name, XMLConfiguration::unescapeKey(key));

        auto element = appendElement(*root, name, "value of " + name);

        /// The same names inside the element: the rest of the key is read correctly after an escaped name.
        for (const auto & [nested_name, nested_key] : names_and_keys)
            appendElement(*element, nested_name, "value of " + name + " / " + nested_name);
    }

    Poco::AutoPtr<XMLConfiguration> config = new XMLConfiguration(document);

    Poco::Util::AbstractConfiguration::Keys keys;
    config->keys("", keys);
    ASSERT_EQ(names_and_keys.size(), keys.size());

    for (size_t i = 0; i < names_and_keys.size(); ++i)
    {
        const auto & [name, key] = names_and_keys[i];
        EXPECT_EQ(key, keys[i]);

        Poco::Util::AbstractConfiguration::Keys nested_keys;
        config->keys(keys[i], nested_keys);
        ASSERT_EQ(names_and_keys.size(), nested_keys.size());

        for (size_t j = 0; j < names_and_keys.size(); ++j)
        {
            const auto & [nested_name, nested_key] = names_and_keys[j];
            EXPECT_EQ(nested_key, nested_keys[j]);
            EXPECT_EQ("value of " + name + " / " + nested_name, config->getString(keys[i] + "." + nested_keys[j]));
        }
    }
}

/// The index of a repeated element is not a part of its name, and it is not escaped.
TEST(Common, ConfigWithRepeatedElementsWithDotInKeys)
{
    using Poco::Util::XMLConfiguration;

    Poco::AutoPtr<Poco::XML::Document> document = new Poco::XML::Document;
    Poco::AutoPtr<Poco::XML::Element> root = document->createElement(Poco::XML::toXMLString("clickhouse"));
    document->appendChild(root);

    appendElement(*root, "a.b", "first");
    appendElement(*root, "a.b", "second");
    appendElement(*root, "a.b[1]", "not the second");

    Poco::AutoPtr<XMLConfiguration> config = new XMLConfiguration(document);

    Poco::Util::AbstractConfiguration::Keys keys;
    config->keys("", keys);
    ASSERT_EQ(3, keys.size());

    EXPECT_EQ(R"(a\.b)", keys[0]);
    EXPECT_EQ(R"(a\.b[1])", keys[1]);
    EXPECT_EQ(R"(a\.b\[1])", keys[2]);

    EXPECT_EQ("first", config->getString(keys[0]));
    EXPECT_EQ("second", config->getString(keys[1]));
    EXPECT_EQ("not the second", config->getString(keys[2]));

    EXPECT_EQ("a.b", XMLConfiguration::unescapeKey(keys[0]));
    EXPECT_EQ("a.b[1]", XMLConfiguration::unescapeKey(keys[1]));
    EXPECT_EQ("a.b[1]", XMLConfiguration::unescapeKey(keys[2]));
}
