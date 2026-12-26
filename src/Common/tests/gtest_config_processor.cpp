#include <Common/Config/ConfigProcessor.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <Poco/Timestamp.h>
#include <Poco/Util/XMLConfiguration.h>
#include <base/scope_guard.h>
#include <gtest/gtest.h>
#include <filesystem>


TEST(Common, ConfigProcessorManyElements)
{
    namespace fs = std::filesystem;

    auto path = fs::path("/tmp/test_config_processor/");

    fs::create_directories(path);
    fs::create_directories(path / "config.d");
    SCOPE_EXIT({ fs::remove_all(path); });

    auto config_file = std::make_unique<Poco::File>(path / "config.xml");

    constexpr size_t element_count = 1000000;

    {
        DB::WriteBufferFromFile out(config_file->path());
        writeString("<clickhouse>\n", out);
        for (size_t i = 0; i < element_count; ++i)
            writeString("<x><name>" + std::to_string(i) + "</name></x>\n", out);
        writeString("</clickhouse>\n", out);
        out.finalize();
    }

    Poco::Timestamp load_start;

    DB::ConfigProcessor processor(config_file->path(), /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    bool has_zk_includes = {};
    DB::XMLDocumentPtr config_xml = processor.processConfig(&has_zk_includes);
    DB::ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

    float load_elapsed_ms = static_cast<float>(Poco::Timestamp() - load_start) / 1000.0f;
    std::cerr << "Config loading took " << load_elapsed_ms << " ms" << std::endl;

    ASSERT_EQ("0", configuration->getString("x.name"));
    ASSERT_EQ("1", configuration->getString("x[1].name"));
    constexpr size_t last = element_count - 1;
    ASSERT_EQ(std::to_string(last), configuration->getString("x[" + std::to_string(last) + "].name"));

    /// More that 5 min is way too slow
    ASSERT_LE(load_elapsed_ms, 300*1000);

    Poco::Timestamp enumerate_start;

    Poco::Util::AbstractConfiguration::Keys keys;
    configuration->keys("", keys);

    float enumerate_elapsed_ms = static_cast<float>(Poco::Timestamp() - enumerate_start) / 1000.0f;
    std::cerr << "Key enumeration took " << enumerate_elapsed_ms << " ms" << std::endl;

    ASSERT_EQ(element_count, keys.size());
    ASSERT_EQ("x", keys[0]);
    ASSERT_EQ("x[1]", keys[1]);

    /// More that 5 min is way too slow
    ASSERT_LE(enumerate_elapsed_ms, 300*1000);
}

TEST(Common, ConfigProcessorPathWithDotDotAfterSymlink)
{
    namespace fs = std::filesystem;

    auto path = fs::path("/tmp/test_config_processor_dot_dot/");

    fs::create_directories(path / "sub" / "dir");
    fs::create_directories(path / "sub" / "config.d");
    SCOPE_EXIT({ fs::remove_all(path); });
    fs::create_directory_symlink("sub/dir", path / "link");

    auto write_file = [](const fs::path & file, const std::string & data)
    {
        DB::WriteBufferFromFile out(file.string());
        writeString(data, out);
        out.finalize();
    };

    write_file(path / "config.xml", "<clickhouse><a>outer</a></clickhouse>");
    write_file(path / "sub" / "config.xml", "<clickhouse><a>sub</a></clickhouse>");
    write_file(path / "sub" / "config.d" / "b.xml", "<clickhouse><b>merged</b></clickhouse>");

    /// `link/..` is `sub`, not the lexically normal `path`.
    DB::ConfigProcessor processor((path / "link" / ".." / "config.xml").string(), /* throw_on_bad_incl = */ false, /* log_to_console = */ false);
    bool has_zk_includes = {};
    DB::XMLDocumentPtr config_xml = processor.processConfig(&has_zk_includes);
    DB::ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

    ASSERT_EQ("sub", configuration->getString("a"));
    ASSERT_EQ("merged", configuration->getString("b"));
}

TEST(Common, ConfigProcessorIncludeMergeOnce)
{
    namespace fs = std::filesystem;

    auto path = fs::path("/tmp/test_config_processor_include_merge/");
    fs::remove_all(path);
    fs::create_directories(path);
    SCOPE_EXIT({ fs::remove_all(path); });

    auto write_file = [](const fs::path & file, const std::string & data)
    {
        DB::WriteBufferFromFile out(file.string());
        writeString(data, out);
        out.finalize();
    };

    /// 1. Verify merge="true" applies mergeRecursive once per <include> (not once per child):
    ///    - `remove="1"` removes only one matching sibling, not all of them.
    ///    - Comments in the included fragment are not duplicated.
    ///    - Partial override preserves sibling sub-elements.
    ///    - Empty included element is a no-op.
    write_file(path / "incl.xml", R"XML(
<clickhouse>
    <patch>
        <!-- single comment -->
        <item remove="1"/>
        <section>
            <b_key>overridden</b_key>
            <c_key>added</c_key>
        </section>
        <extra>value</extra>
    </patch>
    <empty_patch/>
</clickhouse>
)XML");

    write_file(path / "config.xml", R"XML(
<clickhouse>
    <include_from>)XML" + (path / "incl.xml").string() + R"XML(</include_from>
    <item>first</item>
    <item>second</item>
    <section>
        <a_key>keep</a_key>
        <b_key>original</b_key>
    </section>
    <include incl="patch" merge="true"/>
    <include incl="empty_patch" merge="true"/>
</clickhouse>
)XML");

    {
        DB::ConfigProcessor processor((path / "config.xml").string(), /* throw_on_bad_incl = */ true, /* log_to_console = */ false);
        bool has_zk_includes = false;
        DB::XMLDocumentPtr config_xml = processor.processConfig(&has_zk_includes);
        DB::ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

        ASSERT_EQ("second", configuration->getString("item"));
        ASSERT_FALSE(configuration->has("item[1]"));
        ASSERT_EQ("keep", configuration->getString("section.a_key"));
        ASSERT_EQ("overridden", configuration->getString("section.b_key"));
        ASSERT_EQ("added", configuration->getString("section.c_key"));
        ASSERT_EQ("value", configuration->getString("extra"));

        size_t comment_count = 0;
        Poco::XML::Node * root = config_xml->documentElement();
        for (Poco::XML::Node * child = root->firstChild(); child; child = child->nextSibling())
        {
            if (child->nodeType() == Poco::XML::Node::COMMENT_NODE && child->nodeValue() == " single comment ")
                ++comment_count;
        }
        ASSERT_EQ(1U, comment_count);
    }

    /// 2. Regression test for quadratic blowup when merging an <include merge="true"/> with many children.
    constexpr size_t num_elements = 2000;
    {
        DB::WriteBufferFromFile out((path / "many_incl.xml").string());
        writeString("<clickhouse><many>\n", out);
        for (size_t i = 0; i < num_elements; ++i)
            writeString("<k" + std::to_string(i) + ">" + std::to_string(i) + "</k" + std::to_string(i) + ">\n", out);
        writeString("</many></clickhouse>\n", out);
        out.finalize();
    }

    write_file(path / "many_config.xml",
        "<clickhouse><include_from>" + (path / "many_incl.xml").string() + "</include_from>"
        "<k0>old</k0><include incl=\"many\" merge=\"true\"/></clickhouse>");

    {
        Poco::Timestamp start;
        DB::ConfigProcessor processor((path / "many_config.xml").string(), /* throw_on_bad_incl = */ true, /* log_to_console = */ false);
        bool has_zk_includes = false;
        DB::XMLDocumentPtr config_xml = processor.processConfig(&has_zk_includes);
        DB::ConfigurationPtr configuration(new Poco::Util::XMLConfiguration(config_xml));

        ASSERT_EQ("0", configuration->getString("k0"));
        ASSERT_EQ(std::to_string(num_elements - 1), configuration->getString("k" + std::to_string(num_elements - 1)));

        /// With O(N^2) repeated merges this would take tens of seconds; O(N) takes well under 1s.
        float elapsed_ms = static_cast<float>(Poco::Timestamp() - start) / 1000.0f;
        ASSERT_LE(elapsed_ms, 10000.0f);
    }
}
