#pragma once

#include <Common/Kerberos/Config.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/Util/XMLConfiguration.h>

#include <memory>
#include <string_view>

namespace DB::Kerberos
{

/// Builds a `Config` for tests from the children of `<kerberos_settings>`, for example
/// `makeKerberosConfig("<default_realm>R</default_realm><realms><realm><name>R</name><kdc>127.0.0.1:88</kdc></realm></realms>")`.
/// An empty string gives the configuration of a server without the section.
inline std::shared_ptr<const Config> makeKerberosConfig(std::string_view xml)
{
    String document_text = "<clickhouse><kerberos_settings>";
    document_text += xml;
    document_text += "</kerberos_settings></clickhouse>";
    Poco::XML::DOMParser parser;
    Poco::AutoPtr<Poco::XML::Document> document = parser.parseString(document_text);
    Poco::AutoPtr<Poco::Util::XMLConfiguration> configuration = new Poco::Util::XMLConfiguration(document);
    return Config::fromConfiguration(*configuration);
}

/// Makes `config` the process-wide `Config::getCurrent` for the life of the object, for the code that reads it
/// (`kerberosInit`, the HTTP acceptor, Kafka and HDFS), and restores the previous one.
class ScopedCurrentKerberosConfig
{
public:
    explicit ScopedCurrentKerberosConfig(std::shared_ptr<const Config> config)
        : previous(Config::getCurrent())
    {
        Config::setCurrent(std::move(config));
    }

    explicit ScopedCurrentKerberosConfig(std::string_view xml)
        : ScopedCurrentKerberosConfig(makeKerberosConfig(xml))
    {
    }

    ~ScopedCurrentKerberosConfig() { Config::setCurrent(previous); }

    ScopedCurrentKerberosConfig(const ScopedCurrentKerberosConfig &) = delete;
    ScopedCurrentKerberosConfig & operator=(const ScopedCurrentKerberosConfig &) = delete;

private:
    std::shared_ptr<const Config> previous;
};

}
