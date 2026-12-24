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

/// Builds a `Config` from the children of `<kerberos_settings>`; an empty string means no section.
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

/// Makes `config` the process-wide `Config::getCurrent` for the life of the object.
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
