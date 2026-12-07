#pragma once

#include <BackgroundQuery.h>
#include <Client/ClientApplicationBase.h>
#include <Common/QueryScope.h>

#include <atomic>
#include <span>


namespace BuzzHouse
{
    class FuzzConfig;
    class ExternalIntegrations;
};

namespace DB
{

class Client : public ClientApplicationBase
{
public:
    using Arguments = ClientApplicationBase::Arguments;

    Client();
    ~Client() override;

    void initialize(Poco::Util::Application & self) override;

    int main(const std::vector<String> & /*args*/) override;

    bool tryToReconnect(uint32_t max_reconnection_attempts, uint32_t time_to_sleep_between) override;
protected:
    Poco::Util::LayeredConfiguration & getClientConfiguration() override;

    bool processWithASTFuzzer(std::string_view full_query) override;
    bool buzzHouse() override;
    bool processASTFuzzerStep(const String & query_to_execute, const ASTPtr & parsed_query);

#if USE_JWT_CPP && USE_SSL
    void login();
#endif

    void connect() override;

    void processError(std::string_view query) const override;

    String getName() const override { return "client"; }

    void printHelpMessage(const OptionsDescription & options_description) override;

    void addExtraOptions(OptionsDescription & options_description) override;

    void processOptions(
        const OptionsDescription & options_description,
        const CommandLineOptions & options,
        const std::vector<Arguments> & external_tables_arguments,
        const std::vector<Arguments> & hosts_and_ports_arguments) override;

    void processConfig() override;

    bool tryProcessInteractiveClientCommand(std::string_view input) override;
    std::span<const std::string_view> getInteractiveClientCommandNames() const override
    {
        static constexpr std::string_view names[]{"\\bg", "\\cancel", "\\fg", "\\jobs"};
        return names;
    }

    bool tryExecuteDetachableQuery(std::string_view query, const ASTPtr & parsed_query, size_t insert_query_without_data_length) override;
    bool supportsQueryDetachment() const override { return true; }
    void requestQueryDetachment() override { query_detachment_requested.store(true, std::memory_order_release); }

    void readArguments(
        int argc,
        char ** argv,
        Arguments & common_arguments,
        std::vector<Arguments> & external_tables_arguments,
        std::vector<Arguments> & hosts_and_ports_arguments) override;

private:
    /// The endpoint that the last "Connecting to ..." message announced, if the connection it announced
    /// has not been established yet. It keeps the immediate authentication retry from announcing the same
    /// endpoint twice.
    String announced_endpoint;
    bool preserve_announced_endpoint_for_retry = false;
    /// Whether `connect` has run before: only a reconnect renews the OAuth token, the first connection uses the login's.
    bool connected_before = false;

    String getHelpHeader() const;
    String getHelpFooter() const;
    void printChangedSettings() const;
    void showWarnings();
#if USE_BUZZHOUSE
    std::unique_ptr<BuzzHouse::FuzzConfig> fuzz_config;
    std::unique_ptr<BuzzHouse::ExternalIntegrations> external_integrations;
    /// Invoked whenever `tryToReconnect` establishes a new session, so the fuzzer can drop
    /// bookkeeping of session-scoped server state (e.g. hypothetical indexes).
    std::function<void()> after_fuzz_reconnect;

    bool logAndProcessQuery(std::ofstream & outf, const String & full_query);
    bool processBuzzHouseQuery(const String & full_query);
    bool fuzzLoopReconnect();
#endif
    std::vector<String> loadWarningMessages();

    QueryScope query_scope;
    BackgroundQueryManager background_queries;
    std::atomic_bool query_detachment_requested{false};

#if USE_JWT_CPP && USE_SSL
    std::shared_ptr<JWTProvider> jwt_provider;
    bool login_was_auto_added = false;
#endif
};
}
