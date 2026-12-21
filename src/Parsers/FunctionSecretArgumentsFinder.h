#pragma once

#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>
#include <sys/types.h>

#include <base/types.h>

namespace DB
{

struct QualifiedTableName;

class AbstractFunction
{
    friend class FunctionSecretArgumentsFinder;
public:
    class Argument
    {
    public:
        virtual ~Argument() = default;
        virtual std::unique_ptr<AbstractFunction> getFunction() const = 0;
        virtual bool isIdentifier() const = 0;
        virtual bool tryGetString(String * res, bool allow_identifier) const = 0;
        /// The exact literal text of any scalar literal (`1`, `true`, `1.5`), with strings quoted.
        /// Lets a reconstructor keep non-string values like `use_environment_credentials = 1` visible.
        virtual bool tryGetLiteralText(String * res) const = 0;
        /// A `SETTINGS` clause among the arguments (`remote(..., SETTINGS ...)`): not a positional
        /// argument, and it hides its own secret values when formatted.
        virtual bool isSettings() const { return false; }
    };
    class Arguments
    {
    public:
        virtual ~Arguments() = default;
        virtual size_t size() const = 0;
        virtual std::unique_ptr<Argument> at(size_t n) const = 0;
    };

    virtual ~AbstractFunction() = default;
    virtual String name() const = 0;
    bool hasArguments() const { return !!arguments; }

protected:
    std::unique_ptr<Arguments> arguments;
};

class FunctionSecretArgumentsFinder
{
public:
    struct Result
    {
        /// Result constructed by default means no arguments will be hidden.
        size_t start = static_cast<size_t>(-1);
        size_t count = 0; /// Mostly it's either 0 or 1. There are only a few cases where `count` can be greater than 1 (e.g. see `encrypt`).
                            /// In all known cases secret arguments are consecutive
        bool are_named = false; /// Arguments like `password = 'password'` are considered as named arguments.
        /// E.g. "headers" in `url('..', headers('foo' = '[HIDDEN]'))`
        std::vector<std::string> nested_maps;
        /// Full replacement of an argument. Only supported when count is 1, otherwise all arguments will be replaced with this string.
        /// It's needed in cases when we don't want to hide the entire parameter, but some part of it, e.g. "connection_string" in
        /// `azureBlobStorage('DefaultEndpointsProtocol=https;AccountKey=secretkey;...', ...)` should be replaced with
        /// `azureBlobStorage('DefaultEndpointsProtocol=https;AccountKey=[HIDDEN];...', ...)`.
        std::string replacement;
        /// Whether to wrap a result using full argument replacement in quotes.
        bool quote_replacement = true;
        /// Per-argument replacements by raw argument index; the text is emitted verbatim (it must carry
        /// its own quoting). Used when only a part of an argument is secret, e.g. a presigned S3 URL
        /// keeps its host and path while the credential query parameters are hidden. Unlike
        /// `replacement`, this composes with the other masking (span, nested maps).
        std::map<size_t, std::string> replaced_arguments;
        /// Individually masked arguments by raw argument index; the value tells whether the argument
        /// is a named `key = value` (the key stays visible and only the value is hidden). Valid S3
        /// syntax can interleave secrets with non-secret arguments (e.g. a named `session_token`
        /// after `format`), which a single contiguous span cannot represent without hiding the
        /// non-secret arguments in between.
        std::map<size_t, bool> masked_arguments;

        bool hasSecrets() const
        {
            return count != 0 || !nested_maps.empty() || !replaced_arguments.empty() || !masked_arguments.empty();
        }

        /// Whether the argument at raw index `n` is hidden: by the span, individually or by a partial
        /// replacement. The nested maps are not positional: their entries are matched by name.
        bool isSecretArgument(size_t n) const
        {
            return (n >= start && n - start < count) || masked_arguments.contains(n) || replaced_arguments.contains(n);
        }
    };

    explicit FunctionSecretArgumentsFinder(std::unique_ptr<AbstractFunction> && function_) : function(std::move(function_)) {}

    FunctionSecretArgumentsFinder::Result getResult() const { return result; }

    /// Whether a key of the `extra_credentials(..)` nested map carries a non-secret identifier whose
    /// value stays visible when the map is masked. Only `role_arn` qualifies: it names the role to
    /// assume, like `access_key_id` names a key. The other two keys of the assume-role triple are
    /// secrets: `external_id` is its shared secret, and `role_session_name` can be one too, because a
    /// trust policy can require a specific value through the `sts:RoleSessionName` condition (the
    /// ClickHouse Cloud guide documents exactly this use). Any other key - unknown, malformed or an
    /// expression - fails closed.
    /// The `.backup` metadata is a different matter: its `<base_backup>` locator keeps `role_session_name`
    /// on purpose, so that a role-authenticated backup chain stays restorable (see `BackupInfo.cpp`).
    static bool isNonSecretExtraCredentialsKey(std::string_view key)
    {
        return key == "role_arn";
    }

protected:
    const std::unique_ptr<AbstractFunction> function;
    Result result;

    /// Named arguments carrying S3 secrets, shared by every S3 form (explicit-url and named-collection).
    /// `external_id` and `role_session_name` are the secrets of the assume-role triple; the third key
    /// (`role_arn`) is a non-secret identifier passed inside `extra_credentials` and stays visible
    /// (see isNonSecretExtraCredentialsKey).
    static constexpr std::string_view s3_secret_keys[]
        = {"secret_access_key", "session_token", "google_adc_client_secret", "google_adc_refresh_token", "external_id",
           "role_session_name"};

    /// Named arguments carrying NATS credentials. They are the setting names, because the `NATS` engine
    /// takes its arguments as overrides of a named collection (`NATS(collection, nats_token = '...')`).
    /// `nats_server_list` is a destination and can carry URI userinfo credentials, so hide it whole.
    /// `nats_url` is not here: it is hidden only when its value carries an '@'.
    /// Keep in sync with `NATS::SETTINGS_TO_HIDE`, which masks the same secrets in the `SETTINGS` clause.
    static constexpr std::string_view nats_secret_keys[]
        = {"nats_password", "nats_token", "nats_credential_file", "nats_credentials", "nats_server_list"};

    /// As `nats_secret_keys`, for RabbitMQ; `rabbitmq_address` is hidden only when it carries an '@'.
    /// Keep in sync with `RabbitMQ::SETTINGS_TO_HIDE`.
    static constexpr std::string_view rabbitmq_secret_keys[] = {"rabbitmq_password"};

    void markSecretArgument(size_t index, bool argument_is_named = false);

    /// `headers(..)` and `extra_credentials(..)` are nested maps whose values are secret auth material
    /// (`extra_credentials` carries the assume-role secrets `external_id` and `role_session_name`; its
    /// non-secret identifier `role_arn` stays visible, see isNonSecretExtraCredentialsKey). The parsers
    /// accept them at any position, not just at the tail. Record them so their values are hidden with
    /// the keys kept.
    /// Idempotent: each map is recorded at most once.
    void maskNestedSecretMaps();

    /// Single source of truth for reading an S3-style argument list the way the S3 parsers do:
    /// `headers(..)` / `extra_credentials(..)` can appear at any position and are stripped before
    /// positional slots are assigned; `key = value` arguments are named, and those with a key from
    /// `s3_secret_keys` are masked (every occurrence: a duplicated key is logged before validation
    /// rejects it); everything else (literals and constant expressions) occupies positional slots
    /// in order. Returns the raw AST indices of the positional arguments; all slot arithmetic must
    /// use them instead of raw indices.
    /// Most parsers reject a positional after the first `key = value` argument, so such positionals
    /// are masked (the query is logged before validation and the intended slot is unknowable). The
    /// backup locator (`BackupInfo::fromAST`) instead collects positionals independently of named
    /// overrides; it passes `positionals_allowed_after_named` to collect them in order.
    std::vector<size_t> classifyS3Arguments(size_t start = 0, bool positionals_allowed_after_named = false);

    /// Masks the positional secrets (`secret_access_key`, `session_token`) of the explicit-url S3
    /// form, selecting the signature by argument count and `with_structure` exactly like the parser
    /// (`S3StorageParsedArguments::fromAST`). `positional` is the positional-only argument list, `url`
    /// at `url_slot` (1 for `s3Cluster`, 0 otherwise). Value-based disambiguations (NOSIGN, format)
    /// fail closed on an unevaluable expression: the potential credential slot is masked.
    void maskS3PositionalSecrets(const std::vector<size_t> & positional, size_t url_slot, bool with_structure);

    /// For S3 locators that accept nothing positional beyond `secret_access_key` (the S3 database
    /// engine and the backup S3 destination): mask every positional from `first_slot` on, failing
    /// closed on invalid extra positionals, which are logged before validation rejects them.
    void maskS3PositionalsFrom(const std::vector<size_t> & positional, size_t first_slot);

    /// The S3 URL itself can carry credentials: a userinfo part and presigned-URL query parameters.
    /// If the url positional does, replace it with a partially masked copy that keeps the host and
    /// path visible. The field set mirrors `BackupInfo::removeCredentialsFromS3URL`.
    void maskS3UrlArgument(const std::vector<size_t> & positional, size_t url_slot);

    /// The shape shared by most external-storage engines: an explicit positional form with the secret at
    /// one slot, or a named-collection form whose secrets are `key = value` overrides.
    struct PositionalSecretSignature
    {
        /// Slot of the secret among the positional arguments of the explicit form; none when that form has no secret.
        std::optional<size_t> positional_secret_slot = {};
        /// Secret `key = value` overrides, hidden in both forms.
        std::span<const std::string_view> secret_keys = {};
    };
    void findPositionalAndNamedSecretArguments(const PositionalSecretSignature & signature);

    void findOrdinaryFunctionSecretArguments();
    void findMongoDBSecretArguments();
    void findXDBCSecretArguments();
    void findS3FunctionSecretArguments(bool is_cluster_function);
    void findAzureBlobStorageFunctionSecretArguments(bool is_cluster_function);
    /// Hides every `extra_credentials(...)` whole, its keys included: a key can be written as anything, a credential too.
    void maskAzureExtraCredentials();
    /// The key of a `key = value` argument if it is one of the keys an Azure named collection accepts. Any other left
    /// operand can be the credential itself (`'sp=r&sig=...' = 'x'`), so its argument is hidden whole.
    static std::optional<String> tryGetAzureKey(const AbstractFunction & equals);
    /// Hides every override from `start` on that this rule cannot read: one whose key an Azure named collection does not
    /// accept or whose value is no plain literal (it can nest a credential), and every connection override when there are
    /// several: only one is read, and only one can be partly shown.
    void maskUnreadAzureCollectionOverrides(size_t start);
    /// The raw indexes of the arguments the Azure parser assigns slots to, the ones before `start` (the cluster name) as
    /// written: it strips the `SETTINGS` clause and the first `extra_credentials(...)`, and a `key = value` takes no slot.
    /// Also hides the value of a key the explicit form does not read (all of an argument whose key is no Azure key), and
    /// every argument when a second `extra_credentials(...)` shifts the slots.
    std::vector<size_t> azureSlotArguments(size_t start);
    /// The raw index of the argument holding a credential, if any: the two-argument shape takes a shared access signature
    /// beside the url (`endpoint.sas_auth`), the longer ones an `account_key` - unless the fourth names a format.
    std::optional<size_t> azureCredentialArgument(const std::vector<size_t> & slot_arguments, size_t url_arg_idx) const;
    /// After the collection name every argument must be an override or `extra_credentials(...)`; a positional one is
    /// invalid but logged before validation rejects it, and can be a credential.
    void maskPositionalsAfterAzureCollection(size_t start);
    bool maskAzureConnectionString(ssize_t url_arg_idx, bool argument_is_named = false, size_t start = 0);
    /// Whether the arguments an `AzureBlobStorage(named_collection, ...)` destination or table takes
    /// from `start` can be shown: only an argument written here can carry a credential, and each has
    /// to be readable enough to tell that it does not. `positional_limit` bounds the plain literals
    /// read beside the overrides: one filename for a backup locator, none for a table engine.
    bool azureCollectionArgumentsAreShowable(size_t start, size_t positional_limit);
    /// Hides a connection value that no rule here can show: a URL carrying a credential of its own
    /// (`user:key@`, a SAS `?sig=...`), or a value that is not a plain string literal.
    void maskUnshowableAzureConnectionValue(size_t index, const AbstractFunction::Argument & value, bool argument_is_named);
    /// The same, for the `connection_string` and `storage_account_url` overrides of a named collection from `start` on.
    void maskUnshowableAzureConnectionOverrides(size_t start);
    /// Masks the secrets of every URL form (`url`/`urlCluster` table functions, the `URL` table
    /// engine, and their named-collection variants): the userinfo password of the url positional or a
    /// named `url = ...` override, and the `headers(...)` values at any position. `url` is at
    /// `url_offset` (1 for `urlCluster`, which puts the cluster name first; 0 otherwise).
    void findURLSecretArguments(size_t url_offset = 0);

    bool tryGetStringFromArgument(size_t arg_idx, String * res, bool allow_identifier = true) const;
    static bool tryGetStringFromArgument(const AbstractFunction::Argument & argument, String * res, bool allow_identifier = true);

    /// `BackupInfo` keeps named overrides and a trailing map for every backup engine, including the
    /// ones that read neither, so an argument that is not a plain literal can carry a credential.
    static bool hasOnlyLiteralArguments(const AbstractFunction & function);

    /// Whether a backup locator names its destination with exactly the literal arguments its engine
    /// accepts, and therefore holds no credential. An engine that takes fewer rejects the rest only
    /// after the statement has been formatted for logging, so the count has to be checked here too.
    static bool isCredentialFreeBackupLocator(const AbstractFunction & function);

    /// Hides every argument, for a shape whose valid slots cannot be established.
    void maskEveryArgument();

    void findRemoteFunctionSecretArguments();

    /// Tries to get either a database name or a qualified table name from an argument.
    /// An empty string fails: it means the current database, whose name can have a dot.
    /// The function is used by findRemoteFunctionSecretArguments() to determine how many arguments to skip before a password.
    bool tryGetDatabaseNameOrQualifiedTableName(
        size_t arg_idx,
        std::optional<String> & res_database,
        std::optional<QualifiedTableName> & res_qualified_table_name) const;

    void findEncryptionFunctionSecretArguments();
    void findHMACSecretArguments();
    void findTableEngineSecretArguments();
    void findS3TableEngineSecretArguments();
    void findAzureBlobStorageTableEngineSecretArguments();
    void findBigQuerySecretArguments();
    void findBrokerTableEngineSecretArguments(
        std::span<const std::string_view> secret_keys, std::string_view address_key);
    void findNATSTableEngineSecretArguments();
    void findRabbitMQTableEngineSecretArguments();
    void findDatabaseEngineSecretArguments();
    void findS3DatabaseSecretArguments();
    void findDataLakeCatalogSecretArguments();
    void findBackupDatabaseSecretArguments();
    void findBackupNameSecretArguments();

    /// A backup destination reads a different signature than the table engine of the same name, so the
    /// table-engine rule leaves an argument it does not model visible.
    void findAzureBlobStorageBackupSecretArguments();

    /// Whether a specified argument can be the name of a named collection?
    bool isNamedCollectionName(size_t arg_idx) const;

    /// Looks for an argument with a specified name. This function looks for arguments in format `key=value` where the key is specified.
    /// Returns -1 if no argument was found.
    ssize_t findNamedArgument(String * res, std::string_view key, size_t start = 0);

    /// Looks for secret arguments with a specified name in format `key=value` and marks them secret.
    /// Marks *every* occurrence, not just the first: a malformed query is formatted for logging before
    /// duplicate-key validation runs, so `session_token = 'a', session_token = 'b'` must hide both.
    bool findSecretNamedArgument(std::string_view key, size_t start = 0);

    /// Hides the value of every `key = value` argument from `start` on whose key is not a plain literal.
    void markNamedArgumentsWithUnreadableKeys(size_t start);

    /// The raw indexes of the arguments from `start` on that are not `key = value` pairs, in order. A
    /// positional argument after the first named one is hidden instead of listed: its slot is unknowable.
    std::vector<size_t> classifyPositionalArguments(size_t start = 0);

    /// Masks the secrets of an S3 named-collection form: the secret named overrides (every occurrence,
    /// in any order; the span covering them may hide a non-secret argument in between, which is safe)
    /// and the `headers(...)` / `extra_credentials(...)` map overrides.
    void findS3NamedCollectionSecretArguments(size_t start = 0);
};

}
