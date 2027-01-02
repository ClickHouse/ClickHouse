#include <Disks/DiskFromAST.h>
#include <Disks/getDiskConfigurationFromAST.h>
#include <Disks/DiskSelector.h>
#include <Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.h>
#include <Disks/IStoragePolicy.h>
#include <Access/Common/AccessFlags.h>
#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/ReadOnlyDiskWrapper.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/SipHash.h>
#include <Common/Config/ConfigProcessor.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/FieldFromAST.h>
#include <Parsers/isDiskFunction.h>
#include <Interpreters/Context.h>
#include <IO/WriteHelpers.h>
#include <Parsers/IAST.h>
#include <base/defines.h>
#include <Common/NamedCollections/NamedCollectionConfiguration.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Poco/DOM/Document.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/Text.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/XML/NamePool.h>

#include "config.h"

#if USE_AWS_S3
#include <Disks/DiskObjectStorage/ObjectStorages/S3/S3ObjectStorage.h>
#endif

#include <algorithm>
#include <memory>
#include <optional>
#include <set>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
}

/// New SQL may not have user information in an S3 URL, so it may not make a custom disk with it in the endpoint,
/// or use such a disk loaded from existing metadata.
static void checkNoIgnoredS3UserInfo([[maybe_unused]] ObjectStoragePtr storage)
{
#if USE_AWS_S3
    while (auto inner = storage->getUnderlying())
        storage = std::move(inner);
    if (const auto * s3_storage = dynamic_cast<const S3ObjectStorage *>(storage.get()); s3_storage)
        s3_storage->getURI().checkNoUserInfo();
#endif
}

/// Checks the endpoints a custom disk and the custom disks it wraps were built with, in every location:
/// macros in a definition may expand to another host by now. Disks from the server config are exempt.
static void checkCustomDiskRemoteHosts(DiskPtr disk, const ContextPtr & context)
{
    const auto & filter = context->getGlobalContext()->getRemoteHostFilter();
    while (disk && disk->isCustomDisk())
    {
        DiskPtr inner = disk;
        /// `read_only = true` wraps the disk built for the same definition; only the wrapper is marked as custom.
        if (dynamic_cast<const ReadOnlyDiskWrapper *>(inner.get()))
            inner = inner->getDelegateDiskIfExists();

        const auto * object_disk = dynamic_cast<const DiskObjectStorage *>(inner.get());
        if (!object_disk)
        {
            /// `encrypted`.
            disk = inner->getDelegateDiskIfExists();
        }
        else if (auto wrapped = object_disk->getWrappedDisk())
        {
            /// A `cache` layer holds copies of the object storages of the disk it wraps, which may come from the server config.
            disk = std::const_pointer_cast<DiskObjectStorage>(wrapped);
        }
        else
        {
            for (const auto & [_, storage] : object_disk->getObjectStorages())
            {
                storage->checkRemoteHostFilter(filter);
                checkNoIgnoredS3UserInfo(storage);
            }
            return;
        }
    }
}

/// `encrypted` and `read_only` wrap a disk; a `cache` layer holds the object storages of the disk it wraps.
static void checkBackendsSourceAccess(const DiskPtr & disk, const ContextPtr & context)
{
    DiskPtr inner = disk;
    while (!dynamic_cast<const DiskObjectStorage *>(inner.get()) && inner->getDelegateDiskIfExists())
        inner = inner->getDelegateDiskIfExists();

    if (const auto * object_disk = dynamic_cast<const DiskObjectStorage *>(inner.get()))
        for (const auto & [_, storage] : object_disk->getObjectStorages())
            DiskFromAST::checkObjectStorageSourceAccess(storage->getType(), context);
}

/// The configuration a disk is built from: its definition with every `include` resolved, that is, replaced by the
/// elements of the section it names in the substitutions file of the server (`include_from`).
/// The elements are added as they are written there: the substitutions inside them are not processed.
static Poco::AutoPtr<Poco::Util::XMLConfiguration> resolveDiskConfiguration(
    Poco::AutoPtr<Poco::XML::Document> xml_document, ContextPtr context, bool attach, bool has_include)
{
    /// Only a definition with an `include` reads the substitutions file.
    if (has_include)
    {
        Poco::AutoPtr<Poco::XML::NamePool> name_pool(new Poco::XML::NamePool());
        Poco::XML::DOMParser dom_parser(name_pool);

        ConfigProcessor::processIncludes(
            xml_document,
            /* substitutions= */ {},
            context->getConfigRefSlow().getString("include_from", ""),
            /* throw_on_bad_incl= */ !attach,
            dom_parser,
            getLogger("getOrCreateCustomDisk"));
    }

    Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration());
    config->load(xml_document);
    return config;
}

static std::string getCredentialsMarker(const ASTPtr & arg)
{
    const auto * eq = arg->as<ASTFunction>();
    if (!eq || eq->name != "equals" || !eq->arguments || eq->arguments->children.size() < 2)
        return {};
    const auto * key = eq->arguments->children[0]->as<ASTIdentifier>();
    if (key && (key->name() == S3_SERVER_CREDENTIALS_MARKER || key->name() == AZURE_SERVER_CREDENTIALS_MARKER))
        return key->name();
    return {};
}

static bool hasCredentialsMarker(const ASTs & args, const std::string & marker)
{
    return std::ranges::any_of(args, [&](const ASTPtr & arg) { return getCredentialsMarker(arg) == marker; });
}

/// `serializations` holds the definition, then other forms of it (other credentials markers, other disks below it);
/// `adds_marker` tells which of them add a marker. Returns the indexes and names of the registered disks the forms match,
/// the one used first. The others are returned only if this session may use them. If none matches, the first form is
/// created. Also returns the registration of the used disk (see `Context::getOrCreateCustomDisk`); `nested_registrations`
/// are the registrations of the disks the first form names.
struct CustomDiskMatches
{
    std::vector<std::pair<size_t, std::string>> matches;
    CustomDiskRegistrationPtr registration;
};

static CustomDiskMatches getOrCreateCustomDisk(
    const ASTs & disk_args,
    const std::vector<std::string> & serializations,
    const std::vector<bool> & adds_marker,
    ContextPtr context,
    bool attach,
    bool for_system_database,
    bool stored_definition,
    CustomDiskRegistrations nested_registrations)
{
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config;
    bool uses_server_credentials = false;
    bool restriction_exempt = false;
    {
        DynamicS3DiskCredentialInfo s3_disk_info;
        auto xml_document = getDiskConfigurationFromASTImpl(disk_args, context, attach, &s3_disk_info, for_system_database, stored_definition);
        config = resolveDiskConfiguration(xml_document, context, attach, s3_disk_info.has_include);

        /// Applied after `processIncludes`. If the pre-resolution check already decided the disk must load
        /// anonymously, enforce it now (an `include` cannot re-introduce server credentials). Otherwise
        /// re-validate the resolved config, so an `include` that injects an S3 backend with server-managed
        /// auth (past a literal non-S3 `type` in the AST) is still caught.
        if (s3_disk_info.load_anonymously)
            forceAnonymousS3DiskConfig(*config);
        else
            validateResolvedS3DiskCredentials(*config, context, attach, s3_disk_info);

        /// The GCS analogue of the S3 re-check above: an `include` can likewise inject a `gcs` backend with
        /// `service_account_key_file` (a server-side file read) or server-managed credential fields. Unlike
        /// the S3 path there is no anonymous downgrade -- the check is unconditional and fail-closed.
        validateResolvedGCSDiskCredentials(*config, context, attach, s3_disk_info, stored_definition);

        validateResolvedAzureDiskCredentials(*config, context, attach, for_system_database);

        uses_server_credentials = diskUsesServerCredentials(*config, s3_disk_info);
        restriction_exempt = s3_disk_info.restriction_exempt;
    }

    const bool restricted = !attach && !restriction_exempt && context->shouldRestrictUserQueryS3Credentials();

    /// `ServerCredentialMarkerInjector` records the opt-in in the definition of such a disk, except in a definition with
    /// a nested disk function, which it takes for a wrapper. It chose the marker from an earlier resolution of the
    /// definition, so the marker is also missing if the section of an `include` changed in between.
    if (!attach && !stored_definition && !context->shouldRestrictUserQueryS3Credentials() && azureDiskUsesServerIdentity(*config)
        && !hasCredentialsMarker(disk_args, AZURE_SERVER_CREDENTIALS_MARKER))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The disk `{}` uses the server's own Azure identity, which is not recorded in its definition: "
            "it contains a nested disk function, or the configuration its `include` names changed while the disk "
            "was being created (in that case, retry the query)",
            serializations[0]);

    Poco::Util::AbstractConfiguration::Keys disk_settings_keys;
    config->keys(disk_settings_keys);
    /// Check that no settings are defined when disk from the config is referred.
    if (disk_settings_keys.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Disk function must have arguments. Invalid disk description.");

    if (disk_settings_keys.size() == 1 && disk_settings_keys.front() == "name" && !attach)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Disk function `{}` must have other arguments apart from `name`, which describe disk configuration. Invalid disk description.",
            serializations[0]);

    auto get_disk_name = [&](UInt128 hash) -> std::string
    {
        if (config->has("name"))
            return config->getString("name");
        /// We need a unique name for a created custom disk, but it needs to be the same
        /// after table is reattached or server is restarted, so take a hash of the disk
        /// configuration serialized ast as a disk name suffix.
        return DiskSelector::TMP_INTERNAL_DISK_PREFIX + toString(hash);
    };

    std::vector<UInt128> hashes;
    for (const auto & serialization : serializations)
        hashes.push_back(sipHash128(serialization.data(), serialization.size()));

    /// A disk declared by an older version is registered under the form of the definition that version stored. Reusing it
    /// is safe: this session passed the credential checks for its definition, the forms differ only in markers and in the
    /// equivalent disks below, a form that adds a marker is refused below without the opt-in, and the caller stores the
    /// form of the reused disk.
    std::vector<std::pair<size_t, std::string>> matches;
    if (!attach)
    {
        const auto disks = context->getDisksMap();
        for (size_t i = 0; i < serializations.size(); ++i)
        {
            auto name = get_disk_name(hashes[i]);
            const auto it = disks.find(name);
            if (it == disks.end() || !it->second->isCustomDisk() || it->second->getCustomDiskSettings() != hashes[i])
                continue;
            if (!matches.empty() && restricted && (adds_marker[i] || it->second->customDiskUsesServerCredentials()))
                continue;
            matches.emplace_back(i, std::move(name));
        }
    }

    /// The disk of another form is used only together with a registration of it that is alive. If its last registration is
    /// being destroyed, the disk is about to be unregistered, and a new registration would take over `nested_registrations`,
    /// which are the registrations of the disks the first form names, not the ones that disk wraps: those would be released
    /// under it. Such a form is skipped, as if the disk was already gone. The disk and its registration are taken together,
    /// so that the registration cannot be destroyed in between.
    DiskPtr reused_disk;
    CustomDiskRegistrationPtr reused_registration;
    while (!matches.empty() && matches.front().first != 0)
    {
        std::tie(reused_disk, reused_registration)
            = context->tryGetRegisteredCustomDisk(matches.front().second, hashes[matches.front().first]);
        if (reused_disk)
            break;
        matches.erase(matches.begin());
    }

    if (matches.empty())
        matches.emplace_back(0, get_disk_name(hashes[0]));

    const size_t chosen = matches.front().first;
    const auto disk_settings_hash = hashes[chosen];
    const auto & disk_name = matches.front().second;

    /// A marker is an allowance persisted for reload, which only a session with the opt-in may store.
    if (adds_marker[chosen] && restricted)
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "The disk `{}` was declared by a session with `s3_allow_server_credentials_in_user_queries`. Declare it again from such a session.",
            disk_name);

    if (!attach && (disk_name.empty() || disk_name == "." || disk_name == ".." || disk_name.contains('/')))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Disk name cannot be empty, `.`, `..` or contain `/` ({})", disk_name);

    /// The restrictions on user queries (credentials, the disk name) are
    /// applied to every definition that is not loaded from existing metadata, even if a disk with this
    /// definition exists: they do not depend on whether the disk is created or reused.
    /// Only the checks done when the disk itself is created are relaxed for a definition that was loaded from
    /// existing metadata before and whose disk is created anew after being released: before the disks were
    /// released, the existing disk would have been reused without creating it again.
    /// A short `ATTACH` uses the definition the server stored for the table. If this server has built its disk before,
    /// the disk was released by `DETACH`, and before the disks were released it would have been reused too. The first
    /// build of the disk by a short `ATTACH` (e.g. of a table detached permanently before the server started) is checked
    /// like a `CREATE`.
    const bool existing_definition = attach
        || (stored_definition && context->isCustomDiskBuilt(disk_settings_hash))
        || context->isCustomDiskLoadedFromExistingMetadata(disk_settings_hash);

    /// A short `ATTACH` is exempt like loading at start: it uses the disks of its own stored definition.
    const bool check_remote_hosts = !attach && !stored_definition;

    /// The collection of this definition, checked before the disk is created. The collections of a disk that is reused
    /// or wrapped are checked below: their creator, which looks them up, does not run again.
    const auto cache_name = getCacheNameOfDisk(*config, "");
    if (!cache_name.empty())
        NamedCollectionFactory::checkAccess(cache_name, context);

    /// A wrapper disk (`cache`, `encrypted`) may refer to the disk it wraps by name, see `Context::getOrCreateCustomDisk`.
    const auto wrapped_disk_name = config->getString("disk", "");

    /// The same checks as in `registerDiskObjectStorage` for the object storage of the disk created below.
    const bool run_local_paths_check = !existing_definition;
    const auto remote_host_filter_check = existing_definition ? RemoteHostFilterCheck::Warn : RemoteHostFilterCheck::Enforce;
    auto find_overlapping_disks = [&](const std::vector<std::pair<String, DiskPtr>> & disks)
    {
        return DiskSelector::findDisksOverlappingNewDisk(
            disk_name, *config, /* config_prefix */"", context, run_local_paths_check, remote_host_filter_check, disks);
    };

    /// The registrations in `nested_registrations` that are not taken over are destroyed when this function
    /// returns, without any lock held. They are the registrations of the disks the first form names: if another
    /// form is chosen, its disk exists already, and its registration owns the registrations of its own nested disks.
    auto get_or_create_disk = [&]() -> std::pair<DiskPtr, CustomDiskRegistrationPtr>
    {
        if (reused_disk)
            return {reused_disk, reused_registration};
        chassert(chosen == 0);
        return context->getOrCreateCustomDisk(disk_name, disk_settings_hash, [&](const DisksMap & disks_map) -> DiskPtr {
            /// A wrapper (`encrypted`, `cache`) names a disk another session may have created with the opt-in. It is looked up
            /// in the map the wrapper is created from, so that it cannot be registered in between.
            const auto wrapped = disks_map.find(wrapped_disk_name);
            const bool wraps_server_credentials = wrapped != disks_map.end() && wrapped->second->customDiskUsesServerCredentials();
            NameSet named_collections;
            if (!cache_name.empty())
                named_collections.insert(cache_name);
            if (wrapped != disks_map.end())
            {
                for (const auto & name : wrapped->second->getCustomDiskNamedCollections())
                {
                    NamedCollectionFactory::checkAccess(name, context);
                    named_collections.insert(name);
                }
            }
            if (wraps_server_credentials && restricted)
                throw Exception(
                    ErrorCodes::ACCESS_DENIED,
                    "A dynamic disk created from user SQL may not wrap the disk `{}`, which uses the server's own credentials."
#if !CLICKHOUSE_CLOUD
                    " Enable the setting `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
                    , wrapped->first);

            /// A wrapper takes the disk it names from the map, so no object storage is built (and checked) for it.
            /// Checked before the wrapper is built: `cache` starts the wrapped disk, which writes to it.
            if (check_remote_hosts && wrapped != disks_map.end())
            {
                checkCustomDiskRemoteHosts(wrapped->second, context);
                checkBackendsSourceAccess(wrapped->second, context);
            }

            auto result = DiskFactory::instance().create(
                disk_name, *config, /* config_path */"", context, disks_map, /* attach */existing_definition, /* custom_disk */true);
            /// Mark that disk can be used without storage policy.
            result->markDiskAsCustom(disk_settings_hash, uses_server_credentials || wraps_server_credentials, std::move(named_collections));
            /// Before the disk is registered: a rejected disk must not occupy its name.
            if (check_remote_hosts)
                checkCustomDiskRemoteHosts(result, context);
            return result;
        }, nested_registrations, wrapped_disk_name, find_overlapping_disks);
    };
    auto [disk, registration] = get_or_create_disk();

    if (attach && registration)
        context->rememberCustomDiskLoadedFromExistingMetadata(disk_settings_hash);

    if (!disk->isCustomDisk())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Disk `{}` already exists and is described by the config."
            " It is impossible to redefine it.",
            disk_name);

    if (disk->getCustomDiskSettings() != disk_settings_hash)
    {
        if (!attach)
            throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The disk `{}` is already configured as a custom disk in another table. It can't be redefined with different settings.",
                    disk_name);

        /// An existing definition is not rejected on attach, so that the server can start. But the disk with
        /// this name was created from another definition, e.g. by a table created while this one was detached.
        bool only_name = disk_settings_keys.size() == 1 && disk_settings_keys.front() == "name";
        if (!only_name)
            LOG_WARNING(getLogger("DiskFromAST"),
                "The custom disk `{}` is attached with a definition that differs from the one the disk was created with, "
                "the existing disk is used",
                disk_name);
    }

    /// The disk may have been created by a session with the opt-in, e.g. as a wrapper of a disk with server credentials
    /// (which is checked only when the wrapper is created), or from a configuration that resolved differently then
    /// (the section of an `include` changed since), so the check of this session's definition does not cover it.
    if (restricted && disk->customDiskUsesServerCredentials())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "The disk `{}` uses the server's own credentials, which a dynamic disk created from user SQL may not use."
#if !CLICKHOUSE_CLOUD
            " Enable the setting `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
            , disk_name);

    /// A reused disk was checked against an older `remote_url_allow_hosts` or only warned about on load, so check the
    /// disks it holds, not those its definition names now. For a disk created just now this repeats the check above.
    if (check_remote_hosts)
        checkCustomDiskRemoteHosts(disk, context);

    for (const auto & name : disk->getCustomDiskNamedCollections())
        NamedCollectionFactory::checkAccess(name, context);

    if (registration)
        context->rememberCustomDiskBuilt(disk_settings_hash);

    return {std::move(matches), std::move(registration)};
}

template <typename Matcher>
static void visitBottomUp(ASTPtr & ast, typename Matcher::Data & data)
{
    checkStackSize();
    for (auto & child : ast->children)
        visitBottomUp<Matcher>(child, data);
    Matcher::visit(ast, data);
}


static ASTs & getDiskFunctionArguments(const ASTPtr & ast)
{
    return assert_cast<ASTExpressionList &>(*ast->as<ASTFunction &>().arguments).children;
}

static ASTPtr makeCredentialsMarker(const std::string & marker)
{
    return makeASTFunction("equals", make_intrusive<ASTIdentifier>(marker), make_intrusive<ASTLiteral>(static_cast<UInt64>(1)));
}


/// Whether a disk definition uses `include`.
static bool usesInclude(const ASTs & args)
{
    return std::ranges::any_of(args, [](const ASTPtr & arg)
    {
        const auto * eq = arg->as<ASTFunction>();
        if (!eq || eq->name != "equals" || !eq->arguments || eq->arguments->children.size() < 2)
            return false;
        const auto * key = eq->arguments->children[0]->as<ASTIdentifier>();
        return key && key->name() == "include";
    });
}

/// How a form of a disk definition stored by an older version differs from the current one.
struct CredentialsMarkersChange
{
    std::set<std::string> drop;
    bool add_s3 = false;
    bool add_azure = false;
};

static void applyCredentialsMarkersChange(ASTs & args, const CredentialsMarkersChange & change)
{
    args.erase(std::remove_if(args.begin(), args.end(), [&](const ASTPtr & arg) { return change.drop.contains(getCredentialsMarker(arg)); }), args.end());
    if (change.add_s3)
        args.push_back(makeCredentialsMarker(S3_SERVER_CREDENTIALS_MARKER));
    if (change.add_azure)
        args.push_back(makeCredentialsMarker(AZURE_SERVER_CREDENTIALS_MARKER));
}

struct DiskConfigurationFlattenerData
{
    ContextPtr context;
    bool attach;
    bool for_system_database;
    bool stored_definition;
};

/// A registered disk a disk function may resolve to, and the changes of credentials markers in the stored definition
/// (of the function and of the disk functions below it) that give it.
struct DiskAlternative
{
    std::string name;
    std::vector<std::pair<ASTPtr, CredentialsMarkersChange>> edits;
    bool adds_marker = false;
};

/// A disk function already replaced by the name of its disk, and the disks it may resolve to, the used one first.
/// `registration` is the registration of the used disk, which owns the registrations of the disks nested in its definition.
struct FlattenedDisk
{
    ASTPtr * literal;
    std::vector<DiskAlternative> alternatives;
    CustomDiskRegistrationPtr registration;
};

/// Replace every disk function in `flat` (bottom-up) with the name of its disk. `original` is the AST `flat` was cloned
/// from, which is stored in metadata; the caller applies the edits of the alternative it uses to it. Returns the disk
/// functions directly in `flat`, or `flat` itself if it is one.
static std::vector<FlattenedDisk> flattenDiskConfiguration(ASTPtr & flat, const ASTPtr & original, const DiskConfigurationFlattenerData & data)
{
    checkStackSize();
    std::vector<FlattenedDisk> below;
    for (size_t i = 0; i < flat->children.size(); ++i)
        std::ranges::move(flattenDiskConfiguration(flat->children[i], original->children[i], data), std::back_inserter(below));

    if (!isDiskFunction(flat))
        return below;

    const auto & args = getDiskFunctionArguments(flat);
    std::vector<CredentialsMarkersChange> changes{{}};
    if (!data.attach && !data.stored_definition)
    {
        /// Forms stored by older versions. 26.11 added the Azure marker to any definition with `include` when the session
        /// had the opt-in. Tried for any session, so that a session without the opt-in is refused instead of getting a
        /// new disk.
        if (!hasCredentialsMarker(args, AZURE_SERVER_CREDENTIALS_MARKER) && usesInclude(args))
            changes.push_back({.drop = {}, .add_azure = true});

        /// 26.7 to 26.11 added `_server_credentials_allowed` to any definition with `include` when the session had the
        /// opt-in, and 26.11 the Azure marker after it. Now it is added only when the resolved definition relies on
        /// server credentials, so the same definition of another backend has no markers.
        if (!hasCredentialsMarker(args, S3_SERVER_CREDENTIALS_MARKER) && !hasCredentialsMarker(args, AZURE_SERVER_CREDENTIALS_MARKER)
            && usesInclude(args))
        {
            changes.push_back({.drop = {}, .add_s3 = true, .add_azure = false});
            changes.push_back({.drop = {}, .add_s3 = true, .add_azure = true});
        }

        /// 26.7 to 26.10 had no Azure marker, and older versions no marker at all.
        for (std::set<std::string> drop : {std::set<std::string>{AZURE_SERVER_CREDENTIALS_MARKER},
                                           std::set<std::string>{AZURE_SERVER_CREDENTIALS_MARKER, S3_SERVER_CREDENTIALS_MARKER}})
        {
            std::erase_if(drop, [&](const std::string & marker) { return !hasCredentialsMarker(args, marker); });
            if (!drop.empty() && std::ranges::none_of(changes, [&](const auto & change) { return change.drop == drop; }))
                changes.push_back({.drop = std::move(drop), .add_azure = false});
        }
    }

    /// Every combination of the disks below (an older wrapper names the disk of the older form), the used ones first.
    std::vector<std::vector<size_t>> combinations{{}};
    for (const auto & disk : below)
    {
        std::vector<std::vector<size_t>> extended;
        for (size_t alternative = 0; alternative < disk.alternatives.size(); ++alternative)
        {
            for (const auto & combination : combinations)
            {
                extended.push_back(combination);
                extended.back().push_back(alternative);
            }
        }
        combinations = std::move(extended);
    }

    auto set_disks_below = [&](const std::vector<size_t> & combination)
    {
        for (size_t i = 0; i < below.size(); ++i)
            *below[i].literal = make_intrusive<ASTLiteral>(below[i].alternatives[combination[i]].name);
    };

    std::vector<std::string> serializations;
    std::vector<bool> adds_marker;
    std::vector<DiskAlternative> forms;
    for (const auto & combination : combinations)
    {
        set_disks_below(combination);
        for (const auto & change : changes)
        {
            auto candidate = flat->clone();
            applyCredentialsMarkersChange(getDiskFunctionArguments(candidate), change);
            serializations.push_back(candidate->formatWithSecretsOneLine());

            DiskAlternative form{.name = {}, .edits = {}, .adds_marker = change.add_s3 || change.add_azure};
            if (!change.drop.empty() || change.add_s3 || change.add_azure)
                form.edits.emplace_back(original, change);
            for (size_t i = 0; i < below.size(); ++i)
            {
                const auto & alternative = below[i].alternatives[combination[i]];
                std::ranges::copy(alternative.edits, std::back_inserter(form.edits));
                form.adds_marker |= alternative.adds_marker;
            }
            forms.push_back(std::move(form));
            adds_marker.push_back(forms.back().adds_marker);
        }
    }
    /// The disk is created, if it is, from the disks used below.
    set_disks_below(combinations.front());

    CustomDiskRegistrations nested_registrations;
    for (auto & disk : below)
    {
        if (disk.registration)
            nested_registrations.push_back(std::move(disk.registration));
    }

    auto [matches, registration] = getOrCreateCustomDisk(
        args, serializations, adds_marker, data.context, data.attach, data.for_system_database, data.stored_definition,
        std::move(nested_registrations));

    std::vector<DiskAlternative> alternatives;
    for (const auto & [index, name] : matches)
    {
        alternatives.push_back(std::move(forms[index]));
        alternatives.back().name = name;
    }
    flat = make_intrusive<ASTLiteral>(alternatives.front().name);
    return {FlattenedDisk{.literal = &flat, .alternatives = std::move(alternatives), .registration = std::move(registration)}};
}

/// Persist the credential opt-in into the stored disk definition. For each leaf dynamic disk that resolves
/// server-managed credentials and is currently allowed (the session opted in), add a `_server_credentials_allowed`
/// marker, so on reload the disk is not re-restricted (the marker is honored only when loading from metadata).
/// Operates on the original AST (not the flattening clone), so the marker reaches the stored metadata.
///
/// The decision is confirmed against the *resolved* configuration, not just the AST. The AST-level answer is
/// deliberately conservative -- an `include` is treated as potentially S3/GCS, and a disk as S3/GCS if either its
/// `type` or its `object_storage_type` says so -- which is what refusing a create needs, but it would grant a
/// durable exemption to a disk whose backend is neither. Retargeting that server-side include at `s3`/`gcs` later
/// would then inherit an authorization the new backend never earned. So the marker is written only when the
/// configuration the disk factory will actually build really does rely on server-managed credentials.
class ServerCredentialMarkerInjector
{
public:
    struct Data
    {
        ContextPtr context;
        bool for_system_database;
    };

    static void visit(ASTPtr & ast, Data & data)
    {
        if (!isDiskFunction(ast))
            return;

        auto * function = ast->as<ASTFunction>();
        auto * args_expr = function->arguments ? function->arguments->as<ASTExpressionList>() : nullptr;
        if (!args_expr)
            return;
        auto & args = args_expr->children;

        /// Strip any marker the user put in the definition. This runs only on a fresh create (not on metadata
        /// load), so a server-written marker in stored metadata is never stripped. As a result a persisted
        /// marker is only ever one this injector wrote below for a disk that actually needed server credentials
        /// while the session had the opt-in -- a user cannot pre-seed it to bypass the restriction on reload.
        applyCredentialsMarkersChange(args, {.drop = {S3_SERVER_CREDENTIALS_MARKER, AZURE_SERVER_CREDENTIALS_MARKER}, .add_azure = false});

        /// A wrapper disk (a nested `disk = disk(...)`) is not itself an S3 disk; the marker belongs on the
        /// inner leaf S3 disk, which the visitor reaches separately. (Markers were already stripped above.)
        for (const auto & arg : args)
        {
            const auto * eq = arg->as<ASTFunction>();
            if (eq && eq->name == "equals" && eq->arguments && eq->arguments->children.size() == 2
                && isDiskFunction(eq->arguments->children[1]))
                return;
        }

        DynamicS3DiskCredentialInfo info;
        auto xml_document = getDiskConfigurationFromASTImpl(
            args, data.context, /* is_loading_from_existing_metadata */ false, &info, data.for_system_database);
        auto config = resolveDiskConfiguration(xml_document, data.context, /* attach */ false, info.has_include);
        if (info.may_persist_server_credentials_allowance && resolvedDiskConfigReliesOnServerCredentials(*config, info))
            args.push_back(makeCredentialsMarker(S3_SERVER_CREDENTIALS_MARKER));

        /// Decided on the resolved definition, so the marker is added exactly when a session without the opt-in would be
        /// refused the disk. Otherwise the same definition would get a different name depending on the session setting.
        if (!data.context->shouldRestrictUserQueryS3Credentials()
            && azureDiskUsesServerIdentity(*config))
            args.push_back(makeCredentialsMarker(AZURE_SERVER_CREDENTIALS_MARKER));
    }
};


CustomDiskFromAST DiskFromAST::createCustomDisk(
    const ASTPtr & disk_function_ast, ContextPtr context, bool attach, bool for_system_database, bool stored_definition)
{
    if (!isDiskFunction(disk_function_ast))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a disk function");

    /// On a fresh create, persist the credential opt-in into the definition (a `_server_credentials_allowed`
    /// marker) so the disk keeps working across restart. This must happen BEFORE flattening, because the custom
    /// disk's name is a hash of its definition: the marker has to be part of that definition so the disk
    /// resolves to the same name (and storage path) when reloaded from metadata. The marker itself is an unknown
    /// key to the disk factory and is ignored when building the client.
    if (!attach && !stored_definition)
    {
        ASTPtr to_mark = disk_function_ast;
        ServerCredentialMarkerInjector::Data inject_data{context, for_system_database};
        visitBottomUp<ServerCredentialMarkerInjector>(to_mark, inject_data);
    }

    auto ast = disk_function_ast->clone();
    auto disks = flattenDiskConfiguration(ast, disk_function_ast, {context, attach, for_system_database, stored_definition});
    for (const auto & [disk_function, change] : disks.front().alternatives.front().edits)
        applyCredentialsMarkersChange(getDiskFunctionArguments(disk_function), change);

    /// The outermost function is the only disk function left at the top level. Its registration is `nullptr` when the
    /// name belongs to a disk from the configuration, which the caller reports as an error.
    chassert(disks.size() == 1);
    CustomDiskRegistrationPtr registration = std::move(disks.front().registration);

    return {assert_cast<const ASTLiteral &>(*ast).value.safeGet<String>(), std::move(registration)};
}

DiskFromAST::CustomDiskNames DiskFromAST::resolveCustomDiskNames(const ASTPtr & disk_function_ast, ContextPtr context)
{
    if (!isDiskFunction(disk_function_ast))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected a disk function");

    /// Only the arguments that give the names are resolved, so that the restrictions on the other arguments
    /// (credentials and so on) are applied once, when the disk is created. An `include` can supply `name` and `disk`
    /// as well, so it is resolved too. The configuration is built as `getDiskConfigurationFromASTImpl` builds it, in the
    /// order of the arguments, because the first occurrence of a key counts. `getDiskConfigurationFromASTImpl` itself is
    /// not used: given only these arguments, it would treat a disk with an `include` as one that may use the server's
    /// credentials.
    const auto & function = disk_function_ast->as<const ASTFunction &>();
    Poco::AutoPtr<Poco::XML::Document> xml_document(new Poco::XML::Document());
    Poco::AutoPtr<Poco::XML::Element> root(xml_document->createElement("disk"));
    xml_document->appendChild(root);
    bool has_name_arguments = false;
    bool has_include = false;
    if (function.arguments)
    {
        for (const auto & argument : function.arguments->children)
        {
            const auto * equals = argument->as<ASTFunction>();
            if (!equals || equals->name != "equals" || !equals->arguments || equals->arguments->children.size() < 2)
                continue;
            const auto * key = equals->arguments->children[0]->as<ASTIdentifier>();
            if (!key || (key->name() != "name" && key->name() != "disk" && key->name() != "include"))
                continue;

            const auto value = getDiskFunctionArgumentValue(equals->arguments->children[1]);
            Poco::XML::XMLString value_str(value.data(), value.size());
            Poco::AutoPtr<Poco::XML::Element> key_element(xml_document->createElement(Poco::XML::toXMLString(key->name())));
            root->appendChild(key_element);
            has_name_arguments = true;
            if (key->name() == "include")
            {
                has_include = true;
                key_element->setAttribute("incl", value_str);
            }
            else
            {
                Poco::AutoPtr<Poco::XML::Text> value_element(xml_document->createTextNode(value_str));
                key_element->appendChild(value_element);
            }
        }
    }

    CustomDiskNames result;
    bool has_name = false;
    if (has_name_arguments)
    {
        auto config = resolveDiskConfiguration(xml_document, context, /* attach */ true, has_include);
        has_name = config->has("name");
        if (has_name)
            result.name = config->getString("name");
        result.wrapped_disk_name = config->getString("disk", "");
    }

    if (!has_name)
        result.name = getGeneratedDiskName(disk_function_ast->formatWithSecretsOneLine());

    return result;
}

std::string DiskFromAST::getGeneratedDiskName(const std::string & serialization)
{
    /// We need a unique name for a created custom disk, but it needs to be the same
    /// after table is reattached or server is restarted, so take a hash of the disk
    /// configuration serialized ast as a disk name suffix.
    return DiskSelector::TMP_INTERNAL_DISK_PREFIX + toString(sipHash128(serialization.data(), serialization.size()));
}

void DiskFromAST::ensureDiskIsAllowed(const DiskPtr & disk, ContextPtr context, bool check_remote_hosts)
{
    /// A custom disk can be named by another session than the one that created it, through its storage policy.
    for (const auto & name : disk->getCustomDiskNamedCollections())
        NamedCollectionFactory::checkAccess(name, context);

    /// A custom disk can be named by another session than the one that created it.
    if (disk->customDiskUsesServerCredentials() && context->shouldRestrictUserQueryS3Credentials())
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "The disk `{}` uses the server's own credentials, which may not be used from user SQL."
#if !CLICKHOUSE_CLOUD
            " Enable the setting `s3_allow_server_credentials_in_user_queries` to allow it."
#endif
            , disk->getName());

    if (check_remote_hosts)
        checkCustomDiskRemoteHosts(disk, context);
}

void DiskFromAST::ensureStoragePolicyIsAllowed(const std::string & storage_policy_name, ContextPtr context, bool check_remote_hosts)
{
    /// `__<disk>` is the policy a table on a disk gets, so it names a custom disk as well.
    if (const auto storage_policy = context->tryGetStoragePolicy(storage_policy_name))
    {
        for (const auto & disk : storage_policy->getDisks())
            ensureDiskIsAllowed(disk, context, check_remote_hosts);
    }
}

void DiskFromAST::ensureDiskIsNotCustom(const std::string & disk_name, ContextPtr context)
{
    auto disk = context->getDisk(disk_name);

    if (disk->isCustomDisk())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Disk name `{}` is a custom disk that is used in other table. "
            "That disk could not be used by a reference by other tables. The custom disk should be fully specified with a disk function.",
            disk_name);
}

void DiskFromAST::ensureDiskIsNotInline(const Field & value)
{
    CustomType custom;
    if (value.tryGet<CustomType>(custom) && 0 == strcmp(custom.getTypeName(), "AST")
        && isDiskFunction(dynamic_cast<const FieldFromASTImpl &>(custom.getImpl()).ast))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "An inline disk definition in the `disk` setting is supported only by the MergeTree family table engines "
            "and the Atomic and Ordinary database engines, use a disk name instead");
}

namespace
{

std::optional<AccessTypeObjects::Source> getSourceOfObjectStorage(ObjectStorageType type)
{
    switch (type)
    {
        case ObjectStorageType::S3:
            return AccessTypeObjects::Source::S3;
        case ObjectStorageType::Azure:
            return AccessTypeObjects::Source::AZURE;
        case ObjectStorageType::HDFS:
            return AccessTypeObjects::Source::HDFS;
        case ObjectStorageType::Web:
            return AccessTypeObjects::Source::URL;
        /// As for the `GCS` table engine, which is granted by the `S3` source.
        case ObjectStorageType::GCS:
            return AccessTypeObjects::Source::S3;
        case ObjectStorageType::SFTP:
            return AccessTypeObjects::Source::SFTP;
        case ObjectStorageType::None:
        case ObjectStorageType::Local:
        case ObjectStorageType::Max:
            break;
    }
    return std::nullopt;
}

}

void DiskFromAST::checkObjectStorageSourceAccess(ObjectStorageType type, const ContextPtr & context)
{
    if (const auto source = getSourceOfObjectStorage(type))
        context->checkAccess(AccessType::READ | AccessType::WRITE, AccessTypeObjects::toStringSource(*source));
}

void DiskFromAST::checkDiskSourceAccess(const DiskPtr & disk, ContextPtr context)
{
    if (disk->isCustomDisk())
        checkBackendsSourceAccess(disk, context);
}

/// Whether `name` is a custom disk, or a policy with one (`__<disk>`). A name not found here can be found on the host that
/// builds the table, or by the time it does.
static bool namesCustomDisk(const String & name, bool is_policy, const ContextPtr & context)
{
    if (is_policy)
    {
        const auto storage_policy = context->tryGetStoragePolicy(name);
        return !storage_policy
            || std::ranges::any_of(storage_policy->getDisks(), [](const DiskPtr & disk) { return disk->isCustomDisk(); });
    }
    const auto disks = context->getDisksMap();
    const auto disk = disks.find(name);
    return disk == disks.end() || disk->second->isCustomDisk();
}

bool DiskFromAST::usesCustomDisk(const ASTPtr & ast, const ContextPtr & context)
{
    checkStackSize();
    if (!ast)
        return false;

    if (const auto * set_query = ast->as<ASTSetQuery>())
    {
        for (const auto & change : set_query->changes)
        {
            if (change.name != "disk" && change.name != "storage_policy")
                continue;
            if (change.value.getType() == Field::Types::String
                    ? namesCustomDisk(change.value.safeGet<String>(), /* is_policy */ change.name == "storage_policy", context)
                    : change.name == "disk")
                return true;
        }
    }

    /// The fifth argument of `Distributed` is a policy, which can also be given by a constant expression.
    if (const auto * storage = ast->as<ASTStorage>(); storage && storage->engine && storage->engine->name == "Distributed"
        && storage->engine->arguments && storage->engine->arguments->children.size() >= 5)
    {
        const auto & argument = storage->engine->arguments->children[4];
        String name;
        if (const auto * literal = argument->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
            name = literal->value.safeGet<String>();
        else if (const auto * identifier = argument->as<ASTIdentifier>())
            name = identifier->name();
        else
            return true;
        if (namesCustomDisk(name, /* is_policy */ true, context))
            return true;
    }

    return std::ranges::any_of(ast->children, [&](const ASTPtr & child) { return usesCustomDisk(child, context); });
}

}
