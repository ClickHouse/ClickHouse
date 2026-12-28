#include <gtest/gtest.h>

#include <Access/AccessChangesNotifier.h>
#include <Access/AccessEntityIO.h>
#include <Access/DiskAccessStorage.h>
#include <Access/User.h>
#include <Core/UUID.h>
#include <IO/WriteHelpers.h>

#include <Poco/TemporaryFile.h>

#include <chrono>
#include <filesystem>
#include <fstream>


using namespace DB;

namespace
{

void writeEntityToFile(const std::filesystem::path & file_path, const IAccessEntity & entity)
{
    std::ofstream out(file_path);
    out << serializeAccessEntity(entity);
}

void writeNeedRebuildMarker(const String & directory)
{
    std::ofstream{directory + "need_rebuild_lists.mark"};
}

std::shared_ptr<User> makeUser(const String & name)
{
    auto user = std::make_shared<User>();
    user->setName(name);
    return user;
}

}

namespace DB::ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int SYNTAX_ERROR;
}

TEST(AccessEntityIO, RejectsExplicitFunctionGrantsWhenDisabled)
{
    for (const char * definition : {
             "ATTACH ROLE r; ATTACH GRANT FUNCTION ON hex TO r;",
             "ATTACH USER u; ATTACH REVOKE FUNCTION ON * FROM u;",
             "ATTACH USER u IDENTIFIED WITH plaintext_password BY 'p' GRANTS (FUNCTION ON hex);"})
    {
        SCOPED_TRACE(definition);
        try
        {
            deserializeAccessEntity(definition);
            ADD_FAILURE() << "Expected SUPPORT_IS_DISABLED";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED);
        }
    }

    EXPECT_NO_THROW(deserializeAccessEntity("ATTACH ROLE r; ATTACH GRANT ALL ON *.* TO r;"));
}

TEST(AccessEntityIO, RejectsFunctionGrantFilters)
{
    for (const char * definition : {
             "ATTACH ROLE r; ATTACH GRANT FUNCTION ON hex('.*') TO r;",
             "ATTACH USER u; ATTACH REVOKE EXECUTE FUNCTION ON hex('') FROM u;"})
    {
        SCOPED_TRACE(definition);
        try
        {
            deserializeAccessEntity(definition);
            ADD_FAILURE() << "Expected SYNTAX_ERROR";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::SYNTAX_ERROR);
        }
    }
}

TEST(AccessEntityIO, DistinguishExplicitFunctionGrantAfterGlobalRevoke)
{
    AccessRights rights;
    rights.grantWithGrantOption(AccessType::ALL);
    rights.revoke(AccessType::SELECT);

    /// Use the same mask as storage when explicit `FUNCTION` grants are enabled.
    const auto implicit_grants = rights.getElements(AccessFlags::allFlags());
    ASSERT_EQ(implicit_grants.size(), 2);
    EXPECT_EQ(implicit_grants.front().access_flags, AccessType::ALL);
    EXPECT_TRUE(implicit_grants.front().grant_option);
    EXPECT_EQ(AccessRights(implicit_grants), rights);

    rights.revoke(AccessType::FUNCTION);
    rights.grantWithGrantOption(AccessType::FUNCTION);
    const auto explicit_grants = rights.getElements(AccessFlags::allFlags());
    bool found_function = false;
    for (const auto & element : explicit_grants)
    {
        EXPECT_NE(element.access_flags, AccessType::ALL);
        if (element.access_flags == AccessType::FUNCTION)
        {
            found_function = true;
            EXPECT_TRUE(element.anyParameter());
            EXPECT_TRUE(element.grant_option);
        }
    }
    EXPECT_TRUE(found_function);
}

TEST(AccessEntityIO, RoundTripImplicitFunctionGrant)
{
    for (const char * grants : {
             "ATTACH GRANT ALL ON *.* TO r; ATTACH REVOKE SELECT ON db.t FROM r;",
             "ATTACH GRANT ALL ON *.* TO r; ATTACH GRANT INSERT ON *.* TO r WITH GRANT OPTION; "
             "ATTACH REVOKE SELECT ON *.* FROM r; ATTACH GRANT SELECT ON db.t TO r;",
             "ATTACH GRANT ALL ON *.* TO r WITH GRANT OPTION; ATTACH REVOKE GRANT OPTION FOR SELECT ON *.* FROM r; "
             "ATTACH REVOKE INSERT ON db.t FROM r;"})
    {
        SCOPED_TRACE(grants);
        auto role = deserializeAccessEntity(String{"ATTACH ROLE r; "} + grants);
        auto stored = serializeAccessEntity(*role);
        SCOPED_TRACE(stored);

        EXPECT_NE(stored.find("GRANT ALL ON *.*"), String::npos);
        EXPECT_EQ(stored.find("FUNCTION ON"), String::npos);
        EXPECT_EQ(*role, *deserializeAccessEntity(stored));
    }
}

TEST(AccessEntityIO, RejectsQueryParameters)
{
    EXPECT_THROW(deserializeAccessEntity("ATTACH ROLE {r:Identifier};"), Exception);
    EXPECT_THROW(deserializeAccessEntity("ATTACH USER {u:Identifier};"), Exception);
    EXPECT_THROW(deserializeAccessEntity("ATTACH USER u1 IDENTIFIED WITH plaintext_password BY {pw:String};"), Exception);
    EXPECT_THROW(deserializeAccessEntity("ATTACH USER u1 VALID UNTIL {ts:String};"), Exception);
    EXPECT_THROW(deserializeAccessEntity("ATTACH USER u1 DEFAULT ROLE {r:Identifier};"), Exception);
    EXPECT_THROW(deserializeAccessEntity("ATTACH ROLE r1; ATTACH GRANT SELECT ON *.* TO {g:Identifier};"), Exception);
}

TEST(DiskAccessStorageRecovery, RebuildRemovesTempFiles)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    String dir = temp_dir.path() + "/";

    auto stranded_tmp = std::filesystem::path(dir) / (toString(UUIDHelpers::generateV4()) + ".tmp");
    std::ofstream{stranded_tmp} << "text";

    writeNeedRebuildMarker(dir);

    AccessChangesNotifier notifier;
    DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);

    EXPECT_FALSE(std::filesystem::exists(stranded_tmp));
}

TEST(DiskAccessStorageRecovery, RebuildRemovesOlderDuplicates)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    String dir = temp_dir.path() + "/";

    auto user_a = std::make_shared<User>();
    user_a->setName("alice");
    UUID id_a = UUIDHelpers::generateV4();
    auto path_a = std::filesystem::path(dir) / (toString(id_a) + ".sql");
    writeEntityToFile(path_a, *user_a);

    auto user_b = std::make_shared<User>();
    user_b->setName("alice");
    UUID id_b = UUIDHelpers::generateV4();
    auto path_b = std::filesystem::path(dir) / (toString(id_b) + ".sql");
    writeEntityToFile(path_b, *user_b);

    /// Make `path_a` older than `path_b` so the deduplication logic keeps `id_b` and remove `id_a`.
    auto now = std::filesystem::file_time_type::clock::now();
    std::filesystem::last_write_time(path_a, now - std::chrono::seconds(10));
    std::filesystem::last_write_time(path_b, now);

    writeNeedRebuildMarker(dir);

    AccessChangesNotifier notifier;
    DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);

    EXPECT_FALSE(std::filesystem::exists(path_a));
    EXPECT_TRUE(std::filesystem::exists(path_b));

    auto resolved = storage.find<User>("alice");
    ASSERT_TRUE(resolved.has_value());
    EXPECT_EQ(*resolved, id_b);
}

TEST(DiskAccessStorageRecovery, KeepsUserCreatedAfterReloadOnCrash)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    String dir = temp_dir.path() + "/";
    Poco::TemporaryFile crashed_dir; /// Only the path; `std::filesystem::copy` creates the directory.

    AccessChangesNotifier notifier;
    {
        DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
        storage.insert(makeUser("alice")); /// Starts the lists-writing thread, which waits a minute.
        storage.reload(IAccessStorage::ReloadMode::ALL); /// Writes the lists and removes need_rebuild_lists.mark.
        storage.insert(makeUser("bob"));
        std::filesystem::copy(dir, crashed_dir.path(), std::filesystem::copy_options::recursive);
    }

    DiskAccessStorage restarted("test_disk", crashed_dir.path() + "/", notifier, /*readonly_=*/false, /*allow_backup_=*/false);
    EXPECT_TRUE(restarted.find<User>("alice").has_value());
    EXPECT_TRUE(restarted.find<User>("bob").has_value());
}

TEST(DiskAccessStorageRecovery, KeepsUserCreatedAfterFailedListWrite)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    String dir = temp_dir.path() + "/";
    const std::filesystem::path users_list = dir + "users.list";
    const std::filesystem::path saved_users_list = dir + "users.list.saved";

    AccessChangesNotifier notifier;
    {
        DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
        std::filesystem::rename(users_list, saved_users_list);
        std::filesystem::create_directory(users_list);
        storage.reload(IAccessStorage::ReloadMode::ALL); /// Fails to write `users.list`.
        storage.insert(makeUser("bob"));
    }
    std::filesystem::remove(users_list);
    std::filesystem::rename(saved_users_list, users_list);

    DiskAccessStorage restarted("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
    EXPECT_TRUE(restarted.find<User>("bob").has_value());
}

TEST(DiskAccessStorageRecovery, KeepsReloadedUserAfterFailedListWrite)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    String dir = temp_dir.path() + "/";
    const std::filesystem::path users_list = dir + "users.list";
    const std::filesystem::path saved_users_list = dir + "users.list.saved";

    AccessChangesNotifier notifier;
    {
        DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
        writeEntityToFile(std::filesystem::path(dir) / (toString(UUIDHelpers::generateV4()) + ".sql"), *makeUser("carol"));
        std::filesystem::rename(users_list, saved_users_list);
        std::filesystem::create_directory(users_list);
        storage.reload(IAccessStorage::ReloadMode::ALL); /// Loads `carol`, fails to write `users.list`.
        EXPECT_TRUE(storage.find<User>("carol").has_value());
    }
    std::filesystem::remove(users_list);
    std::filesystem::rename(saved_users_list, users_list);

    DiskAccessStorage restarted("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
    EXPECT_TRUE(restarted.find<User>("carol").has_value());
}

TEST(DiskAccessStorageRecovery, KeepsUserWhenMarkCannotBeCreated)
{
    Poco::TemporaryFile temp_dir;
    temp_dir.createDirectories();
    String dir = temp_dir.path() + "/";
    UUID id = UUIDHelpers::generateV4();
    auto path = std::filesystem::path(dir) / (toString(id) + ".sql");
    writeEntityToFile(path, *makeUser("alice"));

    AccessChangesNotifier notifier;
    DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
    std::filesystem::create_directory(dir + "need_rebuild_lists.mark"); /// The mark cannot be created as a file.

    EXPECT_THROW(storage.remove(id), Exception);
    EXPECT_TRUE(storage.find<User>("alice").has_value());
    EXPECT_TRUE(std::filesystem::exists(path));

    EXPECT_NO_THROW(storage.reload(IAccessStorage::ReloadMode::ALL));
    EXPECT_TRUE(storage.find<User>("alice").has_value());
}

TEST(DiskAccessStorageShutdown, DoesNotWaitOutTheListsWritingTimeout)
{
    AccessChangesNotifier notifier;

    /// Shutting down right after the insert races the request to stop the background lists-writing
    /// thread against that thread starting to wait for it, and neither order is guaranteed, hence
    /// the repetition. Writing the lists takes milliseconds, while the batching timeout is a minute.
    for (size_t iteration = 0; iteration != 20; ++iteration)
    {
        Poco::TemporaryFile temp_dir;
        temp_dir.createDirectories();
        String dir = temp_dir.path() + "/";

        DiskAccessStorage storage("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
        storage.insert(makeUser("alice"));

        auto started = std::chrono::steady_clock::now();
        storage.shutdown();
        auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();

        ASSERT_LT(elapsed_ms, 20000) << "shutdown() took " << elapsed_ms << " ms on iteration " << iteration;

        /// With the marker absent the reopened storage reads the `.list` files instead of rebuilding
        /// from the `<id>.sql` files, so it resolves `alice` only if `users.list` really names her.
        EXPECT_FALSE(std::filesystem::exists(std::filesystem::path(dir) / "need_rebuild_lists.mark"));
        DiskAccessStorage reopened("test_disk", dir, notifier, /*readonly_=*/false, /*allow_backup_=*/false);
        ASSERT_TRUE(reopened.find<User>("alice").has_value()) << "iteration " << iteration;
    }
}
