#include <gtest/gtest.h>
#include <Access/AccessRights.h>
#include <Access/AccessRights.cpp>  // NOLINT(bugprone-suspicious-include)
#include <Access/Common/AccessRightsElement.h>
#include <Access/Common/AccessType.h>
#include <IO/WriteBufferFromString.h>

using namespace DB;

TEST(AccessRights, Radix)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "team");
    root.grant(AccessType::SELECT, "toast");
    root.grant(AccessType::SELECT, "toaster");
    root.grant(AccessType::INSERT, "toaster", "bread");
    root.grant(AccessType::ALTER_ADD_COLUMN, "toaster", "bread", "jam");

    root.grantWildcard(AccessType::CREATE_TABLE, "t");

    WriteBufferFromOwnString out;
    root.dumpTree(out);

    ASSERT_EQ(out.str(),
              "Tree():  level=GLOBAL_LEVEL, name=NULL, flags=USAGE, min_flags=USAGE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=false, num_children=1\n"
              "Tree(): - level=DATABASE_LEVEL, name=t, flags=CREATE TABLE, min_flags=CREATE TABLE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=true, num_children=2\n"
              "Tree(): -- level=DATABASE_LEVEL, name=eam, flags=CREATE TABLE, min_flags=CREATE TABLE, max_flags=SELECT, CREATE TABLE, wildcard_grant=false, num_children=1\n"
              "Tree(): --- level=DATABASE_LEVEL, name=NULL, flags=SELECT, CREATE TABLE, min_flags=SELECT, CREATE TABLE, max_flags=SELECT, CREATE TABLE, wildcard_grant=false, num_children=0\n"
              "Tree(): -- level=DATABASE_LEVEL, name=oast, flags=CREATE TABLE, min_flags=CREATE TABLE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=false, num_children=2\n"
              "Tree(): --- level=DATABASE_LEVEL, name=NULL, flags=SELECT, CREATE TABLE, min_flags=SELECT, CREATE TABLE, max_flags=SELECT, CREATE TABLE, wildcard_grant=false, num_children=0\n"
              "Tree(): --- level=DATABASE_LEVEL, name=er, flags=CREATE TABLE, min_flags=CREATE TABLE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=false, num_children=1\n"
              "Tree(): ---- level=DATABASE_LEVEL, name=NULL, flags=SELECT, CREATE TABLE, min_flags=SELECT, CREATE TABLE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=false, num_children=1\n"
              "Tree(): ----- level=TABLE_LEVEL, name=bread, flags=SELECT, CREATE TABLE, min_flags=SELECT, CREATE TABLE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=false, num_children=1\n"
              "Tree(): ------ level=TABLE_LEVEL, name=NULL, flags=SELECT, INSERT, CREATE TABLE, min_flags=SELECT, INSERT, CREATE TABLE, max_flags=SELECT, INSERT, ALTER ADD COLUMN, CREATE TABLE, wildcard_grant=false, num_children=1\n"
              "Tree(): ------- level=COLUMN_LEVEL, name=jam, flags=SELECT, INSERT, min_flags=SELECT, INSERT, max_flags=SELECT, INSERT, ALTER ADD COLUMN, wildcard_grant=false, num_children=1\n"
              "Tree(): -------- level=COLUMN_LEVEL, name=NULL, flags=SELECT, INSERT, ALTER ADD COLUMN, min_flags=SELECT, INSERT, ALTER ADD COLUMN, max_flags=SELECT, INSERT, ALTER ADD COLUMN, wildcard_grant=false, num_children=0\n");
}

TEST(AccessRights, GrantWildcard)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "team");
    root.grant(AccessType::SELECT, "toast");
    root.grant(AccessType::SELECT, "toaster");
    root.grant(AccessType::INSERT, "toaster", "bread");
    root.grant(AccessType::ALTER_ADD_COLUMN, "toaster", "bread", "jam");

    root.grantWildcard(AccessType::CREATE_TABLE, "t");

    ASSERT_EQ(root.isGranted(AccessType::CREATE_TABLE, "tick"), true);
    ASSERT_EQ(root.isGranted(AccessType::CREATE_TABLE, "team"), true);
    ASSERT_EQ(root.isGranted(AccessType::CREATE_TABLE, "to"), true);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "t"), false);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "to"), false);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "team"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "toaster"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "toaster", "bread"), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_ADD_COLUMN, "toaster", "bread", "jam"), true);

    ASSERT_EQ(root.toString(), "GRANT CREATE TABLE ON t*.*, GRANT SELECT ON team.*, GRANT SELECT ON toast.*, GRANT SELECT ON toaster.*, GRANT INSERT, ALTER ADD COLUMN(jam) ON toaster.bread");

    root.revokeWildcard(AccessType::CREATE_TABLE, "t");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON team.*, GRANT SELECT ON toast.*, GRANT SELECT ON toaster.*, GRANT INSERT, ALTER ADD COLUMN(jam) ON toaster.bread");

    root.revokeWildcard(AccessType::SELECT, "t");
    ASSERT_EQ(root.toString(), "GRANT INSERT, ALTER ADD COLUMN(jam) ON toaster.bread");

    root.revokeWildcard(AccessType::ALL, "t");

    ASSERT_EQ(root.toString(), "GRANT USAGE ON *.*");

    root.grant(AccessType::SELECT);
    root.revokeWildcard(AccessType::SELECT, "test");
    root.grant(AccessType::SELECT, "tester", "foo");

    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.*, REVOKE SELECT ON test*.*, GRANT SELECT ON tester.foo");

    root.grant(AccessType::SELECT);
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.*");

    root = {};
    root.grant(AccessType::SELECT, "test");
    root.grantWildcard(AccessType::CREATE_TABLE, "test");
    ASSERT_EQ(root.toString(), "GRANT CREATE TABLE ON test*.*, GRANT SELECT ON test.*");

    root = {};
    root.grant(AccessType::SELECT, "test");
    root.grantWildcard(AccessType::SELECT, "test");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON test*.*");

    root = {};
    root.grantWildcard(AccessType::SELECT, "default", "test");
    root.grantWildcard(AccessType::SELECT, "default", "t");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON default.t*");

    root = {};
    root.grant(AccessType::SELECT, "default", "t");
    root.grantWildcard(AccessType::INSERT, "default", "t");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "default", "t"), true);
    ASSERT_EQ(root.toString(), "GRANT INSERT ON default.t*, GRANT SELECT ON default.t");

    root.revoke(AccessType::INSERT, "default", "t");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "default", "t"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "default", "test"), true);
    ASSERT_EQ(root.toString(), "GRANT INSERT ON default.t*, GRANT SELECT ON default.t, REVOKE INSERT ON default.t");

    root = {};
    root.grant(AccessType::SELECT, "default", "t");
    root.revokeWildcard(AccessType::SELECT, "default", "t", "col");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t"), false);
    ASSERT_EQ(root.isGrantedWildcard(AccessType::SELECT, "default", "t"), false);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t", "col"), false);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t", "col1"), false);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t", "co"), true);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "default", "t", "test"), true);
    ASSERT_EQ(root.toString(), "GRANT SELECT ON default.t, REVOKE SELECT(col*) ON default.t");

    root = {};
    root.grantWildcard(AccessType::ALTER_UPDATE, "prod");
    root.grant(AccessType::ALTER_UPDATE, "prod", "users");
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "prod"), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "prod", "users"), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "prod", "orders"), true);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "prod"), false);
    ASSERT_EQ(root.toString(), "GRANT ALTER UPDATE ON prod*.*");

    root.revoke(AccessType::ALTER_UPDATE, "prod", "users");
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "prod", "users"), false);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "prod", "orders"), true);
    ASSERT_EQ(root.toString(), "GRANT ALTER UPDATE ON prod*.*, REVOKE ALTER UPDATE ON prod.users");

    root.grantWildcard(AccessType::ALTER_DELETE, "prod");
    root.grant(AccessType::ALTER_DELETE, "prod", "archive");
    ASSERT_EQ(root.isGranted(AccessType::ALTER_DELETE, "prod", "archive"), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_DELETE, "prod", "current"), true);

    root.revokeWildcard(AccessType::ALTER_DELETE, "prod");
    ASSERT_EQ(root.isGranted(AccessType::ALTER_DELETE, "prod", "archive"), false);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_DELETE, "prod", "current"), false);

    ASSERT_EQ(root.toString(), "GRANT ALTER UPDATE ON prod*.*, REVOKE ALTER UPDATE ON prod.users");

    root = {};
    root.grantWildcard(AccessType::SELECT, "test");
    root.grantWildcard(AccessType::INSERT, "test");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "test"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "test"), true);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "testdata"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "testdata"), true);
    ASSERT_EQ(root.toString(), "GRANT SELECT, INSERT ON test*.*");

    root.revokeWildcard(AccessType::SELECT, "test");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "test"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "test"), true);
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "testdata"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "testdata"), true);
    ASSERT_EQ(root.isGrantedWildcard(AccessType::INSERT, "testdata"), true);
    ASSERT_EQ(root.isGrantedWildcard(AccessType::INSERT, "test"), true);
    ASSERT_EQ(root.toString(), "GRANT INSERT ON test*.*");

    root = {};
    root.grant(AccessType::SELECT, "foo");
    root.grantWildcard(AccessType::SELECT, "foo", "bar");
    ASSERT_EQ(root.isGrantedWildcard(AccessType::SELECT, "foo"), false);
    ASSERT_EQ(root.toString(), "GRANT SELECT ON foo.*");

    root = {};
    root.grantWildcard(AccessType::ALTER_UPDATE, "");
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, ""), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "anything"), true);

    root.revokeWildcard(AccessType::ALTER_UPDATE, "");
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, ""), false);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "anything"), false);

    root.grantWildcard(AccessType::CREATE_VIEW, "proj");
    ASSERT_EQ(root.isGranted(AccessType::CREATE_VIEW, "project"), true);
    ASSERT_EQ(root.isGranted(AccessType::CREATE_VIEW, "pro"), false);
    ASSERT_EQ(root.isGranted(AccessType::CREATE_VIEW, "projX"), true);

    root.revokeWildcard(AccessType::CREATE_VIEW, "proj");
    ASSERT_EQ(root.isGranted(AccessType::CREATE_VIEW, "project"), false);
    ASSERT_EQ(root.isGranted(AccessType::CREATE_VIEW, "projX"), false);

    root = {};
    root.grantWildcard(AccessType::SELECT, "db");
    root.grantWildcard(AccessType::INSERT, "db");
    root.grantWildcard(AccessType::ALTER_UPDATE, "db");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "db"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "db"), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "db"), true);

    root.revokeWildcard(AccessType::SELECT, "db");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "db"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "db"), true);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "db"), true);

    root.revokeWildcard(AccessType::INSERT, "db");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "db"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "db"), false);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "db"), true);

    root.revokeWildcard(AccessType::ALTER_UPDATE, "db");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "db"), false);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "db"), false);
    ASSERT_EQ(root.isGranted(AccessType::ALTER_UPDATE, "db"), false);

    root = {};
    root.grant(AccessType::SELECT, "db", "table");
    root.revoke(AccessType::SELECT, "db", "table", "a");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "db", "table", "a"), false);

    root = {};
    root.grant(AccessType::SHOW_NAMED_COLLECTIONS);
    root.revoke(AccessType::SHOW_NAMED_COLLECTIONS, "collection1");
    ASSERT_EQ(root.isGranted(AccessType::SHOW_NAMED_COLLECTIONS, "collection1"), false);
    ASSERT_EQ(root.isGranted(AccessType::SHOW_NAMED_COLLECTIONS, "collection2"), true);

    root = {};
    root.grant(AccessType::SHOW_NAMED_COLLECTIONS);
    root.revokeWildcard(AccessType::SHOW_NAMED_COLLECTIONS, "collection");
    ASSERT_EQ(root.isGranted(AccessType::SHOW_NAMED_COLLECTIONS, "collection1"), false);
    ASSERT_EQ(root.isGranted(AccessType::SHOW_NAMED_COLLECTIONS, "collection2"), false);
    ASSERT_EQ(root.isGranted(AccessType::SHOW_NAMED_COLLECTIONS, "foo"), true);

    root = {};
    root.grantWildcardWithGrantOption(AccessType::SELECT, "db");
    root.grant(AccessType::INSERT, "db", "table");
    ASSERT_EQ(root.isGranted(AccessType::SELECT, "db", "table"), true);
    ASSERT_EQ(root.hasGrantOption(AccessType::SELECT, "db_1", "table"), true);
    ASSERT_EQ(root.hasGrantOptionWildcard(AccessType::SELECT, "db", "table"), true);
    ASSERT_EQ(root.hasGrantOptionWildcard(AccessType::SELECT, "db"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "db", "table"), true);
    ASSERT_EQ(root.isGranted(AccessType::INSERT, "db", "other_table"), false);
    ASSERT_EQ(root.toString(), "GRANT SELECT ON db*.* WITH GRANT OPTION, GRANT INSERT ON db.`table`");
}

TEST(AccessRights, WildcardBeforeExactNameInElements)
{
    /// The elements are applied in the order of `getElements`, so `REVOKE ... ON dbx*.*` must precede `GRANT ... ON dbx.*`.
    AccessRights root;
    root.grantWildcard(AccessType::SELECT, "db");
    root.revokeWildcard(AccessType::SELECT, "dbx");
    root.grant(AccessType::SELECT, "dbx");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON db*.*, REVOKE SELECT ON dbx*.*, GRANT SELECT ON dbx.*");
    AccessRights restored{root.getElements()};
    ASSERT_TRUE(restored.isGranted(AccessType::SELECT, "dbx"));
    ASSERT_FALSE(restored.isGranted(AccessType::SELECT, "dbx1"));
    ASSERT_EQ(restored, root);

    root = {};
    root.grant(AccessType::SELECT, "db");
    root.revokeWildcard(AccessType::SELECT, "db", "t");
    root.grant(AccessType::SELECT, "db", "t");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON db.*, REVOKE SELECT ON db.t*, GRANT SELECT ON db.t");
    restored = AccessRights{root.getElements()};
    ASSERT_TRUE(restored.isGranted(AccessType::SELECT, "db", "t"));
    ASSERT_FALSE(restored.isGranted(AccessType::SELECT, "db", "t1"));
    ASSERT_EQ(restored, root);

    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.revokeWildcardGrantOption(AccessType::SELECT, "db");
    root.grantWithGrantOption(AccessType::SELECT, "db");
    ASSERT_EQ(root.toString(),
        "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE GRANT OPTION SELECT ON db*.*, GRANT SELECT ON db.* WITH GRANT OPTION");
    restored = AccessRights{root.getElements()};
    ASSERT_TRUE(restored.hasGrantOption(AccessType::SELECT, "db"));
    ASSERT_FALSE(restored.hasGrantOption(AccessType::SELECT, "db1"));
    ASSERT_EQ(restored, root);

    /// The same after a union, like the rights of two roles.
    AccessRights lhs;
    AccessRights rhs;
    lhs.grant(AccessType::SELECT);
    lhs.revokeWildcard(AccessType::SELECT, "db");
    rhs.grant(AccessType::SELECT, "db");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON *.*, REVOKE SELECT ON db*.*, GRANT SELECT ON db.*");
    ASSERT_TRUE(AccessRights{lhs.getElements()}.isGranted(AccessType::SELECT, "db"));
}

TEST(AccessRights, Union)
{
    AccessRights lhs;
    AccessRights rhs;
    lhs.grant(AccessType::CREATE_TABLE, "db1", "tb1");
    rhs.grant(AccessType::SELECT, "db2");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT CREATE TABLE ON db1.tb1, GRANT SELECT ON db2.*");

    lhs.clear();
    rhs.clear();
    rhs.grant(AccessType::SELECT, "db2");
    lhs.grant(AccessType::CREATE_TABLE, "db1", "tb1");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT CREATE TABLE ON db1.tb1, GRANT SELECT ON db2.*");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    rhs.grant(AccessType::SELECT, "db1", "tb1");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON *.*");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2"});
    rhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col2", "col3"});
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col1, col2, col3) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2"});
    rhs.grantWithGrantOption(AccessType::SELECT, "db1", "tb1", Strings{"col2", "col3"});
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col1) ON db1.tb1, GRANT SELECT(col2, col3) ON db1.tb1 WITH GRANT OPTION");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    rhs.grant(AccessType::SELECT, "db1", "tb1");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    rhs.grantWildcardWithGrantOption(AccessType::SELECT, "db1", "tb1");
    rhs.revokeWildcardGrantOption(AccessType::SELECT, "db1", "tb1", "col");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON db1.tb1* WITH GRANT OPTION, REVOKE GRANT OPTION SELECT(col*) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    rhs.grantWildcardWithGrantOption(AccessType::SELECT, "db1", "tb1", "col");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col*) ON db1.tb1 WITH GRANT OPTION, GRANT SELECT(test) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revoke(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "test", "table");
    lhs.makeUnion(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON *.*, REVOKE SELECT ON test.*, GRANT SELECT ON test.`table`");
}

TEST(AccessRights, Intersection)
{
    AccessRights lhs;
    AccessRights rhs;
    lhs.grant(AccessType::CREATE_TABLE, "db1", "tb1");
    rhs.grant(AccessType::SELECT, "db2");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT USAGE ON *.*");

    lhs.clear();
    rhs.clear();
    lhs.grant(AccessType::SELECT, "db2");
    rhs.grant(AccessType::CREATE_TABLE, "db1", "tb1");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT USAGE ON *.*");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    rhs.grant(AccessType::SELECT, "db1", "tb1");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2"});
    rhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col2", "col3"});
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col2) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2"});
    rhs.grantWithGrantOption(AccessType::SELECT, "db1", "tb1", Strings{"col2", "col3"});
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col2) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::INSERT);
    rhs.grant(AccessType::ALL, "db1");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT INSERT ON db1.*");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    rhs.grant(AccessType::SELECT, "db1", "tb1");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col1, col2, test) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    rhs.grantWildcardWithGrantOption(AccessType::SELECT, "db1", "tb1");
    rhs.revokeWildcardGrantOption(AccessType::SELECT, "db1", "tb1", "col");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col1, col2, test) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    rhs.grantWildcard(AccessType::SELECT, "db1", "tb1", "col");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col1, col2) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1", "tb1", Strings{"col1", "col2", "test"});
    lhs.grantWithGrantOption(AccessType::SELECT, "db1", "tb1", "col1");
    rhs.grantWildcard(AccessType::SELECT, "db1", "tb1", "col");
    rhs.grantWithGrantOption(AccessType::SELECT, "db1", "tb1", "col1");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT(col1) ON db1.tb1 WITH GRANT OPTION, GRANT SELECT(col2) ON db1.tb1");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "team");
    lhs.grant(AccessType::SELECT, "test");
    lhs.grant(AccessType::SELECT, "toast");
    lhs.grant(AccessType::SELECT, "toaster");
    rhs.grant(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "tear");
    rhs.grant(AccessType::SELECT, "team");
    rhs.grant(AccessType::SELECT, "tea");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON team.*, GRANT SELECT ON test.*");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "team");
    lhs.grant(AccessType::SELECT, "test");
    lhs.grantWildcard(AccessType::SELECT, "toast");
    rhs.grant(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "tear");
    rhs.grant(AccessType::SELECT, "team");
    rhs.grant(AccessType::SELECT, "tea");
    rhs.grant(AccessType::SELECT, "toaster");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON team.*, GRANT SELECT ON test.*, GRANT SELECT ON toaster.*");

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "team");
    lhs.grantWildcard(AccessType::SELECT, "toast");
    rhs.grantWildcard(AccessType::SELECT, "tea");
    rhs.grant(AccessType::SELECT, "toaster", "foo");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON team.*, GRANT SELECT ON toaster.foo");

    lhs = {};
    rhs = {};
    rhs.grantWildcard(AccessType::SELECT, "toaster");
    lhs.grantWildcard(AccessType::SELECT, "toast");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON toaster*.*");

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "toast");
    rhs.grant(AccessType::SELECT, "toaster");
    lhs.makeIntersection(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON toaster.*");
}

TEST(AccessRights, Difference)
{
    AccessRights lhs;
    AccessRights rhs;
    lhs.grant(AccessType::SELECT);
    rhs.grant(AccessType::SELECT);
    rhs.revoke(AccessType::SELECT, "system");
    lhs.makeDifference(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON system.*");

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "toast");
    rhs.grant(AccessType::SELECT);
    rhs.revoke(AccessType::SELECT, "toaster");
    lhs.makeDifference(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON toaster.*");

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "toast");
    lhs.grant(AccessType::CREATE_TABLE, "jam");
    auto lhs_old = lhs;
    lhs.makeDifference(rhs);
    ASSERT_EQ(lhs, lhs_old);

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "toast");
    rhs.grant(AccessType::CREATE_TABLE, "jam");
    lhs_old = lhs;
    lhs.makeDifference(rhs);
    ASSERT_EQ(lhs, lhs_old);

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::ALL);
    rhs.grant(AccessType::ALL);
    rhs.revoke(AccessType::SELECT, "system");
    lhs.makeDifference(rhs);
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON system.*");
}

TEST(AccessRights, Contains)
{
    AccessRights lhs;
    AccessRights rhs;
    lhs.grant(AccessType::SELECT, "db1");
    rhs.grant(AccessType::SELECT, "db1", "tb1");
    ASSERT_EQ(lhs.contains(rhs), true);

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1");
    lhs.grant(AccessType::SELECT, "db2");
    rhs.grant(AccessType::SELECT, "db23", "tb1");
    rhs.grant(AccessType::SELECT, "db24", "tb1");
    ASSERT_EQ(lhs.contains(rhs), false);

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT, "db1");
    lhs.grant(AccessType::SELECT, "db2");
    rhs.grant(AccessType::SELECT, "db2", "tb1");
    ASSERT_EQ(lhs.contains(rhs), true);

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::ALL, "db1");
    rhs.grant(AccessType::SELECT, "db1", "tb1");
    rhs.grant(AccessType::SELECT, "db1", "tb2", "col1");
    ASSERT_EQ(lhs.contains(rhs), true);

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "db");
    rhs.grant(AccessType::SELECT, "db1");
    ASSERT_EQ(lhs.contains(rhs), true);
}

TEST(AccessRights, Iterator)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "team");
    root.grant(AccessType::SELECT, "toast");
    root.grant(AccessType::SELECT, "toaster");
    root.grant(AccessType::INSERT, "toaster", "bread");
    root.grant(AccessType::ALTER_ADD_COLUMN, "toaster", "bread", "jam");
    root.grantWildcard(AccessType::CREATE_TABLE, "t");

    auto res = root.dumpNodes();
    ASSERT_EQ(res.size(), 4);
    ASSERT_EQ(res[0], "t");
    ASSERT_EQ(res[1], "team");
    ASSERT_EQ(res[2], "toast");
    ASSERT_EQ(res[3], "toaster");
}

TEST(AccessRights, Filter)
{
    AccessRights root;
    root.grant(AccessType::READ, "S3", "s3://url1.*");
    root.grant(AccessType::READ, "S3", "s3://url2.*");
    root.grant(AccessType::READ, "URL", "https://url3.*");

    auto res = root.getFilters("S3");
    ASSERT_EQ(res.size(), 2);
    ASSERT_EQ(res[0].path, "s3://url1.*");
    ASSERT_EQ(res[1].path, "s3://url2.*");

    res = root.getFilters("URL");
    ASSERT_EQ(res.size(), 1);
    ASSERT_EQ(res[0].path, "https://url3.*");

    root.revoke(AccessType::READ, "URL");
    res = root.getFilters("URL");
    ASSERT_EQ(res.size(), 0);

    res = root.getFilters("NoSuchParam");
    ASSERT_EQ(res.size(), 0);
}

TEST(AccessRights, FilterDoesNotMutate)
{
    AccessRights root;
    root.grant(AccessType::READ, "S3", "s3://url1.*");

    /// operator = is a deep copy, so `before` is an independent snapshot of the tree.
    const AccessRights before = root;
    const auto nodes_before = root.dumpNodes();

    /// A parameter that is absent from the tree: "URL" shares no first character with
    /// "S3", so the lookup misses and a mutating find-or-create would insert nodes.
    (void)root.getFilters("URL");
    ASSERT_EQ(root, before);
    ASSERT_EQ(root.dumpNodes(), nodes_before);

    /// A parameter that is present must likewise leave the tree untouched.
    (void)root.getFilters("S3");
    ASSERT_EQ(root, before);
    ASSERT_EQ(root.dumpNodes(), nodes_before);
}

TEST(AccessRights, FilterDoesNotMutateOnPrefixSplit)
{
    AccessRights root;
    root.grant(AccessType::READ, "S3", "s3://url1.*");

    const AccessRights before = root;
    const auto nodes_before = root.dumpNodes();

    /// "SQLITE" shares its first character with the existing "S3" node but mismatches
    /// after it, so a mutating find-or-create would rename "S3" in place and splice it
    /// into a new "S" parent. Both are real source names.
    (void)root.getFilters("SQLITE");
    ASSERT_EQ(root, before);
    ASSERT_EQ(root.dumpNodes(), nodes_before);
}

TEST(AccessRights, RevokeFilter)
{
    AccessRights root;
    root.grant(AccessType::READ, "S3", "s3://foo/.*");
    root.grant(AccessType::READ, "S3", "s3://bar/.*");

    // Revoke exact filter leaves the rest
    root.revoke(AccessType::READ, "S3", "s3://foo/.*");
    auto filters = root.getFilters("S3");
    ASSERT_EQ(filters.size(), 1);
    ASSERT_EQ(filters[0].path, "s3://bar/.*");

    // Revoke non-existent filter while another filter is granted throws
    const AccessRights before = root;
    ASSERT_THROW(root.revoke(AccessType::READ, "S3", "s3://baz/.*"), Exception);
    ASSERT_EQ(root, before);

    // Revoke non-existent filter of flags not granted with any filter does nothing
    root.revoke(AccessType::WRITE, "S3", "s3://baz/.*");
    ASSERT_EQ(root, before);

    // Revoke the remaining filter leaves the tree empty
    root.revoke(AccessType::READ, "S3", "s3://bar/.*");
    ASSERT_TRUE(root.isEmpty());

    // Revoke non-existent filter without other filters does nothing
    root.revoke(AccessType::READ, "S3", "s3://baz/.*");
    ASSERT_TRUE(root.isEmpty());

    // Revoke flags granted only with other filters throws
    root.grant(AccessType::READ, "S3", "s3://foo/.*");
    root.grant(AccessType::WRITE, "S3", "s3://bar/.*");
    ASSERT_THROW(root.revoke(AccessType::READ | AccessType::WRITE, "S3", "s3://foo/.*"), Exception);

    // Revoke a prefix of a granted filter throws
    root = {};
    root.grant(AccessType::READ, "S3", "s3://foo/.*bar");
    ASSERT_THROW(root.revoke(AccessType::READ, "S3", "s3://foo/.*"), Exception);
    root = {};

    // Revoke without filter removes whole subtree
    root.grant(AccessType::READ, "S3", "s3://foo/.*");
    root.grant(AccessType::READ, "S3", "s3://bar/.*");
    root.revoke(AccessRightsElement{AccessType::READ, "S3"});
    ASSERT_TRUE(root.isEmpty());

    // Revoke one of multiple overlapping filters leaves the others intact
    root.grant(AccessType::READ, "S3", "s3://foo/.*");
    root.grant(AccessType::READ, "S3", "s3://foo/.*bar");
    root.revoke(AccessType::READ, "S3", "s3://foo/.*");
    filters = root.getFilters("S3");
    ASSERT_EQ(filters.size(), 1);
    ASSERT_EQ(filters[0].path, "s3://foo/.*bar");

    // Revoke a filter with the grant option
    root = {};
    root.grantWithGrantOption(AccessType::READ, "S3", "s3://foo/.*");
    root.revoke(AccessType::READ, "S3", "s3://foo/.*");
    ASSERT_TRUE(root.isEmpty());
}

TEST(AccessRights, RevokeFilterUnderUnfilteredGrant)
{
    AccessRights root;

    // Revoke filter from global grant throws
    root.grant(AccessType::READ, "S3");
    const AccessRights before = root;
    ASSERT_THROW(root.revoke(AccessType::READ, "S3", "s3://foo/.*"), Exception);
    ASSERT_EQ(root, before);

    // Revoke filter from global parent grant throws
    root = {};
    root.grant(AccessType::READ);
    ASSERT_THROW(root.revoke(AccessType::READ, "S3", "s3://foo/.*"), Exception);

    // Revoke filter from global grants children throws
    root = {};
    root.grant(AccessType::READ, "S3");
    auto read_write = AccessRightsElement{AccessType::READ|AccessType::WRITE, "S3"};
    read_write.filter = "s3://foo/.*";
    root.grant(read_write);
    ASSERT_THROW(root.revoke(read_write), Exception);

    // Revoke filter from sibling grant leaves the other grants intact
    root = {};
    root.grant(AccessType::WRITE, "S3");
    root.grant(AccessType::READ, "S3", "s3://foo/.*");
    root.revoke(AccessType::READ, "S3", "s3://foo/.*");
    ASSERT_TRUE(root.getFilters("S3").empty());
    ASSERT_TRUE(root.isGranted(AccessType::WRITE, "S3"));

    // Revoke filter from unrelated grant leaves the other grants intact
    root = {};
    root.grant(AccessType::READ, "SQLITE");
    root.grant(AccessType::READ, "S3", "s3://foo/.*");
    root.revoke(AccessType::READ, "S3", "s3://foo/.*");
    ASSERT_TRUE(root.getFilters("S3").empty());
    ASSERT_TRUE(root.isGranted(AccessType::READ, "SQLITE"));

    // Revoke filter from partially revoked grant leaves the other grants intact
    root = {};
    root.grant(AccessType::READ);
    root.revoke(AccessType::READ, "S3");
    const AccessRights with_partial_revoke = root;
    root.revoke(AccessType::READ, "S3", "s3://foo/.*");
    ASSERT_EQ(root, with_partial_revoke);
}

TEST(AccessRights, RevokeFilterGrantOption)
{
    AccessRights root;

    // Revoke grant option from a specific filter
    root.grantWithGrantOption(AccessType::READ, "S3", "s3://foo/.*");
    root.grantWithGrantOption(AccessType::READ, "S3", "s3://bar/.*");
    root.revokeGrantOption(AccessType::READ, "S3", "s3://foo/.*");
    ASSERT_EQ(root.getFilters("S3").size(), 2);
    auto grantable = root.getGrantableRights().getFilters("S3");
    ASSERT_EQ(grantable.size(), 1);
    ASSERT_EQ(grantable[0].path, "s3://bar/.*");

    // Revoke grant option from a filter when there is also a global grant
    root = {};
    root.grant(AccessType::READ, "S3");
    root.grantWithGrantOption(AccessType::READ, "S3", "s3://foo/.*");
    root.revokeGrantOption(AccessType::READ, "S3", "s3://foo/.*");
    ASSERT_TRUE(root.isGranted(AccessType::READ, "S3"));
    ASSERT_TRUE(root.getGrantableRights().isEmpty());

    // Partial revoke of filtered grant option is not allowed
    root = {};
    root.grantWithGrantOption(AccessType::READ, "S3");
    ASSERT_THROW(root.revokeGrantOption(AccessType::READ, "S3", "s3://foo/.*"), Exception);

    // Revoke grant option of a filter without it while another filter has it throws
    root = {};
    root.grantWithGrantOption(AccessType::READ, "S3", "s3://foo/.*");
    root.grant(AccessType::READ, "S3", "s3://bar/.*");
    ASSERT_THROW(root.revokeGrantOption(AccessType::READ, "S3", "s3://bar/.*"), Exception);
}

TEST(AccessRights, ElementWithNotGrantableFlags)
{
    AccessRights root;

    // Grant on a table doesn't grant source filters
    root.grant(AccessRightsElement{AccessType::ALL, "db", "tbl"});
    ASSERT_FALSE(root.isGranted(AccessType::READ, "db", "tbl"));

    // Revoke on a table doesn't produce partial revokes of source filters
    root = {};
    root.grantWithGrantOption(AccessType::ALL);
    root.revoke(AccessRightsElement{AccessType::ALL, "db", "tbl"});
    ASSERT_EQ(root.getGrantableRights(), root);
}

TEST(AccessRights, RevokeWithParameters)
{
    AccessRights root;
    root.grantWithGrantOption(AccessType::SELECT);
    root.grantWithGrantOption(AccessType::CREATE_USER);
    root.revokeWildcard(AccessType::SELECT, "default", "zoo");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, GRANT CREATE USER ON * WITH GRANT OPTION, REVOKE SELECT ON default.zoo*");

    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.grantWithGrantOption(AccessType::CREATE_USER);
    root.revokeWildcard(AccessType::SELECT, "default", "foo", "bar");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, GRANT CREATE USER ON * WITH GRANT OPTION, REVOKE SELECT(bar*) ON default.foo");
}

TEST(AccessRights, RevokeWithParametersWithGrantOption)
{
    AccessRights root;
    root.grantWithGrantOption(AccessType::ALL);
    root.revokeWildcard(AccessType::INTROSPECTION, "system");  // global grant, do nothing for database revoke
    ASSERT_EQ(root.toString(), "GRANT ALL ON *.* WITH GRANT OPTION");

    root = {};
    root.grant(AccessType::SELECT);
    root.grant(AccessType::INTROSPECTION);
    root.grant(AccessType::CREATE_USER);
    root.revokeWildcard(AccessType::CREATE_USER, "system");
    ASSERT_EQ(root.toString(), "GRANT SELECT, INTROSPECTION ON *.*, GRANT CREATE USER ON *, REVOKE CREATE USER ON system*");

    root.grantWithGrantOption(AccessType::SELECT);
    root.grantWithGrantOption(AccessType::INTROSPECTION);
    root.grantWithGrantOption(AccessType::CREATE_USER);
    root.revokeWildcard(AccessType::CREATE_USER, "system");
    ASSERT_EQ(root.toString(), "GRANT SELECT, INTROSPECTION ON *.* WITH GRANT OPTION, GRANT CREATE USER ON * WITH GRANT OPTION, REVOKE CREATE USER ON system*");
}

TEST(AccessRights, PartialRevokeWithGrantOption)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "default", "zookeeper");
    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "default", "zoo"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "default", "zoo"));

    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "default", "zookeeper");
    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "default", "zoo"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "default", "zoo"));
}

TEST(AccessRights, PartialRevokeGrantOptionWithSharedPrefix)
{
    /// Each arm pairs a grant-option-only revoke whose name shares a prefix with a plain revoke
    /// (the shape that used to be dropped) with a control name that shares nothing.

    /// Database level.
    AccessRights root;
    root.grantWithGrantOption(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "db1");
    root.revokeGrantOption(AccessType::SELECT, "db2");
    root.revokeGrantOption(AccessType::SELECT, "zdb2");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE SELECT ON db1.*, "
                               "REVOKE GRANT OPTION SELECT ON db2.*, REVOKE GRANT OPTION SELECT ON zdb2.*");

    /// Database level, grant-option name is a strict prefix of the plain one.
    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "dbx");
    root.revokeGrantOption(AccessType::SELECT, "db");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE GRANT OPTION SELECT ON db.*, "
                               "REVOKE SELECT ON dbx.*");

    /// Table level.
    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "d", "t1");
    root.revokeGrantOption(AccessType::SELECT, "d", "t2");
    root.revokeGrantOption(AccessType::SELECT, "d", "zt2");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE SELECT ON d.t1, "
                               "REVOKE GRANT OPTION SELECT ON d.t2, REVOKE GRANT OPTION SELECT ON d.zt2");

    /// Column level.
    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "d", "t", "c1");
    root.revokeGrantOption(AccessType::SELECT, "d", "t", "c2");
    root.revokeGrantOption(AccessType::SELECT, "d", "t", "zc2");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE SELECT(c1) ON d.t, "
                               "REVOKE GRANT OPTION SELECT(c2, zc2) ON d.t");

    /// Wildcard grant-option revoke whose name is a strict prefix of the plain one.
    root = {};
    root.grantWithGrantOption(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "dbx1");
    root.revokeWildcardGrantOption(AccessType::SELECT, "db");
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE GRANT OPTION SELECT ON db*.*, "
                               "REVOKE SELECT ON dbx1.*");
}

TEST(AccessRights, WildcardGrantEdgeCases)
{
    AccessRights root;
    root.grantWildcard(AccessType::SELECT, "a");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "abc"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "a"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "bcd"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON a*.*");

    root = {};
    root.grantWildcard(AccessType::SELECT, "test");
    root.grant(AccessType::INSERT, "test");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "test"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "testing"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "test"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "testing"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON test*.*, GRANT INSERT ON test.*");

    root = {};
    root.grantWildcard(AccessType::SELECT, "prod");
    root.grantWildcard(AccessType::INSERT, "production");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "production"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "product"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "prod"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "product"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "production"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "production_v2"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "db", "tbl");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl_backup"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl123"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "other"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db2", "tbl"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "db", "tbl", "col");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl", "col"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl", "col_id"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl", "column"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "tbl", "other"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "tbl"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "sys");
    root.grantWildcard(AccessType::INSERT, "sys", "log");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "sys", "any_table", "any_col"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "system", "tables"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "sys", "log_events"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "sys", "data"));
}

TEST(AccessRights, PartialRevokeWithWildcard)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.revokeWildcard(AccessType::SELECT, "system");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "default"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "production"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "system"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "system_logs"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.*, REVOKE SELECT ON system*.*");

    root = {};
    root.grantWildcard(AccessType::SELECT, "prod");
    root.revoke(AccessType::SELECT, "production");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "product"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "production"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON prod*.*, REVOKE SELECT ON production.*");

    root = {};
    root.grantWildcard(AccessType::SELECT, "test");
    root.revokeWildcard(AccessType::SELECT, "testing");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "test"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "test_env"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "testing"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "testing_v2"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON test*.*, REVOKE SELECT ON testing*.*");

    root = {};
    root.grantWildcard(AccessType::SELECT, "db");
    root.revoke(AccessType::SELECT, "db", "secret");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "public"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db123", "any"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "secret"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON db*.*, REVOKE SELECT ON db.secret");

    root = {};
    root.grant(AccessType::SELECT);
    root.revokeWildcard(AccessType::SELECT, "secret");
    root.revokeWildcard(AccessType::SELECT, "private");
    root.revoke(AccessType::SELECT, "system");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "public"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "secret"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "secret_data"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "private"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "private_logs"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "system"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "system_public"));

    root = {};
    root.grant(AccessType::SELECT);
    root.revokeWildcard(AccessType::SELECT, "internal");
    root.grant(AccessType::SELECT, "internal_public");
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "internal"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "internal_data"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "internal_public"));
    ASSERT_EQ(root.toString(), "GRANT SELECT ON *.*, REVOKE SELECT ON internal*.*, GRANT SELECT ON internal_public.*");
}

TEST(AccessRights, GrantableRightsWithoutRevokedGrantOption)
{
    /// `getGrantableRights` is what GRANT CURRENT GRANTS and RESTORE may hand out.
    AccessRights root;
    root.grantWithGrantOption(AccessType::SELECT);
    root.revokeGrantOption(AccessType::SELECT, "db", "secret");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "secret"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "db", "secret"));

    AccessRights grantable = root.getGrantableRights();
    ASSERT_FALSE(grantable.isGranted(AccessType::SELECT, "db", "secret"));
    ASSERT_FALSE(grantable.hasGrantOption(AccessType::SELECT, "db", "secret"));
    ASSERT_TRUE(grantable.hasGrantOption(AccessType::SELECT, "db", "other"));
    ASSERT_EQ(grantable.toString(), "GRANT SELECT ON *.* WITH GRANT OPTION, REVOKE SELECT ON db.secret");

    /// GRANT CURRENT GRANTS(SELECT ON *.*)
    AccessRights rights;
    rights.grant(AccessType::SELECT);
    rights.makeIntersection(grantable);
    ASSERT_FALSE(rights.isGranted(AccessType::SELECT, "db", "secret"));
    ASSERT_TRUE(rights.isGranted(AccessType::SELECT, "db", "other"));

    root = {};
    root.grantWildcardWithGrantOption(AccessType::SELECT, "db");
    root.revokeWildcardGrantOption(AccessType::SELECT, "dbx");
    grantable = root.getGrantableRights();
    ASSERT_FALSE(grantable.isGranted(AccessType::SELECT, "dbx1"));
    ASSERT_TRUE(grantable.hasGrantOption(AccessType::SELECT, "db1"));

    /// A right granted again without the grant option is not grantable either.
    root = {};
    root.grantWithGrantOption(AccessType::INSERT);
    root.revoke(AccessType::INSERT, "db", "t");
    root.grant(AccessType::INSERT, "db");
    grantable = root.getGrantableRights();
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "db", "t"));
    ASSERT_FALSE(grantable.isGranted(AccessType::INSERT, "db", "t"));
    ASSERT_TRUE(grantable.hasGrantOption(AccessType::INSERT, "db", "other"));
}

TEST(AccessRights, WildcardGrantOptionInteractions)
{
    AccessRights root;
    root.grantWildcardWithGrantOption(AccessType::SELECT, "db");
    root.revokeGrantOption(AccessType::SELECT, "db", "sensitive");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "sensitive"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "db", "public"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "db", "sensitive"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "db123", "any"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "prod");
    root.grantWithGrantOption(AccessType::SELECT, "production");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "production"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "prod"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "production"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "product"));

    root = {};
    root.grantWildcardWithGrantOption(AccessType::SELECT, "test");
    root.revokeWildcardGrantOption(AccessType::SELECT, "testing");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "testing"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "test"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "testing"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "testing_v2"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "test_env"));

    root = {};
    root.grantWildcardWithGrantOption(AccessType::INSERT, "analytics");
    ASSERT_TRUE(root.hasGrantOptionWildcard(AccessType::INSERT, "analytics"));
    ASSERT_TRUE(root.hasGrantOptionWildcard(AccessType::INSERT, "analytics_v2"));
    ASSERT_FALSE(root.hasGrantOptionWildcard(AccessType::INSERT, "other"));

    root = {};
    root.grantWildcardWithGrantOption(AccessType::SELECT, "db");
    root.revokeWildcardGrantOption(AccessType::SELECT, "db", "tbl");
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "db", "other"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "db123", "any"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "db", "tbl"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "db", "tbl_backup"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "tbl"));
}

TEST(AccessRights, UnionWithPartialRevokes)
{
    AccessRights lhs;
    AccessRights rhs;

    lhs.grant(AccessType::SELECT);
    lhs.revoke(AccessType::SELECT, "secret");
    rhs.grant(AccessType::SELECT, "secret", "public_table");
    lhs.makeUnion(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "default"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "secret", "public_table"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "secret"));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revokeWildcard(AccessType::SELECT, "sys");
    rhs.grantWildcard(AccessType::SELECT, "system");
    lhs.makeUnion(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "default"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "system"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "system_logs"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "sys"));

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "prod");
    rhs.grantWildcard(AccessType::INSERT, "prod");
    lhs.makeUnion(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "production"));
    ASSERT_TRUE(lhs.isGranted(AccessType::INSERT, "production"));
    ASSERT_EQ(lhs.toString(), "GRANT SELECT, INSERT ON prod*.*");

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "test");
    rhs.grantWildcard(AccessType::SELECT, "testing");
    lhs.makeUnion(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "test"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "testing"));
    ASSERT_EQ(lhs.toString(), "GRANT SELECT ON test*.*");
}

TEST(AccessRights, IntersectionWithPartialRevokes)
{
    AccessRights lhs;
    AccessRights rhs;

    lhs.grant(AccessType::SELECT);
    lhs.revoke(AccessType::SELECT, "secret");
    rhs.grant(AccessType::SELECT);
    rhs.revoke(AccessType::SELECT, "private");
    lhs.makeIntersection(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "default"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "secret"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "private"));

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "testing");
    lhs.makeIntersection(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "test"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "testing"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "test_env"));

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "prod");
    rhs.grantWildcard(AccessType::SELECT, "production");
    lhs.makeIntersection(rhs);
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "prod"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "product"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "production"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "production_v2"));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    rhs.grant(AccessType::SELECT);
    rhs.revokeWildcard(AccessType::SELECT, "sys");
    lhs.makeIntersection(rhs);
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "default"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "sys"));
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "system"));
}

TEST(AccessRights, DifferenceWithPartialRevokes)
{
    AccessRights lhs;
    AccessRights rhs;

    lhs.grant(AccessType::SELECT);
    rhs.grant(AccessType::SELECT);
    rhs.revoke(AccessType::SELECT, "secret");
    lhs.makeDifference(rhs);
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "default"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "secret"));

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "test");
    lhs.makeDifference(rhs);
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "test"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "testing"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "test_env"));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    rhs.grant(AccessType::SELECT);
    rhs.revokeWildcard(AccessType::SELECT, "internal");
    lhs.makeDifference(rhs);
    ASSERT_FALSE(lhs.isGranted(AccessType::SELECT, "default"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "internal"));
    ASSERT_TRUE(lhs.isGranted(AccessType::SELECT, "internal_data"));
}

TEST(AccessRights, ContainsWithWildcardsAndPartialRevokes)
{
    AccessRights lhs;
    AccessRights rhs;

    lhs.grantWildcard(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "testing");
    ASSERT_TRUE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "test");
    rhs.grant(AccessType::SELECT, "prod");
    ASSERT_FALSE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revoke(AccessType::SELECT, "secret");
    rhs.grant(AccessType::SELECT, "default");
    ASSERT_TRUE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revoke(AccessType::SELECT, "secret");
    rhs.grant(AccessType::SELECT, "secret");
    ASSERT_FALSE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revokeWildcard(AccessType::SELECT, "sys");
    rhs.grant(AccessType::SELECT, "default");
    rhs.grant(AccessType::SELECT, "prod");
    ASSERT_TRUE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revokeWildcard(AccessType::SELECT, "sys");
    rhs.grant(AccessType::SELECT, "system");
    ASSERT_FALSE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grantWildcard(AccessType::SELECT, "testing");
    rhs.grantWildcard(AccessType::SELECT, "test");
    ASSERT_FALSE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grantWithGrantOption(AccessType::SET_DEFINER);
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    rhs.grantWithGrantOption(AccessType::SET_DEFINER);
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-2");
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-3");
    ASSERT_TRUE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    rhs.grantWithGrantOption(AccessType::SET_DEFINER);
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    lhs.grantWithGrantOption(AccessType::SET_DEFINER);
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-2");
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-3");
    ASSERT_FALSE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grantWithGrantOption(AccessType::SET_DEFINER);
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-2");
    rhs.grantWithGrantOption(AccessType::SET_DEFINER);
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-2");
    ASSERT_TRUE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::CREATE_ROLE);
    lhs.grant(AccessType::ROLE_ADMIN);
    lhs.grantWithGrantOption(AccessType::SET_DEFINER);
    lhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    rhs.grantWithGrantOption(AccessType::SET_DEFINER);
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-1");
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-2");
    rhs.revoke(AccessType::SET_DEFINER, "internal-user-3");
    ASSERT_TRUE(lhs.contains(rhs));

    lhs = {};
    rhs = {};
    lhs.grant(AccessType::SELECT);
    lhs.revoke(AccessType::SELECT, "secret_db1");
    rhs.grant(AccessType::SELECT);
    rhs.revoke(AccessType::SELECT, "secret_db1");
    rhs.revoke(AccessType::SELECT, "secret_db2");
    rhs.revoke(AccessType::SELECT, "secret_db3");
    ASSERT_TRUE(lhs.contains(rhs));
    ASSERT_FALSE(rhs.contains(lhs));
}

TEST(AccessRights, ColumnLevelWildcardOperations)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "db", "users");
    root.revokeWildcard(AccessType::SELECT, "db", "users", "secret");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "users", "name"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "users", "email"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "users", "secret"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "users", "secret_key"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "users"));

    root = {};
    root.grant(AccessType::SELECT, "db", "table");
    root.revokeWildcard(AccessType::SELECT, "db", "table", "private");
    root.revokeWildcard(AccessType::SELECT, "db", "table", "secret");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "table", "public_col"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "table", "private_data"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "table", "secret_key"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "db", "table", "col");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "table", "col"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "table", "col_id"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "table", "column"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "table", "other"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "table"));

    root = {};
    root.grantWildcardWithGrantOption(AccessType::SELECT, "db", "table", "visible");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "table", "visible"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "table", "visible_data"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "db", "table", "visible"));
    ASSERT_TRUE(root.hasGrantOption(AccessType::SELECT, "db", "table", "visible_data"));
    ASSERT_FALSE(root.hasGrantOption(AccessType::SELECT, "db", "table", "hidden"));
}

TEST(AccessRights, ComplexWildcardScenarios)
{
    AccessRights root;
    root.grant(AccessType::ALL);
    root.revokeWildcard(AccessType::SELECT, "internal");
    root.grantWildcard(AccessType::SELECT, "internal_public");
    root.revoke(AccessType::SELECT, "internal_public_secret");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "default"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "internal"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "internal_data"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "internal_public"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "internal_public_api"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "internal_public_secret"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "prod");
    root.revokeWildcard(AccessType::SELECT, "prod", "secret");
    root.grant(AccessType::SELECT, "prod", "secret_allowed");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "production", "users"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "prod", "secret_data"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod", "secret_allowed"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod", "public"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "analytics");
    root.grantWildcard(AccessType::INSERT, "analytics_write");
    root.revoke(AccessType::SELECT, "analytics_read_only", "sensitive");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "analytics", "any"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "analytics_read_only", "normal"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "analytics_read_only", "sensitive"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "analytics_write", "data"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "analytics", "data"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "");
    root.revokeWildcard(AccessType::SELECT, "a");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "b"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "z"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "a"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "abc"));

    root = {};
    root.grant(AccessType::SELECT);
    root.revoke(AccessType::SELECT);
    root.grantWildcard(AccessType::SELECT, "allowed");
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "default"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "allowed"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "allowed_db"));
}

TEST(AccessRights, PartialRevokePropagation)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "db1", "secret");
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db1", "secret"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db1", "public"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db2", "secret"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db2"));

    root = {};
    root.grant(AccessType::SELECT);
    root.revokeWildcard(AccessType::SELECT, "temp");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "permanent"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "temp"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "temp1"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "temporary"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "team"));

    root = {};
    root.grant(AccessType::SELECT, "db");
    root.revoke(AccessType::SELECT, "db", "t1", "col1");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "t1", "col2"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "db", "t2"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "t1", "col1"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "db", "t1"));

    root = {};
    root.grant(AccessType::SELECT);
    root.grant(AccessType::INSERT);
    root.revokeWildcard(AccessType::SELECT, "readonly");
    root.revokeWildcard(AccessType::INSERT, "writeonly");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "normal"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "normal"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "readonly"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "readonly"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "writeonly"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "writeonly"));
}

TEST(AccessRights, PartialRevokeIsGrantedWildcard)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "system", "zookeeper");
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "normal"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "system", "query_log"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "system", "zookeeper"));
    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "system", "zookeeper"));

    // system.zookeeper is revoked, but system.zookeeper2 is not
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "system", "zookeeper2"));
    ASSERT_TRUE(root.isGrantedWildcard(AccessType::SELECT, "system", "zookeeper2"));
    ASSERT_TRUE(root.isGrantedWildcard(AccessType::SELECT, "system", "query_log"));

    root = {};
    root.grant(AccessType::SELECT);
    root.revokeWildcard(AccessType::SELECT, "system", "zookeeper");
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "system", "zookeeper"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "system", "zookeeper2"));
    ASSERT_TRUE(root.isGrantedWildcard(AccessType::SELECT, "system", "query_log"));
}

TEST(AccessRights, SamePrefixDifferentLevels)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.revoke(AccessType::SELECT, "test");
    root.revoke(AccessType::SELECT, "prod", "test");
    root.revoke(AccessType::SELECT, "dev", "data", "test");

    // "test" is revoked
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "test"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "test", "anytable"));

    // "prod.test" is revoked
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "prod"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "prod", "test"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod", "foo"));

    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "prod", "other"));

    // "dev.data.test" is revoked
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "dev", "data", "other"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "dev", "data", "test"));
}

TEST(AccessRights, IsGrantedWildcardDatabaseLevel)
{
    AccessRights root;
    root.grant(AccessType::SELECT, "mydb");

    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "mydb"));
    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "mydb2"));
    ASSERT_TRUE(root.isGrantedWildcard(AccessType::SELECT, "mydb", "anytable"));

    root = {};
    root.grantWildcard(AccessType::SELECT, "test");

    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "test"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "testing"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "test123"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "tes"));

    ASSERT_TRUE(root.isGrantedWildcard(AccessType::SELECT, "test"));
    ASSERT_TRUE(root.isGrantedWildcard(AccessType::SELECT, "testing"));
    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "te"));
}

TEST(AccessRights, MultipleAccessTypesPartialRevoke)
{
    AccessRights root;
    root.grant(AccessType::SELECT);
    root.grant(AccessType::INSERT);
    root.revoke(AccessType::SELECT, "readonly");
    root.revoke(AccessType::INSERT, "readwrite");

    // SELECT
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "normal"));
    ASSERT_FALSE(root.isGranted(AccessType::SELECT, "readonly"));
    ASSERT_TRUE(root.isGranted(AccessType::SELECT, "readwrite"));

    // INSERT
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "normal"));
    ASSERT_TRUE(root.isGranted(AccessType::INSERT, "readonly"));
    ASSERT_FALSE(root.isGranted(AccessType::INSERT, "readwrite"));

    // Wildcard checks
    ASSERT_FALSE(root.isGrantedWildcard(AccessType::SELECT, "readonl"));
    ASSERT_TRUE(root.isGrantedWildcard(AccessType::INSERT, "readonl"));
}

/// A per-authentication-method GRANTS clause (see CREATE/ALTER USER) is a token-style credential limit, and
/// its serialized form is used as part of a session's privilege identity in the query-result cache and the
/// asynchronous-insert queue keys. That serialization must be *precise*: the backward-compatibility widening
/// that `formatElementsWithoutOptions(precise=false)` / `toString` apply for the benefit of old replicas
/// collapses distinct source-level limits (e.g. `READ ON FILE` and `WRITE ON FILE`, which both fold to the
/// whole `FILE` source when `enable_read_write_grants` is off) into one string. If the identity used that
/// widened form, a read-only source token and a write-only source token would share a cache entry / flush
/// bucket, so `AccessRightsElements::toStringPrecise` must keep them distinct.
TEST(AccessRightsElementsSerialization, PreciseAvoidsBackwardCompatibleWidening)
{
    AccessRightsElements read_file;
    read_file.emplace_back(AccessFlags(AccessType::READ), "FILE");
    AccessRightsElements write_file;
    write_file.emplace_back(AccessFlags(AccessType::WRITE), "FILE");

    /// The backward-compatibility widening (used by the rest of the PR for old-replica compatibility) folds
    /// both source limits to the same string. `makeBackwardCompatible` treats `enable_read_write_grants` as
    /// off by default, so this holds regardless of whether a global context is present.
    WriteBufferFromOwnString widened_read;
    WriteBufferFromOwnString widened_write;
    read_file.formatElementsWithoutOptions(widened_read, /*precise=*/false);
    write_file.formatElementsWithoutOptions(widened_write, /*precise=*/false);
    ASSERT_EQ(widened_read.str(), widened_write.str());

    /// The precise serialization (used to derive credential identity) keeps them distinct.
    ASSERT_NE(read_file.toStringPrecise(), write_file.toStringPrecise());

    /// A deny-all clause (semantically empty) still has a stable precise form, and it must not collide with a
    /// real source grant.
    AccessRightsElements deny_all;
    ASSERT_EQ(deny_all.toStringPrecise(), "USAGE ON *.*");
    ASSERT_NE(deny_all.toStringPrecise(), read_file.toStringPrecise());
}

TEST(AccessRights, OperationsOnDeepTrees)
{
    /// Each column name is a prefix of the next one, so the tree is as deep as the longest name.
    Strings all_columns;
    Strings even_columns;
    for (size_t i = 1; i <= 32; ++i)
    {
        all_columns.push_back(String(i, 'a'));
        if (i % 2 == 0)
            even_columns.push_back(all_columns.back());
    }

    AccessRights lhs;
    lhs.grant(AccessType::SELECT, "db", "tb", all_columns);
    AccessRights rhs;
    rhs.grant(AccessType::SELECT, "db", "tb", even_columns);
    rhs.grant(AccessType::INSERT, "db", "tb", all_columns);

    AccessRights union_rights = lhs;
    union_rights.makeUnion(rhs);
    AccessRights intersection = lhs;
    intersection.makeIntersection(rhs);
    AccessRights difference = lhs;
    difference.makeDifference(rhs);

    for (size_t i = 1; i <= 32; ++i)
    {
        String column(i, 'a');
        ASSERT_TRUE(union_rights.isGranted(AccessType::SELECT, "db", "tb", column));
        ASSERT_TRUE(union_rights.isGranted(AccessType::INSERT, "db", "tb", column));
        ASSERT_EQ(intersection.isGranted(AccessType::SELECT, "db", "tb", column), i % 2 == 0);
        ASSERT_FALSE(intersection.isGranted(AccessType::INSERT, "db", "tb", column));
        ASSERT_EQ(difference.isGranted(AccessType::SELECT, "db", "tb", column), i % 2 == 1);
        ASSERT_FALSE(difference.isGranted(AccessType::INSERT, "db", "tb", column));
    }
}

/// Verify that AccessFlags::operator< correctly orders flags whose set bits lie in
/// the second or later 8-byte chunk of the internal bitset (bits >= 64). This checks
/// correctness on big-endian hosts.
/// DROP_DATABASE is the first AccessType with a bit position >= 64 (bit 64).
/// DROP_TABLE has bit 65.  Two AccessFlags that share zero in their low 64 bits but
/// differ in bit 64 or 65 exercise the second chunk of the loop.
TEST(AccessFlags, LessOperatorHighBits)
{
    const AccessFlags drop_db  = AccessType::DROP_DATABASE;
    const AccessFlags drop_tbl = AccessType::DROP_TABLE;
    const AccessFlags none;

    /// Basic sanity: none < drop_db < drop_tbl (lexicographic in LE word order)
    ASSERT_TRUE(none     < drop_db);
    ASSERT_TRUE(none     < drop_tbl);
    ASSERT_TRUE(drop_db  < drop_tbl);

    ASSERT_FALSE(drop_db  < none);
    ASSERT_FALSE(drop_tbl < none);
    ASSERT_FALSE(drop_tbl < drop_db);

    /// Strict weak ordering: neither a < a
    ASSERT_FALSE(drop_db  < drop_db);
    ASSERT_FALSE(drop_tbl < drop_tbl);

    /// Mix of low-bit and high-bit flags: low bit in chunk 0, high bit in chunk 1
    const AccessFlags select_flag = AccessType::SELECT;
    const AccessFlags select_and_drop_db = select_flag | drop_db;
    const AccessFlags select_and_drop_tbl = select_flag | drop_tbl;

    /// select_and_drop_db and select_and_drop_tbl share chunk 0 (SELECT bit),
    /// so the tie is broken in chunk 1 by the DROP_DATABASE vs DROP_TABLE bit.
    ASSERT_TRUE(select_and_drop_db < select_and_drop_tbl);
    ASSERT_FALSE(select_and_drop_tbl < select_and_drop_db);
}

TEST(AccessRights, FilteredSourcePrivilegeIsGrantedAndGrantOption)
{
    AccessRightsElement filtered_read;
    filtered_read.access_flags = AccessType::READ;
    filtered_read.parameter = "S3";
    filtered_read.filter = "s3://bucket/.*";

    AccessRightsElement other_filtered_read = filtered_read;
    other_filtered_read.filter = "s3://other/.*";

    AccessRightsElement unfiltered_read;
    unfiltered_read.access_flags = AccessType::READ;
    unfiltered_read.parameter = "S3";

    AccessRights rights;
    rights.grant(filtered_read);

    ASSERT_TRUE(rights.isGranted(filtered_read));
    ASSERT_FALSE(rights.isGranted(other_filtered_read));
    ASSERT_FALSE(rights.isGranted(unfiltered_read));
    ASSERT_FALSE(rights.hasGrantOption(filtered_read));

    rights.revoke(filtered_read);
    ASSERT_FALSE(rights.isGranted(filtered_read));

    rights.grantWithGrantOption(filtered_read);
    ASSERT_TRUE(rights.isGranted(filtered_read));
    ASSERT_TRUE(rights.hasGrantOption(filtered_read));
    ASSERT_FALSE(rights.hasGrantOption(unfiltered_read));

    AccessRights full_s3;
    full_s3.grantWithGrantOption(unfiltered_read);
    ASSERT_TRUE(full_s3.isGranted(filtered_read));
    ASSERT_TRUE(full_s3.hasGrantOption(filtered_read));
}
