#include <Access/SettingsProfileElement.h>
#include <Parsers/Access/ASTSettingsProfileElement.h>
#include <Common/VectorWithMemoryTracking.h>
#include <gtest/gtest.h>

using namespace DB;

TEST(SettingsProfileElement, ConstraintWithDisallowedValuesSurvivesToAST)
{
    SettingsProfileElement element;
    element.setting_name = "max_memory_usage";
    element.min_value = Field(UInt64(5000000000));
    element.disallowed_values = {Field(UInt64(6000000000)), Field(UInt64(6000000001))};

    SettingsProfileElement restored{*element.toAST()};
    EXPECT_FALSE(restored.value.has_value());
    EXPECT_TRUE(restored == element);
}

TEST(SettingsProfileElement, DisallowedValuesFromASTAreCast)
{
    auto ast = make_intrusive<ASTSettingsProfileElement>();
    ast->setting_name = "max_memory_usage";
    ast->disallowed_values = {Field(String("6000000000"))};

    SettingsProfileElement element{*ast};
    EXPECT_FALSE(element.value.has_value());
    EXPECT_TRUE(element.disallowed_values == VectorWithMemoryTracking<Field>{Field(UInt64(6000000000))});
}
