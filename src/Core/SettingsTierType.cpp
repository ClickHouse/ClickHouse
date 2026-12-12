#include <Core/SettingsTierType.h>
#include <DataTypes/DataTypeEnum.h>

namespace DB
{

boost::intrusive_ptr<DataTypeEnum8> getSettingsTierEnum()
{
    return make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Production",      static_cast<Int8>(SettingsTierType::PRODUCTION)},
            {"Obsolete",        static_cast<Int8>(SettingsTierType::OBSOLETE)},
            {"Experimental",    static_cast<Int8>(SettingsTierType::EXPERIMENTAL)},
            {"PrivatePreview",  static_cast<Int8>(SettingsTierType::PRIVATE_PREVIEW)},
            {"Beta",            static_cast<Int8>(SettingsTierType::BETA)}
        });
}

}
