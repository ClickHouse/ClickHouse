#pragma once

#include <Core/Types.h>
#include <DataTypes/DataTypeDecimalBase.h>
#include <DataTypes/DataTypeNumberBase.h>
#include <DataTypes/DataTypeTime.h>
#include <Common/DateLUT.h>

class DateLUTImpl;

namespace DB
{

/** DateTime64 is same as DateTime, but it stores values as Int64 and has configurable sub-second part.
 *
 * `scale` determines number of decimal places for sub-second part of the DateTime64.
  */
class DataTypeTime64 final : public DataTypeDecimalBase<Time64>
{
public:
    static constexpr int max_value = 63'539; // 999*60 + 59*60+ 59
    using Base = DataTypeDecimalBase<Time64>;
    static constexpr UInt8 default_scale = 3;

    static constexpr auto family_name = "Time64";
    static constexpr auto type_id = TypeIndex::Time64;

    explicit DataTypeTime64(UInt32 scale_);

    DataTypeTime64()
        : DataTypeTime64(default_scale)
    {
    }

    bool hasExplicitTimeZone() const { return false; }
    const DateLUTImpl & getTimeZone() const;
    String getTimeZoneID() const { return {}; }

    const char * getFamilyName() const override { return family_name; }
    std::string doGetName() const override;
    void updateHashImpl(SipHash & hash) const override;
    void updateShapeHash(SipHash & hash) const override { updateShapeHashWithName(this->getFamilyName(), hash); }
    TypeIndex getTypeId() const override { return type_id; }

    bool equals(const IDataType & rhs) const override;

    bool canBePromoted() const override { return false; }

    bool canBeUsedAsVersion() const override { return true; }

    bool isSummable() const override { return false; }

protected:
    SerializationPtr doGetSerialization(const SerializationInfoSettings &) const override;
};

/// `Time64` holds a signed clock reading within `[-999:59:59.9..., 999:59:59.9...]`, so both ends carry the
/// sub-second tail of the last representable second and never come close to the `Int64` tick limit.
/// `Time64` caps the scale at 9, so this cannot overflow `Int64`.
inline Int64 maxTicksForTime64(Int64 scale_multiplier)
{
    constexpr Int64 max_time_seconds = 999 * 3600 + 59 * 60 + 59;
    return max_time_seconds * scale_multiplier + scale_multiplier - 1;
}

inline Int64 minTicksForTime64(Int64 scale_multiplier)
{
    return -maxTicksForTime64(scale_multiplier);
}

std::string getTimeTimezone(const IDataType & data_type);

}
