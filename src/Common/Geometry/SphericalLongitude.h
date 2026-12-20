#pragma once

#include <Common/Geometry/Math.h>

#include <cmath>

/// Arithmetic of longitudes in degrees, as Boost.Geometry does it for its spherical equatorial coordinate system.

namespace DB::Geo::Detail
{

/// The longitude in (-180, 180]. A longitude that is equal to 180 or to -180 within the tolerance becomes 180.
inline Float64 normalizeLongitude(Float64 longitude)
{
    /// The usual case: far from 180 none of the branches below changes the longitude.
    if (std::fabs(longitude) < 179.0) [[likely]]
        return longitude;

    if (Math::equals(std::fabs(longitude), 180.0))
        return 180.0;

    if (longitude > 180.0)
    {
        longitude = std::fmod(longitude + 180.0, 360.0) - 180.0;
        if (Math::equals(longitude, -180.0))
            longitude = 180.0;
    }
    else if (longitude < -180.0)
    {
        longitude = std::fmod(longitude - 180.0, 360.0) + 180.0;
    }
    return longitude;
}

/// How far to the east the second longitude is from the first one, in (-180, 180].
inline Float64 longitudeDistanceSigned(Float64 longitude1, Float64 longitude2)
{
    return normalizeLongitude(longitude2 - longitude1);
}

/// The same in [0, 360).
inline Float64 longitudeDistanceUnsigned(Float64 longitude1, Float64 longitude2)
{
    Float64 distance = longitudeDistanceSigned(longitude1, longitude2);
    if (distance < 0)
        distance += 360.0;
    return distance;
}

}
