-- The notices of what the geometry kernel follows and is derived from are a part of every binary. The table of
-- coordinate reference systems of `geometryTransform` is derived from the EPSG Dataset, whose terms of use require
-- that whoever receives the data receives the acknowledgement of the ownership of IOGP and is informed of the terms.
SELECT
    library_name,
    license_type,
    license_path,
    position(license_text, 'owned by the International Association of Oil & Gas Producers (IOGP)') > 0 AS has_epsg_owner,
    position(license_text, 'https://epsg.org/terms-of-use.html') > 0 AS has_epsg_terms,
    position(license_text, 'Eclipse Distribution License - v 1.0') > 0 AS has_jts,
    position(license_text, 'Copyright (c) 1995, Gerald Evenden') > 0 AS has_proj,
    position(license_text, 'Copyright (c) Charles Karney') > 0 AS has_geographiclib
FROM system.licenses
WHERE library_name = 'geometry';
