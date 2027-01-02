#!/usr/bin/env python3
"""Generates `src/Common/Geometry/ProjectionTablesData.cpp`: the coordinate reference systems and the datum transformations
that are built into `geometryTransform` (`ST_Transform`).

    gen_tables.py --proj-db /usr/share/proj/proj.db --output src/Common/Geometry/ProjectionTablesData.cpp
                  [--drop-list drop_list.txt] [--list builtin_codes.tsv] [--dropped dropped_codes.txt]
                  [--pair-list pair_operations.tsv]

    --proj-db     the database of PROJ (`proj.db`), which holds a copy of the EPSG registry
    --output      the C++ file to write
    --drop-list   the codes to leave out (by default `drop_list.txt` next to this script)
    --list        writes the list of the built-in systems: the code, the authority, `table` or `family`, the datum,
                  the parameters, the area of use, the name
    --dropped     writes the codes of the lists below that are left out, with the reasons
    --pair-list   writes the list of the transformations of the registry that the search between two datums uses

The list of the systems is curated here (`GEOGRAPHIC`, `PROJECTED`, `MANUAL`). Their parameters are the facts of the EPSG
registry, read from the database, and written in the form of the parameters of PROJ strings by the rules of this script.
The transformations of every datum to WGS 84 are the ones of the registry that are given by parameters (Helmert and
Molodensky-Badekas); the C++ code orders them and chooses one for a point as PROJ does (see `ProjectionDatum.cpp`).
Between two datums of which neither is WGS 84 the C++ code searches the registry as PROJ does (see
`ProjectionDatumPair.cpp`); the tables for that search are every transformation of the registry with a built-in datum at
an end (`pair_tables`). The units and the rotation convention of every transformation are looked up by their codes, and
a code that the script does not know stops it.

The script needs only the standard library of Python. The same database gives the same file.
"""
import argparse
import math
import os
import sqlite3

# The cursor of the database; `main` opens it.
c = None


def R(a, b):
    return list(range(a, b + 1))


# The curated list: geographic systems, then projected ones by region. Codes that the registry does not have,
# or whose projection method is not implemented, are dropped (and reported).
GEOGRAPHIC = [
    4326, 4269, 4258, 4267, 4283, 7844, 4674, 4490, 4612, 6668, 4617, 4759, 4152, 4619, 4230, 4277, 4314, 4312, 4171, 4275, 4746,
    4289, 4149, 4150, 4313, 4272, 4167, 4299, 4300, 4121, 4124, 4284, 4178, 4156, 4322, 4324, 4148, 4170, 4618, 4225, 4222, 4202,
    4203, 4301, 4019, 4047, 4035, 4053, 4055, 4737, 4686, 4248, 4755, 4238, 4240, 4610, 4214, 6318, 4265, 4237, 4669, 4180, 4661,
    4181, 4123, 4757, 4611, 3824, 4761, 4765, 4670, 4179, 4162, 4166, 4201, 4209, 4210, 4263, 4190, 4221, 5340, 4189, 4247, 4218,
    5527, 4135, 4139, 4608, 4609, 4141, 4223, 4261, 4281, 4285, 4204, 4207, 4274, 4668, 4231, 4239, 4244, 4245, 4742, 4253, 4683,
    4176, 5013, 3906, 4326, 4483, 6365, 4693, 4694, 4308, 4120, 4273, 4211, 4304, 4671, 4666, 4613, 4217, 4291, 4129, 4130, 4131,
    4132, 4133, 4134, 4136, 4137, 4138, 4140, 4143, 4144, 4145, 4146, 4147, 4151, 4153, 4154, 4155, 4157, 4158, 4159, 4160, 4161,
    4163, 4164, 4165, 4168, 4169, 4172, 4173, 4174, 4175, 4182, 4183, 4184, 4188, 4191, 4192, 4193, 4194, 4195, 4196, 4197, 4198,
    4199, 4200, 4205, 4206, 4208, 4212, 4213, 4215, 4216, 4219, 4220, 4224, 4227, 4229, 4232, 4236, 4241, 4242, 4243, 4246, 4249,
    4250, 4251, 4252, 4254, 4255, 4256, 4257, 4259, 4262, 4264, 4266, 4268, 4270, 4271, 4276, 4278, 4279, 4280, 4282, 4286, 4287,
    4288, 4292, 4293, 4295, 4297, 4298, 4302, 4303, 4306, 4307, 4309, 4310, 4311, 4315, 4316, 4317, 4318, 4319, 4600, 4601, 4602,
    4603, 4604, 4605, 4606, 4607, 4614, 4615, 4616, 4620, 4621, 4622, 4623, 4624, 4625, 4626, 4627, 4628, 4629, 4630, 4632, 4633,
    4636, 4637, 4638, 4639, 4640, 4641, 4642, 4643, 4644, 4646, 4657, 4658, 4659, 4660, 4662, 4663, 4664, 4665, 4667, 4672, 4673,
    4675, 4676, 4677, 4678, 4679, 4680, 4681, 4682, 4684, 4685, 4687, 4688, 4689, 4690, 4691, 4692, 4695, 4696, 4697, 4698, 4699,
    4700, 4701, 4702, 4703, 4704, 4705, 4706, 4707, 4708, 4709, 4710, 4711, 4712, 4713, 4714, 4715, 4716, 4717, 4718, 4719, 4720,
    4721, 4722, 4723, 4724, 4725, 4726, 4727, 4728, 4729, 4730, 4731, 4732, 4733, 4734, 4735, 4736, 4738, 4739, 4740, 4741, 4743,
    4744, 4745, 4747, 4748, 4749, 4750, 4751, 4752, 4753, 4754, 4756, 4758, 4760, 4762, 4763, 4764, 5228, 5229, 5233, 5246, 5252,
    5264, 5324, 5354, 5360, 5365, 5371, 5373, 5381, 5393, 5451, 5464, 5467, 5489, 5524, 5546, 5561, 5593, 5681, 5886, 6135, 6207,
    6311, 6322, 6325, 6706, 6783, 6881, 6883, 6892, 6894, 6980, 6983, 6987, 6990, 7035, 7037, 7039, 7041, 7073, 7084, 7086, 7133,
    7136, 7139, 7373, 7683, 7686, 7798, 7881, 7886, 8042, 8043, 8086, 8232, 8237, 8240, 8246, 8249, 8252, 8255, 8351, 8427, 8428,
    8431, 8545, 8685, 8694, 8699, 8818, 8860, 8888, 8900, 8902, 8907, 8949, 8972, 8975, 8978, 8981, 8984, 8987, 8990, 8993, 8996,
    9000, 9003, 9006, 9009, 9012, 9014, 9017, 9019, 9053, 9057, 9059, 9140, 9148, 9153, 9182, 9184, 9248, 9251, 9253, 9294, 9299,
    9309, 9333, 9364, 9372, 9380, 9384, 9403, 9453, 9470, 9474, 9475, 9547, 9696, 9702, 9739, 9755, 9758, 9763, 9777, 9782, 9866,
    9871, 9939, 9964, 9969, 9974, 9990,
]

PROJECTED = (
    # The world and the poles.
    [3857, 3395, 4087, 4088, 3832, 3994, 3785, 6933, 3410, 8857, 8858, 8859, 3031, 3032, 3033, 3413, 3995, 3996, 3976, 3408, 3409,
     3411, 3412, 3294, 6931, 6932, 5041, 5042, 5936, 5937, 5938, 3338]
    + R(3571, 3576) + R(5921, 5935) + R(6050, 6125)
    # Europe.
    + [3035, 3034, 2154, 27700, 2157, 2158, 28992, 31370, 3812, 3447, 2056, 21781, 31287, 3416, 5514, 5513, 2065, 5221, 8353, 8352,
       2180, 3120, 3328, 3067, 3006, 3021, 2400, 3152, 3057, 5325, 8088, 2100, 23700, 3346, 3301, 3300, 3059, 2462, 5243, 4839, 3068,
       4647, 8395, 3763, 5018, 20790, 20791, 27429, 27492, 27493, 3061, 3062, 3063, 3003, 3004, 6875, 6876, 3065, 3064, 2169, 3765,
       3766, 3794, 3912, 6316, 6870, 3844, 31700, 2039, 2192, 3907, 3908, 3909, 3910, 3911, 8677, 8678, 8679, 3909, 9945]
    + R(29900, 29903) + R(31254, 31259) + R(31281, 31297) + R(2176, 2179) + R(2171, 2175) + R(3329, 3335) + R(2391, 2394)
    + [3386, 3387] + R(3007, 3018) + R(3019, 3024) + R(3027, 3030) + R(3873, 3885) + R(3126, 3138) + R(5105, 5130)
    + R(3942, 3950) + R(27561, 27564) + R(27571, 27574) + R(27581, 27584) + R(27591, 27594) + R(3038, 3051) + R(5650, 5653)
    + R(5676, 5680) + R(5682, 5685) + R(3396, 3399) + R(2166, 2168) + R(31461, 31465) + R(2196, 2198) + R(4093, 4096)
    + R(3054, 3056) + R(2188, 2190) + R(5014, 5016) + R(7791, 7795) + R(2206, 2212) + R(2319, 2325) + R(5253, 5259) + R(5269, 5275)
    + R(5565, 5583) + R(6381, 6387) + R(28402, 28403) + R(20004, 20032) + R(2494, 2549) + R(2582, 2599) + R(3350, 3352)
    + R(23028, 23038) + R(25828, 25838) + R(31466, 31469) + R(2397, 2399) + R(28404, 28432) + R(3723, 3727)
    # Africa and the Middle East.
    + R(2046, 2055) + R(22275, 22293) + R(20135, 20138) + R(21035, 21037) + R(20934, 20936) + R(26331, 26332) + R(26391, 26393)
    + R(22991, 22994) + R(26191, 26195) + R(30491, 30494) + R(22391, 22392) + [22332, 2136, 2137, 22032, 22033, 29333, 29371, 29373,
       29375, 29377, 29379, 29381, 29383, 29385, 3106, 28191, 28192, 28193, 6984, 6991, 2318, 20436, 20437, 20438, 20439, 20440, 28600,
       2093, 3297, 3296, 3298, 3299, 32629, 2932, 2933, 3191, 3192, 3193, 3194, 3195, 3196, 3197, 3198, 3199, 3200, 3201, 3202, 3203,
       24500, 24547, 24548]
    # Asia.
    + [3414, 2326, 3826, 3825, 3827, 3828, 5179, 5186, 5187, 5185, 5188, 5174, 5175, 5176, 5177, 5178, 5181, 5182, 5183, 5184, 2097,
       2096, 2098, 5167, 5168, 5169, 5170, 5171, 5172, 5173, 5180, 3375, 3376, 3168, 29873, 3405, 3406, 5896, 5897, 5898, 5899, 24047,
       24048, 7755, 3121, 3122, 3123, 3124, 3125, 2308, 3001, 3002, 23830, 3857, 4390, 4391, 4392, 4393, 4394, 4395, 4396, 4397, 4398,
       3106, 9680, 9678, 32643, 32644, 3089]
    + R(2443, 2461) + R(6669, 6692) + R(3097, 3101) + R(2401, 2442) + R(21413, 21423) + R(21453, 21463) + R(2327, 2390)
    + R(4491, 4554) + R(24378, 24383) + R(23830, 23853) + R(23866, 23872) + R(23877, 23894) + R(25391, 25395) + R(3373, 3374)
    + R(7851, 7859) + R(32201, 32260) + R(32301, 32360) + R(32401, 32460) + R(32501, 32560)
    # Australia and Oceania.
    + [3111, 3110, 3577, 3112, 3308, 3107, 7845, 7899, 8058, 8059, 9473, 3109, 28348, 2193, 27200, 27291, 27292, 3851, 3852, 3460,
       3832, 3141, 3142, 2955, 5887, 3843]
    + R(20248, 20258) + R(20348, 20358) + R(28348, 28358) + R(7846, 7859) + R(2105, 2132) + R(27205, 27232) + R(2133, 2135)
    # The Americas.
    + [5070, 5069, 5071, 5072, 6350, 2163, 9311, 3338, 2964, 3467, 3468, 6393, 3978, 3979, 3347, 3348, 3005, 3153, 3174, 3175, 3083,
       3081, 3082, 3085, 3086, 3087, 3309, 3310, 3311, 3070, 3071, 3078, 3079, 3089, 3090, 3091, 3092, 3161, 3162, 2953, 2954, 3857,
       5880, 29101, 5641, 5361, 5362, 3116, 3114, 3115, 3117, 3118, 9377, 6362, 6372, 2202, 2203, 2201, 5367, 5382, 5383, 5396, 5469,
       5472, 5490, 5559, 5463, 32061, 32062, 3814, 3815, 3816, 3158, 3159, 3160, 2294, 2295, 2290, 2291, 2292, 3761, 3762, 3400, 3401,
       3402, 3403, 3799, 3800, 3801, 3802, 26912, 26918, 2138, 2139, 2140, 2141, 2142, 2143, 2144, 2145, 2146, 2147, 2148, 2149, 2150,
       2151, 2152, 2153, 3154, 3155, 3156, 3157, 22780, 4462, 5639, 3833, 5343, 5344, 5345, 5346, 5347, 5348, 5349, 5355, 5356, 5357,
       9265, 9712, 9713, 6703, 5559, 5389, 5387, 5388, 31370, 2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026,
       2027, 2028, 2029, 2030, 2031, 2032, 2033, 2034, 2035]
    + R(2944, 2962) + R(32181, 32199) + R(26901, 26923) + R(26701, 26722) + R(3742, 3751) + R(3707, 3722) + R(6328, 6348)
    + R(2225, 2289) + R(2759, 2968) + R(3465, 3552) + R(3553, 3760) + R(6355, 6627) + R(26729, 26799) + R(26929, 26998)
    + R(32001, 32060) + R(32100, 32161) + R(3435, 3446) + R(3417, 3434) + R(3448, 3464) + R(2965, 2968) + R(2992, 2994) + R(3359, 3366)
    + R(3404, 3407) + R(3432, 3438) + R(3455, 3459) + R(3479, 3552) + R(3582, 3600) + R(3613, 3646) + R(3649, 3700) + R(3728, 3760)
    + R(31965, 31985) + R(29168, 29172) + R(29187, 29195) + R(22171, 22177) + R(22181, 22187) + R(22191, 22197) + R(21896, 21899)
    + R(24817, 24821) + R(24877, 24882) + R(4484, 4489) + R(6366, 6371) + R(31986, 32000) + R(5463, 5463) + R(31891, 31900)
    + R(32601, 32660) + R(32701, 32760) + [32661, 32761]
)

# The systems that are computed in ProjectionCodes.cpp and are not put into the table (but their datums are).
# The systems that the C++ code derives from the code: the zones of UTM on the three world datums.
# (The zones on other datums are in the table, because the choice of the datum transformation depends on the area of use.)
FAMILIES = (R(32601, 32660) + R(32701, 32760) + R(32201, 32260) + R(32301, 32360) + R(32401, 32460) + R(32501, 32560)
            + [32661, 32761])
FAMILY_DATUMS = [4326, 4322, 4324]
# The zones of UTM whose areas of use in the registry are not six degrees of longitude from the equator to 84 degrees
# north (or to 80 degrees south). `ProjectionCodes.cpp` has the same exceptions.
FAMILY_EXTENT_EXCEPTIONS = {32629: (-12.01, 0.0, -6.0, 84.01)}


def family_extent(code):
    """The area of use of a system of `FAMILIES` as `ProjectionCodes.cpp` computes it."""
    if code in FAMILY_EXTENT_EXCEPTIONS:
        return FAMILY_EXTENT_EXCEPTIONS[code]
    if code == 32661:
        return (-180.0, 60.0, 180.0, 90.0)
    if code == 32761:
        return (-180.0, -90.0, 180.0, -60.0)
    zone = code % 100
    south = (code // 100) % 2 == 1
    west = -180.0 + 6 * (zone - 1)
    return (west, -80.0 if south else 0.0, west + 6.0, 0.0 if south else 84.0)

# Systems that are not in the EPSG registry (or are there in a form that the rules below do not cover).
MANUAL = {
    # The spherical Mercator of the web maps under its other codes.
    3785: ('E', 4326, 'proj=webmerc'),
    # PostGIS takes this one from its own definition: a sphere with a null transformation to WGS 84, so the latitudes
    # become geocentric (the result is up to 40 km from the one of EPSG:3857).
    900913: ('E', 900913, 'proj=merc lon_0=0 k=1 x_0=0 y_0=0'),
    102100: ('S', 4326, 'proj=webmerc'),
    102113: ('S', 4326, 'proj=webmerc'),
    # The projections of the world of ESRI.
    54001: ('S', 4326, 'proj=eqc lat_ts=0 lat_0=0 lon_0=0 x_0=0 y_0=0'),
    54002: ('S', 4326, 'proj=eqc lat_ts=60 lat_0=0 lon_0=0 x_0=0 y_0=0'),
    54003: ('S', 4326, 'proj=mill R_A lon_0=0 x_0=0 y_0=0'),
    54004: ('S', 4326, 'proj=merc lat_ts=0 lon_0=0 x_0=0 y_0=0'),
    54008: ('S', 4326, 'proj=sinu lon_0=0 x_0=0 y_0=0'),
    54009: ('S', 4326, 'proj=moll lon_0=0 x_0=0 y_0=0'),
    54012: ('S', 4326, 'proj=eck4 lon_0=0 x_0=0 y_0=0'),
    54029: ('S', 4326, 'proj=vandg R_A lon_0=0 x_0=0 y_0=0'),
    54030: ('S', 4326, 'proj=robin lon_0=0 x_0=0 y_0=0'),
    54034: ('S', 4326, 'proj=cea lat_ts=0 lon_0=0 x_0=0 y_0=0'),
    54035: ('S', 4326, 'proj=eqearth lon_0=0 x_0=0 y_0=0'),
    102001: ('S', 4269, 'proj=aea lat_0=40 lon_0=-96 lat_1=50 lat_2=70 x_0=0 y_0=0'),
    102002: ('S', 4269, 'proj=lcc lat_0=40 lon_0=-96 lat_1=50 lat_2=70 x_0=0 y_0=0'),
    102003: ('S', 4269, 'proj=aea lat_0=37.5 lon_0=-96 lat_1=29.5 lat_2=45.5 x_0=0 y_0=0'),
    102004: ('S', 4269, 'proj=lcc lat_0=39 lon_0=-96 lat_1=33 lat_2=45 x_0=0 y_0=0'),
    102005: ('S', 4269, 'proj=eqdc lat_0=39 lon_0=-96 lat_1=33 lat_2=45 x_0=0 y_0=0'),
    102008: ('S', 4269, 'proj=aea lat_0=40 lon_0=-96 lat_1=20 lat_2=60 x_0=0 y_0=0'),
    102009: ('S', 4269, 'proj=lcc lat_0=40 lon_0=-96 lat_1=20 lat_2=60 x_0=0 y_0=0'),
    102039: ('S', 4269, 'proj=aea lat_0=23 lon_0=-96 lat_1=29.5 lat_2=45.5 x_0=0 y_0=0'),
}

# A geographic system with another prime meridian: the datum is the one of the system with the meridian of Greenwich.
GREENWICH_SIBLING = {4807: 4275, 4818: 4156, 4805: 4312, 4811: 4304, 4816: 4223, 4802: 4218, 4803: 4207, 4806: 4265, 4813: 4211,
                     4814: 4308, 4815: 4120, 4817: 4273, 4820: 4613, 4821: 4671, 4904: 4666, 4801: 4217, 4809: 4313, 4810: 4297}

# Datums where PostGIS with PROJ does not do what the rules of `candidates_of` say: the code of the only transformation it applies.
DATUM_SINGLE_OVERRIDE = {4149: 1766}

# Datums that are not systems of the registry: the ellipsoid and the name. Such a datum has the null transformation to WGS 84
# in the whole world (so the coordinates go through the geocentric ones from its ellipsoid to the one of WGS 84).
PSEUDO_DATUMS = {900913: ('R=6378137', 'the sphere of the SRID 900913 of PostGIS')}

# The codes of the drop list are left out because PostGIS with PROJ does something for them that the C++ code does not
# reproduce (a transformation through a third datum, offsets of the geographic coordinates, an area of use without bounds,
# another list of candidates for a system with a prime meridian that is not Greenwich): one code or `datum <code>` per line.

# The transformations that PROJ puts before the other ones of their datums whatever the areas and the accuracies
# (GDA94 and GDA2020 to WGS 84 without a shift).
PRIORITY = {1150, 8450}

# The grids of shifts that the installation of PROJ, whose results the tests compare with, has. Grids are not supported:
# where such a grid covers an area that no transformation by parameters of its datum covers, the most general
# transformation of the datum stands for it there.
INSTALLED_GRIDS = {'BETA2007.gsb', 'ntf_r93.gsb', 'rgf93_ntf.gsb', 'nzgd2kgrid0005.gsb'}

ARCSEC = math.pi / 180 / 3600


def helmert_rows(src, dst):
    """The transformations by parameters between two geographic systems of the registry, in either direction,
    with their areas of use (a transformation with several areas gives several rows)."""
    q = """select h.auth_name, h.code, h.name, h.method_name, h.source_crs_code, h.target_crs_code, h.accuracy, h.tx, h.ty, h.tz,
    h.rx, h.ry, h.rz, h.scale_difference, h.rotation_uom_code, h.scale_difference_uom_code, h.deprecated,
    e.west_lon, e.south_lat, e.east_lon, e.north_lat, e.name, h.rate_tx, h.px, h.translation_uom_code
    from helmert_transformation h join usage u on u.object_table_name='helmert_transformation' and u.object_auth_name=h.auth_name
    and u.object_code=h.code join extent e on e.auth_name=u.extent_auth_name and e.code=u.extent_code
    where ((h.source_crs_code=? and h.target_crs_code=?) or (h.source_crs_code=? and h.target_crs_code=?))
    and h.source_crs_auth_name='EPSG' and h.target_crs_auth_name='EPSG' order by h.auth_name, h.code"""
    return list(c.execute(q, (src, dst, dst, src)))


def grid_rows(src, dst):
    """The same for the transformations by grids."""
    q = """select h.auth_name, h.code, h.name, h.method_name, h.source_crs_code, h.target_crs_code, h.accuracy, h.grid_name,
    h.deprecated, e.west_lon, e.south_lat, e.east_lon, e.north_lat, e.name
    from grid_transformation h join usage u on u.object_table_name='grid_transformation' and u.object_auth_name=h.auth_name
    and u.object_code=h.code join extent e on e.auth_name=u.extent_auth_name and e.code=u.extent_code
    where ((h.source_crs_code=? and h.target_crs_code=?) or (h.source_crs_code=? and h.target_crs_code=?))
    order by h.auth_name, h.code"""
    return list(c.execute(q, (src, dst, dst, src)))


def uom_angle(code):
    # 9104 arc-second, 9101 radian, 9109 microradian, 9113 centesimal second, 1031 milliarc-second
    return {9104: ARCSEC, 9101: 1.0, 9109: 1e-6, 9113: math.pi / 200 / 10000, 1031: ARCSEC / 1000}[code]


def uom_scale(code):
    # 9202 parts per million, 1028 parts per billion, 9201 unity
    return {9202: 1e-6, 1028: 1e-9, 9201: 1.0}[code]


def uom_length(code):
    # 9001 metre, 1025 millimetre, 1033 centimetre
    return {9001: 1.0, 1025: 1e-3, 1033: 1e-2}[code]


class Op:
    """A transformation by parameters of the registry, in the position vector convention."""
    is_grid = False

    def __init__(self, row):
        (self.auth, self.code, self.name, self.method, self.src, self.dst, self.accuracy, tx, ty, tz, rx, ry, rz, ds,
         ruom, suom, self.deprecated, self.w, self.s, self.e, self.n, self.area_name, rate_tx, px, tuom) = row
        # The translations of the registry are in metres, and in millimetres or centimetres for the recent frames.
        k = uom_length(tuom)
        self.t = (tx, ty, tz) if k == 1.0 else tuple(float('%.15g' % (v * k)) for v in (tx, ty, tz))
        k = uom_angle(ruom) if ruom else 0
        self.r = ((rx or 0) * k, (ry or 0) * k, (rz or 0) * k)
        self.ds = (ds or 0) * (uom_scale(suom) if suom else 0)
        if 'Coordinate Frame' in self.method or '(CF' in self.method:
            self.r = tuple(-v for v in self.r)
        self.time_dependent = rate_tx is not None
        self.has_pivot = px is not None

    def area(self):
        w = self.e - self.w
        if w < 0:
            w += 360
        return w * (self.n - self.s)

    def contains_box(self, other):
        """The area of `other` is inside the area of this one (the areas across the antimeridian are not compared)."""
        if self.w > self.e or other.w > other.e:
            return False
        return self.w <= other.w and other.e <= self.e and self.s <= other.s and other.n <= self.n

    def towgs84(self, code):
        """The seven parameters in the direction from the system `code` to the other one: metres, arc seconds, ppm."""
        sign = 1 if self.src == code else -1
        return [sign * v for v in self.t] + [sign * v / ARCSEC for v in self.r] + [sign * self.ds * 1e6]


class GridOp:
    is_grid = True

    def __init__(self, row):
        (self.auth, self.code, self.name, self.method, self.src, self.dst, self.accuracy, self.grid, self.deprecated,
         self.w, self.s, self.e, self.n, self.area_name) = row
        self.installed = self.grid in INSTALLED_GRIDS

    area = Op.area


def superseded_by(table, code):
    return [(r[0], r[1]) for r in c.execute(
        "select replacement_table_name, replacement_code from supersession where superseded_table_name=? "
        "and superseded_auth_name='EPSG' and superseded_code=? and same_source_target_crs=1", (table, code))]


def known_accuracy(o):
    return o.accuracy is not None and o.accuracy < 999


def candidates_of(code):
    """The transformations between the datum `code` and WGS 84 that PROJ considers: the ones of the registry that are
    neither deprecated, nor superseded, nor dependent on time, and the grids that are installed. If there is none,
    the ones to ETRS89, which is WGS 84 for PROJ; if there is none either, the superseded ones."""
    helmerts = [Op(r) for r in helmert_rows(code, 4326)]
    helmerts = [o for o in helmerts if o.auth == 'EPSG' and not o.deprecated and not o.time_dependent]
    grids = [GridOp(r) for r in grid_rows(code, 4326)]
    grids = [g for g in grids if g.auth == 'EPSG' and not g.deprecated]
    present = {('helmert_transformation', o.code) for o in helmerts} | {('grid_transformation', g.code) for g in grids}
    kept_h = [o for o in helmerts if not any(r in present for r in superseded_by('helmert_transformation', o.code))]
    kept_g = [g for g in grids if not any(r in present for r in superseded_by('grid_transformation', g.code))]
    if not kept_h and not any(g.installed for g in kept_g):
        via = [Op(r) for r in helmert_rows(code, 4258)] if code != 4258 else []
        via = [o for o in via if o.auth == 'EPSG' and not o.deprecated and not o.time_dependent]
        via = [o for o in via if not superseded_by('helmert_transformation', o.code)]
        if via:
            kept_h = via
            kept_g = []
        elif helmerts:
            kept_h = helmerts
    cands = kept_h + [g for g in kept_g if g.installed]
    # The order of PROJ for a system without an area of use: it decides which area a transformation with several areas
    # is listed with, and the order of the substitutes of the grids.
    cands.sort(key=lambda o: o.name, reverse=True)
    cands.sort(key=lambda o: (0 if known_accuracy(o) else 1, -o.area(), o.accuracy if o.accuracy is not None else 1e9,
                              1 if o.is_grid else 0, len(o.name) + (0 if o.src == 4326 else 11)))
    cands.sort(key=lambda o: 0 if o.code in PRIORITY else 1)
    return cands


DESCRIPTIONS = {}


def is_offshore(o):
    """PROJ looks for "- offshore" in the description of the area of use (not in its name)."""
    table = 'grid_transformation' if o.is_grid else 'helmert_transformation'
    key = (table, o.auth, o.code)
    if key not in DESCRIPTIONS:
        rows = c.execute("""select e.description from usage u join extent e on e.auth_name=u.extent_auth_name
            and e.code=u.extent_code where u.object_table_name=? and u.object_auth_name=? and u.object_code=?""",
                         (table, o.auth, o.code)).fetchall()
        DESCRIPTIONS[key] = rows[0][0] if rows else ''
    return '- offshore' in (DESCRIPTIONS[key] or '')


def load_pivots():
    """The points about which the transformations of Molodensky and Badekas rotate (in metres)."""
    res = {}
    for row in c.execute("select code, px, py, pz, pivot_uom_code from helmert_transformation "
                         "where auth_name='EPSG' and px is not null"):
        if row[4] != 9001:
            raise SystemExit('the pivot of the transformation %d is not in metres' % row[0])
        res[row[0]] = (row[1], row[2], row[3])
    return res


def num(v):
    v = float(v)
    if v == int(v) and abs(v) < 1e15:
        return str(int(v))
    return repr(v)


def sexagesimal(v):
    """EPSG unit 9110: DDD.MMSSsss as a number."""
    s = '%.10f' % abs(v)
    d, frac = s.split('.')
    m = int(frac[0:2])
    sec = float(frac[2:4] + '.' + frac[4:])
    res = int(d) + m / 60.0 + sec / 3600.0
    return -res if v < 0 else res


def angle(value, uom):
    uom = int(uom)
    if uom in (9102, 9122):
        return float(value)
    if uom == 9110:
        return float('%.15g' % sexagesimal(float(value)))
    if uom == 9105:
        return float('%.15g' % (float(value) * 0.9))
    if uom == 9101:
        return float('%.15g' % math.degrees(float(value)))
    if uom == 9104:
        return float('%.15g' % (float(value) / 3600.0))
    raise ValueError('angle unit %s' % uom)


def unit_factor(uom):
    r = c.execute("select conv_factor, type from unit_of_measure where auth_name='EPSG' and code=?", (int(uom),)).fetchone()
    return r[0]


def length(value, uom):
    return float('%.15g' % (float(value) * unit_factor(uom)))


def scale(value, uom):
    uom = int(uom)
    if uom == 9201:
        return float(value)
    if uom == 9202:
        return 1 + float(value) * 1e-6
    raise ValueError('scale unit %s' % uom)


def conversion_params(auth, code):
    row = c.execute("select * from conversion_table where auth_name=? and code=?", (auth, code)).fetchone()
    if row is None:
        return None, None
    cols = [d[0] for d in c.execute("select * from conversion_table limit 0").description]
    rec = dict(zip(cols, row))
    params = {}
    for i in range(1, 8):
        pc = rec.get('param%d_code' % i)
        if pc is not None:
            params[int(pc)] = (rec['param%d_value' % i], rec['param%d_uom_code' % i])
    return int(rec['method_code']), params


def geographic_info(code):
    """(ellipsoid string, prime meridian in degrees, is in degrees and 2D) of a geographic CRS."""
    r = c.execute("""select g.type, e.semi_major_axis, e.inv_flattening, e.semi_minor_axis, e.uom_code, pm.longitude, pm.uom_code,
        g.coordinate_system_code, g.deprecated, g.name
        from geodetic_crs g join geodetic_datum d on d.auth_name=g.datum_auth_name and d.code=g.datum_code
        join ellipsoid e on e.auth_name=d.ellipsoid_auth_name and e.code=d.ellipsoid_code
        join prime_meridian pm on pm.auth_name=d.prime_meridian_auth_name and pm.code=d.prime_meridian_code
        where g.auth_name='EPSG' and g.code=?""", (code,)).fetchone()
    if r is None:
        return None
    typ, a, rf, b, uom, pm_lon, pm_uom, cs, deprecated, name = r
    a = a * unit_factor(uom)
    if rf is not None and rf != 0:
        ell = 'a=%s rf=%s' % (num(a), num(rf))
    elif b is not None and abs(b * unit_factor(uom) - a) > 1e-9:
        ell = 'a=%s b=%s' % (num(a), num(b * unit_factor(uom)))
    else:
        ell = 'R=%s' % num(a)
    pm = angle(pm_lon, pm_uom)
    axes = c.execute("select orientation, uom_code from axis where coordinate_system_auth_name='EPSG' and coordinate_system_code=? "
                     "order by coordinate_system_order", (cs,)).fetchall()
    degrees = all(int(u) in (9102, 9122) for _, u in axes)
    return {'type': typ, 'ellipsoid': ell, 'pm': pm, 'degrees': degrees and typ == 'geographic 2D', 'name': name, 'deprecated': deprecated}


def conversion_string(method, p, axes_units):
    """The parameters of the PROJ string of a conversion of the registry; None if the method is not implemented."""
    def lat(code):
        return num(angle(*p[code]))

    def lon(code):
        return num(angle(*p[code]))

    def met(code):
        return num(length(*p[code]))

    def sc(code):
        return num(scale(*p[code]))

    if method in (9807, 9808):
        s = 'proj=tmerc lat_0=%s lon_0=%s k=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), sc(8805), met(8806), met(8807))
    elif method == 9801:
        s = 'proj=lcc lat_1=%s lat_0=%s lon_0=%s k_0=%s x_0=%s y_0=%s' % (lat(8801), lat(8801), lon(8802), sc(8805), met(8806), met(8807))
    elif method == 9802:
        s = 'proj=lcc lat_0=%s lon_0=%s lat_1=%s lat_2=%s x_0=%s y_0=%s' % (lat(8821), lon(8822), lat(8823), lat(8824), met(8826), met(8827))
    elif method == 1051:
        s = 'proj=lcc lat_0=%s lon_0=%s lat_1=%s lat_2=%s x_0=%s y_0=%s k_0=%s' % (
            lat(8821), lon(8822), lat(8823), lat(8824), met(8826), met(8827), sc(1038))
    elif method == 9804:
        if float(p[8801][0]) != 0:
            return None
        s = 'proj=merc lon_0=%s k=%s x_0=%s y_0=%s' % (lon(8802), sc(8805), met(8806), met(8807))
    elif method == 9805:
        s = 'proj=merc lat_ts=%s lon_0=%s x_0=%s y_0=%s' % (lat(8823), lon(8802), met(8806), met(8807))
    elif method == 1024:
        if float(p[8802][0]) != 0 or float(p[8806][0]) != 0 or float(p[8807][0]) != 0:
            return None
        s = 'proj=webmerc'
    elif method == 9809:
        s = 'proj=sterea lat_0=%s lon_0=%s k=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), sc(8805), met(8806), met(8807))
    elif method == 9810:
        s = 'proj=stere lat_0=%s lon_0=%s k=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), sc(8805), met(8806), met(8807))
    elif method == 9829:
        ts = angle(*p[8832])
        s = 'proj=stere lat_0=%s lat_ts=%s lon_0=%s x_0=%s y_0=%s' % ('90' if ts > 0 else '-90', num(ts), lon(8833), met(8806), met(8807))
    elif method in (9812, 9815):
        azimuth = angle(*p[8813])
        rectified = angle(*p[8814])
        if abs(azimuth - 90) < 1e-4 and abs(rectified - 90) < 1e-4:
            if method != 9815:
                return None
            s = 'proj=somerc lat_0=%s lon_0=%s k_0=%s x_0=%s y_0=%s' % (lat(8811), lon(8812), sc(8815), met(8816), met(8817))
        elif method == 9812:
            s = 'proj=omerc no_uoff lat_0=%s lonc=%s alpha=%s gamma=%s k=%s x_0=%s y_0=%s' % (
                lat(8811), lon(8812), num(azimuth), num(rectified), sc(8815), met(8806), met(8807))
        else:
            s = 'proj=omerc lat_0=%s lonc=%s alpha=%s gamma=%s k=%s x_0=%s y_0=%s' % (
                lat(8811), lon(8812), num(azimuth), num(rectified), sc(8815), met(8816), met(8817))
    elif method == 9822:
        s = 'proj=aea lat_0=%s lon_0=%s lat_1=%s lat_2=%s x_0=%s y_0=%s' % (lat(8821), lon(8822), lat(8823), lat(8824), met(8826), met(8827))
    elif method == 9820:
        s = 'proj=laea lat_0=%s lon_0=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), met(8806), met(8807))
    elif method == 1027:
        s = 'proj=laea lat_0=%s lon_0=%s x_0=%s y_0=%s R_A' % (lat(8801), lon(8802), met(8806), met(8807))
    elif method == 9818:
        s = 'proj=poly lat_0=%s lon_0=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), met(8806), met(8807))
    elif method in (9819, 1041):
        s = 'proj=krovak lat_0=%s lon_0=%s alpha=%s k=%s x_0=%s y_0=%s' % (
            lat(8811), lon(8833), num(angle(*p[1036])), sc(8819), met(8806), met(8807))
        if method == 9819:
            s += ' axis=swu'
    elif method == 9806:
        s = 'proj=cass lat_0=%s lon_0=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), met(8806), met(8807))
    elif method == 9811:
        s = 'proj=nzmg lat_0=%s lon_0=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), met(8806), met(8807))
    elif method in (1028, 1029):
        s = 'proj=eqc lat_ts=%s lat_0=0 lon_0=%s x_0=%s y_0=%s' % (lat(8823), lon(8802), met(8806), met(8807))
    elif method == 9835:
        s = 'proj=cea lat_ts=%s lon_0=%s x_0=%s y_0=%s' % (lat(8823), lon(8802), met(8806), met(8807))
    elif method == 9834:
        s = 'proj=cea lat_ts=%s lon_0=%s x_0=%s y_0=%s R_A' % (lat(8823), lon(8802), met(8806), met(8807))
    elif method == 1078:
        s = 'proj=eqearth lon_0=%s x_0=%s y_0=%s' % (lon(8802), met(8806), met(8807))
    elif method == 9840:
        s = 'proj=ortho lat_0=%s lon_0=%s x_0=%s y_0=%s' % (lat(8801), lon(8802), met(8806), met(8807))
    else:
        return None

    orientations = [o for o, _ in axes_units]
    west = 'west' in orientations
    south = 'south' in orientations
    if method == 9819:
        pass
    elif west and south:
        s += ' axis=wsu' if orientations[0] == 'west' else ' axis=swu'
    elif west:
        s += ' axis=wnu'
    elif south:
        s += ' axis=esu'
    uoms = set(int(u) for _, u in axes_units)
    if len(uoms) != 1:
        return None
    uom = uoms.pop()
    if uom == 9003:
        s += ' units=us-ft'
    elif uom == 9002:
        s += ' units=ft'
    elif uom != 9001:
        s += ' to_meter=%s' % num(unit_factor(uom))
    return s


def projected_entry(code):
    r = c.execute("select name, coordinate_system_code, geodetic_crs_auth_name, geodetic_crs_code, conversion_auth_name, conversion_code, "
                  "deprecated from projected_crs where auth_name='EPSG' and code=?", (code,)).fetchone()
    if r is None:
        return None, 'not in the registry'
    name, cs, gauth, gcode, cauth, ccode, deprecated = r
    if gauth != 'EPSG' or cauth is None:
        return None, 'no conversion'
    gcode = int(gcode)
    g = geographic_info(gcode)
    if g is None:
        return None, 'base geographic CRS %s' % gcode
    method, params = conversion_params(cauth, ccode)
    if method is None:
        return None, 'no conversion'
    axes = c.execute("select orientation, uom_code from axis where coordinate_system_auth_name='EPSG' and coordinate_system_code=? "
                     "order by coordinate_system_order", (cs,)).fetchall()
    try:
        s = conversion_string(method, params, axes)
    except (KeyError, ValueError) as e:
        return None, 'method %d: %r' % (method, e)
    if s is None:
        return None, 'method %d is not implemented' % method
    datum = gcode
    if g['pm'] != 0:
        if gcode not in GREENWICH_SIBLING:
            return None, 'prime meridian of %d' % gcode
        s += ' pm=%s' % num(g['pm'])
        datum = GREENWICH_SIBLING[gcode]
    return {'code': code, 'name': name, 'datum': datum, 'conversion': s, 'deprecated': deprecated}, None


def extent_of(table, code, authority='EPSG'):
    r = c.execute("""select min(e.west_lon), min(e.south_lat), max(e.east_lon), max(e.north_lat), count(*) from usage u
        join extent e on e.auth_name=u.extent_auth_name and e.code=u.extent_code
        where u.object_table_name=? and u.object_auth_name=? and u.object_code=?""", (table, authority, code)).fetchone()
    if r is None or r[0] is None:
        return None
    if r[4] > 1:
        r2 = c.execute("""select e.west_lon, e.south_lat, e.east_lon, e.north_lat from usage u
            join extent e on e.auth_name=u.extent_auth_name and e.code=u.extent_code
            where u.object_table_name=? and u.object_auth_name=? and u.object_code=? limit 1""", (table, authority, code)).fetchone()
        return r2
    return r[:4]


def wrap_string(s, indent='    '):
    """A C++ string literal on one or more lines of at most 140 characters."""
    line = '%s"%s",' % (indent, s)
    if len(line) <= 140:
        return [line]
    words = s.split(' ')
    lines = []
    cur = ''
    for w in words:
        if len(indent) + len(cur) + len(w) + 4 > 136:
            lines.append('%s"%s "' % (indent, cur))
            cur = w
        else:
            cur = (cur + ' ' + w) if cur else w
    lines.append('%s"%s",' % (indent if not lines else indent + '    ', cur))
    for i in range(1, len(lines) - 1):
        lines[i] = '    ' + lines[i]
    return lines


def load_drop_list(path):
    codes = set()
    datums = set()
    for line in open(path):
        line = line.split('#')[0].strip()
        if not line:
            continue
        if line.startswith('datum'):
            datums.add(int(line.split()[1]))
        else:
            codes.add(int(line.split()[0]))
    return codes, datums


def name_rank(o):
    """The last criteria of the order of PROJ: the shorter name first, then the greater name first."""
    return (len(o.name), tuple(-ord(ch) for ch in o.name))


# ---------------------------------------------------------------------------------------------------------------------
# The transformations between two datums of which neither is WGS 84.
#
# PROJ searches the registry for the transformations between the two geographic systems: the direct ones, the ones through
# a third system (two transformations), the ones of the members of a datum ensemble. The C++ code does the same search
# (see `ProjectionDatumPair.cpp`) on the tables that are made here: every transformation of the registry that has a
# built-in datum at one end and a geographic system at the other, and what the search needs to know about the systems.

# The methods of the transformations by parameters: the convention of the rotations (1: position vector, -1: coordinate
# frame) and whether the rotation matrix is the exact one (not the one for small angles). A method that is not listed
# stops the script: its parameters would be misread.
HELMERT_METHODS = {
    9603: (1, False), 1031: (1, False),
    9606: (1, False), 1033: (1, False), 1053: (1, False), 1065: (1, False), 1061: (1, False), 1063: (1, False),
    9607: (-1, False), 1032: (-1, False), 1056: (-1, False), 1066: (-1, False), 9636: (-1, False), 1034: (-1, False),
    1149: (-1, False), 1133: (-1, True), 1140: (-1, True),
}

PAIR_HELMERT, PAIR_GRID, PAIR_OTHER, PAIR_CONCATENATED = 0, 1, 2, 3
PAIR_AUTHORITIES = ('EPSG', 'PROJ')


class PairOp:
    """A transformation of the registry between two geographic systems."""

    def __init__(self):
        self.auth = self.code = self.table = self.name = None
        self.src = self.dst = None
        self.accuracy = -1.0
        self.box = None
        self.offshore = False
        self.unnamed = False
        self.kind = PAIR_OTHER
        self.params = [0.0] * 7
        self.pivot = (0.0, 0.0, 0.0)
        self.exact = False
        self.time = False
        self.replaced = False
        self.replacements = []
        self.steps = []
        self.middle = 0
        self.index = -1
        self.ensemble_null = False
        self.unknown_grid = False

    def key(self):
        return (self.table, self.auth, str(self.code))

    def is_null(self):
        return self.kind == PAIR_HELMERT and not any(self.params)

    def translation(self):
        """Only the three translations (PROJ merges two such steps into one)."""
        return self.kind == PAIR_HELMERT and not any(self.params[3:]) and not any(self.pivot)


class PairSystem:
    """A geographic system of the registry as the search sees it."""

    def __init__(self):
        self.code = 0
        self.name = ''
        self.datum = None
        self.box = None
        self.date = 0
        self.ensemble = False
        self.alias = 0
        self.builtin = False


def first_usage(table, auth, code):
    """The area of use that PROJ takes for an object: the first of its usages in the order of PROJ."""
    if table == 'geodetic_crs' and auth == 'EPSG' and int(code) == 4326:
        # PROJ takes the area of use of WGS 84 from an earlier version of the registry.
        return (-180.0, -90.0, 180.0, 90.0, 'World.')
    rows = c.execute("""select (case when s.scope like '%large scale%' then 0 else 1 end), u.auth_name, u.code,
        e.west_lon, e.south_lat, e.east_lon, e.north_lat, e.description from usage u
        join extent e on e.auth_name = u.extent_auth_name and e.code = u.extent_code
        join scope s on s.auth_name = u.scope_auth_name and s.code = u.scope_code
        where u.object_table_name = ? and u.object_auth_name = ? and u.object_code = ?
        and not (u.extent_auth_name = 'PROJ' and u.extent_code = 'EXTENT_UNKNOWN')
        and not (u.scope_auth_name = 'PROJ' and u.scope_code = 'SCOPE_UNKNOWN')""", (table, auth, code)).fetchall()
    if not rows:
        return None
    rows.sort(key=lambda r: (r[0], r[1], str(r[2])))
    r = rows[0]
    if r[3] is None:
        return None
    return (float(r[3]), float(r[4]), float(r[5]), float(r[6]), r[7] or '')


def known_grid(name):
    """PROJ knows where to get the grid (so it keeps a transformation by this grid as a candidate that it cannot apply)."""
    if not name:
        return True
    r = c.execute("select url, open_license from grid_alternatives where original_grid_name = ?", (name,)).fetchone()
    return r is not None and bool(r[0]) and r[1] == 1


def geographic_2d_codes():
    return {int(r[0]) for r in c.execute("select code from geodetic_crs where auth_name = 'EPSG' and type = 'geographic 2D'")
            if str(r[0]).isdigit()}


def pair_tables(datum_codes):
    """The tables for the search between two datums: (`ops`, `systems`, `members`).

    `ops`: the transformations (`PairOp`), in the order of the kinds, the authorities and the codes;
    `systems`: {code: `PairSystem`} of every system that an end of a transformation or a member of an ensemble is;
    `members`: [(the system with a datum ensemble, a system of a member of the ensemble, the area of the datum of the member)].
    """
    geographic = geographic_2d_codes()
    builtin = set(datum_codes) - set(PSEUDO_DATUMS)
    # A transformation is of use to the search if it starts or ends at a built-in datum other than WGS 84
    # (the transformations between WGS 84 and such a datum are the steps through WGS 84).
    wanted = builtin - {4326}

    def ends(sa, sc, ta, tc):
        if sa != 'EPSG' or ta != 'EPSG' or not str(sc).isdigit() or not str(tc).isdigit():
            return None
        sc, tc = int(sc), int(tc)
        if sc not in geographic or tc not in geographic or sc == tc:
            return None
        return sc, tc

    def base(table, auth, code, name, description, sc, tc, accuracy):
        o = PairOp()
        o.auth, o.code, o.table, o.name, o.src, o.dst = auth, code, table, name, sc, tc
        o.accuracy = float(accuracy) if accuracy is not None else -1.0
        usage = first_usage(table, auth, code)
        if usage is None:
            raise SystemExit('the transformation %s:%s has no area of use' % (auth, code))
        o.box = usage[:4]
        o.offshore = '- offshore' in usage[4]
        o.unnamed = usage[4] in ('', 'unknown')
        o.replaced = 'Replaced by' in (description or '')
        o.replacements = [(r[0], str(r[1])) for r in c.execute(
            """select replacement_auth_name, replacement_code from supersession where superseded_table_name = ?
            and superseded_auth_name = ? and superseded_code = ? and replacement_table_name = superseded_table_name
            and same_source_target_crs = 1""", (table, auth, code))]
        return o

    found = {}

    # The transformations by parameters.
    q = """select h.auth_name, h.code, h.name, h.method_name, h.source_crs_code, h.target_crs_code, h.accuracy, h.tx, h.ty, h.tz,
        h.rx, h.ry, h.rz, h.scale_difference, h.rotation_uom_code, h.scale_difference_uom_code, h.deprecated,
        0, 0, 0, 0, '', h.rate_tx, h.px, h.translation_uom_code, h.source_crs_auth_name, h.target_crs_auth_name, h.method_code,
        h.description, h.py, h.pz, h.pivot_uom_code, h.method_auth_name
        from helmert_transformation h where h.deprecated = 0 and h.auth_name in ('EPSG', 'PROJ')"""
    helmert_by_key = {}
    for row in c.execute(q).fetchall():
        e = ends(row[25], row[4], row[26], row[5])
        if e is None:
            continue
        if row[32] != 'EPSG' or int(row[27]) not in HELMERT_METHODS:
            raise SystemExit('the method of the transformation %s:%s is not known: %s' % (row[0], row[1], row[3]))
        sign, exact = HELMERT_METHODS[int(row[27])]
        h = Op(row[:25])
        if (sign < 0) != ('Coordinate Frame' in h.method or '(CF' in h.method):
            raise SystemExit('the convention of the transformation %s:%s is unclear' % (row[0], row[1]))
        o = base('helmert_transformation', row[0], row[1], row[2], row[28], e[0], e[1], row[6])
        o.kind = PAIR_HELMERT
        o.params = [float('%.12g' % v) for v in list(h.t) + [v / ARCSEC for v in h.r] + [h.ds * 1e6]]
        o.exact = exact
        o.time = h.time_dependent
        if h.has_pivot:
            if row[31] != 9001:
                raise SystemExit('the pivot of the transformation %s:%s is not in metres' % (row[0], row[1]))
            o.pivot = (float(row[23]), float(row[29]), float(row[30]))
        helmert_by_key[o.key()] = o
        if e[0] in wanted or e[1] in wanted:
            found[o.key()] = o

    # The transformations by grids: only the fact that there is one. PROJ does not take the ones by the grids that it does
    # not know where to get, but they still replace the transformations that they supersede.
    grid_state = {}
    for row in c.execute("""select auth_name, code, name, description, source_crs_auth_name, source_crs_code, target_crs_auth_name,
            target_crs_code, accuracy, grid_name, grid2_name from grid_transformation where deprecated = 0
            and auth_name in ('EPSG', 'PROJ')""").fetchall():
        known = known_grid(row[9]) and known_grid(row[10])
        grid_state[(row[0], str(row[1]))] = known
        e = ends(row[4], row[5], row[6], row[7])
        if e is None or (e[0] not in wanted and e[1] not in wanted):
            continue
        o = base('grid_transformation', row[0], row[1], row[2], row[3], e[0], e[1], row[8])
        o.kind = PAIR_GRID
        o.unknown_grid = not known
        found[o.key()] = o

    # The other transformations: null offsets of the geographic coordinates are the same as a null transformation
    # by parameters; the rest is only known to be there.
    for row in c.execute("""select auth_name, code, name, description, source_crs_auth_name, source_crs_code, target_crs_auth_name,
            target_crs_code, accuracy, method_code, method_name, param1_value, param2_value from other_transformation
            where deprecated = 0 and auth_name in ('EPSG', 'PROJ')""").fetchall():
        e = ends(row[4], row[5], row[6], row[7])
        if e is None or (e[0] not in wanted and e[1] not in wanted):
            continue
        if row[10] == 'Longitude rotation':
            continue
        o = base('other_transformation', row[0], row[1], row[2], row[3], e[0], e[1], row[8])
        if row[10] == 'Geographic2D offsets' and not row[11] and not row[12] \
                and geographic_info(e[0])['ellipsoid'] == geographic_info(e[1])['ellipsoid']:
            o.kind = PAIR_HELMERT
        elif 'grids=' in str(row[9]):
            o.kind = PAIR_GRID
        found[o.key()] = o

    # The concatenated operations: two transformations by parameters are applied one after the other.
    for row in c.execute("""select auth_name, code, name, description, source_crs_auth_name, source_crs_code, target_crs_auth_name,
            target_crs_code, accuracy from concatenated_operation where deprecated = 0 and auth_name in ('EPSG', 'PROJ')""").fetchall():
        e = ends(row[4], row[5], row[6], row[7])
        if e is None or (e[0] not in wanted and e[1] not in wanted):
            continue
        steps = c.execute("""select s.step_auth_name, s.step_code, v.table_name, v.method_name, v.source_crs_code, v.target_crs_code
            from concatenated_operation_step s left join coordinate_operation_view v on v.auth_name = s.step_auth_name
            and v.code = s.step_code where s.operation_auth_name = ? and s.operation_code = ? order by s.step_number""",
                          (row[0], row[1])).fetchall()
        tables = [s[2] for s in steps]
        if any(s[3] == 'Longitude rotation' for s in steps):
            continue
        if 'grid_transformation' in tables:
            o = base('concatenated_operation', row[0], row[1], row[2], row[3], e[0], e[1], row[8])
            o.kind = PAIR_GRID
            o.unknown_grid = not all(grid_state.get((s[0], str(s[1])), True) for s in steps if s[2] == 'grid_transformation')
            found[o.key()] = o
            continue
        o = base('concatenated_operation', row[0], row[1], row[2], row[3], e[0], e[1], row[8])
        parts = [helmert_by_key.get(('helmert_transformation', s[0], str(s[1]))) for s in steps]
        if len(parts) == 2 and all(parts):
            # The direction of every step: the systems of the steps make a chain from the source to the target.
            first, second = parts
            chain = None
            for inv1 in (False, True):
                for inv2 in (False, True):
                    a = (first.dst, first.src) if inv1 else (first.src, first.dst)
                    b = (second.dst, second.src) if inv2 else (second.src, second.dst)
                    if a[0] == e[0] and a[1] == b[0] and b[1] == e[1] and chain is None:
                        chain = (inv1, inv2, a[1])
            if chain is not None:
                o.kind = PAIR_CONCATENATED
                o.steps = [(first.key(), chain[0]), (second.key(), chain[1])]
                o.middle = chain[2]
                for part in parts:
                    found.setdefault(part.key(), part)
        found[o.key()] = o

    kind_order = {'helmert_transformation': 0, 'grid_transformation': 1, 'other_transformation': 2, 'concatenated_operation': 3}
    ops = sorted(found.values(), key=lambda o: (kind_order[o.table], o.auth, (0, int(o.code)) if str(o.code).isdigit() else (1, str(o.code))))
    for i, o in enumerate(ops):
        o.index = i
    index = {o.key(): o.index for o in ops}
    for o in ops:
        # A replacement that is not here (deprecated, or by a grid that PROJ does not know) replaces nothing.
        o.irreplaceable = any((o.table, r[0], r[1]) not in index for r in o.replacements)
        o.replacements = sorted(index[(o.table, r[0], r[1])] for r in o.replacements if (o.table, r[0], r[1]) in index)
        o.steps = [(index[k], inverse) for (k, inverse) in o.steps]

    # The order of the names: PROJ compares the names of two candidates as the last resort. A candidate of two
    # transformations is named "A + B", and a transformation that is applied backwards is named "Inverse of A"; the ranks
    # of the names give the same order as the names if no name is the beginning of another one.
    names = sorted(set(o.name for o in ops) | set('Inverse of ' + o.name for o in ops))
    for a, b in zip(names, names[1:]):
        if b.startswith(a):
            raise SystemExit('a name of a transformation is the beginning of another one: %r, %r' % (a, b))
    rank = {name: i for i, name in enumerate(names)}
    for o in ops:
        o.name_size = len(o.name.encode('utf-8'))
        o.rank = rank[o.name]
        o.rank_inverse = rank['Inverse of ' + o.name]
        o.etrf2000 = 'ETRF2000' in o.name
        o.generic = 'ETRS89 to ETRS89-' in o.name
        o.priority = any(s in o.name for s in ('NAD83 to NAD83(HARN) (47)', 'NAD83 to NAD83(HARN) (48)', 'NAD83 to NAD83(HARN) (49)',
                                               'NAD83 to NAD83(HARN) (50)', 'GDA94 to WGS 84 (1)', 'GDA2020 to WGS 84 (2)'))

    # The systems.
    systems = {}

    def system(code):
        if code in systems:
            return systems[code]
        r = c.execute("""select g.name, g.datum_auth_name, g.datum_code, d.publication_date from geodetic_crs g
            join geodetic_datum d on d.auth_name = g.datum_auth_name and d.code = g.datum_code
            where g.auth_name = 'EPSG' and g.code = ?""", (code,)).fetchone()
        s = PairSystem()
        s.code = code
        s.name = r[0]
        s.datum = (r[1], str(r[2]))
        s.date_text = r[3] or ''
        s.ensemble = c.execute("select count(*) from geodetic_datum_ensemble_member where ensemble_auth_name = ? "
                               "and ensemble_code = ?", (r[1], r[2])).fetchone()[0] > 0
        usage = first_usage('geodetic_crs', 'EPSG', code)
        s.box = usage[:4] if usage else None
        s.builtin = code in builtin
        systems[code] = s
        return s

    for code in sorted(builtin):
        system(code)
    for o in ops:
        system(o.src)
        system(o.dst)

    # PROJ compares the dates of publication of the datums as strings; the ranks of the strings compare the same way.
    # 0: no date.
    dates = sorted(set(s.date_text for s in systems.values() if s.date_text))
    for s in systems.values():
        s.date = dates.index(s.date_text) + 1 if s.date_text else 0

    # A built-in system without transformations of its own that shares the datum with one that has them (the same system
    # with the other order of the axes): PROJ uses the transformations of that one.
    with_ops = set(o.src for o in ops) | set(o.dst for o in ops)
    for code in sorted(builtin):
        s = systems[code]
        if code not in with_ops:
            same = sorted(x for x in builtin if x != code and x in with_ops and systems[x].datum == s.datum)
            if same:
                s.alias = same[0]

    # The members of the datum ensembles.
    members = []
    for code in sorted(builtin):
        s = systems[code]
        if not s.ensemble or code == 4326:
            continue
        for (ma, mc) in c.execute("""select member_auth_name, member_code from geodetic_datum_ensemble_member
                where ensemble_auth_name = ? and ensemble_code = ? order by sequence""", s.datum).fetchall():
            usage = first_usage('geodetic_datum', ma, mc)
            if usage is None:
                continue
            for (mcode,) in c.execute("""select code from geodetic_crs where datum_auth_name = ? and datum_code = ?
                    and deprecated = 0 and type = 'geographic 2D' and auth_name = 'EPSG' order by code""", (ma, mc)).fetchall():
                mcode = int(mcode)
                if any(mcode in (o.src, o.dst) for o in ops):
                    system(mcode)
                    members.append((code, mcode, usage[:4]))
    for o in ops:
        # A null transformation between a datum ensemble and a member of it, which PROJ adds to the registry.
        o.ensemble_null = o.auth == 'PROJ' and any((e, m) in ((o.src, o.dst), (o.dst, o.src)) for (e, m, _) in members)
    return ops, systems, members


# ---------------------------------------------------------------------------------------------------------------------
# The transformations between two projected systems in their own coordinates.
#
# The registry has a few transformations whose two ends are projected systems: offsets of the grid coordinates and
# similarity transformations of the plane. PROJ finds them when exactly these two systems are transformed, and they are
# candidates together with the ones of the search between the two datums. PROJ applies both methods as an affine
# transformation of the plane, so the table has the six coefficients of it.

PLANAR_OFFSETS, PLANAR_SIMILARITY = 9656, 9621


class PlanarOp:
    """A transformation of the registry between two projected systems."""

    def __init__(self):
        self.code = 0
        self.name = ''
        self.src = self.dst = 0
        self.accuracy = -1.0
        self.box = None
        self.offshore = False
        self.unnamed = False
        self.coefficients = (0.0, 1.0, 0.0, 0.0, 0.0, 1.0)


def planar_tables(entries):
    """The transformations between two built-in projected systems in the coordinates of the systems: [`PlanarOp`]."""

    def projected(auth, code):
        if auth != 'EPSG' or not str(code).isdigit():
            return None
        e = entries.get(int(code))
        if e is None or e['geographic'] or e['authority'] != 'E':
            return None
        return e

    def axes(code):
        return c.execute("""select a.orientation, a.uom_code from projected_crs p join axis a
            on a.coordinate_system_auth_name = p.coordinate_system_auth_name and a.coordinate_system_code = p.coordinate_system_code
            where p.auth_name = 'EPSG' and p.code = ? order by a.coordinate_system_order""", (code,)).fetchall()

    ops = []
    for row in c.execute("""select auth_name, code, name, method_auth_name, method_code, method_name, source_crs_auth_name,
            source_crs_code, target_crs_auth_name, target_crs_code, accuracy, param1_code, param1_value, param1_uom_code,
            param2_code, param2_value, param2_uom_code, param3_code, param3_value, param3_uom_code, param4_code, param4_value,
            param4_uom_code, param5_code from other_transformation where deprecated = 0""").fetchall():
        src, dst = projected(row[6], row[7]), projected(row[8], row[9])
        if src is None or dst is None:
            continue
        label = '%s:%s' % (row[0], row[1])
        if 'grids=' in str(row[5]):
            # A transformation by a file: PROJ never applies it without the file, and it changes nothing in the search.
            continue
        if row[0] != 'EPSG' or row[3] != 'EPSG' or int(row[4]) not in (PLANAR_OFFSETS, PLANAR_SIMILARITY):
            raise SystemExit('the method of the transformation %s between two projected systems is not known: %s' % (label, row[5]))
        method = int(row[4])
        if src['datum'] == dst['datum'] or 4326 in (src['datum'], dst['datum']):
            raise SystemExit('the transformation %s is between two systems of one datum or with WGS 84: '
                             'the search between two datums is not made for them' % label)
        if row[10] is None or float(row[10]) <= 0:
            raise SystemExit('the transformation %s has no accuracy or is exact: PROJ searches differently then' % label)
        if c.execute("""select count(*) from supersession where superseded_table_name = 'other_transformation'
                and superseded_auth_name = ? and superseded_code = ?""", (row[0], row[1])).fetchone()[0]:
            raise SystemExit('the transformation %s is superseded: it is not known what PROJ does with it' % label)
        for e in (src, dst):
            # The coordinates of both systems are the easting and the northing in metres, as they are given to PROJ by PostGIS.
            orientations = [a[0] for a in axes(e['code'])]
            if sorted(orientations) != ['east', 'north'] or any(int(a[1]) != 9001 for a in axes(e['code'])) \
                    or any(word in e['conversion'] for word in ('axis=', 'units=', 'to_meter=')):
                raise SystemExit('the transformation %s: the axes of EPSG:%d are not the easting and the northing in metres' % (
                    label, e['code']))
            # The similarity transformation is defined on the axes in their order in the registry.
            if method == PLANAR_SIMILARITY and orientations != ['east', 'north']:
                raise SystemExit('the transformation %s: the first axis of EPSG:%d is not the easting' % (label, e['code']))

        o = PlanarOp()
        o.code, o.name, o.src, o.dst, o.accuracy = int(row[1]), row[2], src['code'], dst['code'], float(row[10])
        if method == PLANAR_OFFSETS:
            if (int(row[11]), int(row[14])) != (8728, 8729) or row[17] is not None:
                raise SystemExit('the parameters of the transformation %s are not the two offsets' % label)
            o.coefficients = (length(row[12], row[13]), 1.0, 0.0, length(row[15], row[16]), 0.0, 1.0)
        else:
            if (int(row[11]), int(row[14]), int(row[17]), int(row[20])) != (8621, 8622, 1061, 8614) or row[23] is not None:
                raise SystemExit('the parameters of the transformation %s are not the ones of a similarity transformation' % label)
            # PROJ takes the two coordinates of the origin and the scale factor as they are written.
            if int(row[13]) != 9001 or int(row[16]) != 9001 or int(row[19]) != 9201:
                raise SystemExit('the units of the transformation %s are not metres and unity' % label)
            if int(row[22]) == 9102:
                theta = float(row[21]) * (math.pi / 180.0)
            elif int(row[22]) == 9104:
                theta = float(row[21]) * (math.pi / 180.0 / 3600.0)
            else:
                raise SystemExit('the unit of the rotation of the transformation %s is not known: %s' % (label, row[22]))
            m = float(row[18])
            o.coefficients = (float(row[12]), m * math.cos(theta), m * math.sin(theta),
                              float(row[15]), -m * math.sin(theta), m * math.cos(theta))
        # PROJ writes the numbers into its pipeline with 15 significant digits.
        o.coefficients = tuple(float('%.15g' % v) for v in o.coefficients)
        usage = first_usage('other_transformation', row[0], row[1])
        if usage is None:
            raise SystemExit('the transformation %s has no area of use' % label)
        o.box = usage[:4]
        o.offshore = '- offshore' in usage[4]
        o.unnamed = usage[4] in ('', 'unknown')
        ops.append(o)
    ops.sort(key=lambda o: (o.src, o.dst, o.code))

    # The order of the names, as for the transformations between two datums.
    names = sorted(set(o.name for o in ops) | set('Inverse of ' + o.name for o in ops))
    for a, b in zip(names, names[1:]):
        if b.startswith(a):
            raise SystemExit('a name of a transformation is the beginning of another one: %r, %r' % (a, b))
    rank = {name: i for i, name in enumerate(names)}
    for o in ops:
        o.name_size = len(o.name.encode('utf-8'))
        o.rank = rank[o.name]
        o.rank_inverse = rank['Inverse of ' + o.name]
    return ops


def main():
    global c
    parser = argparse.ArgumentParser(description='Generates ProjectionTablesData.cpp from the database of PROJ.')
    parser.add_argument('--proj-db', required=True, help='proj.db of PROJ')
    parser.add_argument('--output', required=True, help='the C++ file to write')
    parser.add_argument('--drop-list', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'drop_list.txt'),
                        help='the codes to leave out')
    parser.add_argument('--list', help='writes the list of the built-in systems here')
    parser.add_argument('--dropped', help='writes the codes that are left out here')
    parser.add_argument('--pair-list', help='writes the list of the transformations between two datums here')
    args = parser.parse_args()
    if not os.path.exists(args.proj_db):
        raise SystemExit('no such file: %s' % args.proj_db)
    c = sqlite3.connect('file:%s?mode=ro' % os.path.abspath(args.proj_db), uri=True).cursor()

    entries = {}
    dropped = []
    drop_codes, drop_datums = load_drop_list(args.drop_list)
    for code in sorted(set(GEOGRAPHIC)):
        g = geographic_info(code)
        if g is None:
            dropped.append((code, 'not in the registry'))
            continue
        if not g['degrees'] or g['pm'] != 0:
            dropped.append((code, 'not a 2D system in degrees from Greenwich'))
            continue
        entries[code] = {'code': code, 'name': g['name'], 'datum': code, 'conversion': 'proj=longlat', 'authority': 'E', 'geographic': True}
    for code in sorted(set(PROJECTED)):
        if code in MANUAL:
            continue
        e, why = projected_entry(code)
        if e is None:
            dropped.append((code, why))
            continue
        e['authority'] = 'E'
        e['geographic'] = False
        entries[code] = e
    for code, (authority, datum, conversion) in MANUAL.items():
        entries[code] = {'code': code, 'name': 'manual', 'datum': datum, 'conversion': conversion, 'authority': authority, 'geographic': False}

    for code in sorted(entries):
        if code in drop_codes or entries[code]['datum'] in drop_datums:
            dropped.append((code, 'the reference applies a datum transformation that is not reproduced'))
            del entries[code]

    datum_codes = sorted(set(e['datum'] for e in entries.values()) | set(FAMILY_DATUMS))

    # The datums: every candidate transformation, in the order of the names (the rest of the order of PROJ depends on
    # the area of use of the two systems, so the C++ code sorts them when a transformation is built).
    pivots = load_pivots()
    datum_rows = []
    operations = []
    for code in datum_codes:
        if code in PSEUDO_DATUMS:
            ellipsoid, name = PSEUDO_DATUMS[code]
            datum_rows.append((code, ellipsoid, len(operations), 1, name))
            operations.append(([0.0] * 7, (0, 0, 0), -180.0, -90.0, 180.0, 90.0, -1, False, False, False, 0))
            continue
        g = geographic_info(code)
        candidates = candidates_of(code)
        seen = set()
        helmerts = []
        for o in candidates:
            if not o.is_grid and o.code not in seen:
                seen.add(o.code)
                helmerts.append(o)
        if code in DATUM_SINGLE_OVERRIDE:
            allops = [Op(r) for r in helmert_rows(code, 4326)]
            helmerts = [o for o in allops if o.code == DATUM_SINGLE_OVERRIDE[code]][:1]
        first_helmert = helmerts[0] if helmerts else None
        if first_helmert is None and code != 4258 and any(o.is_grid and o.installed for o in candidates):
            # The only transformation to WGS 84 is a grid (RD/83, PD/83): the transformation to ETRS89 stands for it.
            via = [Op(r) for r in helmert_rows(code, 4258)]
            via = [o for o in via if o.auth == 'EPSG' and not o.deprecated and not o.time_dependent and not o.has_pivot]
            via.sort(key=lambda o: (o.accuracy if o.accuracy is not None else 1e9, name_rank(o)))
            if via:
                first_helmert = via[0]
        helmerts.sort(key=name_rank)
        first = len(operations)
        for o in helmerts:
            pivot = (0, 0, 0)
            if o.has_pivot:
                if o.src != code:
                    raise SystemExit('a transformation with a pivot in the reverse direction: %d' % o.code)
                pivot = pivots[o.code]
            accuracy = o.accuracy if (o.accuracy is not None and o.accuracy < 999) else -1
            operations.append((o.towgs84(code), pivot, o.w, o.s, o.e, o.n, accuracy, is_offshore(o), o.code in PRIORITY, False, o.code))
        count = len(helmerts)
        if first_helmert is not None and code not in DATUM_SINGLE_OVERRIDE:
            # Where the reference has a grid, it shifts every point of the area of the grid. Without the grid, the closest
            # is the most general transformation, so that such a point is shifted too when no other area contains it.
            for o in candidates:
                if o.is_grid and o.installed and not any(h.contains_box(o) for h in helmerts):
                    operations.append((first_helmert.towgs84(code), (0, 0, 0), o.w, o.s, o.e, o.n, -1, False, False, True, o.code))
                    count += 1
        datum_rows.append((code, g['ellipsoid'], first, count, g['name']))

    table_codes = sorted(code for code in entries if code not in FAMILIES)

    # The areas of use of the systems.
    extents = []
    extent_index = {}
    for code in sorted(entries):
        e = entries[code]
        ext = extent_of('geodetic_crs' if e['geographic'] else 'projected_crs', code, 'EPSG' if e['authority'] == 'E' else 'ESRI')
        e['extent'] = ext
        e['extent_index'] = 65535
        if ext is not None and code in table_codes:
            key = tuple(float(v) for v in ext)
            if key not in extent_index:
                extent_index[key] = len(extents)
                extents.append(key)
            e['extent_index'] = extent_index[key]
    if len(extents) >= 65535:
        raise SystemExit('too many extents')
    # The areas of use of the families are computed in `ProjectionCodes.cpp` from the zone: the registry has to agree.
    for code in sorted(entries):
        if code in FAMILIES and tuple(float(v) for v in entries[code]['extent'] or ()) != family_extent(code):
            raise SystemExit('the area of use of EPSG:%d in the registry, %s, is not the one that `ProjectionCodes.cpp` computes, %s' % (
                code, entries[code]['extent'], family_extent(code)))
    conversions = sorted(set(entries[code]['conversion'] for code in table_codes))
    conversion_index = {s: i for i, s in enumerate(conversions)}

    # The tables for the search between two datums of which neither is WGS 84.
    pair_ops, pair_systems, pair_members = pair_tables(datum_codes)

    def extent_id(box):
        if box is None:
            return 65535
        key = tuple(float(v) for v in box)
        if key not in extent_index:
            extent_index[key] = len(extents)
            extents.append(key)
        return extent_index[key]

    pair_parameters = []
    parameter_index = {}
    pair_pivots = []
    pivot_index = {}
    pair_replacements = []
    pair_rows = []
    for o in pair_ops:
        parameters = 65535
        if o.kind == PAIR_HELMERT and any(o.params):
            key = tuple(o.params)
            if key not in parameter_index:
                parameter_index[key] = len(pair_parameters)
                pair_parameters.append(key)
            parameters = parameter_index[key]
        if o.exact and parameters != 65535:
            raise SystemExit('the exact rotation matrix of the transformation %s:%s is not supported' % (o.auth, o.code))
        pivot = 65535
        if any(o.pivot):
            if o.pivot not in pivot_index:
                pivot_index[o.pivot] = len(pair_pivots)
                pair_pivots.append(o.pivot)
            pivot = pivot_index[o.pivot]
        flags = 0
        for bit, value in enumerate((
                o.auth == 'PROJ', o.offshore, o.unnamed, o.unknown_grid, o.replaced, o.irreplaceable, o.etrf2000, o.generic,
                o.priority, o.ensemble_null, o.table == 'grid_transformation', len(o.steps) > 0 and o.steps[0][1],
                len(o.steps) > 1 and o.steps[1][1])):
            if value:
                flags |= 1 << bit
        steps = [i for (i, _) in o.steps] + [65535, 65535]
        pair_rows.append('    {%d, %d, %s, %d, %d, %d, %d, %d, %d, %d, {%d, %d}, %d, %d, 0x%04x},' % (
            o.src, o.dst, repr(float(o.accuracy)), parameters, pivot, extent_id(o.box), o.name_size, o.rank, o.rank_inverse,
            len(pair_replacements), steps[0], steps[1], len(o.replacements), o.kind, flags))
        pair_replacements += o.replacements
    if max(len(pair_ops), len(pair_parameters), len(pair_replacements), 2 * len(pair_ops)) >= 65535:
        raise SystemExit('too many transformations between the datums')

    # The classes of the ellipsoids: two systems are in one class if PROJ takes their ellipsoids as the same one
    # (GRS 1980 and WGS 84 are).
    ellipsoid_class = {}
    system_rows = []
    pair_index = []
    for code in sorted(pair_systems):
        sy = pair_systems[code]
        ellipsoid = geographic_info(code)['ellipsoid']
        wgs84_ellipsoid = ellipsoid == 'a=6378137 rf=298.257223563'
        if ellipsoid in ('a=6378137 rf=298.257222101', 'a=6378137 rf=298.257223563'):
            ellipsoid = 'GRS 1980 or WGS 84'
        if ellipsoid not in ellipsoid_class:
            ellipsoid_class[ellipsoid] = len(ellipsoid_class)
        flags = 0
        for bit, value in enumerate((
                sy.ensemble, sy.name.startswith('ETRS89-'), sy.name == 'ETRS89' or sy.name.startswith('ETRF'),
                sy.name.startswith('NAD83(CSRS)'), sy.name in ('NAD83', 'WGS 84'), wgs84_ellipsoid)):
            if value:
                flags |= 1 << bit
        own = [o.index for o in pair_ops if code in (o.src, o.dst)]
        system_rows.append('    {%d, %d, %d, %d, %d, %d, %d, %d},' % (
            code, sy.alias, extent_id(sy.box), sy.date, len(pair_index), len(own), ellipsoid_class[ellipsoid], flags))
        pair_index += own
    if len(ellipsoid_class) > 255 or len(extents) >= 65535:
        raise SystemExit('too many ellipsoids or extents')
    member_rows = ['    {%d, %d, %d},' % (e, m, extent_id(box)) for (e, m, box) in pair_members]

    # The transformations between two projected systems.
    planar_ops = planar_tables(entries)
    if not planar_ops:
        raise SystemExit('no transformation between two projected systems: the table would be empty')
    planar_rows = []
    for o in planar_ops:
        head = '    {%d, %d, {%s},' % (o.src, o.dst, ', '.join(num(v) for v in o.coefficients))
        tail = ' %s, %d, %d, %d, %d, %d},' % (
            num(o.accuracy), extent_id(o.box), o.name_size, o.rank, o.rank_inverse, (1 if o.offshore else 0) | (2 if o.unnamed else 0))
        if len(head) + len(tail) <= 140:
            planar_rows.append(head + tail)
        else:
            planar_rows.append(head)
            planar_rows.append('       ' + tail)
    if len(extents) >= 65535:
        raise SystemExit('too many extents')

    out = []
    out.append('#include <Common/Geometry/ProjectionTables.h>')
    out.append('')
    out.append('/// Generated by `utils/projection-tables/gen_tables.py` from the `proj.db` of PROJ. Do not edit.')
    out.append('')
    out.append('namespace DB::Geo')
    out.append('{')
    out.append('')
    out.append('namespace')
    out.append('{')
    out.append('')
    out.append('/// The numbers of the tables are data of the registry: one that is close to a mathematical constant is not that constant.')
    out.append('/// NOLINTBEGIN(modernize-use-std-numbers)')
    out.append('')
    out.append('constexpr ProjectionDatumOperation datum_operations[] =')
    out.append('{')
    def flag(v):
        return 'true' if v else 'false'

    for (p, pivot, w, s, e, n, acc, offshore, priority, substitute, op_code) in operations:
        params = '    {{%s},' % ', '.join(num(float('%.12g' % v)) for v in p)
        center = ' {%s},' % ', '.join(num(v) for v in pivot)
        tail = ' {%s, %s, %s, %s}, %sf, %s, %s, %s},' % (
            num(w), num(s), num(e), num(n), repr(float(acc)), flag(offshore), flag(priority), flag(substitute))
        if len(params) + len(center) + len(tail) <= 140:
            out.append(params + center + tail)
        elif len(params) + len(center) <= 140:
            out.append(params + center)
            out.append('       ' + tail)
        else:
            out.append(params)
            out.append('       ' + center + tail)
    out.append('};')
    out.append('')
    out.append('constexpr ProjectionDatumEntry datums[] =')
    out.append('{')
    for (code, ell, first, count, name) in datum_rows:
        out.append('    {%d, "%s", %d, %d},' % (code, ell, first, count))
    out.append('};')
    out.append('')
    out.append('constexpr ProjectionExtent extents[] =')
    out.append('{')
    line = '   '
    for ext in extents:
        item = ' {%s, %s, %s, %s},' % tuple(num(v) for v in ext)
        if len(line) + len(item) > 138:
            out.append(line)
            line = '   '
        line += item
    if line.strip():
        out.append(line)
    out.append('};')
    out.append('')
    out.append('constexpr std::string_view conversions[] =')
    out.append('{')
    for s in conversions:
        out.extend(wrap_string(s))
    out.append('};')
    out.append('')
    out.append('constexpr ProjectionCodeEntry codes[] =')
    out.append('{')
    line = '   '
    for code in table_codes:
        e = entries[code]
        item = " {%d, %d, %d, %d, '%s'}," % (code, e['datum'], conversion_index[e['conversion']], e['extent_index'], e['authority'])
        if len(line) + len(item) > 138:
            out.append(line)
            line = '   '
        line += item
    if line.strip():
        out.append(line)
    out.append('};')
    out.append('')
    out.append('constexpr Float64 pair_parameters[] =')
    out.append('{')
    for p in pair_parameters:
        out.append('    %s,' % ', '.join(num(v) for v in p))
    out.append('};')
    out.append('')
    out.append('constexpr Float64 pair_pivots[] =')
    out.append('{')
    for p in pair_pivots:
        out.append('    %s,' % ', '.join(num(v) for v in p))
    out.append('};')
    out.append('')
    out.append('constexpr ProjectionPairOperation pair_operations[] =')
    out.append('{')
    out.extend(pair_rows)
    out.append('};')
    out.append('')

    def numbers(name, values):
        out.append('constexpr UInt16 %s[] =' % name)
        out.append('{')
        row = '   '
        for v in values:
            item = ' %d,' % v
            if len(row) + len(item) > 138:
                out.append(row)
                row = '   '
            row += item
        if row.strip():
            out.append(row)
        out.append('};')
        out.append('')

    numbers('pair_replacements', pair_replacements)
    numbers('pair_operation_index', pair_index)
    out.append('constexpr ProjectionPairSystem pair_systems[] =')
    out.append('{')
    out.extend(system_rows)
    out.append('};')
    out.append('')
    out.append('constexpr ProjectionPairMember pair_members[] =')
    out.append('{')
    out.extend(member_rows)
    out.append('};')
    out.append('')
    out.append('constexpr ProjectionPlanarOperation planar_operations[] =')
    out.append('{')
    out.extend(planar_rows)
    out.append('};')
    out.append('')
    out.append('/// NOLINTEND(modernize-use-std-numbers)')
    out.append('')
    out.append('}')
    out.append('')
    out.append('std::span<const ProjectionDatumEntry> builtinProjectionDatums()')
    out.append('{')
    out.append('    return datums;')
    out.append('}')
    out.append('')
    out.append('std::span<const ProjectionDatumOperation> builtinProjectionDatumOperations()')
    out.append('{')
    out.append('    return datum_operations;')
    out.append('}')
    out.append('')
    out.append('std::span<const ProjectionExtent> builtinProjectionExtents()')
    out.append('{')
    out.append('    return extents;')
    out.append('}')
    out.append('')
    out.append('std::span<const ProjectionCodeEntry> builtinProjectionCodes()')
    out.append('{')
    out.append('    return codes;')
    out.append('}')
    out.append('')
    out.append('std::span<const std::string_view> builtinProjectionConversions()')
    out.append('{')
    out.append('    return conversions;')
    out.append('}')
    out.append('')
    for (kind, function, array) in (
            ('ProjectionPairOperation', 'builtinProjectionPairOperations', 'pair_operations'),
            ('Float64', 'builtinProjectionPairParameters', 'pair_parameters'),
            ('Float64', 'builtinProjectionPairPivots', 'pair_pivots'),
            ('UInt16', 'builtinProjectionPairReplacements', 'pair_replacements'),
            ('UInt16', 'builtinProjectionPairOperationIndex', 'pair_operation_index'),
            ('ProjectionPairSystem', 'builtinProjectionPairSystems', 'pair_systems'),
            ('ProjectionPairMember', 'builtinProjectionPairMembers', 'pair_members'),
            ('ProjectionPlanarOperation', 'builtinProjectionPlanarOperations', 'planar_operations')):
        out.append('std::span<const %s> %s()' % (kind, function))
        out.append('{')
        out.append('    return %s;' % array)
        out.append('}')
        out.append('')
    out.append('}')
    with open(args.output, 'w') as f:
        f.write('\n'.join(out) + '\n')

    if args.list:
        with open(args.list, 'w') as f:
            for code in sorted(entries):
                e = entries[code]
                ext = e['extent']
                f.write('%d\t%s\t%s\t%d\t%s\t%s\t%s\n' % (
                    code, e['authority'], 'family' if code in FAMILIES else 'table', e['datum'], e['conversion'],
                    ','.join(num(v) for v in ext) if ext else '', e['name']))

    if args.pair_list:
        with open(args.pair_list, 'w') as f:
            for o in pair_ops:
                f.write('%d\t%s:%s\t%s\t%d\t%d\t%s\t%s\t%s\n' % (
                    o.index, o.auth, o.code, ('parameters', 'grid', 'other', 'concatenated')[o.kind], o.src, o.dst,
                    num(o.accuracy), ','.join(num(v) for v in o.box), o.name))
            for i, o in enumerate(planar_ops):
                f.write('%d\tEPSG:%d\tplanar\t%d\t%d\t%s\t%s\t%s\n' % (
                    i, o.code, o.src, o.dst, num(o.accuracy), ','.join(num(v) for v in o.box), o.name))

    print('entries %d (table %d, families %d), conversions %d, datums %d, operations %d, dropped %d' % (
        len(entries), len(table_codes), len([c0 for c0 in entries if c0 in FAMILIES]), len(conversions), len(datum_rows),
        len(operations), len(dropped)))
    print('between two datums: transformations %d (sets of parameters %d, pivots %d, replacements %d), systems %d, '
          'members of datum ensembles %d; between two projected systems: transformations %d; areas of use in all %d' % (
              len(pair_ops), len(pair_parameters), len(pair_pivots), len(pair_replacements), len(pair_systems), len(pair_members),
              len(planar_ops), len(extents)))
    reasons = {}
    for code, why in dropped:
        reasons.setdefault(why.split(':')[0], []).append(code)
    lines = []
    for why, cs in sorted(reasons.items(), key=lambda kv: -len(kv[1])):
        lines.append('%s: %s' % (why, ' '.join(str(x) for x in cs)))
        print('  dropped %4d: %s  e.g. %s' % (len(cs), why, cs[:8]))
    if args.dropped:
        with open(args.dropped, 'w') as f:
            f.write('\n'.join(lines) + '\n')


if __name__ == '__main__':
    main()
