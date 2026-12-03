-- `geometryTransform` (`ST_Transform`): the coordinates of a geometry in another coordinate reference system.

-- The queries that run on PostGIS too: the reference is the result of PostGIS 3.7 with PROJ 9.9.
-- The meters are printed to a millimeter and the degrees to nine digits.
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-179.5 -84)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3395), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(139.6917 35.6895)', 4087), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(13.405 52.52)', 32633), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 32756), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-46.6333 -23.5505)', 32723), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-74.006 40.7128)', 32618), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(174.7762 -41.2865)', 32760), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-45 80)', 32661), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(40 -75)', 32761), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 2154), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-0.1276 51.5072)', 27700), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(13.405 52.52)', 3035), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3034), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(4.9041 52.3676)', 28992), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(7.4474 46.948)', 2056), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(7.4474 46.948)', 21781), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(14.4378 50.0755)', 5514), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(9.19 48.78)', 25832), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(13.405 52.52)', 25833), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(4.3517 50.8503)', 3812), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(4.3517 50.8503)', 31370), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(18.0686 59.3293)', 3006), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(24.9384 60.1699)', 3067), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(24.7536 59.437)', 3301), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-6.2603 53.3498)', 2157), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-6.2603 53.3498)', 29902), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(19.0402 47.4979)', 23700), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(21.0122 52.2297)', 2180), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-9.1393 38.7223)', 3763), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(35.2137 31.7683)', 2039), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(40 -75)', 3031), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-45 80)', 3413), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-45 80)', 3995), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(139.6917 35.6895)', 6933), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-104.9903 39.7392)', 5070), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-149.9003 61.2181)', 3338), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-123.1207 49.2827)', 3005), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 3577), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-74.006 40.7128)', 26918), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-74.006 40.7128)', 2263), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-104.9903 39.7392)', 6350), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-75.6972 45.4215)', 3347), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 7856), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 28356), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(174.7762 -41.2865)', 2193), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(139.6917 35.6895)', 6677), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(139.6917 35.6895)', 2451), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(103.8198 1.3521)', 3414), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(114.1694 22.3193)', 2326), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(126.978 37.5665)', 5179), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-46.6333 -23.5505)', 31983), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-58.3816 -34.6037)', 22185), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(174.7762 -41.2865)', 3832), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 54009), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 54030), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 102100), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 900913), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-74.006 40.7128)', 4269), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(13.405 52.52)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-104.9903 39.7392)', 4267), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-0.1276 51.5072)', 4277), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 4230), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(139.6917 35.6895)', 4322), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 4283), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(151.2093 -33.8688)', 7844), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-46.6333 -23.5505)', 4674), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(139.6917 35.6895)', 4612), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(174.7762 -41.2865)', 4167), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(4.3517 50.8503)', 4313), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(4.9041 52.3676)', 4289), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(7.4474 46.948)', 4149), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(14.4378 50.0755)', 4156), 9);
SELECT ST_AsText(ST_Transform('SRID=2154;POINT(652469.023 6862035.259)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=2154;POINT(652469.023 6862035.259)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(530043.195 180358.209)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(530043.195 180358.209)', 2154), 3);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(530043.195 180358.209)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=28992;POINT(121687.4 487484.1)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=31370;POINT(150000 170000)', 3812), 3);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(530043.195 180358.209)', 25830), 3);
SELECT ST_AsText(ST_Transform('SRID=31287;POINT(625000 483000)', 3035), 3);
SELECT ST_AsText(ST_Transform('SRID=3021;POINT(1628000 6580000)', 3006), 3);
SELECT ST_AsText(ST_Transform('SRID=2056;POINT(2600670 1199670)', 21781), 3);
SELECT ST_AsText(ST_Transform('SRID=2056;POINT(2600670 1199670)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=5514;POINT(-743100 -1043500)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=5514;POINT(-743100 -1043500)', 32633), 3);
SELECT ST_AsText(ST_Transform('SRID=3857;POINT(261845.706 6250564.35)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=3857;POINT(261845.706 6250564.35)', 3395), 3);
SELECT ST_AsText(ST_Transform('SRID=32633;POINT(391779.259 5820072.159)', 3035), 3);
SELECT ST_AsText(ST_Transform('SRID=3035;POINT(4321000 3210000)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=3031;POINT(0 0)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=3413;POINT(1000000 -2000000)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=5070;POINT(-400000 1900000)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=5070;POINT(-400000 1900000)', 4269), 9);
SELECT ST_AsText(ST_Transform('SRID=2263;POINT(984000 197000)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=2263;POINT(984000 197000)', 26918), 3);
SELECT ST_AsText(ST_Transform('SRID=28356;POINT(334000 6252000)', 7856), 3);
SELECT ST_AsText(ST_Transform('SRID=4283;POINT(151.2093 -33.8688)', 7844), 9);
SELECT ST_AsText(ST_Transform('SRID=7844;POINT(151.2093 -33.8688)', 4283), 9);
SELECT ST_AsText(ST_Transform('SRID=2193;POINT(1748800 5427600)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=4267;POINT(-104.9903 39.7392)', 4269), 9);
SELECT ST_AsText(ST_Transform('SRID=4267;POINT(-104.9903 39.7392)', 26913), 3);
SELECT ST_AsText(ST_Transform('SRID=4230;POINT(2.3522 48.8566)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4230;POINT(2.3522 48.8566)', 23031), 3);
SELECT ST_AsText(ST_Transform('SRID=4277;POINT(-0.1276 51.5072)', 27700), 3);
SELECT ST_AsText(ST_Transform('SRID=32631;POINT(500000 0)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=32731;POINT(500000 10000000)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=32661;POINT(2000000 2000000)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=28992;POINT(121687.4 487484.1)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=28992;POINT(121687.4 487484.1)', 25831), 3);
SELECT ST_AsText(ST_Transform('SRID=4289;POINT(4.9041 52.3676)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4258;POINT(4.9041 52.3676)', 28992), 3);
SELECT ST_AsText(ST_Transform('SRID=5514;POINT(-743100 -1043500)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=5514;POINT(-743100 -1043500)', 3035), 3);
SELECT ST_AsText(ST_Transform('SRID=4156;POINT(14.4378 50.0755)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=23700;POINT(650000 240000)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=23700;POINT(650000 240000)', 25834), 3);
SELECT ST_AsText(ST_Transform('SRID=2100;POINT(476000 4204000)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=2100;POINT(476000 4204000)', 25834), 3);
SELECT ST_AsText(ST_Transform('SRID=4277;POINT(-0.1276 51.5072)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4258;POINT(-0.1276 51.5072)', 27700), 3);
SELECT ST_AsText(ST_Transform('SRID=4312;POINT(16.37 48.21)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4149;POINT(7.4474 46.948)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4313;POINT(4.3517 50.8503)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4258;POINT(7.4474 46.948)', 21781), 3);
SELECT ST_AsText(ST_Transform('SRID=4230;POINT(10.75 59.91)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4230;POINT(-3.7 40.4)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4230;POINT(30 50)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4230;LINESTRING(10.75 59.91,-3.7 40.4,30 50,2.3522 48.8566)', 4258), 9);
SELECT ST_AsText(ST_Transform('SRID=4258;POINT(-3.7 40.4)', 23030), 3);
SELECT ST_AsText(ST_Transform('SRID=4277;POINT(-0.1276 51.5072)', 4230), 9);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(530043.195 180358.209)', 23030), 3);
SELECT ST_AsText(ST_Transform('SRID=4312;POINT(16.37 48.21)', 4156), 9);
SELECT ST_AsText(ST_Transform('SRID=4267;POINT(-104.9903 39.7392)', 4152), 9);
SELECT ST_AsText(ST_Transform('SRID=4269;POINT(-104.9903 39.7392)', 6318), 9);
SELECT ST_AsText(ST_Transform('SRID=4674;POINT(-46.6333 -23.5505)', 4618), 9);
SELECT ST_AsText(ST_Transform('SRID=4612;POINT(139.6917 35.6895)', 4301), 9);
SELECT ST_AsText(ST_Transform('SRID=4283;POINT(151.2093 -33.8688)', 4203), 9);
SELECT ST_AsText(ST_Transform('SRID=3035;POINT(3760000 2890000)', 2154), 3);
SELECT ST_AsText(ST_Transform('SRID=2154;POINT(652469.023 6862035.259)', 25831), 3);
SELECT ST_AsText(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=NAD27', 'EPSG:4269'), 9);
SELECT ST_AsText(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=NAD27', '+proj=longlat +datum=NAD83'), 9);
SELECT ST_AsText(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +datum=OSGB36', 'EPSG:4258'), 9);
SELECT ST_AsText(ST_Transform('POINT(530043.195 180358.209)', 'EPSG:27700', '+proj=utm +zone=30 +ellps=GRS80 +towgs84=0,0,0'), 3);
SELECT ST_AsText(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +ellps=GRS80 +towgs84=0,0,0', 'EPSG:4277'), 9);
SELECT ST_AsText(ST_Transform('POINT(-104.9903 39.7392)', 'EPSG:4267', '+proj=longlat +ellps=bessel +towgs84=598.1,73.7,418.2,0.202,0.045,-2.455,6.7'), 9);
SELECT ST_AsText(ST_Transform('LINESTRING(-104.9903 39.7392,-75.6972 45.4215,-99.1332 19.4326)', '+proj=longlat +datum=NAD27', '+proj=longlat +ellps=GRS80 +towgs84=0,0,0'), 9);
SELECT ST_AsText(ST_Transform('SRID=3828;POINT(302000 2771000)', 3826), 3);
SELECT ST_AsText(ST_Transform('SRID=3826;POINT(302828.589 2770793.085)', 3828), 3);
SELECT ST_AsText(ST_Transform('SRID=3912;POINT(462000 101000)', 3794), 3);
SELECT ST_AsText(ST_Transform('SRID=3794;POINT(461600 101500)', 3912), 3);
SELECT ST_AsText(ST_Transform('SRID=3912;POINT(550000 160000)', 3794), 3);
SELECT ST_AsText(ST_Transform('SRID=3912;LINESTRING(462000 101000,550000 160000,400000 50000)', 3794), 3);
SELECT ST_AsText(ST_Transform('SRID=23031;POINT(431000 4582000)', 25831), 3);
SELECT ST_AsText(ST_Transform('SRID=23031;POINT(452500 5411800)', 25831), 3);
SELECT ST_AsText(ST_Transform('SRID=25831;POINT(431000 4582000)', 23031), 3);
SELECT ST_AsText(ST_Transform('SRID=24500;POINT(30000 30000)', 3414), 3);
SELECT ST_AsText(ST_Transform('SRID=28193;POINT(170000 1131000)', 2039), 3);
SELECT ST_AsText(ST_Transform('SRID=2039;POINT(220000 631000)', 28193), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 0)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(180 0)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-180 0)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 85.06)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 -85.06)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 90)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(179.999 -89.999)', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 0)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(3 0)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(3 84)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 45)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(6 45)', 32631), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 90)', 3413), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(180 60)', 3413), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(-90 60)', 3413), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(0 -90)', 3031), 3);
SELECT ST_AsText(ST_Transform('SRID=3857;POINT(20037508.342 0)', 4326), 9);
SELECT ST_AsText(ST_Transform('SRID=3857;POINT(0 20037508.342)', 4326), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +lat_ts=30 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +lat_ts=30 +lon_0=10 +datum=WGS84'), '+proj=merc +lat_ts=30 +lon_0=10 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=merc +k_0=0.9 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=merc +k_0=0.9 +R=6371000'), '+proj=merc +k_0=0.9 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=webmerc +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=webmerc +datum=WGS84'), '+proj=webmerc +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lat_0=0 +lon_0=9 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lat_0=0 +lon_0=9 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84'), '+proj=tmerc +lat_0=0 +lon_0=9 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lat_0=49 +lon_0=-2 +k=0.9996012717 +x_0=400000 +y_0=-100000 +ellps=airy'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lat_0=49 +lon_0=-2 +k=0.9996012717 +x_0=400000 +y_0=-100000 +ellps=airy'), '+proj=tmerc +lat_0=49 +lon_0=-2 +k=0.9996012717 +x_0=400000 +y_0=-100000 +ellps=airy', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lon_0=15 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lon_0=15 +R=6371000'), '+proj=tmerc +lon_0=15 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=etmerc +lat_0=0 +lon_0=9 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=etmerc +lat_0=0 +lon_0=9 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84'), '+proj=etmerc +lat_0=0 +lon_0=9 +k=0.9996 +x_0=500000 +y_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=33 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=33 +datum=WGS84'), '+proj=utm +zone=33 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=56 +south +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=56 +south +datum=WGS84'), '+proj=utm +zone=56 +south +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=18 +ellps=GRS80 +units=us-ft'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=18 +ellps=GRS80 +units=us-ft'), '+proj=utm +zone=18 +ellps=GRS80 +units=us-ft', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=eqc +lat_ts=30 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=eqc +lat_ts=30 +lon_0=10 +datum=WGS84'), '+proj=eqc +lat_ts=30 +lon_0=10 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-46.6333 -23.5505)', '+proj=longlat +datum=WGS84', '+proj=cea +lat_ts=30 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-46.6333 -23.5505)', '+proj=longlat +datum=WGS84', '+proj=cea +lat_ts=30 +datum=WGS84'), '+proj=cea +lat_ts=30 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=cea +lon_0=10 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=cea +lon_0=10 +R=6371000'), '+proj=cea +lon_0=10 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=mill +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=mill +R=6371000'), '+proj=mill +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=mill +lon_0=90 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=mill +lon_0=90 +datum=WGS84'), '+proj=mill +lon_0=90 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(7.4474 46.948)', '+proj=longlat +datum=WGS84', '+proj=somerc +lat_0=46.9524055555556 +lon_0=7.43958333333333 +k_0=1 +x_0=600000 +y_0=200000 +ellps=bessel'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(7.4474 46.948)', '+proj=longlat +datum=WGS84', '+proj=somerc +lat_0=46.9524055555556 +lon_0=7.43958333333333 +k_0=1 +x_0=600000 +y_0=200000 +ellps=bessel'), '+proj=somerc +lat_0=46.9524055555556 +lon_0=7.43958333333333 +k_0=1 +x_0=600000 +y_0=200000 +ellps=bessel', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(114.9 4.9)', '+proj=longlat +datum=WGS84', '+proj=omerc +lat_0=4 +lonc=115 +alpha=53.3158204722222 +gamma=53.1301023611111 +k=0.99984 +x_0=590476.87 +y_0=442857.65 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(114.9 4.9)', '+proj=longlat +datum=WGS84', '+proj=omerc +lat_0=4 +lonc=115 +alpha=53.3158204722222 +gamma=53.1301023611111 +k=0.99984 +x_0=590476.87 +y_0=442857.65 +ellps=GRS80'), '+proj=omerc +lat_0=4 +lonc=115 +alpha=53.3158204722222 +gamma=53.1301023611111 +k=0.99984 +x_0=590476.87 +y_0=442857.65 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-84.5 44.3)', '+proj=longlat +datum=WGS84', '+proj=omerc +lat_0=45.3091666666667 +lonc=-86 +alpha=337.25556 +gamma=337.25556 +k=0.9996 +x_0=2546731.496 +y_0=-4354009.816 +no_uoff +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-84.5 44.3)', '+proj=longlat +datum=WGS84', '+proj=omerc +lat_0=45.3091666666667 +lonc=-86 +alpha=337.25556 +gamma=337.25556 +k=0.9996 +x_0=2546731.496 +y_0=-4354009.816 +no_uoff +ellps=GRS80'), '+proj=omerc +lat_0=45.3091666666667 +lonc=-86 +alpha=337.25556 +gamma=337.25556 +k=0.9996 +x_0=2546731.496 +y_0=-4354009.816 +no_uoff +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(11.9 48.3)', '+proj=longlat +datum=WGS84', '+proj=omerc +lat_0=45 +lonc=10 +alpha=90 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(11.9 48.3)', '+proj=longlat +datum=WGS84', '+proj=omerc +lat_0=45 +lonc=10 +alpha=90 +datum=WGS84'), '+proj=omerc +lat_0=45 +lonc=10 +alpha=90 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(35.2137 31.7683)', '+proj=longlat +datum=WGS84', '+proj=cass +lat_0=31.7340969444444 +lon_0=35.2120805555556 +x_0=170251.555 +y_0=126867.909 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(35.2137 31.7683)', '+proj=longlat +datum=WGS84', '+proj=cass +lat_0=31.7340969444444 +lon_0=35.2120805555556 +x_0=170251.555 +y_0=126867.909 +ellps=GRS80'), '+proj=cass +lat_0=31.7340969444444 +lon_0=35.2120805555556 +x_0=170251.555 +y_0=126867.909 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=cass +lat_0=50 +lon_0=10 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=cass +lat_0=50 +lon_0=10 +R=6371000'), '+proj=cass +lat_0=50 +lon_0=10 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=49 +lat_2=44 +lat_0=46.5 +lon_0=3 +x_0=700000 +y_0=6600000 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=49 +lat_2=44 +lat_0=46.5 +lon_0=3 +x_0=700000 +y_0=6600000 +ellps=GRS80'), '+proj=lcc +lat_1=49 +lat_2=44 +lat_0=46.5 +lon_0=3 +x_0=700000 +y_0=6600000 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=46.8 +lat_0=46.8 +lon_0=2.33722917 +k_0=0.99987742 +x_0=600000 +y_0=2200000 +ellps=clrk80ign'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=46.8 +lat_0=46.8 +lon_0=2.33722917 +k_0=0.99987742 +x_0=600000 +y_0=2200000 +ellps=clrk80ign'), '+proj=lcc +lat_1=46.8 +lat_0=46.8 +lon_0=2.33722917 +k_0=0.99987742 +x_0=600000 +y_0=2200000 +ellps=clrk80ign', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +R=6371000'), '+proj=lcc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=WGS84', '+proj=aea +lat_1=29.5 +lat_2=45.5 +lat_0=23 +lon_0=-96 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=WGS84', '+proj=aea +lat_1=29.5 +lat_2=45.5 +lat_0=23 +lon_0=-96 +ellps=GRS80'), '+proj=aea +lat_1=29.5 +lat_2=45.5 +lat_0=23 +lon_0=-96 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=aea +lat_1=-18 +lat_2=-36 +lat_0=0 +lon_0=132 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=aea +lat_1=-18 +lat_2=-36 +lat_0=0 +lon_0=132 +R=6371000'), '+proj=aea +lat_1=-18 +lat_2=-36 +lat_0=0 +lon_0=132 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=eqdc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=eqdc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +ellps=GRS80'), '+proj=eqdc +lat_1=33 +lat_2=45 +lat_0=39 +lon_0=-96 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-46.6333 -23.5505)', '+proj=longlat +datum=WGS84', '+proj=poly +lat_0=0 +lon_0=-54 +x_0=5000000 +y_0=10000000 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-46.6333 -23.5505)', '+proj=longlat +datum=WGS84', '+proj=poly +lat_0=0 +lon_0=-54 +x_0=5000000 +y_0=10000000 +ellps=GRS80'), '+proj=poly +lat_0=0 +lon_0=-54 +x_0=5000000 +y_0=10000000 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(14.4378 50.0755)', '+proj=longlat +datum=WGS84', '+proj=krovak +lat_0=49.5 +lon_0=24.8333333333333 +alpha=30.2881397527778 +k=0.9999 +x_0=0 +y_0=0 +ellps=bessel'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(14.4378 50.0755)', '+proj=longlat +datum=WGS84', '+proj=krovak +lat_0=49.5 +lon_0=24.8333333333333 +alpha=30.2881397527778 +k=0.9999 +x_0=0 +y_0=0 +ellps=bessel'), '+proj=krovak +lat_0=49.5 +lon_0=24.8333333333333 +alpha=30.2881397527778 +k=0.9999 +x_0=0 +y_0=0 +ellps=bessel', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(14.4378 50.0755)', '+proj=longlat +datum=WGS84', '+proj=krovak +lat_0=49.5 +lon_0=24.8333333333333 +alpha=30.2881397527778 +k=0.9999 +x_0=0 +y_0=0 +ellps=bessel +czech'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(14.4378 50.0755)', '+proj=longlat +datum=WGS84', '+proj=krovak +lat_0=49.5 +lon_0=24.8333333333333 +alpha=30.2881397527778 +k=0.9999 +x_0=0 +y_0=0 +ellps=bessel +czech'), '+proj=krovak +lat_0=49.5 +lon_0=24.8333333333333 +alpha=30.2881397527778 +k=0.9999 +x_0=0 +y_0=0 +ellps=bessel +czech', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=laea +lat_0=52 +lon_0=10 +x_0=4321000 +y_0=3210000 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=laea +lat_0=52 +lon_0=10 +x_0=4321000 +y_0=3210000 +ellps=GRS80'), '+proj=laea +lat_0=52 +lon_0=10 +x_0=4321000 +y_0=3210000 +ellps=GRS80', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=laea +lat_0=90 +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=laea +lat_0=90 +lon_0=0 +datum=WGS84'), '+proj=laea +lat_0=90 +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=laea +lat_0=-30 +lon_0=140 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=laea +lat_0=-30 +lon_0=140 +R=6371000'), '+proj=laea +lat_0=-30 +lon_0=140 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(40 -75)', '+proj=longlat +datum=WGS84', '+proj=stere +lat_0=-90 +lat_ts=-71 +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(40 -75)', '+proj=longlat +datum=WGS84', '+proj=stere +lat_0=-90 +lat_ts=-71 +lon_0=0 +datum=WGS84'), '+proj=stere +lat_0=-90 +lat_ts=-71 +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 +datum=WGS84'), '+proj=stere +lat_0=90 +lat_ts=70 +lon_0=-45 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(4.9041 52.3676)', '+proj=longlat +datum=WGS84', '+proj=stere +lat_0=52 +lon_0=5 +k=0.9999 +ellps=bessel'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(4.9041 52.3676)', '+proj=longlat +datum=WGS84', '+proj=stere +lat_0=52 +lon_0=5 +k=0.9999 +ellps=bessel'), '+proj=stere +lat_0=52 +lon_0=5 +k=0.9999 +ellps=bessel', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=ups +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=ups +datum=WGS84'), '+proj=ups +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(40 -75)', '+proj=longlat +datum=WGS84', '+proj=ups +south +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(40 -75)', '+proj=longlat +datum=WGS84', '+proj=ups +south +datum=WGS84'), '+proj=ups +south +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(4.9041 52.3676)', '+proj=longlat +datum=WGS84', '+proj=sterea +lat_0=52.1561605555556 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 +ellps=bessel'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(4.9041 52.3676)', '+proj=longlat +datum=WGS84', '+proj=sterea +lat_0=52.1561605555556 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 +ellps=bessel'), '+proj=sterea +lat_0=52.1561605555556 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 +ellps=bessel', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=gnom +lat_0=45 +lon_0=10 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=gnom +lat_0=45 +lon_0=10 +R=6371000'), '+proj=gnom +lat_0=45 +lon_0=10 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=ortho +lat_0=45 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(13.405 52.52)', '+proj=longlat +datum=WGS84', '+proj=ortho +lat_0=45 +lon_0=10 +datum=WGS84'), '+proj=ortho +lat_0=45 +lon_0=10 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=ortho +lat_0=-30 +lon_0=140 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=ortho +lat_0=-30 +lon_0=140 +R=6371000'), '+proj=ortho +lat_0=-30 +lon_0=140 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +datum=WGS84', '+proj=aeqd +lat_0=45 +lon_0=10 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +datum=WGS84', '+proj=aeqd +lat_0=45 +lon_0=10 +R=6371000'), '+proj=aeqd +lat_0=45 +lon_0=10 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=aeqd +lat_0=90 +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-45 80)', '+proj=longlat +datum=WGS84', '+proj=aeqd +lat_0=90 +lon_0=0 +datum=WGS84'), '+proj=aeqd +lat_0=90 +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-46.6333 -23.5505)', '+proj=longlat +datum=WGS84', '+proj=sinu +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-46.6333 -23.5505)', '+proj=longlat +datum=WGS84', '+proj=sinu +lon_0=0 +datum=WGS84'), '+proj=sinu +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=sinu +lon_0=140 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=sinu +lon_0=140 +R=6371000'), '+proj=sinu +lon_0=140 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=moll +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(-74.006 40.7128)', '+proj=longlat +datum=WGS84', '+proj=moll +lon_0=0 +datum=WGS84'), '+proj=moll +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(174.7762 -41.2865)', '+proj=longlat +datum=WGS84', '+proj=robin +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(174.7762 -41.2865)', '+proj=longlat +datum=WGS84', '+proj=robin +lon_0=0 +datum=WGS84'), '+proj=robin +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=eck4 +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(139.6917 35.6895)', '+proj=longlat +datum=WGS84', '+proj=eck4 +lon_0=0 +datum=WGS84'), '+proj=eck4 +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=vandg +lon_0=0 +R=6371000'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=vandg +lon_0=0 +R=6371000'), '+proj=vandg +lon_0=0 +R=6371000', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=eqearth +lon_0=0 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(151.2093 -33.8688)', '+proj=longlat +datum=WGS84', '+proj=eqearth +lon_0=0 +datum=WGS84'), '+proj=eqearth +lon_0=0 +datum=WGS84', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(174.7762 -41.2865)', '+proj=longlat +datum=WGS84', '+proj=nzmg +lat_0=-41 +lon_0=173 +x_0=2510000 +y_0=6023150 +ellps=intl'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('POINT(174.7762 -41.2865)', '+proj=longlat +datum=WGS84', '+proj=nzmg +lat_0=-41 +lon_0=173 +x_0=2510000 +y_0=6023150 +ellps=intl'), '+proj=nzmg +lat_0=-41 +lon_0=173 +x_0=2510000 +y_0=6023150 +ellps=intl', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +ellps=GRS80'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=latlong +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=lonlat +ellps=bessel'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=latlon +R=6371000'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +datum=NAD27'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +ellps=intl +towgs84=-87,-98,-121'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +ellps=bessel +towgs84=598.1,73.7,418.2,0.202,0.045,-2.455,6.7'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +ellps=clrk80ign +pm=paris +towgs84=-168,-60,320'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +datum=WGS84 +pm=-10'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=longlat +datum=WGS84 +pm=ferro'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84 +units=km'), 6);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84 +to_meter=0.3048'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84 +axis=neu'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84 +axis=wsu'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +ellps=intl +towgs84=-87,-98,-121 +x_0=1000000'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +a=6378137 +b=6356752.3142'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +a=6378137 +rf=298.257223563 +nadgrids=@null'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +a=6378137 +b=6378137 +nadgrids=@null'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=tmerc +lon_0=3 +ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +units=m +no_defs'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=lcc +lat_1=45d30''N +lat_2=44d +lat_0=43d40'' +lon_0=3dE +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform('POINT(-104.9903 39.7392)', '+proj=longlat +datum=NAD27', '+proj=longlat +datum=NAD83'), 9);
SELECT ST_AsText(ST_Transform('POINT(-0.1276 51.5072)', '+proj=longlat +datum=OSGB36', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +ellps=intl +towgs84=-87,-98,-121', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('POINT(448251.8 5411932.7)', '+proj=utm +zone=31 +ellps=intl +towgs84=-87,-98,-121', '+proj=longlat +ellps=bessel +towgs84=598.1,73.7,418.2,0.202,0.045,-2.455,6.7'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +R=6371000', '+proj=merc +R=6371000'), 3);
SELECT ST_AsText(ST_Transform('POINT(0 48.8566)', '+proj=longlat +datum=WGS84 +pm=paris', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'EPSG:4326', 3857), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'urn:ogc:def:crs:EPSG::4326', 'EPSG:32631'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'OGC:CRS84', 'EPSG:2154'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'EPSG:4326', 'ESRI:54009'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', 32631), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'http://www.opengis.net/def/crs/EPSG/0/4326', 3035), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', 'epsg:4326', 'esri:54030'), 3);
SELECT ST_AsText(ST_Transform('POINT(448251.8 5411932.7)', '+proj=merc +datum=WGS84', 4326), 9);
SELECT ST_AsText(ST_Transform('POINT(448251.8 5411932.7)', 'EPSG:3857', 'EPSG:4326'), 9);
SELECT ST_AsText(ST_Transform('POINT(448251.8 5411932.7)', '+proj=utm +zone=31 +datum=WGS84', 2154), 3);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', 3857), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', '+proj=utm +zone=31 +ellps=GRS80'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 'EPSG:2154'), 3);
SELECT ST_AsText(ST_Transform('SRID=2154;POINT(652469.023 6862035.259)', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('SRID=27700;POINT(530043.195 180358.209)', '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 3);
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 3857), 3);
SELECT ST_AsText(ST_Transform('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 3857), 3);
SELECT ST_AsText(ST_Transform('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT EMPTY', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POINT EMPTY', 3857), 3);
SELECT ST_AsText(ST_Transform('POINT EMPTY', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POINT EMPTY', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOINT EMPTY', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTIPOINT EMPTY', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTIPOINT EMPTY', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOINT EMPTY', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;LINESTRING EMPTY', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;LINESTRING EMPTY', 3857), 3);
SELECT ST_AsText(ST_Transform('LINESTRING EMPTY', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;LINESTRING EMPTY', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTILINESTRING EMPTY', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTILINESTRING EMPTY', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTILINESTRING EMPTY', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTILINESTRING EMPTY', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POLYGON EMPTY', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POLYGON EMPTY', 3857), 3);
SELECT ST_AsText(ST_Transform('POLYGON EMPTY', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;POLYGON EMPTY', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOLYGON EMPTY', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTIPOLYGON EMPTY', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTIPOLYGON EMPTY', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform('SRID=4326;MULTIPOLYGON EMPTY', '+proj=laea +lat_0=52 +lon_0=10 +datum=WGS84'), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 2154), 4326), 9);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 27700), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 2154), 4326), 9);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 27700), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 2154), 4326), 9);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 27700), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 2154), 4326), 9);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 27700), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 2154), 4326), 9);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 27700), 3);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 2154), 4326), 9);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 27700), 3);
SELECT ST_AsText(ST_Transform('MULTILINESTRING(EMPTY,(2.3522 48.8566,13.405 52.52))', '+proj=longlat +datum=WGS84', 3857), 3);
SELECT ST_AsText(ST_Transform('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),EMPTY)', '+proj=longlat +datum=WGS84', 3857), 3);
SELECT ST_AsText(ST_Transform('0101000020E61000007AC7293A92CB02406D567DAEB66D4840', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('0101000020E61000007AC7293A92CB02406D567DAEB66D4840', 2154), 3);
SELECT ST_SRID(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857));
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 3);
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 4326));
SELECT ST_SRID(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 4326));
SELECT ST_AsEWKT(ST_Transform(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 4326), 9);
SELECT ST_AsEWKT(ST_Transform(ST_Transform(ST_Transform(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 2154), 27700), 4326), 9);
SELECT ST_SRID(ST_Transform(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 3857), 2154));
SELECT ST_SRID(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84'));
SELECT ST_AsEWKT(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84'), 3);
SELECT ST_SRID(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +datum=WGS84'));
SELECT ST_AsEWKT(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=merc +datum=WGS84'), 3);
SELECT ST_AsEWKT(ST_Transform(ST_SetSRID('POINT(2.3522 48.8566)', 4326), 3857), 3);
SELECT ST_SRID(ST_Transform(ST_SetSRID('POINT(2.3522 48.8566)', 4326), 3857));
SELECT ST_AsEWKT(ST_Transform(ST_SetSRID('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 4326), 32631), 3);
SELECT ST_AsEWKT(ST_Transform(ST_SetSRID('SRID=3857;POINT(2.3522 48.8566)', 4326), 3857), 3);
SELECT ST_AsEWKT(ST_Transform(ST_SetSRID(ST_MakePoint(2.3522, 48.8566), 4326), 3857), 3);
SELECT ST_SRID(ST_Transform(ST_SetSRID(ST_MakePoint(2.3522, 48.8566), 4326), 3857));
SELECT ST_AsText(ST_Transform(ST_Transform(ST_SetSRID(ST_MakePoint(2.3522, 48.8566), 4326), 2154), 4326), 9);
SELECT ST_AsText(ST_Transform(ST_MakePoint(2.3522, 48.8566), '+proj=longlat +datum=WGS84', 3857), 3);
SELECT ST_AsEWKT(ST_Transform(ST_SetSRID(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', 3857), 3857), 4326), 9);
SELECT ST_AsText(ST_Transform(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', 32631), '+proj=longlat +datum=WGS84'), 9);
SELECT ST_AsText(ST_Transform(ST_SetSRID(ST_Transform('POINT(2.3522 48.8566)', '+proj=longlat +datum=WGS84', '+proj=utm +zone=31 +datum=WGS84'), 32631), 4326), 9);
SELECT ST_AsText(ST_Transform(NULL, 3857));
SELECT ST_AsText(ST_Transform(NULL, '+proj=merc +datum=WGS84'));
SELECT ST_AsText(ST_Transform(NULL, '+proj=longlat +datum=WGS84', '+proj=merc +datum=WGS84'));
SELECT ST_AsText(ST_Transform(NULL, '+proj=longlat +datum=WGS84', 3857));
SELECT ST_AsText(ST_Transform('SRID=4326;POINT(2.3522 48.8566)', NULL));
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', NULL, 3857));
SELECT ST_AsText(ST_Transform('POINT(2.3522 48.8566)', NULL, '+proj=merc +datum=WGS84'));
SELECT ST_SRID(ST_Transform(NULL, 3857));
SELECT ST_AsText(ST_Transform(ST_Transform(NULL, 3857), 4326));

-- The queries of ClickHouse only: the data types, arguments that are not constants, NULLs, errors.
-- The reference is calculated by the same code outside of ClickHouse.

-- The form with three arguments: the result has the data type of the argument, for every overload.
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, 3857)), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857)), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857)), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857)), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857)), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857)), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, '+proj=utm +zone=31 +datum=WGS84')), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 'EPSG:4326', 2154)), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 'EPSG:4326', 2154)), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 'EPSG:4326', 2154)), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 'EPSG:4326', 2154), 3);
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTMultiPoint('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTLineString('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTMultiLineString('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49), (2, 49), (2, 48)] AS Ring), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTPolygon('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);
SELECT toTypeName(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 'EPSG:27700')), asText(geometryTransform(readWKTMultiPolygon('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 'EPSG:27700'), 3);

-- A String and a value of Geometry give Geometry.
SELECT toTypeName(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857)), asText(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('POINT(2.3522 48.8566)'), 4326, 3857)), asText(geometryTransform(readWKT('POINT(2.3522 48.8566)'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;POINT(2.3522 48.8566)', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;POINT(2.3522 48.8566)', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('POINT(2.3522 48.8566)'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('POINT(2.3522 48.8566)'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 4326, 3857)), asText(geometryTransform('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857)), asText(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 4326, 3857)), asText(geometryTransform('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857)), asText(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 4326, 3857)), asText(geometryTransform('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857)), asText(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 4326, 3857)), asText(geometryTransform('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857)), asText(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))'), '+proj=longlat +datum=WGS84', 3035), 3);
SELECT toTypeName(geometryTransform('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 4326, 3857)), asText(geometryTransform('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 4326, 3857), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857)), asText(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), 4326, 3857), 3);
SELECT toTypeName(geometryTransform('SRID=27700;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 'EPSG:4326', 'EPSG:3857')), asText(geometryTransform('SRID=27700;MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 'EPSG:4326', 'EPSG:3857'), 3);
SELECT toTypeName(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 3035)), asText(geometryTransform(readWKT('MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'), '+proj=longlat +datum=WGS84', 3035), 3);

-- The empty values of the geometry data types, and the geometries that WKT of PostGIS cannot hold.
SELECT toTypeName(geometryTransform(CAST((nan, nan) AS Point), 4326, 3857)), asText(geometryTransform(CAST((nan, nan) AS Point), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS MultiPoint), 4326, 3857)), asText(geometryTransform(CAST([] AS MultiPoint), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS LineString), 4326, 3857)), asText(geometryTransform(CAST([] AS LineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS MultiLineString), 4326, 3857)), asText(geometryTransform(CAST([] AS MultiLineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS Polygon), 4326, 3857)), asText(geometryTransform(CAST([] AS Polygon), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([] AS MultiPolygon), 4326, 3857)), asText(geometryTransform(CAST([] AS MultiPolygon), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2.3522, 48.8566)] AS LineString), 4326, 3857)), asText(geometryTransform(CAST([(2.3522, 48.8566)] AS LineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([[], [(2.3522, 48.8566)], [(2.3522, 48.8566), (13.405, 52.52)]] AS MultiLineString), 4326, 3857)), asText(geometryTransform(CAST([[], [(2.3522, 48.8566)], [(2.3522, 48.8566), (13.405, 52.52)]] AS MultiLineString), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48), (3, 48), (3, 49)] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([(2, 48), (3, 48), (3, 49)] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([(2, 48)] AS Ring), 4326, 3857)), asText(geometryTransform(CAST([(2, 48)] AS Ring), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([[(2, 48), (3, 48), (3, 49), (2, 49)], [(2.2, 48.2), (2.8, 48.8)]] AS Polygon), 4326, 3857)), asText(geometryTransform(CAST([[(2, 48), (3, 48), (3, 49), (2, 49)], [(2.2, 48.2), (2.8, 48.8)]] AS Polygon), 4326, 3857), 3);
SELECT toTypeName(geometryTransform(CAST([[[(2, 48), (3, 48), (3, 49)]], [], [[(13, 52), (14, 52), (14, 53), (13, 52)]]] AS MultiPolygon), 4326, 3857)), asText(geometryTransform(CAST([[[(2, 48), (3, 48), (3, 49)]], [], [[(13, 52), (14, 52), (14, 53), (13, 52)]]] AS MultiPolygon), 4326, 3857), 3);

-- The types of the results of the forms.
SELECT toTypeName(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857)), toTypeName(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 3857)), toTypeName(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84')), toTypeName(geometryTransform(setSRID(CAST((2.3522, 48.8566) AS Point), 4326), 3857));
SELECT toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), CAST(4326 AS Nullable(Int64)), 3857)), toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, CAST('EPSG:3857' AS Nullable(String)))), toTypeName(geometryTransform(CAST((2.3522, 48.8566) AS Point), materialize(4326), materialize('EPSG:3857')));

-- The result of the form with an SRID is a String with EWKB in hexadecimal digits: the byte order, the type with the flag of an SRID, the SRID.
SELECT substring(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 3857), 1, 18);
SELECT substring(geometryTransform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52)', 2154), 1, 26), length(geometryTransform('SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52)', 2154));

-- The form with three arguments returns a geometry without an SRID (PostGIS sets the SRID of an integer `to`), and takes an integer `from` (PostGIS does not).
SELECT asEWKT(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', 3857), 3);
SELECT srid(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', 3857));
SELECT srid(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 4326, 3857));
SELECT asEWKT(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3);
SELECT asEWKT(geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=WGS84'), 3);
SELECT asText(geometryTransform('POINT(-0.1276 51.5072)', 4326, 27700), 3);
SELECT asText(geometryTransform('POINT(530043.195 180358.209)', 27700, 2154), 3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, 4326));
SELECT asText(geometryTransform(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 3857, 4326), 9);
SELECT asText(geometryTransform(geometryTransform(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, 3857), 3857, 32631), 32631, 4326), 9);

-- Spaces around a definition are not a mistake (they are for PostGIS).
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', '  +proj=merc +datum=WGS84  '), 3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', ' EPSG:4326 ', 3857), 3);

-- An SRID is an integer of any type.
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', toUInt16(4326), toInt32(3857)), 3);
SELECT asEWKT(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', toUInt64(2154)), 3);

-- Geometries that are not constants.
SELECT asText(geometryTransform(arrayJoin(['POINT(2.3522 48.8566)', 'MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))', 'POINT EMPTY', 'POLYGON EMPTY', 'POINT(2.3522 48.8566)']), 4326, 3857), 3);
SELECT asText(geometryTransform(readWKT(arrayJoin(['POINT(2.3522 48.8566)', 'MULTIPOINT((2.3522 48.8566),(13.405 52.52),(-0.1276 51.5072))', 'LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'MULTILINESTRING((2.3522 48.8566,13.405 52.52),(-0.1276 51.5072,4.9041 52.3676,7.4474 46.948))', 'POLYGON((2 48,3 48,3 49,2 49,2 48),(2.2 48.2,2.2 48.8,2.8 48.8,2.8 48.2,2.2 48.2))', 'MULTIPOLYGON(((2 48,3 48,3 49,2 49,2 48)),((13 52,14 52,14 53,13 52)))'])), 'EPSG:4326', '+proj=utm +zone=31 +datum=WGS84'), 3);
SELECT asText(geometryTransform(readWKTPoint(arrayJoin(['POINT(2.3522 48.8566)', 'POINT(-0.1276 51.5072)', 'POINT(13.405 52.52)', 'POINT(0 0)'])), 4326, 32631), 3);
SELECT toTypeName(geometryTransform(readWKTPoint(arrayJoin(['POINT(2.3522 48.8566)'])), 4326, 32631));
SELECT asText(geometryTransform(readWKTLineString(arrayJoin(['LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'LINESTRING(2 48,3 49)'])), 4326, 2154), 3);
SELECT asEWKT(geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT(261845.706 6250564.35)', 'SRID=2154;POINT(652469.023 6862035.259)', 'SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT EMPTY']), 32631), 3);
SELECT asEWKT(geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT(261845.706 6250564.35)', 'SRID=2154;POINT(652469.023 6862035.259)', 'SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT EMPTY']), '+proj=longlat +datum=WGS84'), 9);
SELECT srid(geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT(261845.706 6250564.35)', 'SRID=2154;POINT(652469.023 6862035.259)', 'SRID=4326;LINESTRING(2.3522 48.8566,13.405 52.52,14.4378 50.0755)', 'SRID=4326;POINT(2.3522 48.8566)', 'SRID=3857;POINT EMPTY']), 3035));

-- Systems that are not constants: the transformation of the previous row is not used for another system.
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, arrayJoin([3857, 32631, 2154, 3857, 3857, 32631, 27700, 3035, 3395, 2154, 3857])), 3);
SELECT asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), 4326, arrayJoin([3857, 3395, 3857, 3395, 3857, 3395])), 3);
SELECT asText(geometryTransform('POINT(500000 5400000)', arrayJoin([3857, 3395, 3857, 32631, 3395, 3857]), 4326), 9);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84', '+proj=merc +lon_0=10 +datum=WGS84', '+proj=merc +lon_0=20 +datum=WGS84', '+proj=merc +lon_0=30 +datum=WGS84', '+proj=merc +lon_0=40 +datum=WGS84', 'EPSG:3857'])), 3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84', '+proj=merc +lon_0=10 +datum=WGS84', '+proj=merc +lon_0=20 +datum=WGS84', '+proj=merc +lon_0=30 +datum=WGS84', '+proj=merc +lon_0=40 +datum=WGS84', 'EPSG:3857'])), 3);
SELECT asText(geometryTransform('POINT(500000 5400000)', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84']), 4326), 9);
SELECT asText(geometryTransform('POINT(500000 5400000)', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84']), 'EPSG:4326'), 9);
SELECT asText(geometryTransform(t.3, t.1, t.2), 6) FROM (SELECT arrayJoin([(4326, 3857, 'POINT(2.3522 48.8566)'), (3857, 4326, 'POINT(261845.706 6250564.35)'), (4326, 3857, 'POINT(-0.1276 51.5072)'), (4326, 32631, 'POINT(2.3522 48.8566)'), (32631, 2154, 'POINT(448251.8 5411932.7)'), (4326, 3857, 'POINT(2.3522 48.8566)'), (2154, 4326, 'POINT(652469.023 6862035.259)')]) AS t);
SELECT asEWKT(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', arrayJoin([3857, 32631, 2154, 3857, 3857, 32631, 27700, 3035, 3395, 2154, 3857])), 3);
SELECT asText(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', arrayJoin(['EPSG:3857', '+proj=merc +datum=WGS84', 'EPSG:3857', '+proj=utm +zone=31 +datum=WGS84', '+proj=merc +datum=WGS84', '+proj=merc +lon_0=10 +datum=WGS84', '+proj=merc +lon_0=20 +datum=WGS84', '+proj=merc +lon_0=30 +datum=WGS84', '+proj=merc +lon_0=40 +datum=WGS84', 'EPSG:3857'])), 3);
SELECT asText(geometryTransform(geometryTransform(materialize('POINT(2.3522 48.8566)'), 4326, 3857), 3857, 4326), 9) FROM numbers(3);
SELECT asText(geometryTransform(materialize('POINT(2.3522 48.8566)'), materialize(4326), materialize(3857)), 3);

-- NULL arguments.
SELECT asText(geometryTransform(CAST(NULL AS Nullable(String)), 4326, 3857));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', CAST(NULL AS Nullable(Int64)), 3857));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, CAST(NULL AS Nullable(Int64))));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, CAST(NULL AS Nullable(String))));
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 'EPSG:4326', NULL));
SELECT asText(geometryTransform(CAST(NULL AS Nullable(String)), 3857));
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', CAST(NULL AS Nullable(Int64)));
SELECT asText(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', CAST(NULL AS Nullable(String))));
SELECT asText(geometryTransform(CAST((2.3522, 48.8566) AS Point), CAST(NULL AS Nullable(Int64)), 3857));
SELECT asText(geometryTransform(if(number = 1, NULL, 'POINT(2.3522 48.8566)'), 4326, 3857), 3) FROM numbers(3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', if(number = 1, NULL, 4326), 3857), 3) FROM numbers(3);
SELECT asText(geometryTransform('POINT(2.3522 48.8566)', 4326, if(number = 1, NULL, 'EPSG:3857')), 3) FROM numbers(3);
SELECT asEWKT(geometryTransform(if(number = 1, NULL, 'SRID=4326;POINT(2.3522 48.8566)'), 3857), 3) FROM numbers(3);
SELECT asEWKT(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', if(number = 1, NULL, 3857)), 3) FROM numbers(3);

-- A system that is not known, and a definition that is wrong.
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 99999); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 99999, 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 0); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, -1); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 9223372036854775807); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT EMPTY', 4326, 99999); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST([] AS LineString), 99999, 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 99999); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=99999;POINT(2.3522 48.8566)', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 0); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 'EPSG:99999', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 'ESRI:99999', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 'IGNF:LAMB93', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, ''); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 'WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '3857'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=nosuch +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=WGS84 +nosuch=1'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +ellps=nosuch'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=nosuch'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=utm +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=utm +zone=61 +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +a=abc'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=tmerc +datum=WGS84 +approx'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=merc +datum=WGS84 +nadgrids=ntf_r93.gsb'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', '+proj=longlat +ellps=clrk80ign +nadgrids=ntf_r93.gsb', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, '+proj=pipeline +step +proj=merc'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 'GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]]]'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', '+proj=nosuch'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, arrayJoin([3857, 99999])); -- { serverError BAD_ARGUMENTS }

-- The forms with two arguments need a geometry with an SRID.
SELECT geometryTransform('POINT(2.3522 48.8566)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(2.3522 48.8566)', '+proj=merc +datum=WGS84'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT EMPTY', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST((2.3522, 48.8566) AS Point), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST((2.3522, 48.8566) AS Point), 'EPSG:3857'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(readWKT('POINT(2.3522 48.8566)'), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(readWKT('POINT(2.3522 48.8566)'), 'EPSG:3857'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(geometryTransform('POINT(2.3522 48.8566)', 4326, 3857), 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 'EPSG:3857'), 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=0;POINT(2.3522 48.8566)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(setSRID('POINT(2.3522 48.8566)', 0), 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(arrayJoin(['SRID=4326;POINT(2.3522 48.8566)', 'POINT(2.3522 48.8566)']), 3857); -- { serverError BAD_ARGUMENTS }

-- A point that a projection cannot show.
SELECT geometryTransform('POINT(2.3522 95)', 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;POINT(2.3522 -95)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('LINESTRING(2.3522 48.8566,2.3522 95)', 4326, 32631); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST((2.3522, 91) AS Point), 4326, 2154); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(-170 -45)', 4326, '+proj=gnom +lat_0=45 +lon_0=10 +R=6371000'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(-170 -45)', 4326, '+proj=ortho +lat_0=45 +lon_0=10 +R=6371000'); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('POINT(1e7 1e7)', '+proj=ortho +lat_0=45 +lon_0=10 +R=6371000', 4326); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(arrayJoin(['POINT(2.3522 48.8566)', 'POINT(2.3522 95)']), 4326, 3857); -- { serverError BAD_ARGUMENTS }

-- The arguments that the functions of geometries do not take.
SELECT geometryTransform(CAST((inf, 48.8566) AS Point), 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform(CAST([(2.3522, 48.8566), (nan, 0)] AS LineString), 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('GEOMETRYCOLLECTION(POINT(2.3522 48.8566))', 4326, 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('SRID=4326;CIRCULARSTRING(0 0,1 1,2 0)', 3857); -- { serverError BAD_ARGUMENTS }
SELECT geometryTransform('not a geometry', 4326, 3857); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryTransform('SRID=4326;POINT(2.3522)', 3857); -- { serverError CANNOT_PARSE_TEXT }
SELECT geometryTransform('0101000020E6100000', 3857); -- { serverError INCORRECT_DATA }
SELECT geometryTransform('POINT(2.3522 48.8566)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 3857, 1); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryTransform(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326.5, 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, 3857.0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 2.5); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('SRID=4326;POINT(2.3522 48.8566)', 3857.0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('POINT(2.3522 48.8566)', 4326, [3857]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform('POINT(2.3522 48.8566)', toDate('2020-01-01'), 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform(1, 4326, 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT geometryTransform(4326, 3857); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
