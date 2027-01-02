# The tables of the coordinate reference systems

`gen_tables.py` generates `src/Common/Geometry/ProjectionTablesData.cpp`: the coordinate reference systems and the datum transformations that are built into `geometryTransform` (`ST_Transform`). The generated file is committed; the script is run only to update it, for example for a new release of the EPSG registry, or to add systems.

## How to regenerate

The script needs Python 3 with its standard library and the database of the PROJ library, `proj.db` (the package `proj-data` of Debian and Ubuntu installs it as `/usr/share/proj/proj.db`; it is also in the source archive of PROJ after a build, and in its binary packages).

```bash
python3 gen_tables.py --proj-db /usr/share/proj/proj.db --output src/Common/Geometry/ProjectionTablesData.cpp
```

Options:

- `--drop-list FILE`: the codes to leave out (by default `drop_list.txt` next to the script).
- `--list FILE`: also writes the list of the built-in systems, one per line: the code, the authority (`E` for EPSG, `S` for ESRI), `table` or `family` (the UTM zones of the world datums are derived from the code in `ProjectionCodes.cpp` and are not in the table), the code of the datum, the parameters, the area of use, the name.
- `--dropped FILE`: also writes the codes of the curated lists that are left out, grouped by the reason.
- `--pair-list FILE`: also writes the list of the transformations between two datums and between two projected systems, one per line: the index in the table, the code, the kind (`parameters`, `grid`, `other`, `concatenated`, `planar`), the codes of the two systems, the accuracy, the area of use, the name.

The same database gives the same file, byte for byte. The committed file was generated from `proj.db` of PROJ 9.9.0 (EPSG v13.102 of 2026-08-27, ESRI ArcGIS Pro 3.6): 3461 systems, 472 datums, 719 transformations of datums to WGS 84, 1661 transformations between two datums of 542 geographic systems (1190 by parameters, 14 made of two of them, and 457 by grids or other methods, of which only the presence is recorded), 29 transformations between two projected systems, 1798 areas of use.

After a regeneration, check that the file compiles, run the tests `06006_postgis_projection`, `06028_postgis_projection_definitions` and `06029_postgis_projection_arguments`, and compare the results with PostGIS for every system whose row has changed: a new version of the registry can add a transformation to a datum, and then the choice of the transformation for a point changes.

## What the script does

- The list of the systems is curated in the script: `GEOGRAPHIC`, `PROJECTED`, and `MANUAL` for the systems that are not in the EPSG registry (the world projections of ESRI, Web Mercator under its other numbers, the SRID 900913 as PostGIS defines it).
- The parameters of a system are read from the EPSG records of the database (the ellipsoid, the prime meridian, the method of the conversion and its parameters, the axes and their units, the area of use) and written as the parameters of a PROJ string by the rules of `conversion_string`. A system whose method is not implemented is left out.
- For every datum, the transformations to WGS 84 that are given by parameters (the Helmert transformations of three and of seven parameters, in the position vector or the coordinate frame convention, and the Molodensky-Badekas ones) are written with their areas of use and accuracies. The translations are converted to meters, the rotations to arc seconds, the scale to parts per million, and the rotations to the position vector convention. The C++ code (`ProjectionDatum.cpp`) chooses among them for a point as PROJ does.
- For two datums of which neither is WGS 84, PROJ searches the registry for the transformations between the two geographic systems: between the two themselves, through a third system, through the members of a datum ensemble. The C++ code (`ProjectionDatumPair.cpp`) does the same search on the tables that `pair_tables` makes: every transformation of the registry with a built-in datum at one end and a geographic system at the other, with its area of use, accuracy, the transformations that supersede it, the length of its name and the place of the name in the order of the names (the names themselves are not written); and for every system at an end: the area of use, the place of the date of its datum among the dates, whether its datum is a datum ensemble, and the members of the ensemble.
- The transformations between two built-in projected systems in their own coordinates (the offsets of the grid coordinates and the similarity transformations of the EPSG registry) are written by `planar_tables` as the six coefficients of an affine transformation of the easting and the northing in meters, as PROJ applies them.
- The script checks what it reads and stops if a check fails, so that a new version of the registry cannot be misread silently: the method of every transformation must be a known one (the convention of the rotations is taken from the method, and compared with its name), the units of every parameter must be known ones (lengths, angles and scales are converted by the unit of the parameter, a pivot must be in meters), the axes of the two systems of a planar transformation must be the easting and the northing in meters, no name of a transformation may be the beginning of another one (the order of the names is recorded as numbers), and the areas of use of the UTM zones in the registry must be the ones that `ProjectionCodes.cpp` computes from the code.
- The transformations that are given by grids of shifts are not built in. Where the installation of PROJ that the results were compared with has such a grid, the most general transformation of the datum stands for it (`INSTALLED_GRIDS`). Between two datums a transformation by a grid is in the table only as a fact, because its presence changes what PROJ searches for.
- `drop_list.txt` names the systems of the curated lists that are left out, because PostGIS with PROJ shifts their datum in a way that the C++ code does not reproduce.

## Where the data comes from, and its terms

- **PROJ** (<https://proj.org>, <https://github.com/OSGeo/PROJ>): `proj.db` is a part of PROJ and is distributed under its license, which is the MIT license (the file `COPYING` of PROJ). The script only reads the database; nothing of it is copied to the repository except the values listed below.
- **The EPSG Geodetic Parameter Dataset** (<https://epsg.org>): the records of `proj.db` with the authority `EPSG` are a copy of this dataset, which is owned by the International Association of Oil & Gas Producers (IOGP) and is used under its Terms of Use (<https://epsg.org/terms-of-use.html>). The generated file contains a subset of the dataset in a modified form: the codes of the systems and of their datums, the parameters of the ellipsoids, of the conversions and of the transformations converted to the units and the conventions of PROJ strings, the accuracies of the transformations, which of them supersede which, and the bounding boxes of the areas of use. The names and the remarks of the dataset are not copied: of a name of a transformation only its length and its place in the order of the names are written (the lists written by `--list` and `--pair-list` have the names; they are not committed). The form is not the one of the dataset, so the file must not be presented as the EPSG Dataset; the dataset itself is at <https://epsg.org>. The terms require that whoever receives the data receives the acknowledgement of the ownership of IOGP and is informed of the terms. For the source code this file and `src/Common/Geometry/THIRD_PARTY_NOTICES` do it; for a binary, the latter is a part of the table `system.licenses` (the test `06015_system_licenses_geometry_notices`). If what is copied from the dataset changes, change the notice as well.
- **The projection engine database of Esri** (<https://github.com/Esri/projection-engine-db-doc>, Apache License 2.0): the records of `proj.db` with the authority `ESRI`. Only the bounding boxes of the areas of use of the 21 systems with ESRI numbers are read from them; the parameters of these systems are written in the script (`MANUAL`).

## Acknowledgements

The formulas of the map projections in `ProjectionMethods*.cpp` and `ProjectionMath.h`, the datum shifts in `ProjectionDatum.cpp`, the search for the transformations between two datums in `ProjectionDatumPair.cpp`, and the meaning of the parameters in `ProjectionDefinition.cpp` follow the PROJ library, so that the results are equal to the ones of PostGIS:

> PROJ (<https://proj.org>). Copyright (c) 1995, Gerald Evenden; copyright (c) 2001, Thomas Flemming; copyright (c) 2016, Thomas Knudsen / SDFE; and the other authors of PROJ, as its source files say. From the file `COPYING` of PROJ: "All source, data files and other contents of the PROJ package are available under the following terms. [...] Copyright information can be found in source files."
>
> Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:
>
> The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.
>
> THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

The transverse Mercator projection is the algorithm of Knud Poder and Karsten Engsager, based on the mathematics of R. König and K. H. Weise, "Mathematische Grundlagen der höheren Geodäsie und Kartographie" (Springer, 1951), as PROJ has it by permission of the Reference Networks Division of Kort og Matrikelstyrelsen (KMS), Copenhagen, Denmark.

The parameters of the coordinate reference systems and of the transformations are derived from the EPSG Geodetic Parameter Dataset, which is owned by the International Association of Oil & Gas Producers (IOGP): <https://epsg.org>.
