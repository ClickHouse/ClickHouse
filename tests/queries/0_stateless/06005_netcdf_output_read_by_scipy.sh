#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the Python library `scipy`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_scipy.nc

# The files written by ClickHouse are read by an independent implementation of the format,
# `scipy.io.netcdf_file`, which applies `_FillValue` the way the CF conventions describe it, so
# that the metadata that other readers rely on is checked, not only that ClickHouse reads its own
# files back. It reads the classic formats CDF-1 and CDF-2, so the columns are of the types that
# do not need CDF-5. The dates before 1582-10-15 check that the `calendar` attribute tells the
# readers to count them in the proleptic Gregorian calendar, which is also the calendar of
# Python's `datetime`, rather than in the default calendar of the CF conventions.
$CLICKHOUSE_LOCAL -q "
    SELECT
        toDate32('1950-01-02') + number AS d32,
        toDate32('1500-01-01') + number AS old_d32,
        if(number = 1, NULL, number)::Nullable(Int32) AS n,
        toInt32(-2147483647) AS fill_collision,
        toInt16(number) AS i16,
        number / 4 AS f64,
        ['a', 'bb', ''][number + 1] AS s,
        if(number = 0, NULL, 'x') AS ns
    FROM numbers(3) INTO OUTFILE '$FILE' TRUNCATE FORMAT NetCDF"

python3 -I - "$FILE" <<'PYTHON'
import datetime
import sys

import numpy
from scipy.io import netcdf_file

def show(value):
    if value is numpy.ma.masked:
        return 'missing'
    if isinstance(value, bytes):
        return repr(value)
    if isinstance(value, numpy.floating):
        return repr(float(value))
    return repr(int(value))

def decode_time(attributes, value):
    assert attributes['calendar'] == 'proleptic_gregorian', attributes
    unit, epoch = attributes['units'].split(' since ')
    start = datetime.datetime.fromisoformat(epoch)
    return (start + datetime.timedelta(**{unit: int(value)})).isoformat()

with netcdf_file(sys.argv[1], 'r', mmap=False, maskandscale=True) as nc:
    print('version', nc.version_byte)
    print('dimensions', sorted(nc.dimensions.items()))
    for name, variable in nc.variables.items():
        attributes = {key: show(variable._attributes[key]) if key not in ('units', 'calendar') else variable._attributes[key].decode()
                      for key in sorted(variable._attributes)}
        data = variable[:]
        if variable.dimensions[-1].endswith('_strlen'):
            values = []
            for row in data:
                if numpy.ma.is_masked(row) and row.mask.all():
                    values.append('missing')
                else:
                    values.append(repr(b''.join(row.tolist())))
        elif 'units' in attributes:
            values = [decode_time(attributes, value) for value in data]
        else:
            values = [show(value) for value in numpy.ma.MaskedArray(data)]
        print(name, variable.dimensions, variable.data.dtype.str, attributes, values)
PYTHON

rm -f "$FILE"
