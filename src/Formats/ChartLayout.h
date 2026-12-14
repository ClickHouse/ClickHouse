#pragma once

#include <Formats/ChartScene.h>


namespace DB
{

struct ChartData;

/** Lays out a chart for a device: chooses the scales, the ticks and the positions of everything.
  *
  * This is the only place that knows the kinds of charts. The result is a list of primitive marks
  * that is the same for every representation, apart from the units.
  */
ChartScene layoutChart(const ChartData & data, const ChartMetrics & metrics);

}
