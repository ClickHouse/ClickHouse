-- With a `Dynamic` argument the resolver builds `FunctionBaseDynamicAdaptor`, which executes the
-- function per variant and takes only a type from it during analysis, so the domain check of the
-- function never runs there. The kind of the other argument is known already, so a call that argument
-- makes impossible must fail during analysis, and not only once a row reaches the function: behind a
-- filter that reads no row, or over an empty part, the function would answer as if it had been valid.

DROP TABLE IF EXISTS t_geometry_dynamic_domain;
CREATE TABLE t_geometry_dynamic_domain (a_point Point, a_polygon Polygon, a_dynamic Dynamic) ENGINE = Memory;
INSERT INTO t_geometry_dynamic_domain
    SELECT (0., 0.)::Point,
           [(0., 0.), (1., 0.), (1., 1.), (0., 0.)]::Polygon,
           [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon::Dynamic;

-- Both argument orders, behind a filter that reads no row.
SELECT polygonsIntersectCartesian(a_point, a_dynamic) FROM t_geometry_dynamic_domain WHERE 0; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT polygonsIntersectCartesian(a_dynamic, a_point) FROM t_geometry_dynamic_domain WHERE 0; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The same refusal without a `Dynamic` argument, which the two queries above must not depend on.
SELECT polygonsIntersectCartesian(a_point, a_polygon) FROM t_geometry_dynamic_domain WHERE 0; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A `Dynamic` argument is not refused during analysis: which geometry it holds is known only when its
-- variant reaches the function, so this reads no row and answers nothing rather than failing.
SELECT polygonsIntersectCartesian(a_polygon, a_dynamic) FROM t_geometry_dynamic_domain WHERE 0;

DROP TABLE t_geometry_dynamic_domain;