-- Identical records with a different order within the tied prediction.
SELECT round(arrayNormalizedGini([0., 0., 1.], [1, 0, 0]).3, 12);
SELECT round(arrayNormalizedGini([0., 0., 1.], [0, 1, 0]).3, 12);

-- Equal predictions provide no ranking information.
SELECT round(arrayNormalizedGini([7, 7, 7], [1, 2, 3]).3, 12);

-- Tied groups at different ranks and non-binary labels, using non-constant arrays.
SELECT round(arrayNormalizedGini(materialize([2, 1, 2, 1]), materialize([5, 1, 3, 2])).3, 12);
SELECT round(arrayNormalizedGini(materialize([1, 2, 1, 2]), materialize([2, 3, 1, 5])).3, 12);

-- Large differences in label magnitude should not make the result depend on tie order.
SELECT arrayNormalizedGini([0., 0., 0., 1.], [1e16, 1., 1., 4.])
    = arrayNormalizedGini([0., 0., 0., 1.], [1., 1., 1e16, 4.]);

-- The sum of finite labels can remain finite after large positive and negative terms cancel.
SELECT arrayNormalizedGini([1, 1, 1], [1e16, -1e16, 1.]).3;
SELECT arrayNormalizedGini([1, 1, 1], [1., -1e16, 1e16]).3;
SELECT arrayNormalizedGini([1, 1, 1, 1, 1], [1e308, -1e308, 1e308, -1e308, 1e308]).3;
SELECT arrayNormalizedGini([1, 1, 1, 1, 1], [-1e308, -1e308, 1e308, 1e308, 1e308]).3;

-- Averaging the cumulative gains must stay finite when their unscaled sum overflows.
WITH arrayNormalizedGini([0, 0, 1], [-1e308, 1., 1e308]) AS gini
SELECT round(gini.1 / 1e307, 12), round(gini.2 / 1e307, 12), round(gini.3, 12);

-- Two tie groups with a different order of labels within each group.
SELECT round(gini.1 / 1e307, 12), round(gini.2 / 1e307, 12), round(gini.3, 12)
FROM
(
    SELECT arrayNormalizedGini([0, 0, 1, 1], arrayJoin([[-1e308, 1., 1e308, 0.], [1., -1e308, 0., 1e308]])) AS gini
);

-- A small sum of the labels left after cancellation of large unscaled labels.
WITH arrayNormalizedGini([0, 0, 1], [-1e300, 1e-5, 1e300]) AS gini
SELECT round(gini.1 / 1e305, 9), round(gini.2 / 1e305, 9), round(gini.3, 9);

-- Large labels that are rescaled together, with a negative sum.
WITH arrayNormalizedGini([0, 0, 1, 1], [1e308, 1e308, -1e308, -1.5e308]) AS gini
SELECT round(gini.1, 9), round(gini.2, 9), round(gini.3, 9);

-- A cumulative gain that overflows before the labels cancel.
WITH arrayNormalizedGini([0, 1, 2, 2], [1e308, 1e308, -1e308, -0.5e308]) AS gini
SELECT round(gini.1, 9), round(gini.2, 9), round(gini.3, 9);

-- Without ties, the sum of the labels must not lose a small term that remains after cancellation.
SELECT round(arrayNormalizedGini([0, 1, 2], [1., -1e16, 1e16]).3, 12), round(arrayNormalizedGini([2, 1, 0], [1e16, -1e16, 1.]).3, 12);

-- Signed labels that cancel at more than one magnitude must keep the small remaining sum of the labels.
WITH arrayNormalizedGini([0, 0, 0, 1, 1], [-1e100, -1e50, 1., 1e50, 1e100]) AS gini
SELECT round(gini.1 / 1e99, 9), round(gini.2 / 1e99, 9), round(gini.3, 9);

-- Tiny labels must not underflow when the weighted terms are formed.
SELECT arrayNormalizedGini([0, 1], [0., 1e-323]);
SELECT arrayNormalizedGini([0, 1], [0., 1e-300]);

-- Weighted terms of signed labels that cancel must not be rounded before they are summed.
WITH 18014398509481984. AS a
SELECT arrayNormalizedGini([0, 1, 2, 3, 4], [a, -3 * a, 3 * a, -a, 1.]);
WITH 18014398509481984. AS a
SELECT arrayNormalizedGini(materialize([0, 1, 2, 3, 4]), materialize([a, -3 * a, 3 * a, -a, 1.]));

-- Signed labels that cancel to a subnormal residual must not lose it in the final division.
SELECT arrayNormalizedGini([0, 1, 2, 3, 4], [1., -3., 3., -1., 1e-323]).1;
SELECT arrayNormalizedGini(materialize([0, 1, 2, 3, 4]), materialize([1., -3., 3., -1., 1e-323])).1;
