-- The labels sum to one even when the small term comes before two large cancelling terms.
WITH
    arrayNormalizedGini([0, 1, 2], [1., -1e16, 1e16]) AS forward_result,
    arrayNormalizedGini([2, 1, 0], [1e16, -1e16, 1.]) AS reverse_result
SELECT forward_result = reverse_result, abs(forward_result.3 - 0.5) < 1e-12;
