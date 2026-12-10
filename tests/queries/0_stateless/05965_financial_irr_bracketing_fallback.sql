-- The IRR solver has two stages: Newton-Raphson first, then a TOMS748 bracketing fallback
-- when the Newton result is not accurate enough. The fallback and the "no root in the search
-- interval" answer are exercised here; the plain Newton path is covered by 03533_xirr.
--
-- Expected behaviour: the FunctionDocumentation of financialInternalRateOfReturn
-- (REGISTER_FUNCTION(FunctionIRR), src/Functions/financial.cpp) and
-- docs/ru/reference/functions/regular-functions/financial-functions.mdx: the function solves
-- sum(cashflow_i / (1 + irr)^i) = 0 and returns NaN when the calculation does not converge
-- or other calculation errors occur.

SELECT 'TOMS748 fallback returns the exact IRR:';
-- Newton-Raphson does converge on this cash flow, but its result is accepted only when the
-- *absolute* residual |NPV(rate)| stays below 1e-6. At a scale of 1e15 the residual of the
-- correct rate is 0.125, so the bracketing fallback runs instead and has to return the same
-- rate: -1e15 + 1.333333e15 / (1 + irr) = 0  =>  irr = 0.333333 exactly.
SELECT round(financialInternalRateOfReturn([-1e15, 1.333333e15]), 6);

SELECT 'No real IRR, the solver gives up while iterating:';
-- NPV = 1 - u + u^2 with u = 1/(1 + irr). The discriminant is -3, so NPV is positive for
-- every rate and the IRR equation has no real solution at all.
SELECT financialInternalRateOfReturn([1., -1., 1.]);

SELECT 'No real IRR, no sign change in the search interval:';
-- NPV = 2e12 - 2e6 * u + u^2, discriminant -4e12: again no real solution, and this time NPV
-- stays positive and monotonic over the whole interval the solver brackets, so the fallback
-- is rejected before it starts.
SELECT financialInternalRateOfReturn([2e12, -2e6, 1.]);
