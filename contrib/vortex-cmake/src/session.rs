//! The Vortex session that every reader and writer of the process shares.
//!
//! Building a session registers every encoding, kernel and function, and each registration copies
//! a registry and publishes it through `arc-swap`, which walks the slots of all threads. That is
//! far too slow to do for every file, and it gets slower with the number of threads in the server.
//!
//! Vortex spawns its tasks through the runtime handle of the session, while every reader and
//! writer has a runtime of its own. So the handle of the session spawns on the runtime entered on
//! the calling thread, which is the runtime of the reader or writer that the call is for.

use std::cmp::Ordering;
use std::marker::PhantomData;
use std::sync::LazyLock;

use vortex::error::VortexResult;
use vortex::expr::bound::{and_collect, gt, lit, lt, or};
use vortex::expr::stats::rewrite::helpers::{
    max, min, with_non_nan_guards, AllNonNanProof, NanCountProof, NonNanProof,
};
use vortex::expr::stats::rewrite::StatsRewriteRule;
use vortex::expr::stats::session::StatsSessionExt;
use vortex::expr::BoundExpression;
use vortex::functions::list_contains::{ListContains, PreparedSet, PreparedSetData};
use vortex::io::session::RuntimeSessionExt;
use vortex::scalar::ScalarValue;
use vortex::scalar_fn::builtin::literal::Literal;
use vortex::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex::session::VortexSession;
use vortex::VortexSessionDefault;

use crate::runtime::current_handle;

static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let session = VortexSession::default().with_handle(current_handle());
    let stats = session.stats();
    stats.register_rewrite(ListContainsPerElement::<NanCountProof>(PhantomData));
    stats.register_rewrite(ListContainsPerElement::<AllNonNanProof>(PhantomData));
    session
});

/// Vortex prunes a zone for `list_contains` with a test per element only up to 16 elements, and
/// with the smallest and largest element above that. Then the scan reads every zone between two
/// elements far apart, as with a lookup of ids spread over a sorted column. This rule tests the
/// elements of a larger list as well; Vortex combines its proof with the ones of its own rules with
/// `OR`. The tests are bound again for every file the scan opens, so the rule tests up to
/// `MAX_TESTS` elements one by one, as the chain of equalities the caller used before did, and the
/// elements of a larger list in `MAX_TESTS` ranges of consecutive elements. The elements have to be
/// sorted, as `vortex_ffi_expr_list_contains` sorts them.
const MAX_TESTS: usize = 64;

/// Smaller lists are tested per element by the rules of Vortex itself (`MAX_LIST_ELEMENT_FALSIFICATIONS`
/// in `vortex-functions`, to check when Vortex is updated).
const MIN_LIST_SIZE: usize = 17;

/// The rule for each of the two proofs that a column has no `NaN`, as Vortex registers its own.
struct ListContainsPerElement<P>(PhantomData<fn() -> P>);

impl<P> std::fmt::Debug for ListContainsPerElement<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListContainsPerElement")
    }
}

/// Whether `lhs <= rhs` in the order of the comparisons of Vortex, or `None` for values that are
/// not numbers or strings of one type.
fn ordered(lhs: &ScalarValue, rhs: &ScalarValue) -> Option<bool> {
    match (lhs, rhs) {
        // In the total order of floating-point values.
        (ScalarValue::Primitive(lhs), ScalarValue::Primitive(rhs)) => {
            lhs.partial_cmp(rhs).map(Ordering::is_le)
        }
        (ScalarValue::Utf8(lhs), ScalarValue::Utf8(rhs)) => {
            Some(lhs.as_str().as_bytes() <= rhs.as_str().as_bytes())
        }
        (ScalarValue::Binary(lhs), ScalarValue::Binary(rhs)) => {
            Some(lhs.as_slice() <= rhs.as_slice())
        }
        _ => None,
    }
}

impl<P: NonNanProof + 'static> StatsRewriteRule for ListContainsPerElement<P> {
    fn scalar_fn_id(&self) -> ScalarFnId {
        ListContains.id()
    }

    fn falsify(
        &self,
        expr: &BoundExpression,
        session: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        let list = expr.child(0);
        let needle = expr.child(1);
        // Only the rule of the first proof emits a predicate for a column that has no `NaN`.
        if !P::EMIT_UNGUARDED_REWRITES && !needle.dtype().is_float() {
            return Ok(None);
        }
        // Reduction replaces a literal list with a set prepared from it.
        let Some(list) = list
            .as_opt::<Literal>()
            .or_else(|| list.as_opt::<PreparedSet>().map(PreparedSetData::list))
            .and_then(|list| list.as_list_opt())
        else {
            return Ok(None);
        };
        let Some(values) = list.element_values() else {
            return Ok(None);
        };
        if values.len() < MIN_LIST_SIZE
            || !values.windows(2).all(|pair| match pair {
                [Some(lhs), Some(rhs)] => ordered(lhs, rhs) == Some(true),
                _ => false,
            })
        {
            return Ok(None);
        }
        let (Some(needle_max), Some(needle_min)) = (max(needle, session), min(needle, session))
        else {
            return Ok(None);
        };
        // A zone has no element of a range when its values are all smaller or all larger.
        let range_size = values.len().div_ceil(MAX_TESTS);
        // Dropping a test would prune more, so the rule gives up instead.
        let Some(tests) = (0..values.len())
            .step_by(range_size)
            .map(|first| {
                let last = (first + range_size).min(values.len()) - 1;
                Some(or(
                    lt(needle_max.clone(), lit(list.element(first)?)),
                    gt(needle_min.clone(), lit(list.element(last)?)),
                ))
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let Some(predicate) = and_collect(tests) else {
            return Ok(None);
        };
        with_non_nan_guards::<P>([needle], predicate, session)
    }
}

/// The session to open files and create writers with. Its clones share everything.
pub(crate) fn shared_session() -> VortexSession {
    SESSION.clone()
}
