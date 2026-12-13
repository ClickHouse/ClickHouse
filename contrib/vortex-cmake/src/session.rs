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
use vortex::scalar::Scalar;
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
/// `OR`. Each test is bound for every file the scan opens, so up to 64 elements are tested one by
/// one, and the sorted elements of a larger list in 64 ranges of consecutive elements.
const MIN_LIST_SIZE: usize = 17;
const MAX_TESTS: usize = 64;

/// The rule for each of the two proofs that a column has no `NaN`, as Vortex registers its own.
struct ListContainsPerElement<P>(PhantomData<fn() -> P>);

impl<P> std::fmt::Debug for ListContainsPerElement<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListContainsPerElement")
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
        // Reduction replaces a literal list with a set prepared from it.
        let Some(elements) = list
            .as_opt::<Literal>()
            .or_else(|| list.as_opt::<PreparedSet>().map(PreparedSetData::list))
            .and_then(|list| list.as_list_opt())
            .and_then(|list| list.elements())
        else {
            return Ok(None);
        };
        if elements.len() < MIN_LIST_SIZE {
            return Ok(None);
        }
        let mut elements: Vec<Scalar> = elements.into_iter().filter(|e| !e.is_null()).collect();
        let mut unordered = false;
        elements.sort_by(|lhs, rhs| {
            lhs.partial_cmp(rhs).unwrap_or_else(|| {
                unordered = true;
                Ordering::Equal
            })
        });
        if unordered {
            return Ok(None);
        }
        let (Some(needle_max), Some(needle_min)) = (max(needle, session), min(needle, session))
        else {
            return Ok(None);
        };
        // A zone has no element of a range when its values are all smaller or all larger. `Scalar`
        // orders floating-point values in their total order, as the comparisons of Vortex do.
        let range_size = elements.len().div_ceil(MAX_TESTS);
        let Some(predicate) = and_collect(elements.chunks(range_size).map(|range| {
            or(
                lt(needle_max.clone(), lit(range[0].clone())),
                gt(needle_min.clone(), lit(range[range.len() - 1].clone())),
            )
        })) else {
            return Ok(None);
        };
        with_non_nan_guards::<P>([needle], predicate, session)
    }
}

/// The session to open files and create writers with. Its clones share everything.
pub(crate) fn shared_session() -> VortexSession {
    SESSION.clone()
}
