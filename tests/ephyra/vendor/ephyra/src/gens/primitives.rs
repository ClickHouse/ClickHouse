// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! Constructors for the built-in generators. Re-exported as `ephyra::gens`.

use std::{
    fmt,
    ops::{
        ControlFlow,
        RangeBounds,
    },
    sync::Arc,
};

use crate::{
    Source,
    gens::{
        BoxGen,
        Gen,
        GenExt,
    },
    hooks::{
        ShrinkFlow,
        ShrinkVisitor,
        mutate_f64,
        mutate_int,
        mutate_seq,
        shrink_char,
        shrink_f64,
        shrink_int,
        shrink_seq,
    },
    source::{
        Int,
        resolve_range,
    },
};

// --------------------------------------------------------------------------
// Scalars
// --------------------------------------------------------------------------

/// Always the same value. Nothing to shrink; mutation returns the constant.
pub fn constant<T: Clone + Send + Sync>(value: T) -> Constant<T> {
    Constant(value)
}

/// See [`constant`].
#[derive(Clone, Debug)]
pub struct Constant<T>(T);

impl<T: Clone + Send + Sync> Gen for Constant<T> {
    type Value = T;

    fn generate(&self, _g: &mut Source) -> T {
        self.0.clone()
    }
}

/// One of `values`, each equally likely. Shrinks toward earlier values, so
/// list the simplest first.
///
/// # Panics
/// If `values` is empty.
pub fn pick_from<T: Clone + PartialEq + Send + Sync>(values: Vec<T>) -> PickFrom<T> {
    assert!(!values.is_empty(), "ephyra: pick_from needs at least one value");
    PickFrom(values)
}

/// See [`pick_from`].
#[derive(Clone, Debug)]
pub struct PickFrom<T>(Vec<T>);

impl<T: Clone + PartialEq + Send + Sync> Gen for PickFrom<T> {
    type Value = T;

    fn generate(&self, g: &mut Source) -> T {
        g.pick(&self.0).clone()
    }

    fn shrink(&self, value: &T, visitor: &mut ShrinkVisitor<'_, T>) -> ShrinkFlow {
        if let Some(index) = self.0.iter().position(|v| v == value) {
            for candidate in &self.0[..index] {
                visitor(candidate.clone())?;
            }
        }
        ControlFlow::Continue(())
    }
}

/// An integer uniform in `range`. Shrinks toward the value closest to zero,
/// mutates by small steps or a fresh draw, both within the range.
pub fn int<T: Int>(range: impl RangeBounds<T>) -> IntGen<T> {
    let (lo, hi) = resolve_range::<T>(&range);
    IntGen { lo, hi, _t: std::marker::PhantomData }
}

/// See [`int`].
#[derive(Clone, Copy, Debug)]
pub struct IntGen<T> {
    lo: i128,
    hi: i128,
    _t: std::marker::PhantomData<fn() -> T>,
}

impl<T: Int> Gen for IntGen<T> {
    type Value = T;

    fn generate(&self, g: &mut Source) -> T {
        g.int(T::from_i128(self.lo)..=T::from_i128(self.hi))
    }

    fn shrink(&self, value: &T, visitor: &mut ShrinkVisitor<'_, T>) -> ShrinkFlow {
        shrink_int(*value, self.lo, self.hi, visitor)
    }

    fn mutate(&self, value: &T, g: &mut Source) -> T {
        mutate_int(*value, self.lo, self.hi, g)
    }
}

/// The edge cases of an integer range: `lo`, `hi`, `lo + 1`, `hi - 1`, and
/// `0`, `1`, `-1` when they lie in the range, each equally likely. This is
/// the bias that `any::<T>()` mixes into a uniform draw; use it directly to
/// build your own mix with [`frequency`]. Shrinks to entries of smaller
/// magnitude.
pub fn edges<T: Int>(range: impl RangeBounds<T>) -> Edges<T> {
    let (lo, hi) = resolve_range::<T>(&range);
    let mut values: Vec<i128> =
        [lo, hi, lo + 1, hi - 1, 0, 1, -1].into_iter().filter(|v| (lo..=hi).contains(v)).collect();
    values.sort_unstable_by_key(|v| (v.abs(), *v));
    values.dedup();
    Edges { values: values.into_iter().map(T::from_i128).collect() }
}

/// See [`edges`].
#[derive(Clone, Debug)]
pub struct Edges<T> {
    values: Vec<T>,
}

impl<T: Int> Gen for Edges<T> {
    type Value = T;

    fn generate(&self, g: &mut Source) -> T {
        *g.pick(&self.values)
    }

    fn shrink(&self, value: &T, visitor: &mut ShrinkVisitor<'_, T>) -> ShrinkFlow {
        // Entries of strictly smaller magnitude, so the candidates are
        // simpler under the same measure integers use.
        let magnitude = value.to_i128().abs();
        for candidate in self.values.iter().copied().filter(|v| v.to_i128().abs() < magnitude) {
            visitor(candidate)?;
        }
        ControlFlow::Continue(())
    }
}

/// A fair boolean; shrinks toward `false`.
pub fn bool() -> BoolGen {
    BoolGen { p: 0.5 }
}

/// `true` with probability `p`; shrinks toward `false`.
pub fn bool_with(p: f64) -> BoolGen {
    BoolGen { p }
}

/// See [`bool()`].
#[derive(Clone, Copy, Debug)]
pub struct BoolGen {
    p: f64,
}

impl Gen for BoolGen {
    type Value = bool;

    fn generate(&self, g: &mut Source) -> bool {
        if self.p == 0.5 { g.bool() } else { g.bool_with(self.p) }
    }

    fn shrink(&self, value: &bool, visitor: &mut ShrinkVisitor<'_, bool>) -> ShrinkFlow {
        if *value { visitor(false) } else { ControlFlow::Continue(()) }
    }

    fn mutate(&self, value: &bool, _g: &mut Source) -> bool {
        !*value
    }
}

/// An `f64` uniform in `[0, 1)`. See [`Source::f64`].
pub fn f64() -> F64Gen {
    F64Gen
}

/// See [`f64()`].
#[derive(Clone, Copy, Debug)]
pub struct F64Gen;

impl Gen for F64Gen {
    type Value = f64;

    fn generate(&self, g: &mut Source) -> f64 {
        g.f64()
    }

    fn shrink(&self, value: &f64, visitor: &mut ShrinkVisitor<'_, f64>) -> ShrinkFlow {
        shrink_f64(*value, &mut |candidate| {
            if (0.0..1.0).contains(&candidate) {
                visitor(candidate)
            } else {
                ControlFlow::Continue(())
            }
        })
    }

    fn mutate(&self, value: &f64, g: &mut Source) -> f64 {
        if g.bool() { g.f64() } else { (value + (g.f64() - 0.5) * 0.1).clamp(0.0, 0.999_999_999) }
    }
}

/// An `f32` uniform in `[0, 1)`: [`f64()`] narrowed, with its hooks.
pub fn f32() -> impl Gen<Value = f32> {
    // `as f32` rounds draws above `1 - 2^-25` up to `1.0`; keep them below it.
    const BELOW_ONE: f32 = 1.0 - f32::EPSILON / 2.0;
    f64().iso(|x| (x as f32).min(BELOW_ONE), |x: &f32| f64::from(*x))
}

/// An `f64` with a uniformly random bit pattern (any value including NaN,
/// infinities and subnormals). See [`Source::f64_bits`]. Shrinks toward
/// `0.0`, then positive, integral, halved down to one. A fraction below one
/// shrinks to a power of two.
pub fn f64_bits() -> F64Bits {
    F64Bits
}

/// See [`f64_bits`].
#[derive(Clone, Copy, Debug)]
pub struct F64Bits;

impl Gen for F64Bits {
    type Value = f64;

    fn generate(&self, g: &mut Source) -> f64 {
        g.f64_bits()
    }

    fn shrink(&self, value: &f64, visitor: &mut ShrinkVisitor<'_, f64>) -> ShrinkFlow {
        shrink_f64(*value, visitor)
    }

    fn mutate(&self, value: &f64, g: &mut Source) -> f64 {
        mutate_f64(*value, g)
    }
}

/// An `f32` with a uniformly random bit pattern. See [`Source::f32_bits`].
pub fn f32_bits() -> F32Bits {
    F32Bits
}

/// See [`f32_bits`].
#[derive(Clone, Copy, Debug)]
pub struct F32Bits;

impl Gen for F32Bits {
    type Value = f32;

    fn generate(&self, g: &mut Source) -> f32 {
        g.f32_bits()
    }

    fn shrink(&self, value: &f32, visitor: &mut ShrinkVisitor<'_, f32>) -> ShrinkFlow {
        // The f64 shrinker's candidates, narrowed. A finite candidate beyond
        // f32's range (f64::MAX, for an infinity) narrows to f32::MAX rather
        // than back to infinity, and one that narrows to the input itself is
        // dropped: a shrinker never offers its input (#47).
        let bits = value.to_bits();
        shrink_f64(f64::from(*value), &mut |candidate| {
            let narrowed = if candidate.is_finite() && candidate.abs() > f64::from(f32::MAX) {
                f32::MAX.copysign(candidate as f32)
            } else {
                candidate as f32
            };
            if narrowed.to_bits() == bits { ControlFlow::Continue(()) } else { visitor(narrowed) }
        })
    }

    fn mutate(&self, value: &f32, g: &mut Source) -> f32 {
        mutate_f64(f64::from(*value), g) as f32
    }
}

/// An `f64` uniform in `lo..=hi` (finite bounds). Shrinks toward the end
/// closest to zero.
///
/// # Panics
/// If a bound is not finite or `lo > hi`.
pub fn f64_range(range: std::ops::RangeInclusive<f64>) -> F64Range {
    let (lo, hi) = (*range.start(), *range.end());
    assert!(
        lo.is_finite() && hi.is_finite() && lo <= hi,
        "ephyra: f64_range needs finite lo <= hi"
    );
    F64Range { lo, hi }
}

/// See [`f64_range`].
#[derive(Clone, Copy, Debug)]
pub struct F64Range {
    lo: f64,
    hi: f64,
}

impl Gen for F64Range {
    type Value = f64;

    fn generate(&self, g: &mut Source) -> f64 {
        let u = g.f64();
        let width = self.hi - self.lo;
        // A range wider than `f64::MAX` has no finite width to scale.
        let value =
            if width.is_finite() { self.lo + width * u } else { self.lo * (1.0 - u) + self.hi * u };
        value.clamp(self.lo, self.hi)
    }

    fn shrink(&self, value: &f64, visitor: &mut ShrinkVisitor<'_, f64>) -> ShrinkFlow {
        let target = 0.0f64.clamp(self.lo, self.hi);
        if *value != target {
            visitor(target)?;
        }
        shrink_f64(*value, &mut |candidate| {
            let candidate = candidate.clamp(self.lo, self.hi);
            if candidate.to_bits() != value.to_bits() && candidate.to_bits() != target.to_bits() {
                visitor(candidate)
            } else {
                ControlFlow::Continue(())
            }
        })
    }

    fn mutate(&self, value: &f64, g: &mut Source) -> f64 {
        if g.bool() {
            return self.generate(g);
        }
        let u = g.f64() - 0.5;
        let width = self.hi - self.lo;
        let step =
            if width.is_finite() { u * width * 0.1 } else { u * (self.hi * 0.1 - self.lo * 0.1) };
        (value + step).clamp(self.lo, self.hi)
    }
}

/// Any Unicode scalar value, weighted toward ASCII letters and digits.
/// Shrinks toward `'a'`.
pub fn char() -> CharGen {
    CharGen::Any
}

/// A printable ASCII character (`' '..='~'`). Shrinks toward `'a'`.
pub fn ascii_char() -> CharGen {
    CharGen::AsciiPrintable
}

/// An ASCII letter or digit. Shrinks toward `'a'`.
pub fn alphanumeric() -> CharGen {
    CharGen::Alphanumeric
}

/// See [`char()`], [`ascii_char`] and [`alphanumeric`].
#[derive(Clone, Copy, Debug)]
pub enum CharGen {
    /// Any Unicode scalar value.
    Any,
    /// `' '..='~'`.
    AsciiPrintable,
    /// `a-z`, `A-Z`, `0-9`.
    Alphanumeric,
}

/// Character classes, simplest first. Each is `(weight, lo, hi)` of code
/// points.
const CHAR_CLASSES: [(u32, u32, u32); 7] = [
    (40, 'a' as u32, 'z' as u32),
    (10, 'A' as u32, 'Z' as u32),
    (10, '0' as u32, '9' as u32),
    (20, 0x20, 0x7e),
    (5, 0x00, 0x7f),
    (10, 0x80, 0xD7FF),
    (5, 0xE000, 0x10FFFF),
];

impl CharGen {
    fn classes(self) -> &'static [(u32, u32, u32)] {
        match self {
            CharGen::Any => &CHAR_CLASSES,
            CharGen::AsciiPrintable => &CHAR_CLASSES[..4],
            CharGen::Alphanumeric => &CHAR_CLASSES[..3],
        }
    }

    fn admits(self, c: char) -> bool {
        let code = c as u32;
        self.classes().iter().any(|(_, lo, hi)| (*lo..=*hi).contains(&code))
    }
}

impl Gen for CharGen {
    type Value = char;

    fn generate(&self, g: &mut Source) -> char {
        let classes = self.classes();
        let weights: Vec<(u32, usize)> =
            classes.iter().enumerate().map(|(i, c)| (c.0, i)).collect();
        let class = *g.weighted(&weights);
        let (_, lo, hi) = classes[class];
        char::from_u32(g.int(lo..=hi)).expect("char classes exclude surrogates")
    }

    fn shrink(&self, value: &char, visitor: &mut ShrinkVisitor<'_, char>) -> ShrinkFlow {
        shrink_char(*value, &mut |candidate| {
            if self.admits(candidate) { visitor(candidate) } else { ControlFlow::Continue(()) }
        })
    }
}

// --------------------------------------------------------------------------
// Collections
// --------------------------------------------------------------------------

/// A `Vec` of values from `element`, with length in `0..=size` by default
/// (see [`VecGen::len`]). Lengths are uniform. Shrinks by dropping blocks
/// of elements and shrinking elements in place; mutates by perturbing,
/// inserting, removing, duplicating or swapping elements.
pub fn vec<G: Gen>(element: G) -> VecGen<G> {
    VecGen { element, min: 0, max: None }
}

/// See [`vec()`].
#[derive(Clone, Debug)]
pub struct VecGen<G> {
    element: G,
    min: usize,
    max: Option<usize>,
}

impl<G> VecGen<G> {
    /// Restrict the length to `range`. An unbounded upper end means
    /// `max(min, size)`.
    ///
    /// # Panics
    /// If `range` is empty, as [`int`] does.
    pub fn len(mut self, range: impl RangeBounds<usize>) -> Self {
        let (lo, hi) = resolve_range::<usize>(&range);
        self.min = usize::from_i128(lo);
        self.max = match range.end_bound() {
            std::ops::Bound::Unbounded => None,
            _ => Some(usize::from_i128(hi)),
        };
        self
    }

    fn bounds(&self, size: usize) -> (usize, usize) {
        let max = self.max.unwrap_or(size).max(self.min);
        (self.min, max)
    }
}

impl<G: Gen> Gen for VecGen<G>
where
    G::Value: Clone,
{
    type Value = Vec<G::Value>;

    fn generate(&self, g: &mut Source) -> Vec<G::Value> {
        let (min, max) = self.bounds(g.size());
        let len = g.int(min..=max);
        (0..len).map(|_| self.element.generate(g)).collect()
    }

    fn shrink(
        &self,
        value: &Vec<G::Value>,
        visitor: &mut ShrinkVisitor<'_, Vec<G::Value>>,
    ) -> ShrinkFlow {
        shrink_seq(
            value,
            self.min,
            |item, element_visitor| self.element.shrink(item, element_visitor),
            visitor,
        )
    }

    fn mutate(&self, value: &Vec<G::Value>, g: &mut Source) -> Vec<G::Value> {
        let max = self.max.unwrap_or(usize::MAX).max(self.min);
        let fresh = |g: &mut Source| self.element.generate(g);
        mutate_seq(value, self.min, max, g, fresh, |x, g| self.element.mutate(x, g))
    }
}

/// A `String` of [`char()`]s with length in `0..=size`.
pub fn string() -> impl Gen<Value = String> {
    string_len(char(), ..)
}

/// A `String` of characters from `chars`, with length in `range`.
pub fn string_len<G: Gen<Value = char>>(
    chars: G,
    range: impl RangeBounds<usize>,
) -> impl Gen<Value = String> {
    vec(chars).len(range).iso(|cs| cs.into_iter().collect(), |s: &String| s.chars().collect())
}

/// `Some(value)` or `None`; shrinks toward `None`.
pub fn option<G: Gen>(inner: G) -> OptionGen<G> {
    OptionGen { inner }
}

/// See [`option`].
#[derive(Clone, Debug)]
pub struct OptionGen<G> {
    inner: G,
}

impl<G: Gen> Gen for OptionGen<G> {
    type Value = Option<G::Value>;

    fn generate(&self, g: &mut Source) -> Option<G::Value> {
        if g.bool_with(0.75) { Some(self.inner.generate(g)) } else { None }
    }

    fn shrink(
        &self,
        value: &Option<G::Value>,
        visitor: &mut ShrinkVisitor<'_, Option<G::Value>>,
    ) -> ShrinkFlow {
        match value {
            None => ControlFlow::Continue(()),
            Some(x) => {
                visitor(None)?;
                self.inner.shrink(x, &mut |candidate| visitor(Some(candidate)))
            },
        }
    }

    fn mutate(&self, value: &Option<G::Value>, g: &mut Source) -> Option<G::Value> {
        match value {
            None => Some(self.inner.generate(g)),
            Some(x) => {
                if g.bool_with(0.125) {
                    None
                } else {
                    Some(self.inner.mutate(x, g))
                }
            },
        }
    }
}

/// `Ok` or `Err`; shrinks within the variant.
pub fn result<GT: Gen, GE: Gen>(ok: GT, err: GE) -> ResultGen<GT, GE> {
    ResultGen { ok, err }
}

/// See [`result`].
#[derive(Clone, Debug)]
pub struct ResultGen<GT, GE> {
    ok: GT,
    err: GE,
}

impl<GT: Gen, GE: Gen> Gen for ResultGen<GT, GE> {
    type Value = Result<GT::Value, GE::Value>;

    fn generate(&self, g: &mut Source) -> Self::Value {
        if g.bool() { Err(self.err.generate(g)) } else { Ok(self.ok.generate(g)) }
    }

    fn shrink(
        &self,
        value: &Self::Value,
        visitor: &mut ShrinkVisitor<'_, Self::Value>,
    ) -> ShrinkFlow {
        match value {
            Ok(x) => self.ok.shrink(x, &mut |candidate| visitor(Ok(candidate))),
            Err(e) => self.err.shrink(e, &mut |candidate| visitor(Err(candidate))),
        }
    }

    fn mutate(&self, value: &Self::Value, g: &mut Source) -> Self::Value {
        if g.bool_with(0.125) {
            return match value {
                Ok(_) => Err(self.err.generate(g)),
                Err(_) => Ok(self.ok.generate(g)),
            };
        }
        match value {
            Ok(x) => Ok(self.ok.mutate(x, g)),
            Err(e) => Err(self.err.mutate(e, g)),
        }
    }
}

// --------------------------------------------------------------------------
// Choice between generators
// --------------------------------------------------------------------------

/// Pick one of `alternatives` uniformly, then generate from it.
///
/// A combinator, like [`map`](crate::GenExt::map): the value does not record
/// which alternative produced it, so no alternative's hooks can be trusted
/// with it. The choice has no shrinker, and mutation generates a fresh value
/// from a fresh choice. For alternatives that should shrink and mutate, give
/// the value its alternative: an enum with `#[derive(Arbitrary)]`, whose hooks
/// match on the variant (`#[ephyra(max_depth = N)]` for a recursive one), or
/// [`dependent`](crate::gens::dependent) over an index,
/// `dependent(int(0..n), |i| alternatives[*i].clone())`.
///
/// # Panics
/// If `alternatives` is empty.
pub fn one_of<T>(alternatives: Vec<BoxGen<T>>) -> Frequency<T> {
    assert!(!alternatives.is_empty(), "ephyra: one_of needs at least one alternative");
    Frequency { alternatives: alternatives.into_iter().map(|g| (1, g)).collect() }
}

/// Pick one of `alternatives` with probability proportional to its weight,
/// then generate from it. A combinator: no shrinker, and mutation generates
/// afresh; see [`one_of`].
///
/// # Panics
/// If all weights are zero.
pub fn frequency<T>(alternatives: Vec<(u32, BoxGen<T>)>) -> Frequency<T> {
    assert!(alternatives.iter().any(|(w, _)| *w > 0), "ephyra: frequency needs a non-zero weight");
    Frequency { alternatives }
}

/// See [`one_of`] and [`frequency`].
pub struct Frequency<T> {
    alternatives: Vec<(u32, BoxGen<T>)>,
}

impl<T> Gen for Frequency<T> {
    type Value = T;

    fn generate(&self, g: &mut Source) -> T {
        let chosen = g.weighted(&self.alternatives).clone();
        chosen.generate(g)
    }

    // No shrinker, and the default mutation (a fresh value): an alternative's
    // hooks hold only for the values that alternative produces, and a value
    // does not say which one did. Running them on another's value gave values
    // no alternative can produce (EPH-012).
}

impl<T> Clone for Frequency<T> {
    fn clone(&self) -> Self {
        Frequency { alternatives: self.alternatives.clone() }
    }
}

impl<T> fmt::Debug for Frequency<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frequency").field("alternatives", &self.alternatives.len()).finish()
    }
}

/// A recursive generator with bounded depth. `branch` receives a generator
/// for the next level down and builds the current level from it; at depth
/// `max_depth` the generator is `leaf`. Shrinking and mutation delegate to
/// the generator `branch` builds at the top level. When that is a choice
/// ([`one_of`], [`frequency`]), as it usually is, the result has no shrinker,
/// as a choice has none. For a recursive enum or struct that should shrink,
/// derive its generator with `#[derive(Arbitrary)]` and
/// `#[ephyra(max_depth = N)]`: its values shrink to their children, then field
/// by field.
///
/// ```
/// use ephyra::{gens, BoxGen, GenExt, Gen, Source};
///
/// #[derive(Debug, Clone)]
/// enum Expr { Lit(i8), Add(Box<Expr>, Box<Expr>) }
///
/// let expr = gens::recursive(4, gens::int(-9i8..=9).map(Expr::Lit).boxed(), |inner| {
///     gens::frequency(vec![
///         (1, gens::int(-9i8..=9).map(Expr::Lit).boxed()),
///         (2, (inner.clone(), inner).map(|(a, b)| Expr::Add(Box::new(a), Box::new(b))).boxed()),
///     ])
///     .boxed()
/// });
/// let _ = expr.generate(&mut Source::new(1, 10));
/// ```
pub fn recursive<T: 'static>(
    max_depth: usize,
    leaf: BoxGen<T>,
    branch: impl Fn(BoxGen<T>) -> BoxGen<T> + Send + Sync + 'static,
) -> Recursive<T> {
    Recursive { depth: max_depth, leaf, branch: Arc::new(branch) }
}

/// See [`recursive`].
pub struct Recursive<T> {
    depth: usize,
    leaf: BoxGen<T>,
    branch: Arc<dyn Fn(BoxGen<T>) -> BoxGen<T> + Send + Sync>,
}

impl<T> Clone for Recursive<T> {
    fn clone(&self) -> Self {
        Recursive { depth: self.depth, leaf: self.leaf.clone(), branch: Arc::clone(&self.branch) }
    }
}

impl<T: 'static> Recursive<T> {
    fn top(&self) -> BoxGen<T> {
        if self.depth == 0 {
            return self.leaf.clone();
        }
        let next = Recursive {
            depth: self.depth - 1,
            leaf: self.leaf.clone(),
            branch: Arc::clone(&self.branch),
        };
        (self.branch)(BoxGen::new(next))
    }
}

impl<T: 'static> Gen for Recursive<T> {
    type Value = T;

    fn generate(&self, g: &mut Source) -> T {
        self.top().generate(g)
    }

    fn shrink(&self, value: &T, visitor: &mut ShrinkVisitor<'_, T>) -> ShrinkFlow {
        self.top().shrink(value, visitor)
    }

    fn mutate(&self, value: &T, g: &mut Source) -> T {
        self.top().mutate(value, g)
    }
}

/// Build a generator from the current [`Source::size`], for example to scale
/// a numeric range with the size parameter. No shrinker; mutation regenerates
/// at the supplied source's size rather than using the built generator's hooks.
pub fn sized<G: Gen>(f: impl Fn(usize) -> G + Send + Sync) -> impl Gen<Value = G::Value> {
    move |g: &mut Source| {
        let generator = f(g.size());
        generator.generate(g)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn f32_bits_shrinks_infinity_to_the_largest_finite_value() {
        // #47: inf went through f64::MAX, which narrows back to inf.
        for (inf, max) in [(f32::INFINITY, f32::MAX), (f32::NEG_INFINITY, f32::MIN)] {
            let candidates = f32_bits().shrink_candidates(&inf);
            assert!(!candidates.contains(&inf), "{inf} shrank to itself: {candidates:?}");
            assert!(candidates.contains(&max), "{inf} does not reach {max}: {candidates:?}");
        }
    }

    #[test]
    fn f32_stays_below_one() {
        let g = f32();
        // Seed found in #40: the f64 draw rounds up to 1.0 as f32.
        assert!(g.generate(&mut Source::new(6_166_858, 0)) < 1.0);
        let mut src = Source::new(0, 0);
        for _ in 0..1000 {
            let m = g.mutate(&0.99999, &mut src);
            assert!((0.0..1.0).contains(&m), "mutated to {m}");
        }
    }

    #[test]
    fn vec_lengths_follow_size_and_len() {
        for size in [0usize, 1, 5, 20] {
            let mut g = Source::new(size as u64, size);
            for _ in 0..50 {
                let v = vec(int(0..=9)).generate(&mut g);
                assert!(v.len() <= size, "size {size} produced len {}", v.len());
            }
        }
        let mut g = Source::new(1, 3);
        for _ in 0..50 {
            let v = vec(int(0..=9)).len(2..=4).generate(&mut g);
            assert!((2..=4).contains(&v.len()));
            let v = vec(int(0..=9)).len(5..).generate(&mut g);
            assert_eq!(v.len(), 5, "unbounded max with size < min collapses to min");
        }
    }

    #[test]
    #[allow(clippy::reversed_empty_ranges)]
    fn vec_len_rejects_an_empty_range() {
        let rejected = |build: fn() -> VecGen<IntGen<u8>>| std::panic::catch_unwind(build).is_err();
        assert!(rejected(|| vec(int(0..=9)).len(3..3)), "3..3");
        assert!(rejected(|| vec(int(0..=9)).len(4..=3)), "4..=3");
        assert!(rejected(|| vec(int(0..=9)).len(..0)), "..0");
        assert!(!rejected(|| vec(int(0..=9)).len(3..4)), "3..4");
    }

    #[test]
    fn vec_hooks_respect_bounds() {
        let generator = vec(int(0..=9)).len(2..=4);
        let candidates = generator.shrink_candidates(&vec![3, 4, 5]);
        assert!(candidates.iter().all(|c| c.len() >= 2));
        assert!(candidates.contains(&vec![4, 5]) && candidates.contains(&vec![0, 4, 5]));
        let mut g = Source::new(1, 10);
        for _ in 0..200 {
            let m = generator.mutate(&vec![3, 4, 5], &mut g);
            assert!((2..=4).contains(&m.len()), "{m:?}");
            assert!(m.iter().all(|x| (0..=9).contains(x)));
        }
    }

    #[test]
    fn scalar_hooks_stay_in_range() {
        assert_eq!(int(10..=30).shrink_candidates(&20), vec![10, 15, 18, 19]);
        assert_eq!(edges(-5i32..=5).shrink_candidates(&5), vec![0, -1, 1, -4, 4]);
        assert_eq!(edges(-5i32..=5).shrink_candidates(&-1), vec![0]);
        assert_eq!(pick_from(vec!["a", "b", "c"]).shrink_candidates(&"c"), vec!["a", "b"]);
        assert_eq!(bool().shrink_candidates(&true), vec![false]);
        assert_eq!(f64_range(2.0..=8.0).shrink_candidates(&6.0), vec![2.0, 3.0]);
        assert!(f64_range(-1.0..=1.0).shrink_candidates(&-0.0).is_empty());
        assert_eq!(ascii_char().shrink_candidates(&'z'), vec!['a', 'n', 't', 'w', 'y']);
        assert!(alphanumeric().shrink_candidates(&'0').iter().all(|c| c.is_ascii_alphanumeric()));
        let mut g = Source::new(2, 5);
        for _ in 0..200 {
            assert!((10..=30).contains(&int(10..=30).mutate(&20, &mut g)));
            let c = alphanumeric().mutate(&'q', &mut g);
            assert!(c.is_ascii_alphanumeric());
            let x = f64_range(2.0..=8.0).mutate(&6.0, &mut g);
            assert!((2.0..=8.0).contains(&x));
            let u = f64().mutate(&0.5, &mut g);
            assert!((0.0..1.0).contains(&u));
        }
    }

    #[test]
    fn f64_ranges_wider_than_f64_max_are_covered() {
        let full = f64_range(f64::MIN..=f64::MAX);
        let mut g = Source::new(7, 5);
        let mut quarters = [0; 4];
        for _ in 0..1000 {
            let x = full.generate(&mut g);
            quarters[((x / f64::MAX + 1.0) * 2.0).min(3.0) as usize] += 1;
        }
        assert!(quarters.iter().all(|&n| n > 150), "{quarters:?}");
        // Half of the mutants are a step of at most 5% of the width.
        let mut steps = [0; 2];
        for _ in 0..1000 {
            let x = full.mutate(&0.0, &mut g);
            assert!(x.is_finite());
            if x != 0.0 && x.abs() <= f64::MAX * 0.1 {
                steps[usize::from(x > 0.0)] += 1;
            }
        }
        assert!(steps.iter().all(|&n| n > 150), "{steps:?}");
        assert!((0..100).all(|_| full.mutate(&f64::MAX, &mut g).is_finite()));
    }

    #[test]
    fn option_result_frequency_and_strings() {
        let opt = option(int(0..=9));
        assert_eq!(opt.shrink_candidates(&Some(2)), vec![None, Some(0), Some(1)]);
        let res = result(int(0..=9), bool());
        assert_eq!(res.shrink_candidates(&Ok(2)), vec![Ok(0), Ok(1)]);
        assert_eq!(res.shrink_candidates(&Err(true)), vec![Err(false)]);
        // A choice is a combinator: it does not know which alternative made a value.
        let alts = frequency(vec![(0, constant(0).boxed()), (1, int(0..=9).boxed())]);
        assert_eq!(alts.shrink_candidates(&4), Vec::<i32>::new());
        let s = string();
        let candidates = s.shrink_candidates(&"bb".to_string());
        assert_eq!(candidates[0], "");
        assert!(candidates.contains(&"b".to_string()));
        let mut g = Source::new(3, 8);
        let m = s.mutate(&"hello".to_string(), &mut g);
        assert!(m.chars().count() <= 8);
        let text = string_len(alphanumeric(), 3..=3).generate(&mut g);
        assert_eq!(text.chars().count(), 3);
    }

    #[test]
    fn char_classes_are_valid_and_biased() {
        let mut g = Source::new(4, 10);
        let mut ascii_letters = 0;
        for _ in 0..1000 {
            let c = char().generate(&mut g);
            if c.is_ascii_lowercase() {
                ascii_letters += 1;
            }
            let a = ascii_char().generate(&mut g);
            assert!(a.is_ascii_graphic() || a == ' ', "{a:?}");
            assert!(alphanumeric().generate(&mut g).is_ascii_alphanumeric());
        }
        assert!(ascii_letters > 250, "lowercase letters drawn {ascii_letters} times");
    }

    #[test]
    fn edges_cover_the_range_ends_and_zero() {
        let mut seen = std::collections::BTreeSet::new();
        let mut g = Source::new(3, 10);
        for _ in 0..200 {
            seen.insert(edges(-5i32..=5).generate(&mut g));
        }
        assert_eq!(seen.into_iter().collect::<Vec<_>>(), vec![-5, -4, -1, 0, 1, 4, 5]);
        let full: Vec<u8> = (0..500).map(|_| edges::<u8>(..).generate(&mut g)).collect();
        assert!(
            full.contains(&0) && full.contains(&255) && full.contains(&1) && full.contains(&254)
        );
    }

    #[test]
    fn recursive_respects_depth() {
        #[derive(Debug, Clone, PartialEq)]
        enum T {
            Leaf(u8),
            Node(Box<T>, Box<T>),
        }
        fn depth(t: &T) -> usize {
            match t {
                T::Leaf(_) => 0,
                T::Node(a, b) => 1 + depth(a).max(depth(b)),
            }
        }
        let tree = recursive(
            3,
            int(0u8..=9).iso(T::Leaf, |t| if let T::Leaf(v) = t { *v } else { 0 }).boxed(),
            |inner| {
                frequency(vec![
                    (
                        1,
                        int(0u8..=9)
                            .iso(T::Leaf, |t| if let T::Leaf(v) = t { *v } else { 0 })
                            .boxed(),
                    ),
                    (
                        3,
                        (inner.clone(), inner)
                            .iso(
                                |(a, b)| T::Node(Box::new(a), Box::new(b)),
                                |t| {
                                    if let T::Node(a, b) = t {
                                        ((**a).clone(), (**b).clone())
                                    } else {
                                        (T::Leaf(0), T::Leaf(0))
                                    }
                                },
                            )
                            .boxed(),
                    ),
                ])
                .boxed()
            },
        );
        let mut g = Source::new(2, 10);
        let mut max_seen = 0;
        for _ in 0..100 {
            let t = tree.generate(&mut g);
            max_seen = max_seen.max(depth(&t));
            assert!(depth(&t) <= 3);
        }
        assert_eq!(max_seen, 3);
        // Its top level is a choice, a combinator: a tree does not say which
        // alternative made it to the choice, so it has no shrinker.
        let tree_value = T::Node(Box::new(T::Leaf(4)), Box::new(T::Leaf(0)));
        assert_eq!(tree.shrink_candidates(&tree_value), vec![]);
    }

    #[test]
    fn maps_sets_and_sized() {
        let mut g = Source::new(6, 10);
        let m: std::collections::HashMap<u8, bool> =
            vec((int(0u8..=3), bool())).collect().generate(&mut g);
        assert!(m.len() <= 4);
        let s: std::collections::BTreeSet<u8> = vec(int(0u8..=3)).collect().generate(&mut g);
        assert!(s.len() <= 4);
        let scaled = sized(|size| int(0..=size as i64));
        for _ in 0..100 {
            assert!(scaled.generate(&mut g) <= 10);
        }
        for _ in 0..100 {
            let x = f64_range(-2.5..=7.0).generate(&mut g);
            assert!((-2.5..=7.0).contains(&x));
        }
    }
}
