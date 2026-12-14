//! The builders of the filter expressions that the caller pushes down into a scan.

use std::ffi::{c_char, c_void, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};

use vortex::dtype::extension::{ExtDType, ExtVTable};
use vortex::dtype::{DType, FieldName, Nullability};
use vortex::expr::{and, compare, dynamic, get_item, is_null, lit, not, or, root, Expression};
use vortex::extension::datetime::{Date, TimeUnit, Timestamp, TimestampOptions};
use vortex::functions::builtins::ExprFunctions;
use vortex::scalar::{Scalar, ScalarValue};
use vortex::scalar_fn::builtin::literal::Literal;
use vortex::scalar_fn::builtin::operators::CompareOperator;

use crate::ffi_wrap;

#[cfi_encoding = "20FFI_VortexExpression"]
pub struct FFI_VortexExpression(Expression);

impl FFI_VortexExpression {
    pub(crate) fn expression(&self) -> &Expression {
        &self.0
    }
}

/// The type of a literal. It has to be exactly the type of the file column it is compared with:
/// Vortex requires both sides of a comparison to have the same type.
#[repr(i32)]
#[derive(Clone, Copy)]
#[cfi_encoding = "23FFI_VortexPrimitiveType"]
pub enum FFI_VortexPrimitiveType {
    I8 = 0,
    I16 = 1,
    I32 = 2,
    I64 = 3,
    U8 = 4,
    U16 = 5,
    U32 = 6,
    U64 = 7,
    F32 = 8,
    F64 = 9,
}

/// The operator of `vortex_ffi_expr_compare`.
#[repr(i32)]
#[derive(Clone, Copy)]
#[cfi_encoding = "28FFI_VortexComparisonOperator"]
pub enum FFI_VortexComparisonOperator {
    Eq = 0,
    NotEq = 1,
    Lt = 2,
    Lte = 3,
    Gt = 4,
    Gte = 5,
}

impl From<FFI_VortexComparisonOperator> for CompareOperator {
    fn from(comparison: FFI_VortexComparisonOperator) -> CompareOperator {
        match comparison {
            FFI_VortexComparisonOperator::Eq => CompareOperator::Eq,
            FFI_VortexComparisonOperator::NotEq => CompareOperator::NotEq,
            FFI_VortexComparisonOperator::Lt => CompareOperator::Lt,
            FFI_VortexComparisonOperator::Lte => CompareOperator::Lte,
            FFI_VortexComparisonOperator::Gt => CompareOperator::Gt,
            FFI_VortexComparisonOperator::Gte => CompareOperator::Gte,
        }
    }
}

/// Returns the current value of a dynamic comparison as a new literal, which the library frees, or
/// null while there is none. Called from the threads that run the scan, concurrently.
pub type FFI_VortexDynamicValueCallback =
    unsafe extern "C" fn(context: *mut c_void) -> *mut FFI_VortexExpression;

/// Frees the context of a dynamic comparison.
pub type FFI_VortexDynamicReleaseCallback = unsafe extern "C" fn(context: *mut c_void);

/// The caller's side of a dynamic comparison, released with the last copy of the expression. The
/// pointer is kept as an integer so that the expression stays `Send`.
struct DynamicValue {
    context: usize,
    value: FFI_VortexDynamicValueCallback,
    release: FFI_VortexDynamicReleaseCallback,
}

impl DynamicValue {
    fn current(&self) -> Option<ScalarValue> {
        let literal = unsafe { (self.value)(self.context as *mut c_void) };
        if literal.is_null() {
            return None;
        }
        let literal = unsafe { Box::from_raw(literal) };
        literal.0.as_opt::<Literal>()?.value().cloned()
    }
}

impl Drop for DynamicValue {
    fn drop(&mut self) {
        unsafe { (self.release)(self.context as *mut c_void) };
    }
}

/// The unit of a temporal literal; the values mirror the discriminants of the Vortex `TimeUnit`.
#[repr(i32)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfi_encoding = "18FFI_VortexTimeUnit"]
pub enum FFI_VortexTimeUnit {
    Nanoseconds = 0,
    Microseconds = 1,
    Milliseconds = 2,
    Seconds = 3,
    Days = 4,
}

impl From<FFI_VortexTimeUnit> for TimeUnit {
    fn from(unit: FFI_VortexTimeUnit) -> TimeUnit {
        match unit {
            FFI_VortexTimeUnit::Nanoseconds => TimeUnit::Nanoseconds,
            FFI_VortexTimeUnit::Microseconds => TimeUnit::Microseconds,
            FFI_VortexTimeUnit::Milliseconds => TimeUnit::Milliseconds,
            FFI_VortexTimeUnit::Seconds => TimeUnit::Seconds,
            FFI_VortexTimeUnit::Days => TimeUnit::Days,
        }
    }
}

// Every builder below borrows rather than consumes its arguments and returns a handle that has to
// be freed with `vortex_ffi_expr_free`. Null without an error is input the builder cannot use, and
// the caller does not push that condition down. Null with an error is a failure in Vortex, a panic
// included, and the caller reports it.

/// Creates an extension scalar. `Scalar::extension` would panic where this fails.
fn extension_scalar<V: ExtVTable + Default>(
    metadata: V::Metadata,
    storage: Scalar,
) -> Result<Scalar, String> {
    let dtype = ExtDType::<V>::try_new(metadata, storage.dtype().nullability())
        .map_err(|e| e.to_string())?;
    Scalar::try_new(DType::Extension(dtype.erased()), storage.into_value())
        .map_err(|e| e.to_string())
}

/// Creates an expression referencing the top-level column `name`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_column(
    name: *const c_char,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if name.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let Ok(name) = CStr::from_ptr(name).to_str() else {
                return Ok(std::ptr::null_mut());
            };
            let expr = get_item(FieldName::from(name), root());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a signed integer literal of the given type. Returns null if the value does not fit.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_int(
    ptype: FFI_VortexPrimitiveType,
    value: i64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let nullability = Nullability::NonNullable;
            let scalar = match ptype {
                FFI_VortexPrimitiveType::I8 => match i8::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::I16 => match i16::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::I32 => match i32::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::I64 => Scalar::primitive(value, nullability),
                _ => return Ok(std::ptr::null_mut()),
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates an unsigned integer literal of the given type. Returns null if the value does not fit.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_uint(
    ptype: FFI_VortexPrimitiveType,
    value: u64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let nullability = Nullability::NonNullable;
            let scalar = match ptype {
                FFI_VortexPrimitiveType::U8 => match u8::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::U16 => match u16::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::U32 => match u32::try_from(value) {
                    Ok(v) => Scalar::primitive(v, nullability),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexPrimitiveType::U64 => Scalar::primitive(value, nullability),
                _ => return Ok(std::ptr::null_mut()),
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a floating-point literal of the given type. An `F32` value has to be exactly
/// representable as `f32`; a rounded bound would change which rows the comparison matches.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_float(
    ptype: FFI_VortexPrimitiveType,
    value: f64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let nullability = Nullability::NonNullable;
            let scalar = match ptype {
                FFI_VortexPrimitiveType::F32 => {
                    let narrowed = value as f32;
                    if f64::from(narrowed) != value {
                        return Ok(std::ptr::null_mut());
                    }
                    Scalar::primitive(narrowed, nullability)
                }
                FFI_VortexPrimitiveType::F64 => Scalar::primitive(value, nullability),
                _ => return Ok(std::ptr::null_mut()),
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a boolean literal.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_bool(
    value: bool,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let scalar = Scalar::bool(value, Nullability::NonNullable);
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a string literal. `is_utf8` selects a `Utf8` literal, whose bytes have to be valid
/// UTF-8, or a `Binary` one. A null `data` is only accepted for length 0.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_string(
    data: *const u8,
    length: u64,
    is_utf8: bool,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            // `from_raw_parts` requires a non-null, aligned pointer even for an empty slice.
            let bytes: &[u8] = if data.is_null() {
                if length != 0 {
                    return Ok(std::ptr::null_mut());
                }
                &[]
            } else {
                std::slice::from_raw_parts(data, length as usize)
            };
            let scalar = if is_utf8 {
                let Ok(string) = std::str::from_utf8(bytes) else {
                    return Ok(std::ptr::null_mut());
                };
                Scalar::utf8(string.to_string(), Nullability::NonNullable)
            } else {
                Scalar::binary(bytes.to_vec(), Nullability::NonNullable)
            };
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a `vortex.date` literal: days or milliseconds since the Unix epoch. The only units a
/// date supports are `Days`, whose value has to fit `i32`, and `Milliseconds`. Returns null
/// otherwise.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_date(
    unit: FFI_VortexTimeUnit,
    value: i64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            let storage = match unit {
                FFI_VortexTimeUnit::Days => match i32::try_from(value) {
                    Ok(days) => Scalar::primitive(days, Nullability::NonNullable),
                    Err(_) => return Ok(std::ptr::null_mut()),
                },
                FFI_VortexTimeUnit::Milliseconds => {
                    Scalar::primitive(value, Nullability::NonNullable)
                }
                _ => return Ok(std::ptr::null_mut()),
            };
            let scalar = extension_scalar::<Date>(TimeUnit::from(unit), storage)?;
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a `vortex.timestamp` literal: ticks of `unit` since the Unix epoch, with `timezone`
/// naming the zone or null for a zone-less timestamp. `Days` is not a timestamp unit. The unit and
/// the zone have to be exactly the file column's: Vortex only compares timestamps whose metadata
/// is identical.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_literal_timestamp(
    unit: FFI_VortexTimeUnit,
    timezone: *const c_char,
    value: i64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if unit == FFI_VortexTimeUnit::Days {
                return Ok(std::ptr::null_mut());
            }
            let tz = if timezone.is_null() {
                None
            } else {
                match CStr::from_ptr(timezone).to_str() {
                    Ok(name) => Some(std::sync::Arc::<str>::from(name)),
                    Err(_) => return Ok(std::ptr::null_mut()),
                }
            };
            let options = TimestampOptions {
                unit: TimeUnit::from(unit),
                tz,
            };
            let storage = Scalar::primitive(value, Nullability::NonNullable);
            let scalar = extension_scalar::<Timestamp>(options, storage)?;
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(lit(scalar)))))
        })
    }
}

/// Creates a comparison `lhs op rhs`. A comparison with a null value yields null, which the scan
/// treats as a row that does not match.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_compare(
    comparison: FFI_VortexComparisonOperator,
    lhs: *const FFI_VortexExpression,
    rhs: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if lhs.is_null() || rhs.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = compare(comparison.into(), (*lhs).0.clone(), (*rhs).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates `lhs op value` for a value that changes while the scan runs, such as the threshold of an
/// `ORDER BY ... LIMIT`. The scan asks `value` for it each time it evaluates the comparison, for the
/// statistics zones it prunes as well as for the rows it filters, and keeps every row while there
/// is none. `prototype` is a literal of the type of the values. Takes over `context`, also on
/// failure, and calls `release` once the last copy of the expression is gone, which can be after
/// the scans that were given it are freed.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_dynamic_compare(
    comparison: FFI_VortexComparisonOperator,
    lhs: *const FFI_VortexExpression,
    prototype: *const FFI_VortexExpression,
    value: FFI_VortexDynamicValueCallback,
    release: FFI_VortexDynamicReleaseCallback,
    context: *mut c_void,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    let source = DynamicValue {
        context: context as usize,
        value,
        release,
    };
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), move || {
            if lhs.is_null() || prototype.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let Some(prototype) = (*prototype).0.as_opt::<Literal>() else {
                return Ok(std::ptr::null_mut());
            };
            let expr = dynamic(
                comparison.into(),
                move || source.current(),
                prototype.dtype().clone(),
                true,
                (*lhs).0.clone(),
            );
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a Kleene, three-valued AND of two boolean expressions.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_and(
    lhs: *const FFI_VortexExpression,
    rhs: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if lhs.is_null() || rhs.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = and((*lhs).0.clone(), (*rhs).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a Kleene, three-valued OR of two boolean expressions.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_or(
    lhs: *const FFI_VortexExpression,
    rhs: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if lhs.is_null() || rhs.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = or((*lhs).0.clone(), (*rhs).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates `needle IN (elements)`: true for the rows whose value is one of the `count` literals in
/// `elements`. The scan looks each row up in a set built once from the literals, so the cost per
/// row barely grows with the number of elements, unlike a chain of `vortex_ffi_expr_or` over
/// equalities. The elements have to be non-null literals of one type, which has an order, and the
/// scan fails unless it is the type of `needle`, the nullability aside. Returns null for an empty
/// list and for elements that are not such literals.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_list_contains(
    needle: *const FFI_VortexExpression,
    elements: *const *const FFI_VortexExpression,
    count: u64,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if needle.is_null() || elements.is_null() || count == 0 {
                return Ok(std::ptr::null_mut());
            }
            let elements = std::slice::from_raw_parts(elements, count as usize);
            let Some(mut scalars) = elements
                .iter()
                .map(|element| {
                    let scalar = element.as_ref()?.0.as_opt::<Literal>()?;
                    (!scalar.is_null()).then(|| scalar.clone())
                })
                .collect::<Option<Vec<Scalar>>>()
            else {
                return Ok(std::ptr::null_mut());
            };
            // `Scalar::list` panics on elements of different types.
            let element_dtype = scalars[0].dtype().clone();
            if scalars
                .iter()
                .any(|scalar| *scalar.dtype() != element_dtype)
            {
                return Ok(std::ptr::null_mut());
            }
            // Sorted for the pruning rule in `session.rs`.
            let mut unordered = false;
            scalars.sort_by(|lhs, rhs| {
                lhs.partial_cmp(rhs).unwrap_or_else(|| {
                    unordered = true;
                    std::cmp::Ordering::Equal
                })
            });
            if unordered {
                return Ok(std::ptr::null_mut());
            }
            let list = lit(Scalar::list(
                element_dtype,
                scalars,
                Nullability::NonNullable,
            ));
            let expr = list
                .list_contains((*needle).0.clone())
                .map_err(|e| e.to_string())?;
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates a logical NOT of a boolean expression. NOT of a null is null.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_not(
    child: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if child.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = not((*child).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Creates an expression that is true for the rows where the child expression is null.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_is_null(
    child: *const FFI_VortexExpression,
    error: *mut *mut c_char,
) -> *mut FFI_VortexExpression {
    unsafe {
        ffi_wrap(error, std::ptr::null_mut(), || {
            if child.is_null() {
                return Ok(std::ptr::null_mut());
            }
            let expr = is_null((*child).0.clone());
            Ok(Box::into_raw(Box::new(FFI_VortexExpression(expr))))
        })
    }
}

/// Renders the expression the way the library prints it, for logs and error messages. The string
/// has to be freed with `vortex_ffi_free_string`.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_display(expr: *const FFI_VortexExpression) -> *mut c_char {
    if expr.is_null() {
        return std::ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let rendered = format!("{}", unsafe { &(*expr).0 });
        let rendered = CString::new(rendered.replace('\0', " "))
            .unwrap_or_else(|_| CString::new("invalid expression string").expect("valid literal"));
        rendered.into_raw()
    }))
    .unwrap_or(std::ptr::null_mut())
}

/// Frees an expression handle.
#[no_mangle]
pub unsafe extern "C" fn vortex_ffi_expr_free(expr: *mut FFI_VortexExpression) {
    if !expr.is_null() {
        unsafe { drop(Box::from_raw(expr)) };
    }
}
