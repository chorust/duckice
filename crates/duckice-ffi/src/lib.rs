//! DuckIce internal C ABI (`extern "C"`, `duckice_`-prefixed symbols),
//! consumed by the C++ DuckDB table-function layer.
//!
//! The mirrored C declarations live in `src/include/duckice_ffi.h`. This crate is built as a
//! `staticlib` so the extension links it directly.
//!
//! * `abi` — record layouts, validation and the status/op/column constants.
//! * `execution` — runtime/scan handles, request copying, the bounded batch
//!   queue, cancellation and panic isolation (T011).

use duckice_core::request::{validate_point_id, RequestError, Source, VariableList};

mod abi;
mod catalog_ops;
mod execution;
#[cfg(feature = "test-probes")]
mod probes;
mod read_ops;

/// ABI version shared with `src/include/duckice_ffi.h`.
pub const ABI_VERSION: u32 = abi::ABI_VERSION;

/// Decode ABI text while borrowing the caller's buffer.
///
/// # Safety
/// A non-empty range must stay readable while the string is borrowed.
unsafe fn text(bytes: &abi::Bytes) -> Option<&str> {
    std::str::from_utf8(unsafe { bytes.as_slice().ok()? }).ok()
}

/// # Safety
/// A non-empty range must stay readable during this call.
unsafe fn validate_selection_text(
    bytes: abi::Bytes,
    validate: fn(&str) -> Result<(), RequestError>,
) -> u32 {
    std::panic::catch_unwind(|| match unsafe { text(&bytes) } {
        Some(value) => validate(value).map_or_else(|error| error.ffi_code(), |()| 0),
        None => abi::ERROR_SELECTION,
    })
    .unwrap_or(abi::ERROR_INTERNAL)
}

/// # Safety
/// A non-empty ID buffer must stay readable during this call.
#[no_mangle]
pub(crate) unsafe extern "C" fn duckice_validate_point_id(id: abi::Bytes) -> u32 {
    unsafe { validate_selection_text(id, validate_point_id) }
}

/// # Safety
/// A non-empty statistic buffer must stay readable during this call.
#[no_mangle]
pub(crate) unsafe extern "C" fn duckice_validate_statistic(statistic: abi::Bytes) -> u32 {
    std::panic::catch_unwind(|| {
        unsafe { abi::parse_statistic(&statistic) }.map_or(abi::ERROR_SELECTION, |_| 0)
    })
    .unwrap_or(abi::ERROR_INTERNAL)
}

/// # Safety
/// A non-empty name buffer must stay readable during this call.
#[no_mangle]
pub(crate) unsafe extern "C" fn duckice_validate_wide_variable_name(name: abi::Bytes) -> u32 {
    unsafe { validate_selection_text(name, VariableList::validate_name) }
}

/// Offline URL/source validation shared by the DuckDB bind callbacks.
/// A null catalog pointer represents an omitted catalog URL.
///
/// # Safety
/// Non-null byte ranges must remain readable for the duration of the call.
#[no_mangle]
pub(crate) unsafe extern "C" fn duckice_validate_source(
    source: abi::Bytes,
    catalog: abi::Bytes,
) -> u32 {
    std::panic::catch_unwind(|| {
        let Some(source) = (unsafe { text(&source) }) else {
            return abi::ERROR_SOURCE;
        };
        let catalog_url = if catalog.ptr.is_null() && catalog.len == 0 {
            None
        } else if let Some(url) = unsafe { text(&catalog) } {
            Some(url)
        } else {
            return abi::ERROR_SOURCE;
        };
        match Source::from_sql_inputs(source, catalog_url) {
            Ok(_) => 0,
            Err(error) => error.ffi_code(),
        }
    })
    .unwrap_or(abi::ERROR_INTERNAL)
}
