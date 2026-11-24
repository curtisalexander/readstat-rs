//! Raw FFI bindings to the [ReadStat](https://github.com/WizardMac/ReadStat) C library.
//!
//! This crate provides auto-generated bindings via [`bindgen`](https://docs.rs/bindgen).
//! It compiles the `ReadStat` C source files from a vendored git submodule and links
//! against platform-specific iconv and zlib libraries.
//!
//! These bindings expose the **full** `ReadStat` API, including support for SAS (`.sas7bdat`,
//! `.xpt`), SPSS (`.sav`, `.zsav`, `.por`), and Stata (`.dta`) file formats. However,
//! the higher-level [`readstat`](https://docs.rs/readstat) crate only implements
//! parsing and conversion for **SAS `.sas7bdat` files** (SPSS/Stata support there is a
//! possible future addition but not planned at this time — these bindings are the
//! building block if you need those formats).
//!
//! Most users should depend on the higher-level [`readstat`](https://docs.rs/readstat)
//! crate instead of using these bindings directly.

// Auto-generated bindgen code — suppress lints from generated bindings
#![allow(clippy::pedantic)]
#![allow(clippy::missing_safety_doc)]
#![allow(clippy::ptr_offset_with_cast)]
#![allow(clippy::useless_transmute)]
#![allow(dead_code)]
#![allow(deref_nullptr)]
#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]

// These dependencies only provide headers and native libraries to `build.rs`.
// Referencing them keeps their link directives attached and satisfies Cargo's
// `unused_dependencies` lint.
#[cfg(not(target_arch = "wasm32"))]
use libz_sys as _;
#[cfg(windows)]
use readstat_iconv_sys as _;

include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
