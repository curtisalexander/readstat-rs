#![allow(clippy::float_cmp)]
#![allow(clippy::cast_sign_loss)]
#![allow(clippy::cast_possible_truncation)]
#![allow(clippy::cast_possible_wrap)]
#![allow(clippy::similar_names)]
#![allow(clippy::too_many_lines)]
#![allow(clippy::unreadable_literal)]
#![allow(clippy::cast_precision_loss)]
#![allow(clippy::cast_lossless)]

// All integration tests compile into this one binary (`autotests = false`).
// Separate binaries each linked readstat, Arrow, and DataFusion, costing
// ~750 MB of debug artifacts apiece.

mod common;

mod arrow_migration_test;
mod bytes_reading_test;
mod cli;
mod cli_data_csv;
mod cli_data_parquet;
mod cli_robustness_test;
mod column_select_test;
mod convenience_api_test;
mod deleted_rows_test;
mod input_file_test;
mod mmap_reading_test;
mod parallel_write_cli_test;
mod parallel_write_test;
mod parquet_labels_test;
mod parse_all_dates_test;
mod parse_all_datetimes_test;
mod parse_all_times_test;
mod parse_all_types_test;
mod parse_cars_md_test;
mod parse_encoding_test;
mod parse_hasmissing_test;
mod parse_intel_test;
mod parse_largepage_err_test;
mod parse_largepage_ok_test;
mod parse_malformed_utf8_test;
mod parse_messydata_test;
mod parse_scientific_notation_test;
mod parse_somedata_test;
mod parse_somemiss_test;
mod row_offset_test;
mod skip_row_count_test;
mod sql_query_test;
mod string_alloc_bench;

/// With `autotests = false`, a file in `tests/` that is not declared above
/// would silently never compile or run.
#[test]
fn every_test_file_is_declared() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let lib = include_str!("lib.rs");
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "rs") {
            let name = path.file_stem().unwrap().to_str().unwrap();
            if name != "lib" {
                assert!(
                    lib.contains(&format!("\nmod {name};")),
                    "tests/{name}.rs is not declared in tests/lib.rs"
                );
            }
        }
    }
}
