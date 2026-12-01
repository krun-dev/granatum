use std::env;
use std::path::PathBuf;

fn main() {
    // The libsqlite3-sys in_gecko feature supplies bindings without linking.
    // This build script compiles and links the selected amalgamation.
    println!("cargo:rerun-if-env-changed=SQLITE_DIR");
    let sqlite_dir = env::var_os("SQLITE_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("vendor/sqlite"));
    let source = sqlite_dir.join("sqlite3.c");
    let header = sqlite_dir.join("sqlite3.h");
    assert!(source.is_file(), "missing {}", source.display());
    assert!(header.is_file(), "missing {}", header.display());
    println!("cargo:rerun-if-changed={}", source.display());
    println!("cargo:rerun-if-changed={}", header.display());
    println!("cargo:rerun-if-changed=src/sqlite/amalgamation.c");
    cc::Build::new()
        .file("src/sqlite/amalgamation.c")
        .include(sqlite_dir)
        .define("SQLITE_THREADSAFE", "1")
        .define("SQLITE_ENABLE_FTS5", None)
        .define("SQLITE_ENABLE_RTREE", None)
        .define("SQLITE_ENABLE_MATH_FUNCTIONS", None)
        .define("SQLITE_USE_URI", None)
        .warnings(false)
        .compile("granatum_sqlite3");
    println!("cargo:rustc-link-lib=m");
}
