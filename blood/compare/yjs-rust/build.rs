use std::{env, fs, path::PathBuf};

fn main() {
    // Exercise the binding itself without compiling UniFFI or the storage engine.
    let path = "../../../crates/syncbase-ffi/src/yrs_doc.rs";
    println!("cargo:rerun-if-changed={path}");
    let src = fs::read_to_string(path).unwrap();
    let body = src
        .lines()
        .filter(|line| !line.contains("uniffi::") && !line.starts_with("//!"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("binding.rs"),
        body,
    )
    .unwrap();
}
