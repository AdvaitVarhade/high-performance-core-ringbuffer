// =============================================================================
// build.rs — FlatBuffers Code Generation
// =============================================================================
// This build script runs the `flatc` compiler at build time to generate Rust
// source code from our FlatBuffers schema. The generated code is placed into
// `src/` so it can be committed to version control and inspected directly.
//
// Why not use OUT_DIR?
//   We intentionally generate into `src/` rather than `$OUT_DIR` because:
//   1. The generated code is a first-class part of our API surface.
//   2. It allows IDE support (autocomplete, go-to-definition) without hacks.
//   3. It makes code review possible on the generated serialization accessors.
//
// The script is idempotent: re-running `cargo build` regenerates the file
// only if the schema has changed (Cargo tracks build script dependencies).
// =============================================================================

use std::process::Command;

fn main() {
    // Tell Cargo to re-run this script if the schema changes.
    println!("cargo::rerun-if-changed=schemas/event.fbs");

    let output = Command::new("flatc")
        .args([
            "--rust",           // Generate Rust code
            "-o", "src/",      // Output directory
            "schemas/event.fbs" // Input schema
        ])
        .output()
        .expect(
            "Failed to execute `flatc`. Ensure the FlatBuffers compiler is installed \
             and available on PATH. Install from: https://github.com/google/flatbuffers/releases"
        );

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!(
            "flatc failed to compile schemas/event.fbs:\n\
             exit code: {:?}\n\
             stderr: {}",
            output.status.code(),
            stderr
        );
    }

    println!("cargo::warning=FlatBuffers schema compiled successfully");
}
