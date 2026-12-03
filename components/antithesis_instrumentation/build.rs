use std::env;

fn main() {
    println!("cargo:rerun-if-changed=vendor/antithesis_instrumentation.h");
    println!("cargo:rerun-if-changed=src/antithesis_instrumentation.c");
    println!("cargo:rerun-if-changed=build.rs");

    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("linux") {
        return;
    }

    cc::Build::new()
        .file("src/antithesis_instrumentation.c")
        .include("vendor")
        .opt_level(3)
        .compile("antithesis_instrumentation");
}
