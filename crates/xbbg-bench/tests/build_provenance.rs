//! The provenance helper every binding's `build.rs` includes.

#[expect(dead_code, reason = "`emit` runs only inside build scripts")]
#[path = "../../../scripts/rust_build_provenance.rs"]
mod build_provenance;

#[test]
fn recorded_rustflags_name_no_build_paths() {
    let encoded = [
        "-C",
        "link-arg=-Wl,-rpath,/opt/conda/envs/_h_env_placehold/lib",
        "-C",
        "link-arg=-Wl,-dead_strip_dylibs",
        "-C",
        "target-cpu=x86-64-v2",
        "--remap-path-prefix=C:\\build\\src=/src",
        "-L",
        "native=/opt/sdk/lib",
        "-Ctarget-feature=+crt-static",
    ]
    .join("\u{1f}");

    assert_eq!(
        build_provenance::path_free_rustflags(&encoded)
            .split('\u{1f}')
            .collect::<Vec<_>>(),
        [
            "-C",
            "link-arg=-Wl,-dead_strip_dylibs",
            "-C",
            "target-cpu=x86-64-v2",
            "-Ctarget-feature=+crt-static",
        ]
    );
}
