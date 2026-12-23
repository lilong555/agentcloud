use sha2::{Digest, Sha256};
use std::{env, fs, path::PathBuf, process::Command};

fn main() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../..");
    let output = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let upstream = root.join("upstream/dynamo");
    let src = "lib/router-plugins/builtin/src/thunderagent";
    let revision = "c5680e573b86623df3b6b017a408373aeba93469";
    let fixture = root.join("experiments/dynamo/field_replay/src/native.rs");
    println!("cargo:rerun-if-changed={}", fixture.display());
    let body = fs::read_to_string(fixture).unwrap();
    let (_, common) = body.split_once("mod config {").unwrap();
    let common = format!("mod config {{{common}");
    for (name, path, digest) in [
        (
            "progress",
            "lib/kv-router/src/plugins/request_classifier/progress.rs".to_string(),
            "0f23a1434f78aca8911b937f412690a3e6e557909a636ea13ad28d822498edb5",
        ),
        (
            "capacity",
            format!("{src}/request_classifier/capacity.rs"),
            "a6371a722554fb7eefdb2d14d7a6a971f479076da4550fe01c635a813cee5386",
        ),
        (
            "original",
            format!("{src}/request_classifier/scheduler.rs"),
            "d0b849c56a79f7f5c84e84a976f40527dce695026f6774d386a41b8a9eaf2d55",
        ),
        (
            "original_config",
            format!("{src}/config.rs"),
            "929bcbe7693164d5b67dc75d73992de94af06e77e2122a07857440e2f9e02254",
        ),
    ] {
        let result = Command::new("git")
            .current_dir(&upstream)
            .args(["show", &format!("{revision}:{path}")])
            .output()
            .unwrap();
        assert!(result.status.success());
        assert_eq!(format!("{:x}", Sha256::digest(&result.stdout)), digest);
        fs::write(output.join(format!("{name}.rs")), result.stdout).unwrap();
    }
    for name in [
        "config",
        "scheduler",
        "cache_observation",
        "execution_feedback",
    ] {
        let dir = root.join("integrations/dynamo/files").join(src);
        let file = if name == "config" {
            dir.join("config.rs")
        } else {
            dir.join(format!("request_classifier/{name}.rs"))
        };
        println!("cargo:rerun-if-changed={}", file.display());
        fs::copy(file, output.join(format!("{name}.rs"))).unwrap();
    }
    fs::write(
        output.join("modules.rs"),
        format!(
            r#"#[path="{0}/cache_observation.rs"] pub mod cache_observation;
        #[path="{0}/execution_feedback.rs"] pub mod execution_feedback;"#,
            output.display()
        ),
    )
    .unwrap();
    // Both use the same host event types. Only the reference module resolves
    // its config and scheduler from git objects instead of the working tree.
    fs::write(
        output.join("reference.rs"),
        common
            .replace("/config.rs", "/original_config.rs")
            .replace("/scheduler.rs", "/original.rs"),
    )
    .unwrap();
}
