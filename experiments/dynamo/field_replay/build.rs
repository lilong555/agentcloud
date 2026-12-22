use sha2::{Digest, Sha256};
use std::{env, fs, path::PathBuf};

const LOCAL: &str = "integrations/dynamo/files/lib/router-plugins/builtin/src/thunderagent";
const UPSTREAM: &str = "upstream/dynamo/lib";

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let classifier = format!("{LOCAL}/request_classifier");
    for (base, name, hash) in [
        (
            LOCAL,
            "config",
            "7b8e90c70a7e6c9cfed907e2fe87998b5982344830f5137fb1bc872e9e4b0641",
        ),
        (
            &classifier,
            "scheduler",
            "1a4b7c3081e9ec6b7da3b1500ac67d68f90d621a05f17c377dd66dc4801e1633",
        ),
        (
            &classifier,
            "execution_feedback",
            "e8c19f3ae1f321a8babaa3546a433b8ca9bd1617f26ceb8b36c8aef214c4498d",
        ),
        (
            &classifier,
            "cache_observation",
            "9dcd6ac0d74359e3e007d96927195458af4dfc002f5b39a535dc8432772612db",
        ),
        (
            &format!("{UPSTREAM}/router-plugins/builtin/src/thunderagent/request_classifier"),
            "capacity",
            "a6371a722554fb7eefdb2d14d7a6a971f479076da4550fe01c635a813cee5386",
        ),
        (
            &format!("{UPSTREAM}/kv-router/src/plugins/request_classifier"),
            "progress",
            "0f23a1434f78aca8911b937f412690a3e6e557909a636ea13ad28d822498edb5",
        ),
    ] {
        let path = root.join(base).join(format!("{name}.rs"));
        println!("cargo:rerun-if-changed={}", path.display());
        let src = fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        assert_eq!(
            format!("{:x}", Sha256::digest(&src)),
            hash,
            "{name} source drift"
        );
        fs::write(out.join(format!("{name}.rs")), src).unwrap();
    }
    // Resolve module doc comments through normal Rust modules.
    fs::write(
        out.join("modules.rs"),
        format!(
            r#"#[path="{0}/cache_observation.rs"] pub mod cache_observation;
           #[path="{0}/execution_feedback.rs"] pub mod execution_feedback;"#,
            out.display()
        ),
    )
    .unwrap();
}
