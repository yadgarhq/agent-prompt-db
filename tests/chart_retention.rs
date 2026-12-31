//! `retention.tombstoneDays` in the chart, pinned against the binary's bounds
//! (stage AP8, criterion 1; ADR-1721).
//!
//! The R-b class: an integer in the `retention` block's schema `required`
//! list, `minimum` 1 as the plan states and `maximum` 3650 (ten years, as
//! task-db and block-db), and NO key in `chart/values.yaml`; the estate sets
//! it. This file reads the files; `scripts/tests/test_retention.py` renders
//! them, because CI's `cargo test` job carries no helm.

use std::path::PathBuf;

use yadgar_agent_prompt_db::boot::{
    TOMBSTONE_DAYS_CHART_KEY, TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_MAX, TOMBSTONE_DAYS_MIN,
};

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

fn schema() -> serde_json::Value {
    serde_json::from_str(&read("chart/values.schema.json")).expect("schema is JSON")
}

#[test]
fn the_binary_names_the_chart_key_and_the_variable() {
    assert_eq!(TOMBSTONE_DAYS_KEY, "RETENTION_TOMBSTONE_DAYS");
    assert_eq!(TOMBSTONE_DAYS_CHART_KEY, "retention.tombstoneDays");
    assert_eq!((TOMBSTONE_DAYS_MIN, TOMBSTONE_DAYS_MAX), (1, 3650));
}

/// The leaf is an integer with the binary's bounds and no default, it is in
/// `retention.required`, and the block is closed. The ROOT requires
/// `retention` (yaadgaar 1449, ADR-1851 step 3): a values set without the
/// block is refused by the schema before any template runs.
#[test]
fn the_schema_requires_the_window_with_the_binarys_bounds() {
    let s = schema();
    let block = &s["properties"]["retention"];
    assert_eq!(block["type"], "object");
    assert_eq!(block["additionalProperties"], false);
    let leaf = &block["properties"]["tombstoneDays"];
    assert_eq!(leaf["type"], "integer");
    assert_eq!(
        leaf["minimum"].as_u64(),
        Some(u64::from(TOMBSTONE_DAYS_MIN))
    );
    assert_eq!(
        leaf["maximum"].as_u64(),
        Some(u64::from(TOMBSTONE_DAYS_MAX))
    );
    assert!(
        leaf.get("default").is_none(),
        "tombstoneDays carries a default"
    );
    let required: Vec<&str> = block["required"]
        .as_array()
        .expect("retention.required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert_eq!(required, ["tombstoneDays"]);
    let root: Vec<&str> = s["required"]
        .as_array()
        .expect("root required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(root.contains(&"retention"), "root required: {root:?}");
}

/// No key in `values.yaml`, neither `retention:` nor the leaf: a default would
/// be the one compiled-in-like value this knob has.
#[test]
fn values_yaml_ships_no_window() {
    let values = read("chart/values.yaml");
    for line in values.lines() {
        let code = line.split('#').next().unwrap_or("").trim_start();
        assert!(
            !code.starts_with("retention:") && !code.starts_with("tombstoneDays:"),
            "chart/values.yaml sets the window: {line}"
        );
    }
}

/// `chart/ci/values.yaml` sets 30, so every offline render renders.
#[test]
fn the_ci_values_state_30() {
    let ci = read("chart/ci/values.yaml");
    let lines: Vec<&str> = ci
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let at = lines
        .iter()
        .position(|l| *l == "retention:")
        .expect("chart/ci/values.yaml has a retention block");
    assert_eq!(lines[at + 1], "  tombstoneDays: 30");
}

/// The Deployment renders the variable from its key through `required`, so a
/// render without the key fails naming it.
#[test]
fn the_deployment_renders_the_variable_from_its_key() {
    let deployment = read("chart/templates/deployment.yaml");
    let at = deployment
        .find("- name: RETENTION_TOMBSTONE_DAYS")
        .expect("the Deployment renders RETENTION_TOMBSTONE_DAYS");
    let value = deployment[at..].lines().nth(1).expect("its value line");
    assert!(value.contains("required"), "{value}");
    assert!(value.contains("retention.tombstoneDays"), "{value}");
}
