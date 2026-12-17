//! JSON-driven sync scenarios ported from dejavu's `sync_scenario_test.go`.
//!
//! Each case in `tests/scenarios/testdata/**/config.json` is declared here as
//! its own `#[tokio::test]`; `every_json_case_has_exactly_one_test` keeps the
//! declarations and the JSON in step.

mod common;

macro_rules! scenario_tests {
    ($($test:ident => $group:literal / $case:literal;)*) => {
        const DECLARED_CASES: &[(&str, &str)] = &[$(($group, $case)),*];

        $(
            #[tokio::test]
            async fn $test() {
                common::run_case($group, $case).await;
            }
        )*

        #[test]
        fn every_json_case_has_exactly_one_test() {
            common::assert_declared_cases(DECLARED_CASES);
        }
    };
}

scenario_tests! {
    basic_remote_update_applies_without_conflict => "basic" / "remote update applies without conflict";
    basic_independent_edits_merge_without_conflict => "basic" / "independent edits merge without conflict";
    basic_same_file_divergence_reports_conflict => "basic" / "same file divergence reports conflict";
    basic_prefetched_same_file_divergence_reports_conflict => "basic" / "prefetched same file divergence reports conflict";
    basic_cached_same_file_divergence_reports_conflict => "basic" / "cached same file divergence reports conflict";
    basic_same_path_create_reports_conflict => "basic" / "same path create reports conflict";
    basic_same_file_same_content_different_timestamp_merges => "basic" / "same file same content but different timestamp merges without conflict";
    basic_same_path_create_same_content_different_timestamp_merges => "basic" / "same path create same content but different timestamp merges without conflict";
    basic_remote_delete_applies_without_conflict => "basic" / "remote delete applies without conflict";
    basic_remote_delete_vs_local_edit_reports_conflict => "basic" / "remote delete vs local edit reports conflict and keeps local change";
    basic_same_file_same_content_same_timestamp_no_conflict => "basic" / "same file same content and same timestamp does not conflict";

    edge_local_delete_vs_remote_edit_reports_conflict => "edge" / "local delete vs remote edit reports conflict";
    edge_both_clients_delete_same_file => "edge" / "both clients delete same file";
    edge_rename_is_remove_plus_create => "edge" / "rename is remove plus create";
    edge_three_clients_converge => "edge" / "three clients converge after independent edits";
    edge_older_local_edit_vs_newer_cloud_edit => "edge" / "older local edit vs newer cloud edit reports conflict and keeps cloud edit";
    edge_stale_local_update_does_not_replace_cloud => "edge" / "stale local update does not replace unchanged cloud version";
    edge_stale_cloud_update_does_not_replace_local => "edge" / "stale cloud update does not replace unchanged local version";
    edge_missing_cloud_latest_does_not_remove_local_files => "edge" / "missing cloud latest does not remove local files";

    known_conflicts_sync_download_same_content_different_timestamp => "known-conflicts" / "sync download same content but different timestamp reports conflict";
    known_conflicts_structured_merge_candidate => "known-conflicts" / "sync download structured content merge candidate reports conflict";
    known_conflicts_structured_merge_with_merger => "known-conflicts" / "structured content merge candidate merges with a content merger";

    sync_download_noops_when_current => "sync-download" / "sync download noops when already current";
    sync_download_applies_remote_create => "sync-download" / "sync download applies remote create";
    sync_download_applies_remote_update => "sync-download" / "sync download applies remote update";
    sync_download_applies_remote_delete => "sync-download" / "sync download applies remote delete";
    sync_download_applies_remote_rename => "sync-download" / "sync download applies remote rename";
    sync_download_remote_update_preserves_local_edit => "sync-download" / "sync download remote update preserves independent local edit";
    sync_download_remote_delete_preserves_local_edit => "sync-download" / "sync download remote delete preserves independent local edit";
    sync_download_remote_update_conflicts_with_local_update => "sync-download" / "sync download remote update conflicts with local update";
    sync_download_remote_delete_conflicts_with_local_update => "sync-download" / "sync download remote delete conflicts with local update";
    sync_download_remote_update_restores_over_local_delete => "sync-download" / "sync download remote update restores over local delete";
    sync_download_remote_create_conflicts_with_local_create => "sync-download" / "sync download remote create conflicts with local create at same path";
}
