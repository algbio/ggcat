use super::*;

#[test]
fn inputs_checkpoint_round_trips_and_checks_its_version() {
    let directory =
        std::env::temp_dir().join(format!("ggcat-inputs-checkpoint-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let names = vec!["a.fa".to_string(), "b.tar.xz".to_string()];
    let stats = FilesStatsInfo {
        best_buckets_count_log: 10,
        best_second_buckets_count_log: 6,
        bucket_size_compaction_threshold: 2 << 20,
        target_chunk_size: 64 << 20,
    };
    debug_save_inputs(&directory, "inputs.debug", &names, &stats).unwrap();
    let (loaded_names, loaded) =
        debug_load_inputs::<Vec<String>>(&directory, "inputs.debug").unwrap();
    assert_eq!(loaded_names, names);
    assert_eq!(
        (
            loaded.best_buckets_count_log,
            loaded.best_second_buckets_count_log,
            loaded.bucket_size_compaction_threshold,
            loaded.target_chunk_size
        ),
        (10, 6, 2 << 20, 64 << 20)
    );

    let other_version = bincode::encode_to_vec(
        (INPUTS_CHECKPOINT_VERSION + 1, &names, &stats),
        DEFAULT_BINCODE_CONFIG,
    )
    .unwrap();
    std::fs::write(directory.join("inputs.debug"), other_version).unwrap();
    assert!(debug_load_inputs::<Vec<String>>(&directory, "inputs.debug").is_err());
    std::fs::remove_dir_all(directory).unwrap();
}
