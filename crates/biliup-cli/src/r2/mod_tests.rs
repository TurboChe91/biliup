use super::*;

#[test]
fn target_requires_https_origin_and_valid_bucket() {
    assert!(Target::new("https://account.r2.cloudflarestorage.com", "videos", "a/b").is_ok());
    for endpoint in [
        "http://example.com",
        "https://user:pass@example.com",
        "https://example.com/a",
        "https://example.com/?token=x",
    ] {
        assert!(Target::new(endpoint, "videos", "").is_err(), "{endpoint}");
    }
    for bucket in ["", "../videos", "a/b", "VIDEOS"] {
        assert!(
            Target::new("https://example.com", bucket, "").is_err(),
            "{bucket}"
        );
    }
}

#[tokio::test]
async fn source_identity_is_stable_and_objects_are_session_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("录像 #1.mp4");
    tokio::fs::write(&path, b"video").await.unwrap();
    let target = Target::new("https://example.com", "videos", "/archive/").unwrap();
    let first = new_task(&target, &path, Some(42)).await.unwrap();
    let second = new_task(&target, &path, Some(42)).await.unwrap();
    assert_eq!(first.source_version, second.source_version);
    assert_eq!(
        first.object_key,
        format!(
            "archive/sessions/42/{}/录像 #1.mp4",
            &first.source_version[..16]
        )
    );
    assert_ne!(
        first.object_key,
        new_task(&target, &path, Some(43)).await.unwrap().object_key
    );
    assert!(std::path::Path::new(&first.source_path).is_absolute());
    tokio::fs::write(&path, b"changed-video").await.unwrap();
    assert_ne!(
        first.source_version,
        new_task(&target, &path, Some(42))
            .await
            .unwrap()
            .source_version
    );
}

#[tokio::test]
async fn source_identity_changes_when_replacement_preserves_size_and_mtime() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recording.mp4");
    tokio::fs::write(&path, b"first").await.unwrap();
    let original_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    let target = Target::new("https://example.com", "videos", "").unwrap();
    let first = new_task(&target, &path, Some(42)).await.unwrap();

    tokio::fs::write(&path, b"other").await.unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(original_mtime))
        .unwrap();
    let replaced = new_task(&target, &path, Some(42)).await.unwrap();

    assert_eq!(first.source_path, replaced.source_path);
    assert_eq!(first.source_bytes, replaced.source_bytes);
    assert_eq!(first.source_modified_ns, replaced.source_modified_ns);
    assert_ne!(first.source_version, replaced.source_version);
    assert_ne!(first.object_key, replaced.object_key);
}

#[tokio::test]
async fn unfinished_recordings_and_unmasked_sources_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let target = Target::new("https://example.com", "videos", "").unwrap();
    for name in ["video.flv.part", "video.flv.unmasked", "video.unmasked.flv"] {
        let path = dir.path().join(name);
        tokio::fs::write(&path, b"video").await.unwrap();
        assert!(new_task(&target, &path, None).await.is_err(), "{name}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn video_alias_does_not_admit_an_unmasked_or_non_video_target() {
    let dir = tempfile::tempdir().unwrap();
    let target = Target::new("https://example.com", "videos", "").unwrap();
    for (index, name) in ["raw.mp4.unmasked", "recording.mp4.part", "database.sqlite"]
        .into_iter()
        .enumerate()
    {
        let path = dir.path().join(name);
        tokio::fs::write(&path, b"data").await.unwrap();
        let alias = dir.path().join(format!("alias-{index}.mp4"));
        std::os::unix::fs::symlink(&path, &alias).unwrap();
        assert!(new_task(&target, &alias, None).await.is_err(), "{name}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn database_alias_uses_the_canonical_lifecycle_sidecar() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("recordings.sqlite");
    let alias = dir.path().join("alias.sqlite");
    std::fs::File::create(&original).unwrap();
    std::os::unix::fs::symlink(&original, &alias).unwrap();
    let pool = SqlitePoolOptions::new()
        .connect_with(SqliteConnectOptions::new().filename(alias))
        .await
        .unwrap();
    let lock = lifecycle_lock(&pool).await.unwrap().unwrap();
    let sidecar = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join("recordings.sqlite.media.lock"))
        .unwrap();
    assert!(matches!(
        sidecar.try_lock(),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    drop(lock);
    sidecar.try_lock().unwrap();
}
