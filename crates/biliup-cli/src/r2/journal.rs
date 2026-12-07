//! Synchronous close outbox: commit the exact path before acknowledging an
//! async recorder notification. This also covers containers absent from segments.
use super::{absolute, automatic::Snapshot};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub session_id: i64,
    pub path: PathBuf,
    pub danmaku_path: Option<PathBuf>,
    pub source_bytes: u64,
    pub snapshot: Snapshot,
}
type Intents = HashMap<(PathBuf, i64), Snapshot>;
static INTENTS: OnceLock<Mutex<Intents>> = OnceLock::new();
fn db_path(pool: &SqlitePool) -> io::Result<PathBuf> {
    absolute(pool.connect_options().get_filename())
}
pub(crate) fn directory(pool: &SqlitePool) -> io::Result<PathBuf> {
    let db = db_path(pool)?;
    let mut name = db.as_os_str().to_os_string();
    name.push(".r2-intents");
    Ok(PathBuf::from(name))
}
pub(crate) fn cache(pool: &SqlitePool, session: i64, snapshot: Snapshot) -> io::Result<()> {
    if super::is_memory(pool) {
        return Ok(());
    }
    INTENTS
        .get_or_init(Mutex::default)
        .lock()
        .map_err(|_| io::Error::other("R2 intent cache poisoned"))?
        .insert((db_path(pool)?, session), snapshot);
    Ok(())
}
pub(crate) fn has_cached(pool: &SqlitePool, session: i64) -> bool {
    if super::is_memory(pool) {
        return false;
    }
    db_path(pool).ok().is_some_and(|db| {
        INTENTS
            .get_or_init(Mutex::default)
            .lock()
            .is_ok_and(|map| map.contains_key(&(db, session)))
    })
}
pub(crate) fn record(
    pool: &SqlitePool,
    session: i64,
    path: &Path,
    danmaku: Option<&Path>,
    discard: bool,
) -> io::Result<()> {
    if discard {
        return Ok(());
    }
    let snapshot = INTENTS
        .get_or_init(Mutex::default)
        .lock()
        .map_err(|_| io::Error::other("R2 intent cache poisoned"))?
        .get(&(db_path(pool)?, session))
        .cloned();
    let Some(snapshot) = snapshot else {
        return Ok(());
    };
    let entry = Entry {
        session_id: session,
        path: absolute(path)?,
        danmaku_path: danmaku.map(absolute).transpose()?,
        source_bytes: std::fs::metadata(path)?.len(),
        snapshot,
    };
    let dir = directory(pool)?;
    std::fs::create_dir_all(&dir)?;
    let file = filename(&entry);
    let dest = dir.join(&file);
    if dest.exists() {
        return Ok(());
    }
    let temp = dir.join(format!("{file}.{}.tmp", rand::random::<u64>()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut handle = options.open(&temp)?;
    let data = serde_json::to_vec(&entry).map_err(io::Error::other)?;
    handle.write_all(&data)?;
    handle.sync_all()?;
    drop(handle);
    std::fs::rename(&temp, &dest)?;
    #[cfg(unix)]
    std::fs::File::open(&dir)?.sync_all()?;
    Ok(())
}
fn filename(entry: &Entry) -> String {
    format!(
        "{}-{:x}.json",
        entry.session_id,
        Sha256::digest(entry.path.to_string_lossy().as_bytes())
    )
}
pub(crate) fn read(pool: &SqlitePool) -> io::Result<Vec<Entry>> {
    if super::is_memory(pool) {
        return Ok(Vec::new());
    }
    let dir = directory(pool)?;
    let mut entries = Vec::new();
    let files = match std::fs::read_dir(dir) {
        Ok(v) => v,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(entries),
        Err(e) => return Err(e),
    };
    for file in files {
        let path = file?.path();
        if path.extension().is_some_and(|v| v == "json") {
            entries.push(serde_json::from_slice(&std::fs::read(path)?).map_err(io::Error::other)?);
        }
    }
    Ok(entries)
}
pub(crate) fn remove(pool: &SqlitePool, entry: &Entry) -> io::Result<()> {
    match std::fs::remove_file(directory(pool)?.join(filename(entry))) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}
pub(crate) fn synthetic_id(entry: &Entry) -> i64 {
    let hash = Sha256::digest(format!("{}:{}", entry.session_id, entry.path.display()));
    -(i64::from_le_bytes(hash[..8].try_into().unwrap()) & i64::MAX).max(1)
}
