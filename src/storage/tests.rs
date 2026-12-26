use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use futures::stream;
use tempfile::TempDir;

use super::fsck::{Kind, Options};
use super::path::check_key;
use super::*;

type Body = Vec<std::result::Result<Bytes, io::Error>>;

fn body(data: &[u8]) -> stream::Iter<<Body as IntoIterator>::IntoIter> {
    stream::iter(data.chunks(3.max(data.len() / 8)).map(|c| Ok(Bytes::copy_from_slice(c))).collect::<Body>())
}

struct Env {
    dir: TempDir,
    storage: std::sync::Arc<Storage>,
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = std::sync::Arc::new(Storage::open(dir.path()).unwrap());
        storage.create_bucket("photos", &BucketSettings::default()).unwrap();
        Self { dir, storage }
    }

    fn path(&self, relative: &str) -> std::path::PathBuf {
        self.dir.path().join(relative)
    }

    async fn put(&self, key: &str, data: &[u8]) -> Result<ObjectInfo> {
        let attrs = Attrs { content_type: Some("text/x-test".into()), ..Attrs::default() };
        let written = self.storage.receive("photos", body(data), |_| {}).await?;
        self.storage.commit("photos", key, written, attrs, None)
    }

    fn names(&self, query: ListQuery) -> (Vec<String>, Vec<String>, Option<String>) {
        let l = self.storage.list("photos", &query).unwrap();
        (l.objects.into_iter().map(|o| o.key).collect(), l.prefixes, l.next)
    }

    fn keys(&self) -> Vec<String> {
        self.names(ListQuery { max: 1000, ..Default::default() }).0
    }

    fn temp_files(&self) -> usize {
        fs::read_dir(self.path("photos/.shelfgate.tmp")).unwrap().count()
    }
}

fn set_mtime(path: &Path, time: SystemTime) {
    fs::File::options().write(true).open(path).unwrap().set_modified(time).unwrap();
}

#[tokio::test]
async fn an_object_is_a_plain_file() {
    let env = Env::new();
    let info = env.put("2026/cat.jpg", b"meow").await.unwrap();
    assert_eq!(fs::read(env.path("photos/2026/cat.jpg")).unwrap(), b"meow");
    assert_eq!(info.etag, "4a4be40c96ac6314e91d93f38043a634");
    let head = env.storage.head("photos", "2026/cat.jpg").unwrap();
    assert_eq!((head.size, head.content_type(), head.etag), (4, "text/x-test".into(), info.etag));
    assert_eq!(env.temp_files(), 0);
}

#[tokio::test]
async fn a_file_placed_by_hand_is_an_object() {
    let env = Env::new();
    fs::write(env.path("photos/note.txt"), "hi").unwrap();
    let info = env.storage.head("photos", "note.txt").unwrap();
    assert_eq!(info.content_type(), "text/plain");
    assert_eq!(info.crc32c, None);
    assert!(info.etag.contains('-') && info.md5().is_none());
    assert_eq!(env.keys(), ["note.txt"]);
}

#[tokio::test]
async fn a_changed_file_loses_its_checksums_but_keeps_its_headers() {
    let env = Env::new();
    let before = env.put("a.txt", b"one").await.unwrap();
    fs::write(env.path("photos/a.txt"), "two!").unwrap();
    let after = env.storage.head("photos", "a.txt").unwrap();
    assert_ne!(after.etag, before.etag);
    assert_eq!((after.crc32c, after.size, after.content_type()), (None, 4, "text/x-test".into()));
}

#[tokio::test]
async fn whole_second_mtimes_from_archives_still_match() {
    let env = Env::new();
    let before = env.put("a.txt", b"one").await.unwrap();
    let secs = u64::try_from(before.mtime_ns / 1_000_000_000).unwrap();
    set_mtime(&env.path("photos/a.txt"), SystemTime::UNIX_EPOCH + Duration::from_secs(secs));
    assert_eq!(env.storage.head("photos", "a.txt").unwrap().etag, before.etag);
}

#[test]
fn unstorable_keys_are_refused() {
    let env = Env::new();
    let long = "x".repeat(256);
    for key in [
        "",
        "/a",
        "a//b",
        "a/../b",
        ".",
        "..",
        "a/./b",
        "a\0b",
        "/",
        ".shelfgate.tmp/x",
        "a/.shelfgate",
        ".SHELFGATE.tmp/x",
        ".ſhelfgate.tmp/x",
        &long,
    ] {
        assert!(matches!(check_key(key), Err(Error::InvalidKey(_))), "{key:?}");
        assert!(matches!(env.storage.head("photos", key), Err(Error::NoSuchKey)), "{key:?}");
        assert!(!env.storage.delete("photos", key, None).unwrap(), "{key:?}");
    }
    for key in ["a", "a/", "a/b/", ".hidden", "a b/ü/日本.txt", "..a", "a\\b"] {
        assert!(check_key(key).is_ok(), "{key:?}");
    }
}

#[test]
fn system_and_foreign_directories_are_not_buckets() {
    let env = Env::new();
    fs::create_dir(env.path("My_Photos")).unwrap();
    fs::create_dir(env.path("with space")).unwrap();
    std::os::unix::fs::symlink("/", env.path("link")).unwrap();
    let names: Vec<_> = env.storage.list_buckets().unwrap().into_iter().map(|b| b.name).collect();
    assert_eq!(names, ["My_Photos", "photos"]);
    // Permissions use exact names, so other spellings must fail on case-insensitive disks too.
    for name in ["PHOTOS", "my_photos"] {
        assert!(matches!(env.storage.head_bucket(name), Err(Error::NoSuchBucket)), "{name}");
    }
    for name in [".shelfgate", "..", ".", "", "link", "a/b", "healthz"] {
        assert!(matches!(env.storage.head_bucket(name), Err(Error::NoSuchBucket)), "{name}");
        assert!(env.storage.create_bucket(name, &BucketSettings::default()).is_err(), "{name}");
    }
    assert!(matches!(
        env.storage.create_bucket("Upper", &BucketSettings::default()),
        Err(Error::InvalidBucketName)
    ));
    assert!(matches!(
        env.storage.create_bucket("photos", &BucketSettings::default()),
        Err(Error::BucketExists)
    ));
}

#[tokio::test]
async fn a_file_and_a_directory_cannot_share_a_name() {
    let env = Env::new();
    env.put("a", b"1").await.unwrap();
    assert!(matches!(env.put("a/b", b"2").await, Err(Error::KeyConflict)));
    assert!(matches!(env.put("a/", b"").await, Err(Error::KeyConflict)));
    let before = env.put("d/e", b"3").await.unwrap();
    env.put("d/f/", b"").await.unwrap();
    assert!(matches!(env.put("d", b"4").await, Err(Error::KeyConflict)));
    assert_eq!(env.keys(), ["a", "d/e", "d/f/"]);
    // The refused request must not touch what is known about the others.
    assert_eq!(env.storage.head("photos", "d/e").unwrap().etag, before.etag);
    assert_eq!(env.temp_files(), 0);
}

#[tokio::test]
async fn symlinks_are_not_followed() {
    let env = Env::new();
    let outside = tempfile::tempdir().unwrap();
    fs::write(outside.path().join("secret"), "s").unwrap();
    std::os::unix::fs::symlink(outside.path(), env.path("photos/dir")).unwrap();
    std::os::unix::fs::symlink(outside.path().join("secret"), env.path("photos/file")).unwrap();
    for key in ["dir/secret", "file", "dir/"] {
        assert!(matches!(env.storage.head("photos", key), Err(Error::NoSuchKey)), "{key}");
        assert!(matches!(env.put(key, b"").await, Err(Error::KeyConflict)), "{key}");
        assert!(!env.storage.delete("photos", key, None).unwrap());
    }
    assert!(env.keys().is_empty());
    assert_eq!(fs::read(outside.path().join("secret")).unwrap(), b"s");
}

#[tokio::test]
async fn deleting_removes_the_directories_it_emptied() {
    let env = Env::new();
    env.put("a/b/c", b"1").await.unwrap();
    env.put("a/keep/", b"").await.unwrap();
    env.put("a/keep/x", b"1").await.unwrap();
    assert!(env.storage.delete("photos", "a/b/c", None).unwrap());
    assert!(!env.path("photos/a/b").exists());
    assert!(!env.path(".shelfgate/meta/photos/a/b").exists());
    env.storage.delete("photos", "a/keep/x", None).unwrap();
    assert_eq!(env.keys(), ["a/keep/"]);
    env.storage.delete("photos", "a/keep/", None).unwrap();
    assert!(!env.path("photos/a").exists());
    assert!(!env.storage.delete("photos", "a/keep/", None).unwrap());
}

#[tokio::test]
async fn deleting_a_folder_object_keeps_its_content() {
    let env = Env::new();
    env.put("f/", b"").await.unwrap();
    env.put("f/x", b"1").await.unwrap();
    env.storage.delete("photos", "f/", None).unwrap();
    assert_eq!(env.keys(), ["f/x"]);
}

#[tokio::test]
async fn only_empty_buckets_can_be_deleted() {
    let env = Env::new();
    env.put("d/", b"").await.unwrap();
    assert!(matches!(env.storage.delete_bucket("photos"), Err(Error::BucketNotEmpty)));
    env.storage.delete("photos", "d/", None).unwrap();
    std::os::unix::fs::symlink("/nowhere", env.path("photos/link")).unwrap();
    assert!(matches!(env.storage.delete_bucket("photos"), Err(Error::BucketNotEmpty)));
    fs::remove_file(env.path("photos/link")).unwrap();
    fs::create_dir_all(env.path("photos/empty/nested")).unwrap();
    let up = env.storage.create_upload(
        UploadKind::Resumable,
        "photos",
        "k",
        Attrs::default(),
        None,
        Digests::default(),
    );
    env.storage.delete_bucket("photos").unwrap();
    env.storage.create_bucket("photos", &BucketSettings::default()).unwrap();
    assert!(env.storage.resumable(&up.unwrap().id, "photos").is_err(), "uploads end with their bucket");
    env.storage.delete_bucket("photos").unwrap();
    assert!(!env.path("photos").exists());
}

#[tokio::test]
async fn listing_is_in_byte_order_and_pages_do_not_overlap() {
    let env = Env::new();
    let mut expected = vec!["a.txt", "a/", "a/b", "a/c/d", "a0", "b", "ü"];
    for key in &expected {
        env.put(key, b"").await.unwrap();
    }
    expected.sort_unstable();
    assert_eq!(env.keys(), expected);
    for max in 1..4 {
        let (mut all, mut after) = (Vec::new(), None);
        loop {
            let (keys, _, next) = env.names(ListQuery { max, after, ..Default::default() });
            assert!(keys.len() <= max);
            all.extend(keys);
            after = next;
            if after.is_none() {
                break;
            }
        }
        assert_eq!(all, expected, "page size {max}");
    }
}

#[tokio::test]
async fn delimiters_and_prefixes() {
    let env = Env::new();
    for key in ["2025/a", "2026/01/x", "2026/01/y", "2026/02/z", "2026/r", "2026-old"] {
        env.put(key, b"").await.unwrap();
    }
    let q = |prefix: &str, delimiter: &str, after: Option<&str>, max| ListQuery {
        prefix: prefix.into(),
        delimiter: Some(delimiter.into()),
        after: after.map(Into::into),
        max,
        ..ListQuery::default()
    };
    let s = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    assert_eq!(env.names(q("", "/", None, 9)), (s(&["2026-old"]), s(&["2025/", "2026/"]), None));
    assert_eq!(env.names(q("2026", "/", None, 9)), (s(&["2026-old"]), s(&["2026/"]), None));
    assert_eq!(env.names(q("2026/", "/", None, 9)), (s(&["2026/r"]), s(&["2026/01/", "2026/02/"]), None));
    assert_eq!(env.names(q("2026/", "/", None, 1)), (s(&[]), s(&["2026/01/"]), Some("2026/01/".into())));
    assert_eq!(
        env.names(q("2026/", "/", Some("2026/01/"), 1)),
        (s(&[]), s(&["2026/02/"]), Some("2026/02/".into()))
    );
    assert_eq!(env.names(q("", "0", None, 9)), (s(&[]), s(&["20"]), None));
    assert_eq!(env.names(q("2026/0", "", None, 9)).0.len(), 3);
    assert_eq!(env.names(q("nope", "/", None, 9)), (s(&[]), s(&[]), None));
}

#[tokio::test]
async fn failed_bodies_and_checks_leave_the_old_object() {
    let env = Env::new();
    env.put("a", b"old").await.unwrap();
    let broken = stream::iter(vec![Ok(Bytes::from_static(b"new")), Err(io::Error::other("gone"))]);
    assert!(matches!(env.storage.receive("photos", broken, |_| {}).await, Err(Error::Body(_))));
    let written = env.storage.receive("photos", body(b"new"), |_| {}).await.unwrap();
    let must_be_new: Check = Box::new(|o| if o.is_some() { Err(Error::PreconditionFailed) } else { Ok(()) });
    let result = env.storage.commit("photos", "a", written, Attrs::default(), Some(must_be_new));
    assert!(matches!(result, Err(Error::PreconditionFailed)));
    assert_eq!(fs::read(env.path("photos/a")).unwrap(), b"old");
    assert_eq!(env.temp_files(), 0);
}

#[tokio::test]
async fn sidecars_survive_files_and_directories_swapping_names() {
    let env = Env::new();
    env.put("x/y", b"1").await.unwrap();
    fs::remove_dir_all(env.path("photos/x")).unwrap();
    env.put("x", b"2").await.unwrap();
    assert_eq!(env.storage.head("photos", "x").unwrap().content_type(), "text/x-test");
    fs::remove_file(env.path("photos/x")).unwrap();
    env.put("x/y", b"3").await.unwrap();
    assert_eq!(env.storage.head("photos", "x/y").unwrap().content_type(), "text/x-test");
}

async fn part(env: &Env, id: &str, number: u32, data: &[u8]) -> (u32, String) {
    let written = env.storage.receive_part(id, body(data), |_| {}).await.unwrap();
    (number, env.storage.commit_part(id, number, written).unwrap().etag)
}

#[tokio::test]
async fn multipart_upload() {
    let env = Env::new();
    let big = vec![7; 5 * 1024 * 1024];
    let up = env
        .storage
        .create_upload(UploadKind::Multipart, "photos", "big", Attrs::default(), None, Digests::default())
        .unwrap();
    part(&env, &up.id, 1, b"replaced").await;
    let p1 = part(&env, &up.id, 1, &big).await;
    let p2 = part(&env, &up.id, 2, b"tail").await;
    assert_eq!(env.storage.list_parts(&up.id).unwrap().len(), 2);
    assert_eq!(env.storage.list_multipart("photos").unwrap().len(), 1);

    let begin = |parts: &[(u32, String)]| env.storage.begin_complete(&up.id, parts);
    assert!(matches!(begin(&[p2.clone(), p1.clone()]), Err(Error::InvalidPartOrder)));
    assert!(matches!(begin(&[(1, "0".repeat(32))]), Err(Error::InvalidPart)));
    assert!(matches!(begin(&[p1.clone(), (3, p2.1.clone())]), Err(Error::InvalidPart)));

    let completion = begin(&[p1.clone(), p2.clone()]).unwrap();
    assert!(matches!(env.storage.abort_upload(&up.id), Err(Error::NoSuchUpload)));
    let joined = env.storage.join_parts(&completion, |_| {}).unwrap();
    let info = env.storage.finish_complete(completion, joined, None).unwrap();
    assert_eq!(info.etag, multipart_etag(&[&p1.1, &p2.1]).unwrap());
    assert_eq!(info.crc32c, Some(crc32c::crc32c_append(crc32c::crc32c(&big), b"tail")));
    assert_eq!(info.part_range(2), Some(big.len() as u64..big.len() as u64 + 4));
    assert_eq!(fs::metadata(env.path("photos/big")).unwrap().len(), info.size);
    assert_eq!(fs::read_dir(env.path(".shelfgate/uploads")).unwrap().count(), 0);
    assert!(env.storage.fsck(Options { verify: true, repair: false }).unwrap().is_clean());
}

#[tokio::test]
async fn small_parts_and_foreign_ids_are_refused() {
    let env = Env::new();
    let up = env
        .storage
        .create_upload(UploadKind::Multipart, "photos", "k", Attrs::default(), None, Digests::default())
        .unwrap();
    let parts = [part(&env, &up.id, 1, b"a").await, part(&env, &up.id, 2, b"b").await];
    assert!(matches!(env.storage.begin_complete(&up.id, &parts), Err(Error::PartTooSmall)));
    assert!(env.storage.begin_complete(&up.id, &parts[..1]).is_ok(), "the upload stays usable");
    for id in ["", "..", "../../photos", &up.id.to_uppercase(), "00000000000000000000000000000000"] {
        assert!(matches!(env.storage.multipart(id, "photos", "k"), Err(Error::NoSuchUpload)), "{id}");
        assert!(matches!(env.storage.abort_upload(id), Err(Error::NoSuchUpload)), "{id}");
    }
    assert!(matches!(env.storage.multipart(&up.id, "photos", "other"), Err(Error::NoSuchUpload)));
}

#[tokio::test]
async fn resumable_upload_continues_after_a_broken_connection() {
    let env = Env::new();
    let up = env
        .storage
        .create_upload(UploadKind::Resumable, "photos", "r", Attrs::default(), None, Digests::default())
        .unwrap();
    let broken = stream::iter(vec![Ok(Bytes::from_static(b"hello ")), Err(io::Error::other("gone"))]);
    assert!(env.storage.append_resumable(&up.id, 0, broken).await.is_err());
    assert_eq!(env.storage.resumable_offset(&up.id).unwrap(), 6);
    // Its ID is a credential, so S3 must neither show nor accept it.
    assert!(env.storage.list_multipart("photos").unwrap().is_empty());
    assert!(matches!(env.storage.multipart(&up.id, "photos", "r"), Err(Error::NoSuchUpload)));
    assert!(matches!(env.storage.resumable(&up.id, "other"), Err(Error::NoSuchUpload)));
    // Resends three bytes that already arrived.
    assert_eq!(env.storage.append_resumable(&up.id, 3, body(b"lo world")).await.unwrap(), (11, 11));
    assert!(matches!(
        env.storage.append_resumable(&up.id, 99, body(b"x")).await,
        Err(Error::PreconditionFailed)
    ));
    let wrong = Digests { crc32c: Some(1), ..Digests::default() };
    assert!(matches!(env.storage.finish_resumable(&up.id, wrong, None).await, Err(Error::BadDigest)));
    let info = env.storage.finish_resumable(&up.id, Digests::default(), None).await.unwrap();
    assert_eq!(fs::read(env.path("photos/r")).unwrap(), b"hello world");
    assert_eq!(info.etag, "5eb63bbbe01eeed093cb22bb8f5acdc3");
    assert!(matches!(env.storage.resumable(&up.id, "photos"), Err(Error::NoSuchUpload)));
    // A client that missed the reply can still learn the result, until the object changes.
    assert_eq!(env.storage.finished_resumable(&up.id, "photos").unwrap().mtime_ns, info.mtime_ns);
    assert!(matches!(env.storage.finished_resumable(&up.id, "other"), Err(Error::NoSuchUpload)));
    env.put("r", b"new").await.unwrap();
    assert!(matches!(env.storage.finished_resumable(&up.id, "photos"), Err(Error::NoSuchUpload)));
}

#[tokio::test]
async fn recovery_cleans_up_and_expires() {
    let env = Env::new();
    let old = env
        .storage
        .create_upload(UploadKind::Multipart, "photos", "old", Attrs::default(), None, Digests::default())
        .unwrap();
    let new = env
        .storage
        .create_upload(UploadKind::Multipart, "photos", "new", Attrs::default(), None, Digests::default())
        .unwrap();
    let uploads = env.path(".shelfgate/uploads");
    fs::rename(uploads.join(&new.id), uploads.join(format!("{}.completing", new.id))).unwrap();
    set_mtime(&uploads.join(&old.id).join("upload.json"), SystemTime::now() - Duration::from_secs(8 * 86400));
    env.put("x", b"").await.unwrap();
    fs::write(env.path("photos/.shelfgate.tmp/tmp-crashed"), "partial").unwrap();

    let open = || Storage::open(env.dir.path()).unwrap();
    let mut first = open();
    first.lock_exclusive().unwrap();
    assert!(open().lock_exclusive().is_err());
    env.storage.recover().unwrap();
    assert_eq!(env.temp_files(), 0);
    assert_eq!(env.storage.expire_uploads().unwrap(), 1);
    assert!(env.storage.multipart(&new.id, "photos", "new").is_ok());
}

#[tokio::test]
async fn fsck_finds_and_repairs_sidecars_only() {
    let env = Env::new();
    for key in ["ok", "gone", "edited", "rotten", "damaged"] {
        env.put(key, b"data").await.unwrap();
    }
    fs::write(env.path("photos/manual"), "m").unwrap();
    fs::remove_file(env.path("photos/gone")).unwrap();
    fs::write(env.path("photos/edited"), "changed").unwrap();
    let rotten = env.path("photos/rotten");
    let mtime = rotten.metadata().unwrap().modified().unwrap();
    fs::write(&rotten, "dat4").unwrap();
    set_mtime(&rotten, mtime);
    fs::write(env.path(".shelfgate/meta/photos/damaged"), "{").unwrap();
    std::os::unix::fs::symlink("/", env.path("photos/link")).unwrap();

    let kinds = |options| {
        let report = env.storage.fsck(options).unwrap();
        let mut kinds: Vec<_> = report
            .problems
            .iter()
            .map(|p| (p.path.file_name().unwrap().to_str().unwrap().to_owned(), p.kind, p.repaired))
            .collect();
        kinds.sort_by(|a, b| a.0.cmp(&b.0));
        (report.objects, report.without_checksums, kinds)
    };
    let expected = |repaired| {
        vec![
            ("damaged".to_owned(), Kind::Damaged, repaired),
            ("edited".to_owned(), Kind::Outdated, repaired),
            ("gone".to_owned(), Kind::Orphan, repaired),
            ("link".to_owned(), Kind::Unservable, false),
            ("rotten".to_owned(), Kind::Corrupt, false),
        ]
    };
    assert_eq!(kinds(Options { verify: true, repair: false }), (5, 2, expected(false)));
    assert_eq!(kinds(Options { verify: true, repair: true }).2, expected(true));
    let left: Vec<_> = kinds(Options { verify: true, repair: false }).2.into_iter().map(|k| k.1).collect();
    assert_eq!(left, [Kind::Unservable, Kind::Corrupt]);
    assert_eq!(env.storage.head("photos", "edited").unwrap().etag, "8977dfac2f8e04cb96e66882235f5aba");
    assert_eq!(fs::read(&rotten).unwrap(), b"dat4");
}

#[test]
fn concurrent_writes_and_deletes_do_not_disturb_each_other() {
    let env = Env::new();
    std::thread::scope(|scope| {
        for thread in 0..8 {
            let env = &env;
            scope.spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                for _ in 0..15 {
                    let key = format!("shared/dir/{thread}");
                    runtime.block_on(env.put(&key, b"x")).unwrap();
                    assert!(env.storage.delete("photos", &key, None).unwrap());
                }
            });
        }
    });
    assert!(env.keys().is_empty());
    assert!(!env.path("photos/shared").exists());
}

#[tokio::test]
async fn an_interrupted_replacement_is_finished_after_a_crash() {
    let env = Env::new();
    env.put("a/b", b"old").await.unwrap();
    let sidecar_for = |file: &fs::Metadata, kind: &str| sidecar::Sidecar {
        object: "photos/a/b".into(),
        size: file.len(),
        mtime_ns: sidecar::mtime_ns(file),
        etag: "x".into(),
        crc32c: Some(1),
        parts: Vec::new(),
        metageneration: 1,
        attrs: Attrs { content_type: Some(kind.into()), ..Attrs::default() },
    };
    // Before the file was replaced: the new sidecar must not be used.
    let written = env.storage.receive("photos", body(b"new"), |_| {}).await.unwrap();
    let file = written.temp.path().metadata().unwrap();
    std::mem::forget(env.storage.stage_sidecar(&sidecar_for(&file, "text/new")).unwrap());
    env.storage.recover().unwrap();
    assert_eq!(env.storage.head("photos", "a/b").unwrap().content_type(), "text/x-test");
    // After it.
    let written = env.storage.receive("photos", body(b"new"), |_| {}).await.unwrap();
    let file = written.temp.path().metadata().unwrap();
    std::mem::forget(env.storage.stage_sidecar(&sidecar_for(&file, "text/new")).unwrap());
    written.temp.persist(&env.path("photos/a/b")).unwrap();
    env.storage.recover().unwrap();
    let info = env.storage.head("photos", "a/b").unwrap();
    assert_eq!((info.content_type(), info.crc32c), ("text/new".into(), Some(1)));
    assert_eq!(fs::read_dir(env.path(".shelfgate/tmp")).unwrap().count(), 0);
}

#[tokio::test]
async fn metadata_of_an_unread_file_makes_no_claims_about_its_content() {
    let env = Env::new();
    fs::write(env.path("photos/f"), "data").unwrap();
    set_mtime(&env.path("photos/f"), SystemTime::UNIX_EPOCH);
    let set = |a: &mut Attrs| a.content_type = Some("text/x-set".into());
    let info = env.storage.update_attrs("photos", "f", None, set).unwrap();
    assert_eq!((info.crc32c, info.md5(), info.content_type()), (None, None, "text/x-set".into()));
    let report = env.storage.fsck(Options { verify: true, repair: false }).unwrap();
    assert!(report.is_clean() && report.without_checksums == 1);
    env.storage.fsck(Options { verify: false, repair: true }).unwrap();
    let info = env.storage.head("photos", "f").unwrap();
    assert_eq!((info.crc32c, info.content_type()), (Some(crc32c::crc32c(b"data")), "text/x-set".into()));
}

#[tokio::test]
async fn a_folder_object_does_not_change_with_its_content() {
    let env = Env::new();
    let before = env.put("f/", b"").await.unwrap();
    env.put("f/x", b"1").await.unwrap();
    assert_eq!(env.storage.head("photos", "f/").unwrap().mtime_ns, before.mtime_ns);
}

#[tokio::test]
async fn an_unreadable_directory_does_not_hide_the_rest() {
    use std::os::unix::fs::PermissionsExt;
    let env = Env::new();
    env.put("z", b"1").await.unwrap();
    env.put("closed/x", b"1").await.unwrap();
    let closed = env.path("photos/closed");
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o000)).unwrap();
    let is_root = fs::read_dir(&closed).is_ok();
    let keys = env.keys();
    let report = env.storage.fsck(Options { verify: true, repair: true });
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o755)).unwrap();
    if !is_root {
        assert_eq!(keys, ["z"]);
        let kinds: Vec<_> = report.unwrap().problems.iter().map(|p| p.kind).collect();
        assert_eq!(kinds, [Kind::Unservable]);
        assert_eq!(env.storage.head("photos", "closed/x").unwrap().content_type(), "text/x-test");
    }
}

#[tokio::test]
async fn a_path_too_long_for_the_system_leaves_nothing_behind() {
    let env = Env::new();
    // Around 1024 bytes, the limit of macOS. Sidecar paths reach it a little earlier.
    let limit = 1024 - env.dir.path().canonicalize().unwrap().as_os_str().len();
    for length in (limit - 48..limit + 8).step_by(8) {
        let mut key = "0123456789abcde/".repeat(64); // gitleaks:allow
        key.truncate(length - 1);
        let key = format!("{}x", key);
        match env.put(&key, b"1").await {
            Ok(_) => assert!(env.storage.delete("photos", &key, None).unwrap()),
            Err(e) => assert!(matches!(e, Error::InvalidKey(_)), "{length}: {e}"),
        }
        assert!(env.keys().is_empty(), "{length}");
    }
}

#[tokio::test]
async fn requests_for_one_part_do_not_remove_each_other() {
    let env = Env::new();
    let up = env.storage.create_upload(
        UploadKind::Multipart,
        "photos",
        "k",
        Attrs::default(),
        None,
        Digests::default(),
    );
    let id = up.unwrap().id;
    for _ in 0..20 {
        let mut staged = Vec::new();
        for n in 0..6 {
            staged.push(env.storage.receive_part(&id, body(&[n]), |_| {}).await.unwrap());
        }
        std::thread::scope(|scope| {
            for written in staged {
                scope.spawn(|| env.storage.commit_part(&id, 1, written).unwrap());
            }
        });
        assert_eq!(env.storage.list_parts(&id).unwrap().len(), 1);
    }
    // Aborting while parts arrive neither fails nor leaves anything.
    let late = env.storage.receive_part(&id, body(b"late"), |_| {}).await.unwrap();
    env.storage.abort_upload(&id).unwrap();
    assert!(matches!(env.storage.commit_part(&id, 2, late), Err(Error::NoSuchUpload)));
    assert!(matches!(env.storage.receive_part(&id, body(b"x"), |_| {}).await, Err(Error::NoSuchUpload)));
    assert_eq!(fs::read_dir(env.path(".shelfgate/uploads")).unwrap().count(), 0);
    assert_eq!(fs::read_dir(env.path(".shelfgate/tmp")).unwrap().count(), 0);
}

#[tokio::test]
async fn deleting_a_file_that_replaced_a_directory() {
    let env = Env::new();
    env.put("a/b", b"1").await.unwrap();
    fs::remove_dir_all(env.path("photos/a")).unwrap();
    fs::write(env.path("photos/a"), "file").unwrap();
    assert!(env.storage.delete("photos", "a", None).unwrap());
    assert!(env.keys().is_empty());
}

#[tokio::test]
async fn fsck_keeps_the_metadata_of_a_bucket_that_is_not_mounted() {
    let env = Env::new();
    let before = env.put("a/b", b"1").await.unwrap();
    fs::rename(env.path("photos"), env.path("elsewhere")).unwrap();
    for has_mount_point in [false, true] {
        if has_mount_point {
            fs::create_dir(env.path("photos")).unwrap();
        }
        let report = env.storage.fsck(Options { repair: true, ..Default::default() }).unwrap();
        assert!(!report.is_clean());
    }
    fs::remove_dir(env.path("photos")).unwrap();
    fs::rename(env.path("elsewhere"), env.path("photos")).unwrap();
    assert_eq!(env.storage.head("photos", "a/b").unwrap().etag, before.etag);
    assert!(env.storage.fsck(Options::default()).unwrap().is_clean());
}

#[tokio::test]
async fn an_unsearchable_directory_does_not_hide_the_rest() {
    use std::os::unix::fs::PermissionsExt;
    let env = Env::new();
    env.put("z", b"1").await.unwrap();
    env.put("closed/x", b"1").await.unwrap();
    let closed = env.path("photos/closed");
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o444)).unwrap();
    let is_root = closed.join("x").metadata().is_ok();
    let keys = env.storage.list("photos", &ListQuery { max: 1000, ..Default::default() });
    let report = env.storage.fsck(Options::default());
    fs::set_permissions(&closed, fs::Permissions::from_mode(0o755)).unwrap();
    if !is_root {
        assert_eq!(keys.unwrap().objects.len(), 1);
        assert_eq!(report.unwrap().problems[0].kind, Kind::Unservable);
    }
}

#[tokio::test]
async fn metadata_has_a_limit() {
    let env = Env::new();
    let attrs = |len: usize| Attrs { metadata: [("k".into(), "v".repeat(len))].into(), ..Attrs::default() };
    let written = env.storage.receive("photos", body(b"1"), |_| {}).await.unwrap();
    assert!(matches!(
        env.storage.commit("photos", "k", written, attrs(8192), None),
        Err(Error::MetadataTooLarge)
    ));
    let written = env.storage.receive("photos", body(b"1"), |_| {}).await.unwrap();
    env.storage.commit("photos", "k", written, attrs(8191), None).unwrap();
    let grow = env.storage.update_attrs("photos", "k", None, |a| *a = attrs(8192));
    assert!(matches!(grow, Err(Error::MetadataTooLarge)));
    let upload = env.storage.create_upload(
        UploadKind::Resumable,
        "photos",
        "k",
        attrs(8192),
        None,
        Digests::default(),
    );
    assert!(matches!(upload, Err(Error::MetadataTooLarge)));
}

#[test]
fn upload_ids_are_private() {
    let env = Env::new();
    assert_eq!(env.path(".shelfgate/uploads").metadata().unwrap().mode() & 0o777, 0o700);
}

#[tokio::test]
async fn moving_an_object() {
    let env = Env::new();
    env.put("a/1", b"data").await.unwrap();
    let source = env.storage.head("photos", "a/1").unwrap();
    let info = env.storage.move_object("photos", "a/1", "b/2", None, None).unwrap();
    assert!(info.mtime_ns > source.mtime_ns, "a new generation");
    assert_eq!((env.keys(), env.temp_files()), (vec!["b/2".to_owned()], 0));
    assert!(!env.path("photos/a").exists());
    // On some filesystems this is the same file, and must survive.
    env.put("k", b"data").await.unwrap();
    let other = env.storage.move_object("photos", "k", "K", None, None);
    assert_eq!(other.is_err(), env.storage.case_insensitive);
    assert!(env.storage.move_object("photos", "b/2", "b/2", None, None).is_err());
    assert_eq!(env.keys().len(), 2);
}

/// NFS clients rename a file that is deleted while open, until it is closed.
#[tokio::test]
async fn deleted_files_that_nfs_keeps_are_not_objects() {
    let env = Env::new();
    let kept = ".nfs0000000000521ad400000017";
    env.put("a/1", b"data").await.unwrap();
    fs::rename(env.path("photos/a/1"), env.path("photos/a").join(kept)).unwrap();
    assert!(env.keys().is_empty());
    assert!(env.storage.head("photos", &format!("a/{kept}")).is_err());
    assert!(matches!(env.put(kept, b"data").await, Err(Error::InvalidKey(_))));
    assert!(matches!(env.storage.delete_bucket("photos"), Err(Error::BucketNotEmpty)));
    for other in [".nfs", ".nfs0000000000521ad40000001", ".nfs0000000000521ad40000001x", ".nfsrc"] {
        env.put(other, b"data").await.unwrap();
    }
    assert_eq!(env.keys().len(), 4);
}

#[tokio::test]
async fn an_object_replaced_during_a_move_stays() {
    let env = Env::new();
    env.put("k", b"old").await.unwrap();
    let old = env.storage.open_object("photos", "k").unwrap();
    env.put("k", b"new").await.unwrap();
    env.storage.delete_opened("photos", old).unwrap();
    assert_eq!(env.keys(), ["k"]);
    // Even if the clock is so coarse that the new one has the same time.
    let old = env.storage.open_object("photos", "k").unwrap();
    env.storage.delete("photos", "k", None).unwrap();
    env.put("k", b"new").await.unwrap();
    let time = u64::try_from(old.0.mtime_ns).unwrap();
    set_mtime(&env.path("photos/k"), SystemTime::UNIX_EPOCH + Duration::from_nanos(time));
    env.storage.delete_opened("photos", old).unwrap();
    assert_eq!(env.keys(), ["k"]);
    let current = env.storage.open_object("photos", "k").unwrap();
    env.storage.delete_opened("photos", current).unwrap();
    assert!(env.keys().is_empty());
}

#[tokio::test]
async fn a_replacement_is_always_newer() {
    // Also where the clock of the filesystem is too coarse to tell them apart, or was set back.
    let env = Env::new();
    env.put("k", b"old").await.unwrap();
    set_mtime(&env.path("photos/k"), SystemTime::now() + Duration::from_secs(60));
    let old = env.storage.head("photos", "k").unwrap();
    let new = env.put("k", b"new").await.unwrap();
    assert!(new.mtime_ns > old.mtime_ns);
    assert!(new.crc32c.is_some());
}

#[test]
fn only_one_of_several_moves_wins() {
    let env = Env::new();
    for _ in 0..20 {
        tokio::runtime::Runtime::new().unwrap().block_on(env.put("job", b"data")).unwrap();
        let won = std::thread::scope(|s| {
            let moves: Vec<_> = (0..4)
                .map(|n| {
                    let storage = &env.storage;
                    s.spawn(move || storage.move_object("photos", "job", &format!("w{n}"), None, None))
                })
                .collect();
            moves.into_iter().map(|m| m.join().unwrap()).filter(Result::is_ok).count()
        });
        assert_eq!((won, env.keys().len()), (1, 1));
        env.storage.delete("photos", &env.keys()[0], None).unwrap();
    }
}

#[test]
fn a_new_bucket_has_no_settings_of_an_old_one() {
    let env = Env::new();
    let labels = [("a".to_owned(), "b".to_owned())].into();
    env.storage.create_bucket("again", &BucketSettings { labels, ..Default::default() }).unwrap();
    fs::remove_dir(env.path("again")).unwrap();
    let bucket = env.storage.create_bucket("again", &BucketSettings::default()).unwrap();
    assert_eq!(bucket.settings, BucketSettings::default());
}

#[test]
fn fsck_reports_damaged_settings() {
    let env = Env::new();
    let settings = BucketSettings { metageneration: 2, ..Default::default() };
    env.storage.create_bucket("set", &settings).unwrap();
    let problems = || {
        let report = env.storage.fsck(Options { repair: false, verify: false }).unwrap();
        report.problems.into_iter().map(|p| p.kind).collect::<Vec<_>>()
    };
    assert_eq!(problems(), []);
    fs::write(env.path(".shelfgate/meta/set/.shelfgate.bucket"), "{").unwrap();
    assert_eq!(problems(), [Kind::Damaged]);
}
