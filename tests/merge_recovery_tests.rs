use ironbarrel::*;
use std::fs;
use tempfile::tempdir;
#[test]
fn update_after_merge_survives_reopen() {
    let d = tempdir().unwrap();
    {
        let db = IronBarrel::open_default(d.path()).unwrap();
        db.put(b"k", b"old").unwrap();
        db.merge().unwrap();
        db.put(b"k", b"new").unwrap();
        assert_eq!(db.get(b"k").unwrap(), Some(b"new".to_vec()));
        db.close().unwrap();
    }
    let db = IronBarrel::open_default(d.path()).unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"new".to_vec()));
}
#[test]
fn update_seconds_after_merge_survives_reopen() {
    let d = tempdir().unwrap();
    {
        let db = IronBarrel::open_default(d.path()).unwrap();
        db.put(b"k", b"old").unwrap();
        db.merge().unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
        db.put(b"k", b"new").unwrap();
        db.close().unwrap();
    }
    let db = IronBarrel::open_default(d.path()).unwrap();
    assert_eq!(db.get(b"k").unwrap(), Some(b"new".to_vec()));
}
#[test]
fn delete_after_merge_survives_reopen() {
    let d = tempdir().unwrap();
    {
        let db = IronBarrel::open_default(d.path()).unwrap();
        db.put(b"k", b"old").unwrap();
        db.merge().unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
        db.delete(b"k").unwrap();
        assert_eq!(db.get(b"k").unwrap(), None);
        db.close().unwrap();
    }
    let db = IronBarrel::open_default(d.path()).unwrap();
    assert_eq!(db.get(b"k").unwrap(), None);
}
#[test]
fn torn_last_record_does_not_block_open() {
    let d = tempdir().unwrap();
    let c = tempdir().unwrap();
    let db = IronBarrel::open_default(d.path()).unwrap();
    db.put(b"a", b"1").unwrap();
    db.put(b"b", b"2222").unwrap();
    // crash image: copy live files, last 4 bytes never reached disk (zeros)
    for e in fs::read_dir(d.path()).unwrap() {
        let p = e.unwrap().path();
        let n = p.file_name().unwrap().to_owned();
        if n.to_string_lossy().contains("lock") {
            continue;
        }
        let mut b = fs::read(&p).unwrap();
        if n.to_string_lossy().ends_with(".data") {
            let l = b.len();
            b[l - 4..].fill(0);
        }
        fs::write(c.path().join(n), b).unwrap();
    }
    let db2 = IronBarrel::open_default(c.path());
    assert_eq!(db2.unwrap().get(b"a").unwrap(), Some(b"1".to_vec()));
}
