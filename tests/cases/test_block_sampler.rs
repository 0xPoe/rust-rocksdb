use rocksdb::{BlockSampleSink, DBOptions, FlushOptions, ProbeScope, Writable, DB};

use super::tempdir_with_prefix;

type Entry = (Vec<u8>, Vec<u8>, bool);

fn entry(user_key: &[u8], value: &[u8], is_put: bool) -> Entry {
    (user_key.to_vec(), value.to_vec(), is_put)
}

struct Block {
    level: i32,
    file_number: u64,
    block_index: u64,
    prev_index_key: Vec<u8>,
    entries: Vec<Entry>,
    ended: bool,
}

#[derive(Default)]
struct Recorder {
    blocks: Vec<Block>,
}

impl BlockSampleSink for Recorder {
    fn begin_block(
        &mut self,
        level: i32,
        file_number: u64,
        block_index: u64,
        prev_index_key: &[u8],
    ) {
        self.blocks.push(Block {
            level,
            file_number,
            block_index,
            prev_index_key: prev_index_key.to_vec(),
            entries: vec![],
            ended: false,
        });
    }

    fn entry(&mut self, user_key: &[u8], value: &[u8], is_put: bool) {
        let block = self.blocks.last_mut().unwrap();
        block.entries.push(entry(user_key, value, is_put));
    }

    fn end_block(&mut self) {
        self.blocks.last_mut().unwrap().ended = true;
    }
}

#[test]
fn test_block_sampler() {
    let path = tempdir_with_prefix("_rust_rocksdb_test_block_sampler");
    let mut opts = DBOptions::new();
    opts.create_if_missing(true);
    let db = DB::open(opts, path.path().to_str().unwrap()).unwrap();
    db.put(b"k1", b"a").unwrap();
    db.put(b"k2", b"a").unwrap();
    db.flush(&FlushOptions::default()).unwrap();
    db.put(b"k1", b"b").unwrap();
    db.delete(b"k2").unwrap();
    let snap = unsafe { db.unsafe_snap() };
    // The sampler does not see this write, which is newer than the snapshot.
    db.put(b"k3", b"c").unwrap();

    let cf = db.cf_handle("default").unwrap();
    let mut sampler = unsafe { db.block_sampler(cf, &snap) }.unwrap();
    let mut sink = Recorder::default();
    assert!(sampler.sample(b"k", b"l", 1, 0, &mut sink).unwrap());
    assert_eq!(sink.blocks.len(), 2);
    assert!(sink.blocks.iter().all(|b| b.ended));
    let memtables = &sink.blocks[0];
    assert_eq!(memtables.level, -1);
    assert_eq!(
        memtables.entries,
        vec![entry(b"k1", b"b", true), entry(b"k2", b"", false)]
    );
    let block = &sink.blocks[1];
    assert_eq!(block.level, 0);
    assert_eq!(block.block_index, 0);
    assert!(block.prev_index_key.is_empty());
    assert_eq!(
        block.entries,
        vec![entry(b"k1", b"a", true), entry(b"k2", b"a", true)]
    );

    let (level, file_number) = (block.level, block.file_number);
    // The entries that a probe visits. Unless `go_on`, `f` stops the probe at
    // the first entry.
    let mut probe = |scope, seek: &[u8], prefix: &[u8], go_on: bool| {
        let mut visited = vec![];
        sampler
            .probe(
                scope,
                level,
                file_number,
                seek,
                prefix,
                &mut |k: &[u8], v: &[u8], is_put: bool| {
                    visited.push(entry(k, v, is_put));
                    go_on
                },
            )
            .unwrap();
        visited
    };
    assert_eq!(
        probe(ProbeScope::NewerRuns, b"k1", b"k", true),
        vec![entry(b"k1", b"b", true), entry(b"k2", b"", false)]
    );
    assert_eq!(
        probe(ProbeScope::NewerRuns, b"k1", b"k", false),
        vec![entry(b"k1", b"b", true)]
    );
    assert_eq!(
        probe(ProbeScope::SameRun, b"k2", b"k2", true),
        vec![entry(b"k2", b"a", true)]
    );

    assert!(sampler.sample(b"k", b"l", 0, 0, &mut sink).is_err());
    drop(sampler);

    // The sample does not apply range deletions, so the sampler refuses them.
    db.delete_range(b"k0", b"k1").unwrap();
    let range_del_snap = unsafe { db.unsafe_snap() };
    let mut sampler = unsafe { db.block_sampler(cf, &range_del_snap) }.unwrap();
    assert!(!sampler.sample(b"k", b"l", 1, 0, &mut sink).unwrap());
    drop(sampler);

    unsafe {
        db.release_snap(&snap);
        db.release_snap(&range_del_snap);
    }
}
