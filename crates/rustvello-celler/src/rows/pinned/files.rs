//! The bytes around the rows: frames, snapshots, and files of finished runs.
//!
//! A hash is worked out here, by what the format says of it; all else stands as it is.

use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use rustvello_celler_log::disk::DiskFile;
use rustvello_celler_log::folder::{Kind, NewFile};
use rustvello_celler_log::sim::SimDisk;
use rustvello_celler_log::table::{Table, TableWriter};
use rustvello_celler_log::{End, Folder, Frame, Head, Options, SnapshotNote};
use xxhash_rust::xxh3::{xxh3_128, xxh3_64, xxh3_64_with_seed};

use super::{flow_run, hist, run, stat, unhex, CHANGED};
use crate::cold::write::{write, Taken};
use crate::id::Id;
use crate::keeper::load::write_block;
use crate::row::{encode, InTables};
use crate::rows::store::hex;
use crate::rows::{FlowRun, Hist, Run, Stat, FORMAT};
use crate::state::Change;

/// A file as `make` writes it, and its bytes.
fn made(make: impl FnOnce(NewFile) -> NewFile) -> (Arc<dyn DiskFile>, Bytes) {
    let disk = SimDisk::new(1);
    let (mut folder, _) =
        Folder::open(disk.boot(), Path::new("/store"), Options::default()).unwrap();
    let file = make(folder.new_file().unwrap());
    let size = file.size() as usize;
    folder.adopt(file, Kind::Cold, "x", Vec::new()).unwrap();
    let reader = folder.reader();
    let bytes = reader.read_file(Kind::Cold, "x", 0, size).unwrap();
    (reader.open_file(Kind::Cold, "x").unwrap(), bytes)
}

#[test]
fn a_frame_has_the_bytes_that_logs_have() {
    let head = Head {
        store: [1; 16],
        format: 2,
        epoch: 3,
        position: 4,
        prev: [5; 16],
        accepted: 6,
        state: [7; 16],
        store_time: -1,
        wall_time: 8,
    };
    let frame = Frame::new(head, b"changes", b"text");
    let bytes = frame.bytes();
    let hash = xxh3_128(&bytes[32..]).to_le_bytes();
    let check = xxh3_64(&bytes[16..144]).to_le_bytes();
    let pinned = [
        &b"CELLRFR1"[..],
        &check,
        &hash,
        // The lengths, then the head.
        &unhex("0700000000000000"),
        &unhex("0400000000000000"),
        &[1; 16],
        &unhex("0300000000000000"),
        &unhex("0400000000000000"),
        &unhex("0600000000000000"),
        &[5; 16],
        &[7; 16],
        &unhex("ffffffffffffffff"),
        &unhex("0800000000000000"),
        &unhex("0200000000000000"),
        b"text",
        b"changes",
    ];
    assert_eq!(hex(bytes), hex(&pinned.concat()), "{CHANGED}");
}

#[test]
fn a_snapshot_has_the_bytes_that_stores_have() {
    let end = |position, hash| End {
        position,
        hash: [hash; 16],
    };
    let note = SnapshotNote {
        begin: end(1, 2),
        end: end(3, 4),
        texts: end(5, 6),
        state: [7; 16],
        store_time: -1,
        wall_time: 8,
        format: 9,
    };
    let pinned = [
        &unhex("0100000000000000")[..],
        &[2; 16],
        &unhex("0300000000000000"),
        &[4; 16],
        &unhex("0500000000000000"),
        &[6; 16],
        &[7; 16],
        &unhex("ffffffffffffffff"),
        &unhex("0800000000000000"),
        &unhex("09000000"),
    ];
    assert_eq!(hex(&note.to_bytes()), hex(&pinned.concat()), "{CHANGED}");

    let (_, bytes) = made(|mut file| {
        write_block(&mut file, b"some changes").unwrap();
        write_block(&mut file, b"more").unwrap();
        file.finish().unwrap();
        file
    });
    let pinned = [
        &unhex("0c000000")[..],
        &xxh3_64(b"some changes").to_le_bytes(),
        b"some changes",
        &unhex("04000000"),
        &xxh3_64(b"more").to_le_bytes(),
        b"more",
    ];
    assert_eq!(hex(&bytes), hex(&pinned.concat()), "{CHANGED}");
}

/// The file itself, whatever its sections are about.
#[test]
fn a_table_has_the_bytes_that_stores_have() {
    let (_, bytes) = made(|file| {
        let mut table = TableWriter::new(file);
        table.section(9, true).unwrap();
        table.add(b"k", b"v").unwrap();
        table.finish(&[1, 0, 0, 0]).unwrap()
    });
    // One pair, where it begins, and how many there are.
    let block = unhex("016b760000000001000000");
    // Seven bits of 512 for the key, each from nine bits of its hash.
    let mut filter = [0_u8; 64];
    for n in 0..7 {
        let bit = (xxh3_128(b"k") as u64 >> (9 * n)) as usize & 511;
        filter[bit / 8] |= 1 << (bit % 8);
    }
    // One section: number, pairs, first keys and their ends, last key, place and size of
    // the block, pairs before it, filter. Then the note.
    let directory = [
        &unhex("010901016b0101016b01001301000140")[..],
        &filter,
        &unhex("0401000000"),
    ]
    .concat();
    let mut last = [
        &b"CELLTBL1"[..],
        &unhex("1300000000000000"),
        &(directory.len() as u64).to_le_bytes(),
        &xxh3_128(&directory).to_le_bytes(),
        &[0; 16],
    ]
    .concat();
    last.extend(xxh3_64(&last).to_le_bytes());
    let check = xxh3_64_with_seed(&block, 0).to_le_bytes();
    let pinned = [&block[..], &check, &directory, &last].concat();
    assert_eq!(hex(&bytes), hex(&pinned), "{CHANGED}");
}

/// Every pair of every section of a file with one finished run.
#[test]
fn a_file_of_finished_runs_has_the_pairs_that_stores_have() {
    let mut rows = Vec::new();
    for (table, bytes) in [
        (Stat::TABLE, encode(&stat())),
        (Run::TABLE, encode(&run())),
        (Hist::TABLE, encode(&hist())),
        (FlowRun::TABLE, encode(&flow_run())),
    ] {
        Change {
            app: 1,
            table,
            put: true,
            bytes: &bytes,
        }
        .write(&mut rows);
    }
    let run = Taken {
        id: Id::new("r"),
        rows,
    };
    let mut row = None;
    let (file, _) = made(|file| {
        let written = write("x", FORMAT, vec![run], TableWriter::new(file)).unwrap();
        row = Some(written.row);
        written.file
    });
    let row = row.unwrap();
    assert!(!row.uuids);
    assert_eq!((row.created, row.history), ((50, 54), Some((53, 53))));
    let table = Table::open(file).unwrap();
    assert_eq!(table.note(), FORMAT.to_le_bytes());

    // Texts and calls stand in keys as hashes: 16 bytes for a text, 8 for a call or a
    // workflow. A time has its first bit turned round, so that early ones come first.
    let text = |text: &str| hex(&xxh3_128(text.as_bytes()).to_be_bytes());
    let (parent, worker) = (text("p"), text("w"));
    let flow = hex(&xxh3_64(b"f").to_be_bytes());
    let call = hex(&xxh3_64_with_seed(b"a", 4).to_be_bytes());
    let submitted = "8000000000000032";
    let entry = "80000000000000350000000000000006";
    // The number of the run, then in some lists the number of a shape and the row.
    let run = "00000000";
    let hist = "000000000d01017206070101016f680101017701010162016a01016e";
    let pinned = [
        (
            1,
            run.to_owned(),
            "030b150101720b7801010177020304017a7c056401010161\
             030a2d01017202040101610164660101017001010166030101016705010274700102747301\
             8080808080808080808001\
             030d1701017206070101016f680101017701010162016a01016e\
             03110a0101720801010170016c",
        ),
        // Its id: task, status, type.
        (2, "72".to_owned(), "00000000000000020b00000008"),
        // The lists.
        (3, format!("000000020b{submitted}72"), run),
        (4, format!("0000000000000003{submitted}72"), run),
        (5, format!("{flow}{submitted}72"), run),
        (6, format!("{parent}{submitted}72"), run),
        (7, format!("{worker}{submitted}72"), run),
        (8, format!("{entry}72"), hist),
        (
            9,
            "00000008800000000000003672".to_owned(),
            "00000000110101720801010170016c",
        ),
        (10, "800000000000003d72".to_owned(), run),
        (11, format!("{call}{submitted}72"), run),
        // What the file has something of, for its filter.
        (12, "0272".to_owned(), run),
        (12, "03000000020b".to_owned(), run),
        (12, "040000000000000003".to_owned(), run),
        (12, format!("05{flow}"), run),
        (12, format!("06{parent}"), run),
        (12, format!("07{worker}"), run),
        (12, "0900000008".to_owned(), run),
        (12, format!("0b{call}"), run),
        (12, format!("0d{worker}"), run),
        (13, format!("{worker}{entry}72"), hist),
    ];
    let mut now = Vec::new();
    for section in 0..=u8::MAX {
        for pair in table.range(section, &[], &[]) {
            let (key, value) = pair.unwrap();
            now.push((section, hex(&key), hex(&value)));
        }
    }
    let pinned = pinned.map(|(section, key, value)| (section, key, value.to_owned()));
    assert_eq!(now, pinned, "{CHANGED}");
}
