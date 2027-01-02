//! The bytes that stores have. Every row, frame, snapshot and file of finished runs
//! that was ever written has to be read again, so a change of these bytes is a new
//! format: the steps are at the top of rows/mod.rs.
//!
//! The examples were worked out from the rules of the encoding (postcard), not copied from
//! what the program wrote. Fields next to each other have values that differ, so that
//! two that changed places are seen.

mod files;

use std::sync::Arc;

use rustvello_core::store_story::Risk;
use rustvello_proto::identifiers::TaskLanguage;
use rustvello_proto::rate::RatePolicy;
use rustvello_proto::status::InvocationStatus;
use serde::Serialize;
use xxhash_rust::xxh3::{xxh3_128, xxh3_128_with_seed, xxh3_64, xxh3_64_with_seed};

use super::cold::{ColdFile, ColdGone};
use super::format::StoreFormat;
use super::made_up::NUMBERS;
use super::queue::{lang, Entry, InLine, LineKey, Prio, Rate, RateStarts, Shown};
use super::state::{AppInfo, JoinEnds, JoinHead, JoinPart, JoinPhase, JoinPlan};
use super::store::{
    from_hex, hex, mark, Answer, Caller, Canary, Codec, Digest, Hold, Intent, Stored, Suspect, Turn,
};
use super::story::{self, risk_no, About, Block, Keeper, Line, Role, Sample, Span, Stands, What};
use super::trigger::{self, Condition, Consumed, CronLast, Firing, Note, Trigger, Valid};
use super::work::{Parked, Place, Removed, Service, Wait, Worker};
use super::{
    table_of, AppName, ArgsId, Call, CallKey, Carry, Counters, Fault, Flow, FlowData, FlowRun,
    Hist, Name, NameKind, Outcome, Run, RunnerInfo, St, Stat, FORMAT,
};
use crate::body::{Body, There};
use crate::id::{Id, Sym};
use crate::row::{encode, read_row, row_hash, write_row, Row};
use crate::state::{Change, Changes};

const CHANGED: &str = "you changed the format: raise it, or keep the old reader (the steps are at \
                       the top of rows/mod.rs)";

/// The number that stands with an example, and what is not as it was.
type Pin = (u8, Option<String>);

/// A row in today's shape, its key, and its bytes.
fn pin<R: Row>(row: &R, key: &str, bytes: &str) -> Pin {
    pin_in(FORMAT, row, key, bytes)
}

/// The same in the shape for a store of an older format. An example whose shape is no
/// longer today's moves from [`pin`] to here, with its bytes as they are.
fn pin_in<R: Row>(format: u32, row: &R, key: &str, bytes: &str) -> Pin {
    let mut now = Vec::new();
    let (written, number) = write_row(row.clone(), format, &mut now).unwrap();
    let now = (hex(&encode(&row.key())), hex(&now));
    let read = read_row::<R>(number, &unhex(bytes));
    let same = (now.0.as_str(), now.1.as_str()) == (key, bytes)
        && written == *row
        && read.as_ref() == Ok(row);
    let other = format!(
        "{} (number {number})\n  was: key {key}, row {bytes}\n  now: key {}, row {}\n  the old \
         bytes are read as {read:?}",
        R::NAME,
        now.0,
        now.1
    );
    (number, (!same).then_some(other))
}

fn unhex(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes().chunks(2);
    bytes
        .map(|two| from_hex::<1>(std::str::from_utf8(two).unwrap()).unwrap()[0])
        .collect()
}

fn body(text: &str) -> Body {
    Body::Here(Arc::from(text.as_bytes()))
}

fn there() -> Body {
    Body::There(There {
        position: 300,
        offset: 5,
        length: 41,
        sum: 1 << 40,
    })
}

fn run() -> Run {
    Run {
        id: Id::new("r"),
        task: Sym(2),
        call: CallKey {
            task: Sym(4),
            args: ArgsId::Text("a".into()),
        },
        status: St(1),
        created: 50,
        updated: 51,
        parent: Some(Id::new("p")),
        flow: Some(Flow {
            id: Id::new("f"),
            kind: Sym(3),
            parent: Some(Id::new("g")),
            depth: 5,
        }),
        traceparent: Some("tp".into()),
        tracestate: Some("ts".into()),
        submission: Some(1_180_591_620_717_411_303_424),
    }
}

fn stat() -> Stat {
    Stat {
        id: Id::new("r"),
        status: St(11),
        since: 60,
        runner: Some(Id::new("w")),
        task: Sym(2),
        call: 3,
        retries: 4,
        purge_at: Some(61),
        held: 62,
        start: 5,
        created: 50,
        args: Some(Box::new(ArgsId::Text("a".into()))),
    }
}

fn hist() -> Hist {
    Hist {
        run: Id::new("r"),
        seq: 6,
        status: St(7),
        owner: Some(Id::new("o")),
        at: 52,
        writer: Some(Id::new("w")),
        registered_by: Some(Id::new("b")),
        seen: Some(53),
        note: Some("n".into()),
    }
}

fn flow_run() -> FlowRun {
    FlowRun {
        id: Id::new("r"),
        kind: Sym(8),
        parent: Some(Id::new("p")),
        depth: 1,
        started: 54,
    }
}

/// One of every row, and more where a field has several forms.
fn rows() -> Vec<Pin> {
    vec![
        pin(
            &AppName {
                no: 1,
                name: "app".into(),
            },
            "01",
            "0103617070",
        ),
        pin(&Counters { seq: 300, sym: 2 }, "", "ac0202"),
        pin(
            &Name {
                sym: Sym(3),
                kind: NameKind::Queue,
                text: "mail".into(),
            },
            "03",
            "0301046d61696c",
        ),
        pin(
            &run(),
            "010172",
            "010172020401016101646601010170010101660301010167050102747001027473018080808080808080808001",
        ),
        pin(
            &stat(),
            "010172",
            "0101720b7801010177020304017a7c056401010161",
        ),
        pin(
            &Stat {
                id: Id::new("00112233-4455-6677-8899-aabbccddeeff"),
                status: St(5),
                since: -60,
                runner: None,
                task: Sym(2),
                call: 3,
                retries: 4,
                purge_at: None,
                held: 62,
                start: 6,
                created: 50,
                args: Some(Box::new(ArgsId::Sha(Box::new([7; 32])))),
            },
            "0000112233445566778899aabbccddeeff",
            "0000112233445566778899aabbccddeeff057700020304007c066401000707070707070707070707070707070707070707070707070707070707070707",
        ),
        pin(
            &Call {
                key: CallKey {
                    task: Sym(2),
                    args: ArgsId::Sha(Box::new([9; 32])),
                },
                arguments: there(),
            },
            "02000909090909090909090909090909090909090909090909090909090909090909",
            "0200090909090909090909090909090909090909090909090909090909090909090901ac020529808080808020",
        ),
        pin(
            &hist(),
            "01017206",
            "01017206070101016f680101017701010162016a01016e",
        ),
        pin(
            &Outcome {
                run: Id::new("r"),
                result: body("b"),
            },
            "010172",
            "010172000162",
        ),
        pin(
            &Fault {
                run: Id::new("r"),
                error: body("b"),
            },
            "010172",
            "010172000162",
        ),
        pin(
            &Carry {
                run: Id::new("r"),
                carry: body("b"),
            },
            "010172",
            "010172000162",
        ),
        pin(&flow_run(), "010172", "0101720801010170016c"),
        pin(
            &FlowData {
                flow: Id::new("f"),
                name: "n".into(),
                value: body("b"),
            },
            "010166016e",
            "010166016e000162",
        ),
        pin(
            &RunnerInfo {
                id: Id::new("w"),
                parent: Some(Id::new("p")),
                json: "{}".into(),
            },
            "010177",
            "01017701010170027b7d",
        ),
        pin(
            &Entry {
                no: 9,
                run: Id::new("r"),
                task: Some(Sym(2)),
                lang: 1,
                queue: Sym(3),
                priority: Prio::new(1.5),
                delivered: 300,
                shown: Shown::Since(55),
                line: Some(Box::new(InLine {
                    rate: 4,
                    since: 56,
                    called: Some(57),
                })),
            },
            "09",
            "0901017201020103fffffffffffffff77fac02056e0104700172",
        ),
        pin(
            &Rate {
                at: LineKey {
                    task: "t".into(),
                    key: "k".into(),
                },
                no: 4,
                label: "l".into(),
                policy: RatePolicy::new("10/m".parse().unwrap(), Some(5)).unwrap(),
                next_at: 50,
                called: 2,
                waiting: 3,
            },
            "0174016b",
            "0174016b04016c0431302f6d05640203",
        ),
        pin(
            &RateStarts {
                at: LineKey {
                    task: "t".into(),
                    key: "k".into(),
                },
                window: 50,
                starts: 2,
                end: 51,
            },
            "0174016b64",
            "0174016b640266",
        ),
        pin(
            &Wait {
                on: Id::new("r"),
                waiter: Id::new("w"),
            },
            "010172010177",
            "010172010177",
        ),
        pin(
            &Place {
                run: Id::new("r"),
                task: Sym(2),
                pairs: vec![3, 1_180_591_620_717_411_303_424],
                at: 50,
                loose: true,
            },
            "010172",
            "01017202020380808080808080808080016401",
        ),
        pin(
            &Parked {
                run: Id::new("r"),
                task: Sym(2),
                key: "k".into(),
                at: 50,
                seq: 6,
                whole: 1_180_591_620_717_411_303_424,
                json: "{}".into(),
            },
            "010172",
            "01017202016b64068080808080808080808001027b7d",
        ),
        pin(
            &Worker {
                id: Id::new("w"),
                created: 50,
                seen: 51,
                beat: 52,
                runs_service: true,
                service_start: Some(53),
                service_end: Some(54),
            },
            "010177",
            "01017764666801016a016c",
        ),
        pin(
            &Service {
                no: 6,
                worker: Id::new("w"),
                start: 50,
                end: 51,
            },
            "06",
            "060101776466",
        ),
        pin(
            &Removed {
                no: 6,
                at: 50,
                run: Id::new("r"),
            },
            "06",
            "0664010172",
        ),
        pin(
            &ColdFile {
                no: 6,
                name: "n".into(),
                hash: [7; 16],
                size: 300,
                runs: 9,
                sealed: 8,
                closed: true,
                uuids: false,
                created: (50, 51),
                history: Some((52, 53)),
                purge_from: Some(54),
                lowest: Some(12),
                states: 5,
                counts: vec![(Sym(2), St(11), 4)],
                flows: vec![(Sym(3), 1)],
            },
            "06",
            "06016e07070707070707070707070707070707ac0209080100646601686a016c010c0501020b04010301",
        ),
        pin(
            &ColdGone {
                file: 6,
                piece: 1,
                state: [1, 0, 0, 0, 0, 0, 0, 300],
                control: [2; 8],
            },
            "0601",
            "060101000000000000ac020202020202020202",
        ),
        pin(
            &JoinHead {
                id: Id::new("j"),
                created: 50,
                phase: JoinPhase::Completed,
                ended: [5, 3].into(),
                left: 3,
                claimed: Some(51),
                failed: Some(Id::new("r")),
                cancelled: vec![Id::new("s")],
                since: 52,
            },
            "01016a",
            "01016a6402020503030166010101720101017368",
        ),
        pin(
            &JoinPlan {
                id: Id::new("j"),
                created: 50,
                members: vec![Id::new("r"), Id::new("s")],
                steps: vec![Id::new("u")],
                json: "{}".into(),
            },
            "01016a",
            "01016a640201017201017301010175027b7d",
        ),
        pin(
            &JoinPart {
                join: Id::new("j"),
                no: 2,
                created: 50,
                members: vec![Id::new("r")],
            },
            "01016a02",
            "01016a026401010172",
        ),
        pin(
            &JoinEnds {
                join: Id::new("j"),
                no: 2,
                ended: [5, 3].into(),
            },
            "01016a02",
            "01016a02020503",
        ),
        pin(
            &AppInfo {
                app: "a".into(),
                json: "{}".into(),
            },
            "0161",
            "0161027b7d",
        ),
        pin(
            &Condition {
                id: "c".into(),
                json: "{}".into(),
                tasks: vec![Sym(2)],
                code: Some("e".into()),
                cron: true,
            },
            "0163",
            "0163027b7d010201016501",
        ),
        pin(
            &Trigger {
                id: "t".into(),
                json: "{}".into(),
                task: Sym(2),
                conditions: vec!["c".into()],
            },
            "0174",
            "0174027b7d02010163",
        ),
        pin(
            &Valid {
                id: "v".into(),
                condition: "c".into(),
                context: body("b"),
            },
            "0176",
            "01760163000162",
        ),
        pin(
            &Consumed {
                mark: [7; 16],
                at: 50,
            },
            "07070707070707070707070707070707",
            "0707070707070707070707070707070764",
        ),
        pin(
            &Note {
                id: "n".into(),
                at: 50,
                json: body("b"),
            },
            "016e",
            "016e64000162",
        ),
        pin(
            &CronLast {
                condition: "c".into(),
                at: 50,
            },
            "0163",
            "016364",
        ),
        pin(
            &trigger::Event {
                id: Id::new("e"),
                code: Sym(2),
                at: 50,
                matched: true,
                triggered: false,
                emitter: Some(Id::new("w")),
                record: body("b"),
            },
            "010165",
            "0101650264010001010177000162",
        ),
        pin(
            &Firing {
                mark: [7; 16],
                claimed: true,
                at: 50,
                pending: false,
                started: Some(Id::new("r")),
                events: vec![Id::new("e")],
                sources: vec![Id::new("s")],
                record: Some(body("b")),
            },
            "07070707070707070707070707070707",
            "0707070707070707070707070707070701640001010172010101650101017301000162",
        ),
        pin(
            &Stored {
                digest: Digest::Sha(Box::new([7; 32])),
                size: 300,
                stored_size: 200,
                codec: Codec::Zstd,
                file: [8; 32],
                used: 50,
                holders: 2,
            },
            "000707070707070707070707070707070707070707070707070707070707070707",
            "000707070707070707070707070707070707070707070707070707070707070707ac02c8010108080808080808080808080808080808080808080808080808080808080808086402",
        ),
        pin(
            &Hold {
                holder: Id::new("r"),
                digest: Digest::Text("d".into()),
            },
            "010172010164",
            "010172010164",
        ),
        pin(
            &Intent {
                run: Id::new("r"),
                task: Sym(2),
                queue: Sym(3),
                priority: 1.5,
                due: Some(50),
                token: 51,
                at: 52,
            },
            "010172",
            "0101720203000000000000f83f01646668",
        ),
        pin(
            &Answer {
                client: 300,
                no: 2,
                answer: body("b"),
            },
            "ac0202",
            "ac0202000162",
        ),
        pin(
            &Caller {
                client: 300,
                open: 2,
                at: 50,
            },
            "ac02",
            "ac020264",
        ),
        pin(
            &Suspect {
                mark: [7; 16],
                call: "Submit".into(),
                app: Some("a".into()),
                failed: 2,
                alone: 3,
                why: "y".into(),
                at: 50,
            },
            "07070707070707070707070707070707",
            "07070707070707070707070707070707065375626d69740101610203017964",
        ),
        pin(
            &Turn {
                service: "cron".into(),
                runner: Id::new("w"),
                until: 50,
            },
            "0463726f6e",
            "0463726f6e01017764",
        ),
        pin(&Canary { at: 50 }, "", "64"),
        pin(&StoreFormat { no: 1, at: 50 }, "", "0164"),
        pin(
            &Keeper {
                no: 2,
                name: "n".into(),
                host: "h".into(),
                pid: 300,
                folder: "f".into(),
                life: 50,
                since: 51,
                seen: 52,
                quiet_until: 53,
            },
            "02",
            "02016e0168ac0201666466686a",
        ),
        pin(
            &story::Event {
                at: 50,
                teller: 2,
                no: 3,
                what: What::OneCopy,
                risk: 1,
                about: About::Other("k".into()),
                text: "t".into(),
                facts: [("a".into(), "b".into())].into(),
            },
            "640203",
            "6402030b0102016b01740101610162",
        ),
        pin(
            &Span {
                keeper: 2,
                from: 50,
                role: Role::Writer,
                stands: Stands::Memory,
                epoch: 300,
            },
            "0264",
            "02640101ac02",
        ),
        pin(
            &Block {
                from: 50,
                keeper: 2,
                lines: vec![Line {
                    text: "t".into(),
                    what_to_do: "w".into(),
                    risk: 1,
                }],
                samples: vec![Sample {
                    after: 20,
                    flush: Some(21),
                    worst_flush: Some(22),
                    flushes: 23,
                    calls: 24,
                    memory: 25,
                    budget: 26,
                    disk: 27,
                    disk_free: Some(28),
                    refuge: 29,
                    behind: 30,
                    waiting: 31,
                    machine_free: Some(32),
                    lines: [0].into(),
                }],
            },
            "6402",
            "64020101740177010114011501161718191a1b011c1d1e1f01200100",
        ),
    ]
}

#[test]
fn every_row_has_the_bytes_that_stores_have() {
    let rows = rows();
    let other: Vec<&str> = rows.iter().filter_map(|(_, is)| is.as_deref()).collect();
    assert!(other.is_empty(), "{CHANGED}\n{}", other.join("\n"));
    // Also those of the older shapes that this program still reads.
    let missing: Vec<u8> = (1..NUMBERS)
        .filter(|number| table_of(*number) != 0)
        .filter(|number| rows.iter().all(|(has, _)| has != number))
        .collect();
    assert!(
        missing.is_empty(),
        "add an example of the bytes of each new row to rows/pinned.rs: {missing:?}"
    );
}

/// The bytes of values, one after the other.
fn each<T: Serialize>(values: &[T]) -> String {
    let all: Vec<String> = values.iter().map(|value| hex(&encode(value))).collect();
    all.join(" ")
}

/// All values of an enum in their order, and their bytes. Does not compile when one is
/// missing: it would be unknown to the programs of today, so it needs a new format.
macro_rules! values {
    ($of:ident { $($value:ident $(($what:expr))?,)* } is $bytes:literal) => {{
        let _ = |value: &$of| match value {
            $($of::$value { .. } => (),)*
        };
        let now = each(&[$($of::$value $(($what))?,)*]);
        assert_eq!(now, $bytes, "{} in a row: {CHANGED}", stringify!($of));
    }};
}

#[test]
fn every_value_of_an_enum_has_the_number_that_stores_have() {
    values!(NameKind { Task, Queue, Word, } is "00 01 02");
    values!(Codec { None, Zstd, } is "00 01");
    values!(JoinPhase { Waiting, Claimed, Completed, Failed, Making, Leaving, } is
        "00 01 02 03 04 05");
    values!(Shown {
        Ready,
        From(50),
        Leased(51),
        Waiting,
        Elsewhere,
        Since(52),
    } is "00 0164 0266 03 04 0568");
    values!(About { Teller, Store, Other("k".into()), } is "00 01 02016b");
    values!(Role { Starting, Writer, Copy, Standby, Away, Stopped, } is "00 01 02 03 04 05");
    values!(Stands { Disk, Memory, CatchingUp, Nothing, } is "00 01 02 03");
    values!(What {
        KeeperStarted,
        KeeperStopped,
        KeeperListed,
        KeeperUnlisted,
        WriterChanged,
        OnMemory,
        DiskBack,
        Reconciled,
        MemoryLost,
        RefereeAway,
        RefereeBack,
        OneCopy,
        CopiesBack,
        SubmitsSlowed,
        SubmitsNormal,
        StoreFull,
        SnapshotMade,
        Damage,
        Care,
        Other,
    } is "00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f 10 11 12 13");
    // In the rows above: Id, ArgsId, Digest and Body, each with both of its values.

    let statuses = [
        InvocationStatus::Registered,
        InvocationStatus::ConcurrencyControlled,
        InvocationStatus::ConcurrencyControlledFinal,
        InvocationStatus::Rerouted,
        InvocationStatus::Pending,
        InvocationStatus::PendingRecovery,
        InvocationStatus::Running,
        InvocationStatus::RunningRecovery,
        InvocationStatus::Paused,
        InvocationStatus::Killed,
        InvocationStatus::Success,
        InvocationStatus::Failed,
        InvocationStatus::Retry,
        InvocationStatus::Cancelled,
    ];
    let numbers: Vec<u8> = statuses.iter().map(|status| St::from(*status).0).collect();
    assert_eq!(numbers, (1..=14).collect::<Vec<u8>>(), "{CHANGED}");
    let risks = [Risk::None, Risk::Watch, Risk::High].map(risk_no);
    assert_eq!(risks, [0, 1, 2], "{CHANGED}");
    let languages = [TaskLanguage::Rust, TaskLanguage::Python].map(lang);
    assert_eq!(languages, [0, 1], "{CHANGED}");
}

#[test]
fn a_change_has_the_bytes_that_frames_have() {
    let mut bytes = Vec::new();
    for (app, table, put, row) in [
        (0, 57, true, &[0x64][..]),
        (200, 11, false, &[1, 1, 0x72][..]),
    ] {
        Change {
            app,
            table,
            put,
            bytes: row,
        }
        .write(&mut bytes);
    }
    assert_eq!(hex(&bytes), "0139016490030b03010172", "{CHANGED}");
    let read: Vec<_> = Changes(&bytes).map(|change| change.unwrap().app).collect();
    assert_eq!(read, [0, 200]);
}

/// Hashes stand in rows, in keys of files and in the head of every frame.
#[test]
fn hashes_are_the_ones_that_stores_have() {
    assert_eq!(xxh3_64(b""), 0x2d06_8005_38d3_94c2);
    assert_eq!(xxh3_128(b""), 0x99aa_06d3_0147_98d8_6001_c324_468d_497f);
    let of_row = row_hash(1, 11, b"a row");
    assert_eq!(of_row, xxh3_128_with_seed(b"a row", 0x010b), "{CHANGED}");
    assert_eq!(mark("a"), xxh3_128(b"a").to_be_bytes(), "{CHANGED}");
    let call = |args| CallKey { task: Sym(4), args }.short();
    let (text, sha) = (ArgsId::Text("a".into()), ArgsId::Sha(Box::new([7; 32])));
    assert_eq!(call(text), xxh3_64_with_seed(b"a", 4), "{CHANGED}");
    assert_eq!(call(sha), xxh3_64_with_seed(&[7; 32], 4), "{CHANGED}");
}
