//! What somebody on the way sees of a connection, and what they can do to it.

use std::sync::Mutex;

use tokio::io::{BufReader, BufWriter};
use tokio_util::sync::CancellationToken;

use super::crowd::{refused, with_secret};
use super::*;
use crate::net::conn::NoConn;
use crate::net::secret::nonce;
use crate::net::stream::{accept, begin, Ends, Incoming, Outgoing};
use crate::net::wire::{
    read, send, Challenge, Hello, Proof, Ready, Talk, Welcome, GREETS, LARGEST, PIECE,
};

const SOON: Duration = Duration::from_secs(8);
const TALK: Talk = Talk {
    protocol: 1,
    most: LARGEST,
};

/// Somebody between the two sides: keeps a copy of all that passes, and can cut the line.
struct Tap {
    address: String,
    seen: Arc<Mutex<Vec<u8>>>,
    cut: CancellationToken,
}

impl Tap {
    /// `opens`: it ends the TLS of both sides, and so it sees the messages themselves.
    async fn to(keeper: &str, opens: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tap = Self {
            address: listener.local_addr().unwrap().to_string(),
            seen: Arc::default(),
            cut: CancellationToken::new(),
        };
        let (seen, cut) = (Arc::clone(&tap.seen), tap.cut.clone());
        let keeper = keeper.to_owned();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let keeper = TcpStream::connect(&keeper).await.unwrap();
                let (client, keeper) = if opens {
                    let any = Secret::new("not the one of the store");
                    let client = accept(client).await.unwrap();
                    (client, begin(keeper, &any).await.unwrap())
                } else {
                    (Ends::clear(client), Ends::clear(keeper))
                };
                for (from, to) in [(client.from, keeper.to), (keeper.from, client.to)] {
                    tokio::spawn(pass_on(from, to, Arc::clone(&seen), cut.clone()));
                }
            }
        });
        tap
    }

    fn has_seen(&self, text: &str) -> bool {
        holds(&self.seen.lock().unwrap(), text)
    }
}

async fn pass_on(
    mut from: Incoming,
    mut to: Outgoing,
    seen: Arc<Mutex<Vec<u8>>>,
    cut: CancellationToken,
) {
    let mut bytes = vec![0; 64 << 10];
    loop {
        let n = tokio::select! {
            n = from.read(&mut bytes) => n.unwrap_or(0),
            () = cut.cancelled() => return,
        };
        if n == 0 {
            return;
        }
        seen.lock().unwrap().extend_from_slice(&bytes[..n]);
        if to.write_all(&bytes[..n]).await.is_err() || to.flush().await.is_err() {
            return;
        }
    }
}

fn holds(bytes: &[u8], text: &str) -> bool {
    let mut parts = bytes.windows(text.len());
    parts.any(|part| part == text.as_bytes())
}

async fn connect(address: &str, secret: &str) -> Result<Arc<Conn>, NoConn> {
    Conn::open(address, &Secret::new(secret), Who::Client, SOON, SOON).await
}

/// An error: why this side does not get in, however often it tries.
async fn comes_in(address: &str, secret: &str) -> Result<(), String> {
    match connect(address, secret).await {
        Ok(_) => Ok(()),
        Err(NoConn::Never(why)) => Err(why),
        Err(why) => panic!("it would try again: {why:?}"),
    }
}

/// Both ends of one connection, encrypted.
async fn pair() -> (Ends, Ends) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let client = async {
        let stream = TcpStream::connect(address).await.unwrap();
        begin(stream, &Secret::new(SECRET)).await.unwrap()
    };
    let keeper = async {
        let (stream, _) = listener.accept().await.unwrap();
        accept(stream).await.unwrap()
    };
    tokio::join!(client, keeper)
}

#[tokio::test]
async fn whoever_has_another_secret_or_none_hears_so_and_does_not_try_again() {
    let none = "this store has a secret, and you gave none";
    let other = "the secret is not the one of this store";
    let before = refused("secret");
    for (keeper, client, why) in [
        ("", "", None),
        (SECRET, SECRET, None),
        (SECRET, "", Some(none)),
        (SECRET, "another one", Some(other)),
        ("", SECRET, Some(other)),
    ] {
        let crowded = with_secret(keeper, 8).await;
        match (comes_in(&crowded.address, client).await, why) {
            (Ok(()), None) => {}
            (Err(said), Some(why)) => assert!(said.contains(why), "{said}"),
            (said, why) => panic!("{keeper:?} and {client:?}: {said:?}, not {why:?}"),
        }
    }
    assert!(refused("secret") >= before + 3);
}

#[tokio::test]
async fn arguments_and_answers_are_not_to_be_read_on_the_way() {
    let (argument, name) = ("card number 4711 0815", "CallThatNoKeeperKnows");
    for (secret, is_seen) in [("", true), (SECRET, false)] {
        let crowded = with_secret(secret, 8).await;
        let tap = Tap::to(&crowded.address, false).await;
        let conn = connect(&tap.address, secret).await.unwrap();
        let question = |no| Ask::Call {
            no,
            app: Some("app".into()),
            name: name.into(),
            request: None,
            copy: false,
            left_ms: 5_000,
        };
        let body = Bytes::from_static(argument.as_bytes());
        let mut question = conn.ask(question, body).await.unwrap();
        let (tell, answer) = question.next().await.unwrap();
        // The answer says which call it does not know.
        assert!(matches!(tell, Tell::Failed { .. }), "{tell:?}");
        assert!(holds(&answer, name), "{answer:?}");
        for text in [argument, name] {
            assert_eq!(tap.has_seen(text), is_seen, "{text:?}, secret {secret:?}");
        }
    }
}

/// Fails if the proofs do not cover the TLS session: then somebody in the middle only has
/// to pass the greeting on to read and change all that follows.
#[tokio::test]
async fn whoever_ends_tls_in_the_middle_gets_no_further_than_the_greeting() {
    let crowded = with_secret(SECRET, 8).await;
    let tap = Tap::to(&crowded.address, true).await;
    let why = "the secret is not the one of this store";
    let said = comes_in(&tap.address, SECRET).await.unwrap_err();
    assert!(said.contains(why), "{said}");
    assert!(tap.has_seen(why), "it was not in the middle");
    comes_in(&crowded.address, SECRET).await.unwrap();
}

#[tokio::test]
async fn a_keeper_that_does_not_know_the_secret_is_not_believed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let keeper = async {
        let (stream, _) = listener.accept().await.unwrap();
        let Ends {
            mut from, mut to, ..
        } = accept(stream).await.unwrap();
        let hello = read::<Hello>(&mut from, GREETS, SOON).await.unwrap();
        assert!(hello.is_some());
        let go = Challenge::Go {
            protocol: 1,
            nonce: nonce(),
        };
        send(&mut to, &go).await.unwrap();
        let proof = read::<Proof>(&mut from, GREETS, SOON).await.unwrap();
        let (Proof(proof), _) = proof.unwrap();
        // The best that it can do: say what it heard.
        let ready = Welcome::Ready {
            proof,
            store: Some([1; 16]),
            keeper: [2; 16],
        };
        send(&mut to, &ready).await.unwrap();
        (from, to)
    };
    let (_open, said) = tokio::join!(keeper, comes_in(&address, SECRET));
    let said = said.unwrap_err();
    assert!(
        said.contains("it does not know the secret itself"),
        "{said}"
    );
}

#[tokio::test]
async fn small_and_large_messages_arrive_whole() {
    let (client, keeper) = pair().await;
    assert_eq!(client.bound, keeper.bound);
    assert_ne!(client.bound, pair().await.0.bound, "each has its own");

    let all: Vec<u8> = (0..=250).collect();
    let all = Bytes::from(all.repeat(80_000));
    let sizes = [0, 1, PIECE, 3, all.len(), 2];
    let mut to = BufWriter::new(client.to);
    let mut from = BufReader::new(keeper.from);
    let writes = async {
        for size in sizes {
            let ask = Ask::Piece {
                no: size as u64,
                last: false,
            };
            let ready = Ready::new(&ask, all.slice(..size), TALK).unwrap();
            ready.write(&mut to, SOON).await.unwrap();
        }
        to.flush().await.unwrap();
    };
    let reads = async {
        for size in sizes {
            let next = read::<Ask>(&mut from, TALK, SOON).await.unwrap();
            let (ask, body) = next.unwrap();
            assert!(
                matches!(ask, Ask::Piece { no, .. } if no == size as u64),
                "{ask:?}"
            );
            assert!(body == all.slice(..size), "{size} bytes");
        }
    };
    tokio::join!(writes, reads);

    to.into_inner().shutdown().await.unwrap();
    let end = read::<Ask>(&mut from, TALK, SOON).await.unwrap();
    assert!(end.is_none(), "{end:?}");
}

/// Fails if somebody on the way can shorten a message.
#[tokio::test]
async fn a_message_that_is_cut_is_an_error() {
    let (client, keeper) = pair().await;
    let Ends { from, mut to, .. } = client;
    let mut bytes = Vec::new();
    let ready = Ready::new(&Ask::Ping, Bytes::from_static(b"and more"), TALK).unwrap();
    ready.write(&mut bytes, SOON).await.unwrap();
    to.write_all(&bytes[..bytes.len() - 1]).await.unwrap();
    to.flush().await.unwrap();
    drop((from, to));
    let mut from = keeper.from;
    let cut = read::<Ask>(&mut from, TALK, SOON).await;
    assert!(cut.is_err(), "{cut:?}");
}

/// A keeper that is killed says no goodbye. Fails if its clients wait for it, or take it
/// for something else.
#[tokio::test]
async fn a_keeper_that_is_cut_off_is_gone_like_one_that_ends() {
    for is_cut in [false, true] {
        let crowded = with_secret(SECRET, 8).await;
        let tap = Tap::to(&crowded.address, false).await;
        let conn = connect(&tap.address, SECRET).await.unwrap();
        assert!(!conn.is_gone());
        let began = Instant::now();
        if is_cut {
            tap.cut.cancel();
        } else {
            drop(crowded);
        }
        while !conn.is_gone() {
            // Much less than the silence after which it is given up.
            assert!(began.elapsed() < Duration::from_secs(4), "cut: {is_cut}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(conn.why_gone(), "the other side ended it", "cut: {is_cut}");
    }
}

#[tokio::test]
async fn whoever_does_not_greet_to_the_end_has_to_go() {
    let crowded = with_secret(SECRET, 8).await;
    // Nothing; one byte that may be TLS; the beginning of a greeting of 512 bytes.
    let half = [0x16, 3, 1, 2, 0, 1, 0, 1, 252];
    for said in [&half[..0], &half[..1], &half[..]] {
        let mut stream = TcpStream::connect(&crowded.address).await.unwrap();
        stream.write_all(said).await.unwrap();
        // Until the keeper has it: its time begins then.
        tokio::time::sleep(Duration::from_millis(100)).await;
        pass(Duration::from_secs(9)).await;
        let mut byte = [0];
        let early = tokio::time::timeout(Duration::from_millis(50), stream.read(&mut byte)).await;
        assert!(early.is_err(), "{said:?}: {early:?}");
        pass(Duration::from_secs(9)).await;
        let end = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte)).await;
        let end = end.expect("it may stay for ever");
        assert!(matches!(end, Ok(0) | Err(_)), "{said:?}: {end:?}");
    }
    comes_in(&crowded.address, SECRET).await.unwrap();
}
