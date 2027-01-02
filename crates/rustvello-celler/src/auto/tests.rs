use super::home::{LOG_KEPT, LOG_MOST};
use super::*;

fn names(join: &[&str]) -> Vec<String> {
    join.iter().map(|&name| name.to_owned()).collect()
}

#[test]
fn an_address_names_a_folder_and_the_machines() {
    for (url, folder, join) in [
        ("auto:", USUAL_FOLDER, &[][..]),
        ("auto:./tasks", "./tasks", &[]),
        ("auto:///srv/tasks", "/srv/tasks", &[]),
        (
            "auto:/srv/t?join=a,b:1, c:2",
            "/srv/t",
            &["a:7717", "b:1", "c:2"],
        ),
        ("auto:t?join=[::1]:5,[::2]", "t", &["[::1]:5", "[::2]:7717"]),
    ] {
        let address = parse(url).unwrap();
        assert_eq!(address.folder, Path::new(folder), "{url}");
        assert_eq!(address.join, names(join), "{url}");
    }
    for url in [
        "auto:t?joins=a",
        "auto:t?join=",
        "auto:t?join=a:x",
        "auto:t?join=a:0",
        "auto:t?join=a,a:7717",
        "auto:t?join=secret@a:1",
    ] {
        parse(url).unwrap_err();
    }
}

#[test]
fn a_short_name_and_a_long_one_are_the_same_machine() {
    assert!(same_host("keeper-1", "keeper-1.example.org"));
    assert!(same_host("Keeper-1.example.org", "keeper-1"));
    assert!(!same_host("keeper-1.example.org", "keeper-1.example.com"));
    assert!(!same_host("keeper-1", "keeper-10"));
    assert!(!same_host("10.0.0.1", "10"));
    assert!(!same_host("", ""));
}

#[tokio::test]
async fn the_setting_wins_and_two_names_of_one_machine_need_it() {
    // Addresses for documentation: no machine has them.
    let join = names(&["192.0.2.1:7717", "127.0.0.1:7717", "192.0.2.3:7717"]);
    let own = own_name(&join, None).await.unwrap();
    assert_eq!(own.as_deref(), Some("127.0.0.1:7717"));
    let own = own_name(&join, Some("192.0.2.3")).await.unwrap();
    assert_eq!(own.as_deref(), Some("192.0.2.3:7717"));
    assert_eq!(own_name(&join, Some("web-1")).await.unwrap(), None);
    assert_eq!(own_name(&join[..1], None).await.unwrap(), None);

    let join = names(&["127.0.0.1:7717", "127.0.0.1:7718"]);
    let error = own_name(&join, None).await.unwrap_err();
    assert!(error.to_string().contains("auto_name"), "{error}");
    let own = own_name(&join, Some("127.0.0.1:7718")).await.unwrap();
    assert_eq!(own.as_deref(), Some("127.0.0.1:7718"));
}

#[test]
fn settings_side_by_side_go_to_their_places() {
    let json = r#"{"memory_bytes": 7, "deadline_ms": 8, "linger_seconds": 9, "auto_name": "a"}"#;
    let options = options(json).unwrap();
    assert_eq!(options.store.memory_bytes, 7);
    assert_eq!(options.client.deadline_ms, 8);
    assert_eq!(options.auto.linger_seconds, 9);
    assert_eq!(options.auto.name.as_deref(), Some("a"));
    let error = super::options(r#"{"memory_byte": 1}"#).unwrap_err();
    assert!(error.to_string().contains("memory_byte"), "{error}");
}

#[tokio::test]
async fn a_machine_of_several_gets_a_seat_and_never_goes_without_a_secret() {
    let dir = tempfile::TempDir::new().unwrap();
    let url = format!("auto:{}?join=a:1,b:2,c:3", dir.path().display());
    let auto = AutoSettings {
        name: Some("b".into()),
        ..AutoSettings::default()
    };
    let options = OpenOptions {
        secret: Some("open sesame".into()),
        auto,
        ..OpenOptions::default()
    };
    let settings = keeper_settings(&url, options.clone()).await.unwrap();
    assert_eq!(settings.listen, "0.0.0.0:2");
    assert_eq!(settings.address.as_deref(), Some("b:2"));
    assert_eq!(settings.referee, "peers:a:1,b:2,c:3");
    assert_eq!(settings.floor, 2);
    let text = toml::to_string(&settings).unwrap();
    assert!(!text.contains("sesame"), "the secret is on the disk");
    assert_eq!(toml::from_str::<KeeperSettings>(&text).unwrap(), settings);

    let options = OpenOptions {
        secret: Some(" ".into()),
        ..options
    };
    if std::env::var_os(SECRET).is_none() {
        let error = keeper_settings(&url, options).await.unwrap_err();
        assert!(error.to_string().contains(SECRET), "{error}");
    }
}

#[test]
fn a_copy_of_the_folder_does_not_find_the_keeper_of_the_first_one() {
    let dir = tempfile::TempDir::new().unwrap();
    let (first, copy) = (dir.path().join("first"), dir.path().join("copy"));
    let homes = [&first, &copy].map(|folder| Home::make(folder).unwrap());
    let path = homes[0].announce();
    let keeper = Announced::new(path.clone(), "0.0.0.0:5", &first).unwrap();
    assert_eq!(announced(&first).unwrap().address, "127.0.0.1:5");
    std::fs::copy(&path, homes[1].announce()).unwrap();
    assert_eq!(announced(&copy), None);
    drop(keeper);
    assert!(!path.exists());
}

/// A program of the version `text`, which knows the same stores as this one.
fn build(text: &str) -> Build {
    Build::parse(&format!("{text}/{}", crate::rows::FORMAT)).unwrap()
}

#[test]
fn versions_are_compared_as_numbers_and_then_by_the_form_of_the_store() {
    let own = Build::own();
    assert_eq!(Build::parse(&own.to_string()), Some(own.clone()));
    assert!(build("0.9.9").is_older_than(&build("0.10.0")));
    assert!(!build("0.10.0").is_older_than(&build("0.9.9")));
    assert!(!build("1.2.3").is_older_than(&build("1.2.3-beta")));
    let next_form = Build {
        format: own.format + 1,
        ..own.clone()
    };
    assert!(own.is_older_than(&next_form));
    assert!(!own.is_older_than(&own));
    for wrong in ["", "1.2.3", "1.2.3/x"] {
        assert_eq!(Build::parse(wrong), None, "{wrong}");
    }
}

#[test]
fn only_a_keeper_that_an_older_program_started_gives_way() {
    let (old, own, new) = (build("0.0.1"), Build::own(), build("99999.0.0"));
    for (runs, started_by, gives_way) in [
        (&old, Some(&old), true),
        // The program that it is told to use is an old one: the next is no better.
        (&old, Some(&own), false),
        // A person started it, or a service.
        (&old, None, false),
        (&own, Some(&own), false),
        (&own, Some(&old), false),
        // Never back to an old one.
        (&new, Some(&new), false),
        (&new, Some(&old), false),
    ] {
        let there = Announce {
            address: "127.0.0.1:5".into(),
            pid: 1,
            folder: "/srv/tasks".into(),
            build: runs.clone(),
            started_by: started_by.cloned(),
        };
        assert_eq!(there.gives_way(), gives_way, "{there:?}");
    }
    // Programs of other versions read it. A new field needs a default, and no other one
    // may change.
    let there = Announce {
        address: "127.0.0.1:5".into(),
        pid: 1,
        folder: "/srv/tasks".into(),
        build: old.clone(),
        started_by: None,
    };
    let text = format!(
        r#"{{"address":"127.0.0.1:5","pid":1,"folder":"/srv/tasks","build":{{"version":"{}","format":{}}},"started_by":null}}"#,
        old.version, old.format
    );
    assert_eq!(serde_json::to_string(&there).unwrap(), text);
    assert_eq!(serde_json::from_str::<Announce>(&text).unwrap(), there);
    // What a keeper wrote that did not say its version yet.
    let text = r#"{"address": "127.0.0.1:5", "pid": 1, "folder": "/srv/tasks"}"#;
    let there: Announce = serde_json::from_str(text).unwrap();
    assert!(!there.gives_way());
}

#[test]
fn the_file_for_a_keeper_has_only_what_is_not_as_usual() {
    let usual = KeeperSettings::default();
    assert_eq!(unusual(&usual).unwrap(), "");
    let mut settings = usual.clone();
    settings.linger_seconds = Some(5);
    settings.store.memory_bytes += 1;
    settings.store.nightly_hour = Some(24);
    let text = unusual(&settings).unwrap();
    assert_eq!(text.matches(" = ").count(), 3, "{text}");
    assert_eq!(toml::from_str::<KeeperSettings>(&text).unwrap(), settings);
}

#[test]
fn a_long_output_keeps_its_end() {
    let dir = tempfile::TempDir::new().unwrap();
    let log = dir.path().join("keeper.log");
    let mut text = vec![b'-'; usize::try_from(LOG_MOST).unwrap()];
    std::fs::write(&log, &text).unwrap();
    cut(&log).unwrap();
    assert_eq!(std::fs::metadata(&log).unwrap().len(), LOG_MOST);
    text.extend(b"the end");
    std::fs::write(&log, &text).unwrap();
    cut(&log).unwrap();
    let kept = std::fs::read(&log).unwrap();
    assert_eq!(kept.len() as u64, LOG_KEPT);
    assert!(kept.ends_with(b"the end"));
}
