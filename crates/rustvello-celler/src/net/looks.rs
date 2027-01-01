//! What all keepers of a store say of themselves. Each is asked directly and all at the
//! same time: it also works without a writer.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;

use rustvello_core::error::RustvelloError;
use tokio::task::JoinSet;
use tokio::time::Instant;

use super::{one_status, Secret};
use crate::keeper::status::{KeeperRole, KeeperStatus, Line};

/// A place where a keeper may listen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Place {
    pub address: String,
    /// The name that the user gave, when it stands for this address and for others.
    pub name: Option<String>,
}

impl From<String> for Place {
    fn from(address: String) -> Self {
        Self {
            address,
            name: None,
        }
    }
}

impl Place {
    fn is_v4(&self) -> Option<bool> {
        let at: SocketAddr = self.address.parse().ok()?;
        Some(at.is_ipv4())
    }
}

type Refused = (Place, RustvelloError);

/// The keepers at `open`, and those that they name. Each has the time `each`, and all
/// together `all`. One that was not reached is in the list as away. Beside it: why the
/// first of these was not reached.
pub(crate) async fn all_statuses(
    mut open: Vec<Place>,
    secret: &Secret,
    each: Duration,
    all: Duration,
) -> (Vec<KeeperStatus>, Option<RustvelloError>) {
    let until = Instant::now() + all;
    let mut asked = BTreeSet::new();
    let mut found: Vec<KeeperStatus> = Vec::new();
    let (mut answered, mut refused) = (Vec::new(), Vec::new());
    // They name each other: the second round has at most those that no url names.
    while !open.is_empty() {
        let mut looks = JoinSet::new();
        let at_most = each.min(until.saturating_duration_since(Instant::now()));
        for place in open.drain(..) {
            if asked.insert(place.address.clone()) {
                let secret = secret.clone();
                looks.spawn(async move {
                    let status = one_status(&place.address, &secret, at_most).await;
                    (place, status)
                });
            }
        }
        while let Some(look) = looks.join_next().await {
            match look {
                Ok((place, Ok(status))) => {
                    answered.push(place);
                    if !is_known(&found, &status) {
                        found.push(status);
                    }
                }
                Ok((place, Err(error))) => refused.push((place, error)),
                Err(_) => {}
            }
        }
        open = named(&found, &asked);
    }
    // A keeper that says no tells more than an address where nobody is.
    refused.sort_by_key(|(place, error)| {
        let is_away = matches!(error, RustvelloError::Infrastructure { .. });
        (is_away, place.address.clone())
    });
    found.extend(away(&refused, &answered, &found));
    found.sort_by(|a, b| a.address.cmp(&b.address));
    (found, refused.into_iter().next().map(|(_, error)| error))
}

/// One keeper can have several addresses. One that just starts may not know its id.
fn is_known(found: &[KeeperStatus], status: &KeeperStatus) -> bool {
    found.iter().any(|known| match status.id.as_str() {
        "" => known.address == status.address,
        id => known.id == id,
    })
}

/// Those that the keepers name and that nobody has asked. The address that a keeper gives
/// itself is not asked when it has answered at another one: there may be no way to it
/// from here.
fn named(found: &[KeeperStatus], asked: &BTreeSet<String>) -> Vec<Place> {
    let places = found.iter().flat_map(|status| {
        let places = status.places.iter();
        let others = places.filter(|place| !found.iter().any(|known| known.id == place.id));
        others.map(|place| &place.address).chain(&status.writer)
    });
    places
        .filter(|at| !asked.contains(*at) && !found.iter().any(|known| known.address == **at))
        .map(|at| Place::from(at.clone()))
        .collect()
}

/// The keepers among the addresses that did not answer.
fn away(refused: &[Refused], answered: &[Place], found: &[KeeperStatus]) -> Vec<KeeperStatus> {
    let mut all: Vec<KeeperStatus> = Vec::new();
    for (place, error) in refused {
        let mut address = &place.address;
        if let Some(name) = &place.name {
            let mut same = answered.iter().filter(|other| other.name == place.name);
            if same.clone().next().is_none() {
                // One line for the name says it.
                address = name;
            } else if !same.any(|other| other.is_v4() == place.is_v4()) {
                // The name has an IPv4 and an IPv6 address, and its keepers listen at
                // the other kind.
                continue;
            }
        }
        let mut known = found.iter().chain(&all);
        if !known.any(|known| known.address == *address) {
            all.push(not_reached(address, error));
        }
    }
    all
}

fn not_reached(address: &str, error: &RustvelloError) -> KeeperStatus {
    let why = match error {
        RustvelloError::Infrastructure { message, .. }
        | RustvelloError::Configuration { message } => message.clone(),
        other => other.to_string(),
    };
    KeeperStatus {
        address: address.to_owned(),
        role: KeeperRole::Away,
        lines: vec![Line::NotReached { why }],
        ..KeeperStatus::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keeper::PlaceStatus;

    fn place(address: &str, name: Option<&str>) -> Place {
        Place {
            address: address.to_owned(),
            name: name.map(str::to_owned),
        }
    }

    fn keeper(id: &str, address: &str, others: &[(&str, &str)]) -> KeeperStatus {
        let places = others.iter().map(|(id, address)| PlaceStatus {
            id: (*id).to_owned(),
            address: (*address).to_owned(),
            ..PlaceStatus::default()
        });
        KeeperStatus {
            id: id.to_owned(),
            address: address.to_owned(),
            places: places.collect(),
            ..KeeperStatus::default()
        }
    }

    fn refusals(places: &[Place]) -> Vec<Refused> {
        let why = || RustvelloError::connection_err("nobody listens");
        places.iter().map(|at| (at.clone(), why())).collect()
    }

    fn addresses(all: &[KeeperStatus]) -> Vec<&str> {
        all.iter().map(|status| status.address.as_str()).collect()
    }

    /// Fails if the page of a healthy store shows a keeper that is away for each
    /// address of the other kind.
    #[test]
    fn the_second_address_of_a_name_is_no_lost_keeper() {
        let (a, b) = (Some("a.test:7717"), Some("b.test:7717"));
        let answered = [place("[2001:db8::1]:7717", a)];
        let found = [keeper("1", "a.test:7717", &[])];
        let other = refusals(&[place("192.0.2.1:7717", a)]);
        assert!(away(&other, &answered, &found).is_empty());

        // Nobody answers for this name: one line, not two.
        let gone = refusals(&[place("192.0.2.2:7717", b), place("[2001:db8::2]:7717", b)]);
        let gone = away(&gone, &answered, &found);
        assert_eq!(addresses(&gone), ["b.test:7717"]);
        assert_eq!(gone[0].role, KeeperRole::Away);
        assert_eq!(gone[0].lines[0].to_string(), "NOT REACHED: nobody listens");

        // One name for three keepers: each that is lost is seen.
        let answered = [place("192.0.2.1:7717", a), place("192.0.2.2:7717", a)];
        let lost = refusals(&[place("192.0.2.3:7717", a), place("[2001:db8::3]:7717", a)]);
        let lost = away(&lost, &answered, &found);
        assert_eq!(addresses(&lost), ["192.0.2.3:7717"]);
    }

    /// Fails if somebody who reaches the keepers through a tunnel sees each of them twice:
    /// well at the end of the tunnel, and away at the address that it gives itself.
    #[test]
    fn a_keeper_that_answered_is_not_asked_at_its_own_address_again() {
        let (one, two) = (("1", "one.inside:7717"), ("2", "two.inside:7717"));
        let mut first = keeper(one.0, one.1, &[one, two]);
        first.writer = Some(one.1.to_owned());
        let asked = BTreeSet::from(["127.0.0.1:1".to_owned()]);
        let open = named(&[first.clone()], &asked);
        assert_eq!(open, [place(two.1, None)], "the other one is not known yet");
        let both = [first, keeper(two.0, two.1, &[one, two])];
        assert!(named(&both, &asked).is_empty());
        let late = refusals(&[place(two.1, None)]);
        assert!(away(&late, &[], &both).is_empty());
    }

    #[test]
    fn keepers_that_only_start_are_told_apart_by_their_address() {
        let found = [keeper("", "a:1", &[])];
        assert!(is_known(&found, &keeper("", "a:1", &[])));
        assert!(!is_known(&found, &keeper("", "b:1", &[])));
        assert!(!is_known(&found, &keeper("1", "a:1", &[])));
    }
}
