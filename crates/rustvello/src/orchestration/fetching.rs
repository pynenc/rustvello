//! One question to the queue for all slots of this process that look for a run now.
//!
//! If each slot asks a database on its own, fifty processes with eight slots are four
//! hundred workers that fight for the first entries of one queue, each with a commit for
//! one run. So the slots stand in line, and one task asks for as many runs as slots stand
//! there when its question leaves. Who comes while it is on its way is in the next one:
//! the busier the store, the more slots share a question, and none waits for others to
//! come. No run is fetched before a slot is free for it.
//!
//! The question does not belong to a slot, because a slot can be dropped at any moment: its
//! runner stops. What it was to get goes to the next one in line, or back to the queue, and
//! not to nobody until the lease is over.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rustvello_core::broker::{Broker, Delivery};
use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_proto::config::{AppConfig, QueueSelectionStrategy};
use rustvello_proto::identifiers::TaskLanguage;
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::time::timeout;

use super::dispatch::{in_order, served_queues};

/// A question that takes longer does not keep the slots that come after it waiting: one
/// connection may be dead while the others work.
const PATIENCE: Duration = Duration::from_secs(2);

type Answer = RustvelloResult<Option<Delivery>>;
type Line = VecDeque<oneshot::Sender<Answer>>;

/// What the slots of one line have in common, so that one answer is for any of them.
#[derive(Clone, PartialEq, Eq)]
struct Wants {
    language: TaskLanguage,
    /// As they are configured. Each question puts them in its own order.
    queues: Vec<String>,
    strategy: QueueSelectionStrategy,
}

/// The lines of this process: one, unless its slots want different work.
#[derive(Default)]
pub(super) struct Fetcher {
    /// A line is here as long as an [`Asker`] asks for it.
    lines: Mutex<Vec<(Wants, Line)>>,
}

impl Fetcher {
    fn lock(&self) -> MutexGuard<'_, Vec<(Wants, Line)>> {
        self.lines.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next run for one slot, or `None` when there is nothing now.
    pub(super) async fn next(
        self: &Arc<Self>,
        broker: &Arc<dyn Broker>,
        language: TaskLanguage,
        config: &AppConfig,
    ) -> Answer {
        let wants = Wants {
            language,
            queues: served_queues(config).to_vec(),
            strategy: config.queue_selection_strategy,
        };
        let (place, answer) = oneshot::channel();
        let mut slot = Slot {
            answer,
            fetcher: self,
            broker,
            wants: &wants,
        };
        if self.stand_in_line(&wants, place) {
            let asker = Asker {
                fetcher: Arc::clone(self),
                broker: Arc::clone(broker),
                wants: wants.clone(),
                has_ended: false,
            };
            tokio::spawn(asker.run());
        }
        let answer = (&mut slot.answer).await;
        answer.unwrap_or_else(|_| {
            Err(RustvelloError::runner_err(
                "the question for the next run ended without an answer",
            ))
        })
    }

    /// Whether the line is new, so that nobody asks for it yet.
    fn stand_in_line(&self, wants: &Wants, place: oneshot::Sender<Answer>) -> bool {
        let mut lines = self.lock();
        if let Some(line) = line_of(&mut lines, wants) {
            line.push_back(place);
            return false;
        }
        lines.push((wants.clone(), Line::from([place])));
        true
    }

    /// Give a run that its slot cannot take to the next one in line, or back to its queue.
    fn pass_on(&self, broker: &Arc<dyn Broker>, wants: &Wants, delivery: Delivery) {
        let left = match line_of(&mut self.lock(), wants) {
            Some(line) => hand(line, delivery),
            None => Some(delivery),
        };
        if let Some(delivery) = left {
            give_back(broker, delivery);
        }
    }
}

fn line_of<'a>(lines: &'a mut [(Wants, Line)], wants: &Wants) -> Option<&'a mut Line> {
    let found = lines.iter_mut().find(|(of, _)| of == wants);
    found.map(|(_, line)| line)
}

/// Hand a run to the first slot in `line` that is still there. Returns it if there is none.
fn hand(line: &mut Line, mut delivery: Delivery) -> Option<Delivery> {
    while let Some(place) = line.pop_front() {
        match place.send(Ok(Some(delivery))) {
            Err(Ok(Some(refused))) => delivery = refused,
            _ => return None,
        }
    }
    Some(delivery)
}

fn tell_all(group: Line, answer: impl Fn() -> Answer) {
    for place in group {
        // A slot that is gone needs no answer.
        let _ = place.send(answer());
    }
}

/// On its own, because who gives it back may be a slot that is being dropped.
fn give_back(broker: &Arc<dyn Broker>, delivery: Delivery) {
    // Without a runtime the process ends. The run then comes again after its lease.
    let (Some(entry), Ok(runtime)) = (delivery.entry, Handle::try_current()) else {
        return;
    };
    let broker = Arc::clone(broker);
    runtime.spawn(async move {
        let invocation_id = &delivery.invocation_id;
        if let Err(error) = broker.give_back(invocation_id, entry).await {
            tracing::warn!(%invocation_id, %error, "a run that no slot took is not given back; it comes again when its lease is over");
        }
    });
}

/// The same failure for one more slot. The cause inside of it cannot be copied.
fn copy_of(error: &RustvelloError) -> RustvelloError {
    match error {
        RustvelloError::Infrastructure { kind, message, .. } => RustvelloError::Infrastructure {
            kind: *kind,
            message: message.clone(),
            source: None,
        },
        RustvelloError::Configuration { message } => RustvelloError::Configuration {
            message: message.clone(),
        },
        other => RustvelloError::runner_err(other.to_string()),
    }
}

/// A slot that stands in line.
struct Slot<'a> {
    answer: oneshot::Receiver<Answer>,
    fetcher: &'a Fetcher,
    broker: &'a Arc<dyn Broker>,
    wants: &'a Wants,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        // Nobody can hand it a run after this, and one that it got and did not see is here.
        self.answer.close();
        if let Ok(Ok(Some(delivery))) = self.answer.try_recv() {
            self.fetcher.pass_on(self.broker, self.wants, delivery);
        }
    }
}

/// Asks for one line until nobody stands in it.
struct Asker {
    fetcher: Arc<Fetcher>,
    broker: Arc<dyn Broker>,
    wants: Wants,
    /// The line is gone, or another one asks for it now.
    has_ended: bool,
}

impl Asker {
    async fn run(mut self) {
        while let Some(group) = self.next_group() {
            let queues = in_order(&self.wants.queues, self.wants.strategy);
            let language = self.wants.language;
            let broker = Arc::clone(&self.broker);
            let mut question = broker.next_deliveries(language, &queues, group.len());
            let asked = match timeout(PATIENCE, &mut question).await {
                Ok(asked) => asked,
                Err(_late) => {
                    self.hand_over();
                    question.await
                }
            };
            self.tell(group, asked);
            if self.has_ended {
                return;
            }
        }
    }

    /// Somebody else asks for the line from now on, and this one only ends its question.
    fn hand_over(&mut self) {
        self.has_ended = true;
        let next = Self {
            fetcher: Arc::clone(&self.fetcher),
            broker: Arc::clone(&self.broker),
            wants: self.wants.clone(),
            has_ended: false,
        };
        tokio::spawn(next.run());
    }

    /// All slots that stand in line now. `None`, and the line is gone, when there are none.
    fn next_group(&mut self) -> Option<Line> {
        let mut lines = self.fetcher.lock();
        let at = lines.iter().position(|(of, _)| *of == self.wants)?;
        let mut group = std::mem::take(&mut lines[at].1);
        group.retain(|place| !place.is_closed());
        if group.is_empty() {
            lines.swap_remove(at);
            self.has_ended = true;
            return None;
        }
        Some(group)
    }

    /// The slots get the runs in the order in which they came. If nothing was found, or the
    /// question failed, that is the answer for all of them.
    fn tell(&self, mut group: Line, asked: RustvelloResult<Vec<Delivery>>) {
        let deliveries = match asked {
            Ok(deliveries) => deliveries,
            Err(error) => return tell_all(group, || Err(copy_of(&error))),
        };
        if deliveries.is_empty() {
            return tell_all(group, || Ok(None));
        }
        for delivery in deliveries {
            if let Some(left) = hand(&mut group, delivery) {
                self.fetcher.pass_on(&self.broker, &self.wants, left);
            }
        }
        // The store may have more than it hands out at once: they are first in the next
        // question.
        match line_of(&mut self.fetcher.lock(), &self.wants) {
            Some(line) => {
                group.append(line);
                *line = group;
            }
            // The one that took over found nobody in line and is gone: they look again.
            None => tell_all(group, || Ok(None)),
        }
    }
}

impl Drop for Asker {
    /// Also when the question panicked or its runtime ended: the slots in line hear that
    /// there is no answer, and the next one that comes begins a new line.
    fn drop(&mut self) {
        if !self.has_ended {
            self.fetcher.lock().retain(|(of, _)| *of != self.wants);
        }
    }
}
