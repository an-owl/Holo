//! This module contains types used for messaging between the controller and command queues.

use futures_util::poll;
use std::collections::BTreeMap;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

/// Creates a new messaging pair.
pub(super) fn create_fifo() -> (ControllerFifo, QueueFifo) {
    let (ones, oner) = unbounded_channel();
    let (twos, twor) = unbounded_channel();
    let (threes, threer) = unbounded_channel();

    let ctl = ControllerFifo {
        tx: ones,
        rx: twor,
        urgent_message: threer,
    };

    let queue = QueueFifo {
        tx: twos,
        rx: oner,
        urgent_message: threes,
    };

    (ctl, queue)
}

/// A FIFO to send and receive messages from the controller.
///
/// The FIFO contains a priority message queue that is used to send messages that should be
/// received and handled immediately.
pub(super) struct ControllerFifo {
    tx: UnboundedSender<QueueMessage>,
    rx: UnboundedReceiver<ControllerMessage>,
    urgent_message: UnboundedReceiver<ControllerMessage>,
}

impl ControllerFifo {
    pub(super) fn unbound() -> Self {
        Self {
            tx: unbounded_channel().0,
            rx: unbounded_channel().1,
            urgent_message: unbounded_channel().1,
        }
    }

    pub(super) fn send(
        &self,
        message: QueueMessage,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<QueueMessage>> {
        self.tx.send(message)
    }

    /// Attempts to receive a message. Returns `Err(())` if the other sender is closed.
    ///
    /// This fn will not block, If there are no messages to receive it will return `Ok(None)`,
    /// but the task will be woken if a message arrives.
    pub(super) async fn try_recv(&mut self) -> Result<Option<ControllerMessage>, ()> {
        match poll!(pin!(self.urgent_message.recv())) {
            Poll::Ready(Some(msg)) => return Ok(Some(msg)),
            Poll::Ready(None) => return Err(()),
            Poll::Pending => {}
        };

        match poll!(pin!(self.rx.recv())) {
            Poll::Ready(Some(msg)) => Ok(Some(msg)),
            Poll::Pending => Ok(None),
            Poll::Ready(None) => Err(()),
        }
    }
}

/// Contains a Queue
#[expect(unused)]
pub(super) struct QueueFifo {
    tx: UnboundedSender<ControllerMessage>,
    rx: UnboundedReceiver<QueueMessage>,
    urgent_message: UnboundedSender<ControllerMessage>,
}

impl QueueFifo {
    pub(super) fn unbound() -> Self {
        Self {
            tx: unbounded_channel().0,
            rx: unbounded_channel().1,
            urgent_message: unbounded_channel().0,
        }
    }

    #[expect(unused)]
    pub(super) fn send(
        &mut self,
        message: ControllerMessage,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<ControllerMessage>> {
        self.tx.send(message)
    }

    #[expect(unused)]
    pub(super) fn send_urgent_message(
        &mut self,
        message: ControllerMessage,
    ) -> Result<(), tokio::sync::mpsc::error::SendError<ControllerMessage>> {
        self.urgent_message.send(message)
    }

    #[expect(unused)]
    pub(super) async fn try_recv(&mut self) -> Result<Option<QueueMessage>, ()> {
        match poll!(pin!(self.rx.recv())) {
            Poll::Pending => Ok(None),
            Poll::Ready(None) => Err(()),
            Poll::Ready(Some(m)) => Ok(Some(m)),
        }
    }

    fn poll_recv(&mut self, cx: &mut std::task::Context) -> Poll<Option<QueueMessage>> {
        self.rx.poll_recv(cx)
    }
}

#[expect(unused)]
pub(super) enum ControllerMessage {
    /// A message to the queue to start the number of indicated commands.
    /// If the queue does not have enough commands to start then it should respond with [QueueMessage::CommandComplete]
    /// `StartCommands.0 - available_commands`, to indicate that the commands aren't started,
    /// then should follow it with [`QueueMessage::Idle`]`(true)` when no commands are outstanding.
    ///
    /// Fused commands and commands that otherwise block execution should
    StartCommands(u16),

    /// Indicates that the controller is starting a reset.
    /// All commands should be aborted immediately, [`QueueMessage::Idle`]`(true)` should be sent,
    /// and the queue should exit.
    Reset,
    #[cfg(test)]
    Test,
    #[cfg(test)]
    Test2,
}

#[expect(unused)]
pub(super) enum QueueMessage {
    /// Indicates that "N" commands have been completed.
    /// Completions should be submitted immediately, they should not be cascaded.
    CommandComplete(u16),
    /// Signals idleness.
    /// Queues must indicate to the controller whether they have commands outstanding,
    /// so the controller knows whether to schedule commands to this queue.
    ///
    /// Queues should send this with `false` when it has no outstanding commands to start,
    /// regardless of whether commands are currently being executed.
    /// Likewise, it should send `true` when any commands have become available.
    Idle(bool),
    #[cfg(test)]
    Test,
}

pub(super) struct SignalManager<'a> {
    pub(super) map: &'a mut BTreeMap<u16, (QueueFifo, super::QueueState)>,
}

impl<'a> SignalManager<'a> {
    pub(super) fn new(signals: &'a mut BTreeMap<u16, (QueueFifo, super::QueueState)>) -> Self {
        Self { map: signals }
    }
}

impl<'a> futures_util::stream::Stream for SignalManager<'a> {
    type Item = (u16, Option<QueueMessage>);

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.map.len() == 0 {
            return Poll::Ready(None);
        }

        // todo: Add some way to restart the loop.
        // This will currently read all empty FIFOs that have been previously been polled and are pending.
        // Restart so we check the **last** checked FIFO until its empty and moves to the next one.
        // On empty re-check the queues.
        for (&i, (q, _)) in self.map.iter_mut() {
            match q.poll_recv(cx) {
                Poll::Ready(m) => return Poll::Ready(Some((i, m))),
                Poll::Pending => continue,
            }
        }

        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nvm::controller::QueueState;
    use futures_util::StreamExt;
    use std::time::Duration;

    #[tokio::test]
    async fn receives_data() {
        let (mut ctl, mut que) = create_fifo();

        ctl.send(QueueMessage::Test).unwrap();
        que.try_recv().await.unwrap().unwrap();

        que.send(ControllerMessage::Test).unwrap();
        ctl.try_recv().await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn receives_urgent_data() {
        let (mut ctl, mut que) = create_fifo();

        que.send_urgent_message(ControllerMessage::Test).unwrap();
        que.send(ControllerMessage::Test2).unwrap();

        assert!(matches!(
            ctl.try_recv().await.unwrap().unwrap(),
            ControllerMessage::Test
        ));
    }

    #[tokio::test]
    #[ignore]
    async fn receives_all_data() {
        let (ctl, mut que) = create_fifo();
        const TEST_MESSAGE_COUNT: usize = 1000;

        let ctl = tokio::spawn(async move {
            let mut tx_count = 0;
            while tx_count < TEST_MESSAGE_COUNT {
                if tx_count < 1000 {
                    ctl.send(QueueMessage::Test).unwrap();
                    tx_count += 1;
                }
                tokio::time::sleep(Duration::from_millis(rand::random_range(0..10))).await;
            }
        });

        let port = tokio::spawn(async move {
            let mut rx_count = 0;
            while rx_count < TEST_MESSAGE_COUNT {
                match que.try_recv().await {
                    Ok(Some(QueueMessage::Test)) => rx_count += 1,
                    Ok(None) => {}
                    _ => panic!(),
                }
                tokio::time::sleep(Duration::from_millis(rand::random_range(0..10))).await;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            assert!(matches!(que.try_recv().await, Err(())))
        });

        ctl.await.unwrap();
        port.await.unwrap();
    }

    #[tokio::test]
    async fn signal_agg() {
        let mut consumers = BTreeMap::new();
        let mut producers = Vec::new();

        for i in 0..32 {
            let (ctl, que) = create_fifo();
            producers.push(ctl);
            consumers.insert(i, (que, QueueState {}));
        }
        let mut agg = SignalManager::new(&mut consumers);

        let mut complete = 0;

        tokio::spawn(async move {
            for i in (0..32).chain((0..32).rev()) {
                tokio::time::sleep(Duration::from_millis(5)).await;
                producers[i].send(QueueMessage::CommandComplete(1)).unwrap();
            }

            while let Some(_) = producers.pop() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        while let Some((q, m)) = agg.next().await {
            match m {
                Some(QueueMessage::CommandComplete(i)) => complete += i,
                Some(_) => unreachable!(),
                None => {
                    agg.map.remove(&q).unwrap();
                }
            }
        }
        assert_eq!(complete, 64);
    }
}
