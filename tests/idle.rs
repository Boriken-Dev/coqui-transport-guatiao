//! What an idle connection costs, and how a host's close reaches it: over a transport channel that can be woken, and over one that
//! cannot.
#![allow(
    clippy::std_instead_of_core,
    clippy::std_instead_of_alloc,
    clippy::alloc_instead_of_core,
    reason = "a test names what it uses from std"
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use coqui_builder::Describe;
use coqui_transport::frame::LengthPrefix;
use coqui_transport::{Channel, Failure, StreamChannel, memory};
use coqui_transport_guatiao::contract::{Heard, next, sink};
use coqui_transport_guatiao::{Acceptor, DialRequest, Driver, DriverError, TransportInfo, serve};

/// How soon the end is heard: generous for a loaded machine, a fraction of `CLOSING`.
const PROMPT: Duration = Duration::from_secs(2);
/// How long the carrier's own close takes, as one that waits for a peer does.
const CLOSING: Duration = Duration::from_secs(4);

/// The next connection a dial gives, and what it counts.
static NEXT: Mutex<Option<Carrier>> = Mutex::new(None);

/// A channel that counts how often its `receive` returns.
struct Carrier {
    inner: StreamChannel,
    returned: Arc<AtomicUsize>,
    wakes: bool,
    closing: Duration,
}

impl Channel for Carrier {
    fn send(&self, message: &[u8]) -> Result<(), Failure> {
        self.inner.send(message)
    }

    fn receive(&self, timeout: Option<Duration>) -> Result<Option<Vec<u8>>, Failure> {
        let next = self.inner.receive(timeout);
        self.returned.fetch_add(1, Ordering::SeqCst);
        next
    }

    fn close(&self) {
        thread::sleep(self.closing);
        self.inner.close();
    }

    fn wake(&self) {
        if self.wakes {
            self.inner.wake();
        }
    }

    fn can_wake(&self) -> bool {
        self.wakes
    }
}

#[derive(Clone, Debug, Default, Describe)]
struct NoSettings {}

struct Handed;

impl Driver for Handed {
    type Settings = NoSettings;

    fn describe(_: &NoSettings) -> TransportInfo {
        TransportInfo::new("Handed", "handed")
    }

    fn dial(
        _: &NoSettings,
        _endpoint: &str,
        _timeout: Duration,
    ) -> Result<Box<dyn Channel>, DriverError> {
        let carrier = NEXT.lock().unwrap().take().expect("one was handed over");
        Ok(Box::new(carrier))
    }

    fn listen(_: &NoSettings, _endpoint: &str) -> Result<Box<dyn Acceptor>, DriverError> {
        unreachable!("this transport only dials")
    }
}

// One test: `NEXT` is the file's.
#[test]
fn an_idle_connection_wakes_nobody_and_a_host_close_is_heard_at_once() {
    for wakes in [true, false] {
        let (ours, theirs) = memory::pipe(4096);
        let peer = StreamChannel::start(theirs, LengthPrefix::u32_le()).unwrap();
        let returned = Arc::new(AtomicUsize::new(0));
        *NEXT.lock().unwrap() = Some(Carrier {
            inner: StreamChannel::start(ours, LengthPrefix::u32_le()).unwrap(),
            returned: Arc::clone(&returned),
            wakes,
            closing: CLOSING,
        });
        let (object, heard) = sink();
        let channel =
            serve::dial::<Handed>(&NoSettings {}, &DialRequest::new("handed"), object).unwrap();
        peer.send(b"first").unwrap();
        assert_eq!(next(&heard), Heard::Message(b"first".to_vec()));
        thread::sleep(Duration::from_millis(50));
        let before = returned.load(Ordering::SeqCst);
        thread::sleep(Duration::from_secs(1));
        let count = returned.load(Ordering::SeqCst) - before;
        // The channel that cannot be woken shows the count counts.
        assert_eq!(count == 0, wakes, "{count} returns in a second");
        // Said by the reader while the channel's own close is still running.
        let closer = thread::spawn(move || channel.close(7, "enough"));
        let asked = Instant::now();
        assert_eq!(next(&heard), Heard::Closed(7, "enough".to_owned()));
        assert!(asked.elapsed() < PROMPT, "took {:?}", asked.elapsed());
        closer.join().unwrap();
    }
}
