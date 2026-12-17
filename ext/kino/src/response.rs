//! The response half of a request's lifecycle. A `Responder` is shared
//! between the Ruby-held `Request` handle and the worker slot's in-flight
//! list, so exactly one of three parties can answer the client: the app
//! (normal path), Kino (`abort_inflight` after a ractor crash, or a
//! worker's next take, `let_go`, for what it left unanswered), or the
//! `RequestCtx` Drop backstop. The `responded` flag makes the race benign.
//! An inline request is answered on its own socket (Sink::Inline), under its connection's lock.
//!
//! Two response shapes: `send_response` (complete, one shot) and
//! `send_stream_head` + a bounded frame channel (streaming bodies). The
//! channel being bounded(8) is the client-side backpressure: a slow client
//! makes `write_chunk` block in Ruby, with the GVL released.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body_util::{Either, Full, StreamBody};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::counters::{tallied, Tallied, Tally};
use crate::doorbell::Doorbell;
use crate::framing::{usable_length, Bodiless};

pub type BodyFrame = hyper::body::Frame<Bytes>;
pub type FrameResult = Result<BodyFrame, io::Error>;
/// Both response shapes as one concrete type: no per-response Box or
/// vtable, unlike BoxBody. Either erases the two error types itself.
pub type ResponseBody = Either<Full<Bytes>, Streamed>;
pub type HyperResponse = hyper::Response<ResponseBody>;

const STREAM_BUFFER: usize = 8;

tallied! {
    /// Why a streamed response ended before the app finished it.
    pub enum Cut {
        ClientGone => "client_gone",
        /// The drain's deadline passed with the stream still going.
        Shutdown => "shutdown",
        /// Its worker crashed, the app raised mid-stream, or the request was dropped.
        Crash => "crash",
    }
}

static CUT: Tally<Cut, { Cut::ALL.len() }> = Tally::new();

pub fn responses_cut() -> [(&'static str, u64); Cut::ALL.len()] {
    Cut::named(CUT.read())
}

/// Why the body forwarder stopped pulling a request body: read_body turns
/// these into raised errors instead of a (truncated) clean EOF.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum BodyAbandon {
    Oversize = 1,
    /// The client went silent, or sent slower than BODY_MIN_RATE on average.
    TimedOut = 2,
    /// The forwarder went with the runtime mid-body (shutdown).
    Interrupted = 3,
    /// hyper ended it in an error: the client left before the body was whole, or framed it
    /// wrong (a bad chunk).
    Incomplete = 4,
}

impl TryFrom<u8> for BodyAbandon {
    type Error = u8;

    fn try_from(code: u8) -> Result<Self, u8> {
        match code {
            1 => Ok(BodyAbandon::Oversize),
            2 => Ok(BodyAbandon::TimedOut),
            3 => Ok(BodyAbandon::Interrupted),
            4 => Ok(BodyAbandon::Incomplete),
            none => Err(none),
        }
    }
}

/// hyper's side of the answer: the head's oneshot, then a streamed body's channel.
#[derive(Default)]
struct HyperSink {
    head: Mutex<Option<oneshot::Sender<HyperResponse>>>,
    body: Mutex<Option<flume::Sender<FrameResult>>>,
    /// An accepted handshake's 101, held until on_open ran, with what tells the socket's
    /// task it went out; dropped unsent, the task learns it never will.
    held_101: Mutex<Option<(oneshot::Sender<()>, Box<HyperResponse>)>>,
}

/// Where a request's answer goes: hyper's connection, or the one it was read on inline.
enum Sink {
    Hyper(HyperSink),
    Inline(Weak<crate::inline::InlineIo>),
}

impl Default for Sink {
    fn default() -> Self {
        Sink::Hyper(HyperSink::default())
    }
}

/// How a request's answer reaches its connection. Dropped and given up in a thread-safe free:
/// what it holds and what give_up calls keep typed_data.rs's promise.
#[derive(Default)]
pub struct Responder {
    sink: Sink,
    /// An inline stream is going out, from its head until its end.
    streaming: AtomicBool,
    /// A stream started, inline or not: whether it is still open is let_go's to look.
    streamed: AtomicBool,
    responded: AtomicBool,
    /// The forwarder's abandonment flag rides in the one per-request shared
    /// allocation rather than its own Arc. 0 = none, else a BodyAbandon.
    body_abandoned: AtomicU8,
    /// Out of in_flight: once hijacked or once handle_request ended, whichever came first.
    left_in_flight: AtomicBool,
    /// Cut short (the client left, or it was given up): it ends in an error even when its
    /// error frame found no room; counted once, for the first cause.
    stream_cut: AtomicBool,
    /// No cut counts: a bodiless answer, or a head that never went out (answered_first).
    uncounted: AtomicBool,
    /// Body I/O under a fiber scheduler waits on these: the next chunk or the body's end rings
    /// `body_bell`, room in the response stream or its end `room_bell`.
    pub body_bell: Doorbell,
    pub room_bell: Doorbell,
}

impl Responder {
    pub fn new(head_tx: oneshot::Sender<HyperResponse>) -> Self {
        let head = Mutex::new(Some(head_tx));
        Responder {
            sink: Sink::Hyper(HyperSink {
                head,
                ..HyperSink::default()
            }),
            ..Responder::default()
        }
    }

    pub fn inline(io: Weak<crate::inline::InlineIo>) -> Self {
        Responder {
            sink: Sink::Inline(io),
            ..Responder::default()
        }
    }

    fn hyper(&self) -> Option<&HyperSink> {
        match &self.sink {
            Sink::Hyper(hyper) => Some(hyper),
            Sink::Inline(_) => None,
        }
    }

    /// True for the first caller only, which owes in_flight its decrement.
    pub fn leave_in_flight(&self) -> bool {
        !self.left_in_flight.swap(true, Ordering::AcqRel)
    }

    pub fn ring_bells(&self) {
        self.body_bell.ring();
        self.room_bell.ring();
    }

    pub fn close_bells(&self) {
        self.body_bell.release();
        self.room_bell.release();
    }

    /// Record why the body forwarder gave up; the store happens before the
    /// sender drops, so a reader that saw Disconnected sees the flag too.
    pub fn abandon_body(&self, why: BodyAbandon) {
        self.body_abandoned.store(why as u8, Ordering::Relaxed);
    }

    /// Whether (and why) the forwarder abandoned the request body.
    pub fn body_abandoned(&self) -> Option<BodyAbandon> {
        BodyAbandon::try_from(self.body_abandoned.load(Ordering::Relaxed)).ok()
    }

    /// The app still owes its answer, or the rest of a stream that was not cut.
    pub fn open(&self) -> bool {
        !self.responded.load(Ordering::SeqCst)
            || (!self.stream_cut()
                && (self.streaming.load(Ordering::SeqCst)
                    || self.hyper().is_some_and(|h| h.body.lock().is_some())))
    }

    pub(crate) fn set_streaming(&self, streaming: bool) {
        if streaming {
            self.streamed.store(true, Ordering::Relaxed);
        }
        self.streaming.store(streaming, Ordering::SeqCst);
    }

    /// Claim the right to respond. First caller wins; everyone else gets None.
    /// An inline request's is claimed on its connection instead (claim_inline).
    fn claim(&self) -> Option<oneshot::Sender<HyperResponse>> {
        let hyper = self.hyper()?;
        if self.responded.swap(true, Ordering::SeqCst) {
            return None;
        }
        hyper.head.lock().take()
    }

    /// Under the connection's lock. First caller wins.
    pub fn claim_inline(&self) -> bool {
        !self.responded.swap(true, Ordering::SeqCst)
    }

    /// Whether the app's answer, its stream's head or Kino's own claimed the request.
    pub fn claimed(&self) -> bool {
        self.responded.load(Ordering::SeqCst)
    }

    /// Complete response in one shot.
    pub fn send_response(&self, response: HyperResponse) -> bool {
        self.claim().is_some_and(|head| head.send(response).is_ok())
    }

    /// Hold a handshake's 101 for `switch`; `switched` hears when it goes out, and is dropped
    /// when anything else answers. hyper keeps a connection open for an upgrade after any
    /// answer but a 101, so the socket must not wait on hyper.
    pub fn hold_for_switch(&self, switched: oneshot::Sender<()>, response: HyperResponse) {
        debug_assert!(self.hyper().is_some(), "inline serves no protocol switch");
        if let Some(hyper) = self.hyper() {
            *hyper.held_101.lock() = Some((switched, Box::new(response)));
        }
    }

    /// False when nothing is held, or something else answered first (a 500, a 504).
    pub fn switch(&self) -> bool {
        let Some(hyper) = self.hyper() else {
            return false;
        };
        let mut held = hyper.held_101.lock();
        let Some((switched, response)) = held.take() else {
            return false;
        };
        let sent = self.send_response(*response);
        if sent {
            let _ = switched.send(());
        }
        sent
    }

    pub fn cancel_switch(&self) -> bool {
        self.hyper()
            .is_some_and(|h| h.held_101.lock().take().is_some())
    }

    /// A stream's claim on the answer, with hyper's sink; None, the stream reading as cut, when
    /// Kino answered first.
    fn claim_stream(&self) -> Option<(&HyperSink, oneshot::Sender<HyperResponse>)> {
        let (Some(hyper), Some(head)) = (self.hyper(), self.claim()) else {
            // A request starts its stream once: an open one is its own.
            if self.hyper().is_none_or(|h| h.body.lock().is_none()) {
                self.answered_first();
            }
            return None;
        };
        // Closed when a request_timeout 504 went out instead, or the request is gone.
        if head.is_closed() {
            self.answered_first();
            return None;
        }
        Some((hyper, head))
    }

    /// A streamed answer's head where HTTP allows no body: it goes out with an empty one, its
    /// first Content-Length kept; one hyper would refuse keeps an unknown-length body, for hyper
    /// to refuse. False when Kino answered first.
    pub fn send_bodiless_head(
        &self,
        mut builder: hyper::http::response::Builder,
        bodiless: Bodiless,
    ) -> Result<bool, http::Error> {
        let Some((_, head)) = self.claim_stream() else {
            return Ok(false);
        };
        if let Some(headers) = builder.headers_mut() {
            bodiless.drop_forbidden_length(headers);
        }
        let usable = builder.headers_ref().is_none_or(usable_length);
        let body = if usable {
            if let Some(headers) = builder.headers_mut() {
                bodiless.keep_length(headers, 0);
            }
            full_body(Bytes::new())
        } else {
            let (_, frames) = flume::bounded::<FrameResult>(1);
            Either::Right(Streamed::new(frames, None, None))
        };
        let sent = head.send(builder.body(body)?).is_ok();
        self.answered_first();
        Ok(sent)
    }

    /// Start a streaming response from a prepared head: send it now, return
    /// chunks later; false when Kino answered first.
    pub fn send_stream_head(
        self: &Arc<Self>,
        builder: hyper::http::response::Builder,
    ) -> Result<bool, http::Error> {
        let Some((hyper, head)) = self.claim_stream() else {
            return Ok(false);
        };
        let (body, frames) = flume::bounded(STREAM_BUFFER);
        let streamed = Streamed::new(frames, Some(self.clone()), None);
        let response = builder.body(Either::Right(streamed))?;
        self.streamed.store(true, Ordering::Relaxed);
        *hyper.body.lock() = Some(body);
        if head.send(response).is_err() {
            self.answered_first();
            return Ok(false);
        }
        Ok(true)
    }

    /// Kino answered first (a 504 or a give-up's 500), the request is gone, or its head allows no
    /// body: the stream reads as cut, so the next write ends it, but no cut counts.
    pub(crate) fn answered_first(&self) {
        self.uncounted.store(true, Ordering::Relaxed);
        if let Some(hyper) = self.hyper() {
            hyper.body.lock().take();
        }
        self.stream_cut.store(true, Ordering::SeqCst);
    }

    /// Hand the answer to a hijack's bridge; everyone else then finds it answered.
    pub fn hijack(&self) -> Option<oneshot::Sender<HyperResponse>> {
        self.claim()
    }

    /// Clone of the live frame sender, if a stream is open. The clone lets
    /// `write_chunk` block on a full channel without holding the lock.
    pub fn body_sender(&self) -> Option<flume::Sender<FrameResult>> {
        self.hyper().and_then(|hyper| hyper.body.lock().clone())
    }

    pub fn stream_cut(&self) -> bool {
        self.stream_cut.load(Ordering::SeqCst)
    }

    /// Clean end of stream: dropping the sender ends the hyper body.
    pub fn finish_stream(&self) {
        match &self.sink {
            Sink::Hyper(hyper) => {
                hyper.body.lock().take();
                self.room_bell.ring();
            }
            Sink::Inline(io) => {
                if let Some(io) = io.upgrade() {
                    io.finish_stream(self);
                }
            }
        }
    }

    pub fn cut_stream(&self, why: Cut) {
        if !self.stream_cut.swap(true, Ordering::SeqCst) && !self.uncounted.load(Ordering::Relaxed)
        {
            CUT.add(why);
        }
    }

    /// The worker let go of the request (Load::let_go): one never answered gets a give-up's 500
    /// and an open stream is cut, but a hijack or a 101 waiting for on_open is left to the app.
    /// One answered whole costs two loads.
    pub fn let_go(&self) {
        if self.claimed() && !self.streamed.load(Ordering::Relaxed) {
            return;
        }
        if !self.open() || self.hyper().is_some_and(|h| h.held_101.lock().is_some()) {
            return;
        }
        self.give_up(Cut::Crash);
    }

    /// The "the app will never answer" path. Before the head: canned 500.
    /// Mid-stream: error frame, which makes hyper abort the connection
    /// rather than fake a clean end. Never touches the Ruby API: callable
    /// from Drop, tokio threads, and the supervisor. Never waits either.
    /// An inline request's goes out on its connection (InlineIo::give_up), else is only claimed.
    pub fn give_up(&self, why: Cut) {
        let hyper = match &self.sink {
            Sink::Hyper(hyper) => hyper,
            Sink::Inline(io) => {
                match io.upgrade() {
                    Some(io) => io.give_up(self, why),
                    None => _ = self.claim_inline(),
                }
                return;
            }
        };
        if let Some(tx) = self.claim() {
            let mut response = plain_response(500, "Internal Server Error\n");
            if self.cancel_switch() {
                close_connection(&mut response);
            }
            let _ = tx.send(response);
            return;
        }
        if let Some(body_tx) = hyper.body.lock().take() {
            // Flagged before the send: without room for the frame, hyper fails it once drained.
            self.cut_stream(why);
            let _ = body_tx.try_send(Err(abandoned()));
            // A write waiting for room fails now, not once the client reads.
            self.room_bell.ring();
        }
    }
}

fn abandoned() -> io::Error {
    io::Error::other("Kino: response abandoned mid-stream")
}

pub fn full_body(bytes: Bytes) -> ResponseBody {
    Either::Left(Full::new(bytes))
}

/// Holds `held` until hyper drops the body, in the poll that writes its last frame.
pub fn stream_body_holding(
    frames: flume::Receiver<FrameResult>,
    held: Arc<dyn Send + Sync>,
) -> ResponseBody {
    Either::Right(Streamed::new(frames, None, Some(held)))
}

pub struct Streamed {
    frames: Option<StreamBody<flume::r#async::RecvStream<'static, FrameResult>>>,
    /// A worker's stream's; each frame hyper takes, and the body's drop, rings its room bell.
    responder: Option<Arc<Responder>>,
    _held: Option<Arc<dyn Send + Sync>>,
    /// hyper took something (the head, then data) since the body last made it wait.
    taken_since_wait: bool,
    failed: Option<io::Error>,
}

impl Streamed {
    fn new(
        frames: flume::Receiver<FrameResult>,
        responder: Option<Arc<Responder>>,
        held: Option<Arc<dyn Send + Sync>>,
    ) -> Streamed {
        Streamed {
            frames: Some(StreamBody::new(frames.into_stream())),
            responder,
            _held: held,
            taken_since_wait: true,
            failed: None,
        }
    }
}

impl hyper::body::Body for Streamed {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, io::Error>>> {
        let this = self.get_mut();
        if let Some(error) = this.failed.take() {
            return Poll::Ready(Some(Err(error)));
        }
        let Some(frames) = this.frames.as_mut() else {
            return Poll::Ready(None);
        };
        let mut polled = Pin::new(frames).poll_frame(cx);
        if let Some(responder) = &this.responder {
            if polled.is_ready() {
                responder.room_bell.ring();
            }
            if matches!(polled, Poll::Ready(None)) && responder.stream_cut() {
                polled = Poll::Ready(Some(Err(abandoned())));
            }
        }
        match polled {
            // Once a body fails, hyper drops what it took but has not written (h1: the
            // write buffer, head included; h2: the reset stream's frames): wait once first.
            // h2 writing before this task runs again rests on tokio's order, not on hyper.
            Poll::Ready(Some(Err(error))) if this.taken_since_wait => {
                this.taken_since_wait = false;
                this.failed = Some(error);
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Poll::Ready(Some(Ok(frame))) => {
                this.taken_since_wait = true;
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Pending => {
                this.taken_since_wait = false;
                Poll::Pending
            }
            polled => polled,
        }
    }

    fn is_end_stream(&self) -> bool {
        self.frames
            .as_ref()
            .is_none_or(|frames| frames.is_end_stream())
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.frames.as_ref().map_or_else(
            || hyper::body::SizeHint::with_exact(0),
            |frames| frames.size_hint(),
        )
    }
}

impl Drop for Streamed {
    /// The channel closes before the ring, so the writer it wakes finds it closed.
    fn drop(&mut self) {
        self.frames.take();
        if let Some(responder) = &self.responder {
            responder.room_bell.ring();
        }
    }
}

/// A request that asked to switch and did not: hyper would keep it for an upgrade.
pub fn close_connection<B>(response: &mut hyper::Response<B>) {
    response.headers_mut().insert(
        http::header::CONNECTION,
        http::HeaderValue::from_static("close"),
    );
}

/// `response` with no body where HTTP allows none (a HEAD, a 1xx, a 204, a 304), as hyper over h2
/// would send it as DATA; a HEAD keeps its body's length, a 1xx or a 204 has none. A streamed
/// body stays: its head decided (send_stream_head).
pub fn without_forbidden_body(mut response: HyperResponse, head: bool) -> HyperResponse {
    let Some(bodiless) = Bodiless::of(response.status().as_u16(), head) else {
        return response;
    };
    let len = match response.body() {
        Either::Left(full) => hyper::body::Body::size_hint(full).exact().unwrap_or(0),
        Either::Right(_) => return response,
    };
    bodiless.settle(response.headers_mut(), len as usize);
    *response.body_mut() = full_body(Bytes::new());
    response
}

/// Canned plain-text response, built entirely on the Rust side (used for
/// the 500/503/504 paths that never reach Ruby).
pub fn plain_response(status: u16, message: &'static str) -> HyperResponse {
    hyper::Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .body(full_body(Bytes::from_static(message.as_bytes())))
        .expect("static response must build")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A responder, and hyper's end of its head.
    type Pair = (Arc<Responder>, oneshot::Receiver<HyperResponse>);

    fn pair() -> Pair {
        let (head_tx, head_rx) = oneshot::channel();
        (Arc::new(Responder::new(head_tx)), head_rx)
    }

    #[test]
    fn backstop_sends_500_when_unsent_and_is_idempotent() {
        let (responder, mut head_rx) = pair();

        responder.give_up(Cut::Crash);
        responder.give_up(Cut::Crash); // second call must be a no-op

        assert_eq!(head_rx.try_recv().expect("head sent").status(), 500);
        assert!(!responder.send_response(plain_response(200, "late")));
    }

    /// A response whose stream has started.
    fn streaming() -> Pair {
        let (responder, head_rx) = pair();
        assert!(responder
            .send_stream_head(hyper::Response::builder().status(200))
            .expect("valid head"));
        (responder, head_rx)
    }

    #[test]
    fn a_stream_cut_counts_once_for_what_cut_it_first() {
        // The counts are process-wide; the other tests that cut a stream
        // take the lock too.
        let _serial = crate::testing::SERIAL.blocking_lock();
        let before = responses_cut();

        let (gone, _gone) = streaming();
        gone.cut_stream(Cut::ClientGone);
        gone.give_up(Cut::Crash); // the app raised once its client left
        let (stopped, _stopped) = streaming();
        stopped.give_up(Cut::Shutdown);
        stopped.give_up(Cut::Shutdown);
        let (raised, _raised) = streaming();
        raised.give_up(Cut::Crash);
        let (finished, _finished) = streaming();
        finished.finish_stream();
        finished.give_up(Cut::Crash);
        let (unstarted, _unstarted) = pair();
        unstarted.give_up(Cut::Crash);

        let cut: Vec<_> = responses_cut()
            .into_iter()
            .zip(before)
            .map(|((cause, now), (_, then))| (cause, now - then))
            .collect();
        assert_eq!(
            cut,
            [("client_gone", 1), ("shutdown", 1), ("crash", 1)],
            "a finished stream and an unstarted response are not cut"
        );
    }

    #[test]
    fn concurrent_claimants_yield_exactly_one_winner() {
        let (responder, mut head_rx) = pair();

        let winners: usize = std::thread::scope(|scope| {
            (0..16)
                .map(|i| {
                    let responder = responder.clone();
                    scope.spawn(move || responder.send_response(plain_response(200 + i, "race")))
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|handle| usize::from(handle.join().expect("no panic")))
                .sum()
        });

        assert_eq!(winners, 1);
        assert!(head_rx.try_recv().is_ok());
    }

    #[test]
    fn a_let_go_cuts_a_stream_left_open_and_leaves_a_finished_one() {
        let _serial = crate::testing::SERIAL.blocking_lock();
        let (open, _head_rx) = streaming();
        open.let_go();
        assert!(open.stream_cut(), "a stream left open is cut");
        assert!(open.body_sender().is_none(), "nothing more goes out on it");

        let (finished, _head_rx) = streaming();
        finished.finish_stream();
        finished.let_go();
        assert!(!finished.stream_cut(), "a finished stream is no cut");
    }

    #[test]
    fn a_let_go_leaves_a_hijacked_request_and_a_held_101_alone() {
        let (hijacked, mut head_rx) = pair();
        let bridge = hijacked.hijack().expect("the claim");
        hijacked.let_go();
        assert!(
            head_rx.try_recv().is_err(),
            "the app answers on the connection"
        );
        drop(bridge);

        let (handshake, mut head_rx) = pair();
        let (switched, mut told) = oneshot::channel();
        handshake.hold_for_switch(switched, plain_response(101, ""));
        handshake.let_go();
        assert!(
            head_rx.try_recv().is_err(),
            "the socket's 101 waits for its on_open"
        );
        let held = told.try_recv();
        assert_eq!(
            held,
            Err(oneshot::error::TryRecvError::Empty),
            "the 101 is held"
        );
    }
}
