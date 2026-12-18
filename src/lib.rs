//! Thin client for `diavasi.data.v1`.
//!
//! The caller settles each batch with one Ack or one Nack. This crate does not
//! store a cursor and does not dedupe on `record_id`. Nack and Renew need a
//! server at 0.15.0 or newer. RetryAfter needs 0.16.0 or newer. This client
//! does not sniff the server version.

use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};
use tonic::{Code, Request, Status};

pub mod pb {
    tonic::include_proto!("diavasi.data.v1");
}

use pb::data_plane_client::DataPlaneClient;
use pb::envelope::Body;
use pb::{Ack, Envelope, FlowControl, Hello, JoinGroup, Leave, Nack, Renew};

#[derive(Debug, Clone)]
pub struct Record {
    pub record_id: u64,
    pub payload: Vec<u8>,
}

/// One delivered batch. `attempt_id` and `lease_deadline_unix_ms` are zero when unset.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Batch {
    pub batch_id: u64,
    pub records: Vec<Record>,
    pub attempt_id: u64,
    pub lease_deadline_unix_ms: u64,
}

/// What the consumer wants done with a batch. One settlement is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Ack,
    /// Requeue with the group's backoff. `reason` empty is allowed.
    Retry {
        reason: Option<String>,
    },
    /// Requeue after `ms` milliseconds, capped by the group.
    RetryAfter {
        ms: u64,
        reason: Option<String>,
    },
    /// Quarantine the batch. Sets Nack `poison` and class `POISON`.
    Poison {
        reason: Option<String>,
    },
}

/// What to do when [`Options::handler`] returns an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnHandlerError {
    /// Propagate the error and close the stream. No Nack is sent.
    #[default]
    Raise,
    /// Nack the batch as retryable with reason `handler_error`.
    Retry,
    /// Nack the batch as poison with reason `handler_error`.
    Poison,
}

#[derive(Debug)]
#[non_exhaustive]
pub struct Report {
    /// Record ids that were acked, in ack order.
    pub record_ids: Vec<u64>,
    /// Batch ids that were acked, in ack order.
    pub batch_ids: Vec<u64>,
    /// Attempt ids sent on Ack, in ack order.
    pub ack_attempts: Vec<u64>,
    /// Attempt id of every batch received, including ones later nacked.
    pub deliveries: Vec<u64>,
    /// Renew frames sent while a handler was running.
    pub renews: u64,
}

#[derive(Debug)]
pub enum ClientError {
    Protocol {
        code: u32,
        message: String,
    },
    Call {
        status: String,
        message: String,
    },
    Transport(String),
    /// `reason` was not empty and not at most 64 bytes of `[a-z0-9_.-]`. Nothing was sent.
    InvalidReason(String),
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol { code, message } => write!(f, "protocol error {code}: {message}"),
            Self::Call { status, message } => write!(f, "grpc {status}: {message}"),
            Self::Transport(message) => write!(f, "{message}"),
            Self::InvalidReason(reason) => write!(f, "invalid reason: {reason}"),
        }
    }
}

impl std::error::Error for ClientError {}

#[non_exhaustive]
pub struct Options {
    pub addr: String,
    pub ca_pem: Vec<u8>,
    pub token: String,
    pub group_id: String,
    pub consumer_id: String,
    pub max_in_flight: u32,
    /// Stop after this many acks without Leave.
    pub halt_after_acks: Option<u32>,
    /// Leave once this many records have been acked or poisoned.
    ///
    /// Retry and RetryAfter do not count until a later ack. `None` reads until
    /// the stream ends.
    pub expect_records: Option<u64>,
    /// `None` acks each batch with its attempt id.
    pub handler: Option<Box<dyn FnMut(&Batch) -> Result<Decision, ClientError> + Send>>,
    /// While `handler` runs, renew a non-zero lease at halfway and every L/2.
    pub auto_renew: bool,
    pub on_handler_error: OnHandlerError,
}

impl Options {
    pub fn new(
        addr: impl Into<String>,
        ca_pem: Vec<u8>,
        token: impl Into<String>,
        group_id: impl Into<String>,
        consumer_id: impl Into<String>,
    ) -> Self {
        Self {
            addr: addr.into(),
            ca_pem,
            token: token.into(),
            group_id: group_id.into(),
            consumer_id: consumer_id.into(),
            max_in_flight: 1,
            halt_after_acks: None,
            expect_records: None,
            handler: None,
            auto_renew: false,
            on_handler_error: OnHandlerError::Raise,
        }
    }
}

pub fn run(opts: Options) -> Result<Report, ClientError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|err| ClientError::Transport(err.to_string()))?;
    runtime.block_on(run_async(opts))
}

pub async fn run_async(opts: Options) -> Result<Report, ClientError> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(&opts.ca_pem))
        .domain_name("localhost");
    let channel = Channel::from_shared(format!("https://{}", opts.addr))
        .map_err(|err| ClientError::Transport(err.to_string()))?
        .tls_config(tls)
        .map_err(|err| ClientError::Transport(err.to_string()))?
        .connect()
        .await
        .map_err(status_or_transport)?;
    let mut client = DataPlaneClient::new(channel);
    let (tx, rx) = mpsc::channel(16);
    let mut request = Request::new(ReceiverStream::new(rx));
    let bearer = format!("Bearer {}", opts.token);
    let mut header = MetadataValue::try_from(bearer.as_str())
        .map_err(|err| ClientError::Transport(err.to_string()))?;
    header.set_sensitive(true);
    request.metadata_mut().insert("authorization", header);
    let response = client.consume(request).await.map_err(from_status)?;
    tx.send(hello())
        .await
        .map_err(|err| ClientError::Transport(err.to_string()))?;
    let mut inbound = response.into_inner();
    let mut sent_flow = false;
    let mut report = Report {
        record_ids: Vec::new(),
        batch_ids: Vec::new(),
        ack_attempts: Vec::new(),
        deliveries: Vec::new(),
        renews: 0,
    };
    let mut handler = opts.handler;
    let mut settled_records: u64 = 0;
    let mut acks: u32 = 0;

    while let Some(message) = inbound.message().await.map_err(from_status)? {
        match message.body {
            Some(Body::HelloAck(_)) => {
                tx.send(join(&opts.group_id, &opts.consumer_id))
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
            }
            Some(Body::Joined(_)) => {
                if !sent_flow {
                    sent_flow = true;
                    tx.send(flow(opts.max_in_flight))
                        .await
                        .map_err(|err| ClientError::Transport(err.to_string()))?;
                }
            }
            Some(Body::RecordBatch(proto)) => {
                let batch = to_batch(proto);
                report.deliveries.push(batch.attempt_id);
                let decision = if handler.is_some() {
                    // Outer error is a transport failure (renew send, dropped thread).
                    // Inner error is the handler. Only the inner error follows on_handler_error.
                    match drive_handler(
                        &mut handler,
                        &batch,
                        opts.auto_renew,
                        &tx,
                        &mut report.renews,
                    )
                    .await?
                    {
                        Ok(decision) => decision,
                        Err(err) => match opts.on_handler_error {
                            OnHandlerError::Raise => return Err(err),
                            OnHandlerError::Retry => Decision::Retry {
                                reason: Some("handler_error".to_string()),
                            },
                            OnHandlerError::Poison => Decision::Poison {
                                reason: Some("handler_error".to_string()),
                            },
                        },
                    }
                } else {
                    Decision::Ack
                };
                let (frame, kind) = settlement(batch.batch_id, batch.attempt_id, &decision)?;
                tx.send(frame)
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
                match kind {
                    SettleKind::Ack => {
                        for record in &batch.records {
                            report.record_ids.push(record.record_id);
                        }
                        report.batch_ids.push(batch.batch_id);
                        report.ack_attempts.push(batch.attempt_id);
                        settled_records += batch.records.len() as u64;
                        acks += 1;
                    }
                    SettleKind::Poison => {
                        settled_records += batch.records.len() as u64;
                    }
                    SettleKind::Retry => {}
                }
                if opts.halt_after_acks.is_some_and(|limit| acks >= limit) {
                    let _ = tokio::time::timeout(Duration::from_secs(5), inbound.message()).await;
                    drop(tx);
                    return Ok(report);
                }
                if opts
                    .expect_records
                    .is_some_and(|total| settled_records >= total)
                {
                    tx.send(leave_frame())
                        .await
                        .map_err(|err| ClientError::Transport(err.to_string()))?;
                    let _ = tokio::time::timeout(Duration::from_secs(2), drain(&mut inbound)).await;
                    return Ok(report);
                }
            }
            Some(Body::Heartbeat(_)) => {
                tx.send(heartbeat())
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
            }
            Some(Body::Error(err)) => {
                return Err(ClientError::Protocol {
                    code: err.code,
                    message: err.message,
                });
            }
            Some(_) | None => {}
        }
    }
    if let Some(total) = opts.expect_records {
        if settled_records < total {
            return Err(ClientError::Transport(format!(
                "incomplete consume records={} batches={}",
                report.record_ids.len(),
                report.batch_ids.len()
            )));
        }
    }
    Ok(report)
}

enum SettleKind {
    Ack,
    Retry,
    Poison,
}

async fn drive_handler(
    slot: &mut Option<Box<dyn FnMut(&Batch) -> Result<Decision, ClientError> + Send>>,
    batch: &Batch,
    auto_renew: bool,
    tx: &mpsc::Sender<Envelope>,
    renews: &mut u64,
) -> Result<Result<Decision, ClientError>, ClientError> {
    let mut owned = slot.take().expect("handler");
    if !auto_renew {
        let decision = owned(batch);
        *slot = Some(owned);
        return Ok(decision);
    }
    let interval = renew_interval(batch.lease_deadline_unix_ms);
    let batch_id = batch.batch_id;
    let attempt_id = batch.attempt_id;
    let batch_for_handler = batch.clone();
    let (done_tx, done_rx) = oneshot::channel();
    thread::spawn(move || {
        let mut owned = owned;
        let decision = owned(&batch_for_handler);
        let _ = done_tx.send((decision, owned));
    });
    let finished = wait_for_handler(done_rx, interval, batch_id, attempt_id, tx, renews).await?;
    let (decision, owned) = finished;
    *slot = Some(owned);
    Ok(decision)
}

async fn wait_for_handler(
    done_rx: oneshot::Receiver<(
        Result<Decision, ClientError>,
        Box<dyn FnMut(&Batch) -> Result<Decision, ClientError> + Send>,
    )>,
    interval: Option<Duration>,
    batch_id: u64,
    attempt_id: u64,
    tx: &mpsc::Sender<Envelope>,
    renews: &mut u64,
) -> Result<
    (
        Result<Decision, ClientError>,
        Box<dyn FnMut(&Batch) -> Result<Decision, ClientError> + Send>,
    ),
    ClientError,
> {
    let Some(interval) = interval else {
        return done_rx
            .await
            .map_err(|_| ClientError::Transport("handler thread dropped".to_string()));
    };
    let start = tokio::time::Instant::now() + interval;
    let mut ticker = tokio::time::interval_at(start, interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(done_rx);
    loop {
        tokio::select! {
            biased;
            done = &mut done_rx => {
                return done.map_err(|_| {
                    ClientError::Transport("handler thread dropped".to_string())
                });
            }
            _ = ticker.tick() => {
                tx.send(renew_frame(batch_id, attempt_id))
                    .await
                    .map_err(|err| ClientError::Transport(err.to_string()))?;
                *renews += 1;
            }
        }
    }
}

/// Half of the original lease (`deadline - receive_time`). `None` means do not renew.
fn renew_interval(deadline_unix_ms: u64) -> Option<Duration> {
    if deadline_unix_ms == 0 {
        return None;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis() as u64;
    if deadline_unix_ms <= now {
        return None;
    }
    let half = ((deadline_unix_ms - now) / 2).max(1);
    Some(Duration::from_millis(half))
}

fn to_batch(batch: pb::RecordBatch) -> Batch {
    Batch {
        batch_id: batch.batch_id,
        attempt_id: batch.attempt_id,
        lease_deadline_unix_ms: batch.lease_deadline_unix_ms,
        records: batch
            .records
            .into_iter()
            .map(|record| Record {
                record_id: record.record_id,
                payload: record.payload,
            })
            .collect(),
    }
}

fn validate_reason(reason: &str) -> Result<(), ClientError> {
    if reason.is_empty() {
        return Ok(());
    }
    let bytes = reason.as_bytes();
    if bytes.len() > 64
        || bytes
            .iter()
            .any(|byte| !matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-'))
    {
        return Err(ClientError::InvalidReason(reason.to_string()));
    }
    Ok(())
}

fn reason_text(reason: &Option<String>) -> Result<String, ClientError> {
    let text = reason.as_deref().unwrap_or("");
    validate_reason(text)?;
    Ok(text.to_string())
}

fn settlement(
    batch_id: u64,
    attempt_id: u64,
    decision: &Decision,
) -> Result<(Envelope, SettleKind), ClientError> {
    match decision {
        Decision::Ack => Ok((ack(batch_id, attempt_id), SettleKind::Ack)),
        Decision::Retry { reason } => {
            let reason = reason_text(reason)?;
            Ok((
                nack(
                    batch_id,
                    attempt_id,
                    false,
                    reason,
                    pb::NackClass::Retryable,
                    0,
                ),
                SettleKind::Retry,
            ))
        }
        Decision::RetryAfter { ms, reason } => {
            let reason = reason_text(reason)?;
            Ok((
                nack(
                    batch_id,
                    attempt_id,
                    false,
                    reason,
                    pb::NackClass::RetryAfter,
                    *ms,
                ),
                SettleKind::Retry,
            ))
        }
        Decision::Poison { reason } => {
            let reason = reason_text(reason)?;
            Ok((
                nack(batch_id, attempt_id, true, reason, pb::NackClass::Poison, 0),
                SettleKind::Poison,
            ))
        }
    }
}

async fn drain(inbound: &mut tonic::Streaming<Envelope>) {
    while let Ok(Some(_)) = inbound.message().await {}
}

fn from_status(status: Status) -> ClientError {
    ClientError::Call {
        status: code_name(status.code()).to_string(),
        message: status.message().to_string(),
    }
}

fn status_or_transport(err: tonic::transport::Error) -> ClientError {
    ClientError::Transport(err.to_string())
}

fn code_name(code: Code) -> &'static str {
    match code {
        Code::Unauthenticated => "UNAUTHENTICATED",
        Code::Unavailable => "UNAVAILABLE",
        Code::InvalidArgument => "INVALID_ARGUMENT",
        Code::Internal => "INTERNAL",
        Code::DeadlineExceeded => "DEADLINE_EXCEEDED",
        Code::Cancelled => "CANCELLED",
        _ => "UNKNOWN",
    }
}

fn envelope(body: Body) -> Envelope {
    Envelope {
        version: 1,
        body: Some(body),
    }
}

fn hello() -> Envelope {
    envelope(Body::Hello(Hello {
        protocol_version: 1,
    }))
}

fn join(group_id: &str, consumer_id: &str) -> Envelope {
    envelope(Body::JoinGroup(JoinGroup {
        group_id: group_id.to_string(),
        consumer_id: consumer_id.to_string(),
    }))
}

fn flow(max_in_flight: u32) -> Envelope {
    envelope(Body::FlowControl(FlowControl { max_in_flight }))
}

fn ack(batch_id: u64, attempt_id: u64) -> Envelope {
    envelope(Body::Ack(Ack {
        batch_id,
        attempt_id,
    }))
}

fn nack(
    batch_id: u64,
    attempt_id: u64,
    poison: bool,
    reason: String,
    class: pb::NackClass,
    retry_after_ms: u64,
) -> Envelope {
    envelope(Body::Nack(Nack {
        batch_id,
        attempt_id,
        poison,
        reason,
        class: class as i32,
        retry_after_ms,
    }))
}

fn renew_frame(batch_id: u64, attempt_id: u64) -> Envelope {
    envelope(Body::Renew(Renew {
        batch_id,
        attempt_id,
    }))
}

fn heartbeat() -> Envelope {
    envelope(Body::Heartbeat(pb::Heartbeat {}))
}

fn leave_frame() -> Envelope {
    envelope(Body::Leave(Leave {}))
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn rejects_reason_that_is_not_a_short_token() {
        assert!(validate_reason("").is_ok());
        assert!(validate_reason("demo_poison").is_ok());
        assert!(validate_reason("a.b_c-1").is_ok());
        assert!(validate_reason(&"a".repeat(64)).is_ok());
        assert!(matches!(
            validate_reason("Bad"),
            Err(ClientError::InvalidReason(_))
        ));
        assert!(matches!(
            validate_reason("has space"),
            Err(ClientError::InvalidReason(_))
        ));
        assert!(matches!(
            validate_reason(&"a".repeat(65)),
            Err(ClientError::InvalidReason(_))
        ));
    }

    #[test]
    fn poison_sets_flag_and_class() {
        let (frame, kind) = settlement(
            4,
            9,
            &Decision::Poison {
                reason: Some("demo_poison".to_string()),
            },
        )
        .expect("reason");
        assert!(matches!(kind, SettleKind::Poison));
        match frame.body {
            Some(Body::Nack(nack)) => {
                assert!(nack.poison);
                assert_eq!(nack.class, pb::NackClass::Poison as i32);
                assert_eq!(nack.reason, "demo_poison");
                assert_eq!(nack.batch_id, 4);
                assert_eq!(nack.attempt_id, 9);
                assert_eq!(nack.retry_after_ms, 0);
            }
            other => panic!("expected nack, got {other:?}"),
        }
    }

    #[test]
    fn ack_encodes_attempt_id() {
        let frame = ack(7, 3);
        let mut bytes = Vec::new();
        frame.encode(&mut bytes).expect("encode");
        let decoded = Envelope::decode(bytes.as_slice()).expect("decode");
        match decoded.body {
            Some(Body::Ack(ack)) => {
                assert_eq!(ack.batch_id, 7);
                assert_eq!(ack.attempt_id, 3);
            }
            other => panic!("expected ack, got {other:?}"),
        }
    }

    #[test]
    fn zero_deadline_does_not_renew() {
        assert!(renew_interval(0).is_none());
    }

    #[test]
    fn future_deadline_renews_at_half_the_lease() {
        let deadline = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis() as u64
            + 1000;
        let half = renew_interval(deadline).expect("interval");
        assert!(half >= Duration::from_millis(1));
        assert!(half <= Duration::from_millis(1000));
    }
}
