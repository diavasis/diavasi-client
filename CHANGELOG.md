# Changelog

## 0.2.0

- Copy `diavasi.data.v1` from server tag v0.16.0. `RecordBatch` carries `attempt_id` and `lease_deadline_unix_ms`. `Ack` carries `attempt_id`. `Nack` and `Renew` are new.
- Ack each batch with that batch's attempt id. A handler may instead Retry, RetryAfter, or Poison. Exactly one Ack or one Nack is sent per batch.
- Reject a reason locally unless it is empty or at most 64 bytes of `[a-z0-9_.-]`. Nothing is sent. The error is `ClientError::InvalidReason`.
- `on_handler_error` is `raise` (default), `retry`, or `poison`. `raise` propagates and closes the stream with no Nack. `retry` and `poison` Nack with reason `handler_error`.
- `auto_renew` (default false) sends Renew halfway through a non-zero lease, then every L/2, while the handler runs. A zero deadline does not renew.
- Nack and Renew need a server at 0.15.0 or newer. RetryAfter needs 0.16.0 or newer. The client does not sniff the server version.

## 0.1.0

- First publish. Hello, JoinGroup, FlowControl, Ack, Heartbeat, and Leave against server tag v0.13.0.
