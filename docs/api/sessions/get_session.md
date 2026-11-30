# `GET /api/v1/sessions/{plan_id}`

The server returns the session that the plan `plan_id` holds. These accounts
read a session:

- The account that opened the session, while it holds `open_sessions`.
- An account that reads the plan of the session
  ([session campaigns](../campaigns.md#session-campaigns)).

## Response

The body is `SessionView`:

- `plan_status` is the status of the plan
  ([plan statuses](../plans.md#plan-statuses)).
- `may_cancel` is true when the caller may request cancellation and the
  campaign allows it.
- `client_id` is the device of the session.
- `max_duration` is the hard limit of the session, in seconds.
- `state` is `waiting`, `ready`, or `ended`.
- `end_cause` tells how the session ended
  ([how a session ends](../sessions.md#how-a-session-ends)). It is `null`
  until the server records the end, or if the session has no end record.
- `remaining_secs` is the number of seconds before the hard limit.
- `ready` is the ready report of the device: `address`, `port`, `login`, and
  `host_key`. The host key is an Ed25519 public key in OpenSSH form.

The `state` changes in this sequence:

1. `waiting`: the session waits for its device. The device can also hold the
   session and start the session environment. `remaining_secs` starts when the
   device takes the session.
2. `ready`: the device reported that the session accepts a login
   ([`PUT /plans/{job_id}/ready`](../../httpapi.md#221-put-plansjob_idready)).
   `ready` tells how to log in.
3. `ended`: the session ended, its plan was cancelled, or its wait expired.

The server returns `remaining_secs` and `ready` as `null` when they do not
apply.

To log in, use the report in these commands:

```sh
ssh -p <port> <login>@<address>
```

The `known_hosts` line of the session is `[<address>]:<port> <host_key>`.

## One `404` for all

The server returns the same `404` for these plans:

- A plan that does not exist.
- A plan that is not a session.
- A session that the caller cannot read.

This response hides whether a session outside the caller's read scope exists.

## Statuses

| Status | When |
|--------|------|
| 200 | The session |
| 400 | `plan_id` in the path contains characters outside `[A-Za-z0-9-]` |
| 403 | The caller holds neither `open_sessions` nor `read_plans` |
| 404 | No such session, or the caller cannot read it ([one `404` for all](#one-404-for-all)) |
