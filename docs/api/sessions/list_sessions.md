# `GET /api/v1/sessions`

The server lists the sessions of the fleet, the newest request first. It reads
each session from its audit entries ([the session history](../sessions.md#the-session-history)).
The route needs `read_clients`, because each session names a device
([fleet disclosure](../devices.md#fleet-disclosure)).

Use the standard [pagination parameters](../../httpapi.md#13-pagination).
Each filter keeps only the sessions that match it:

- `user_id`: the sessions of this session user.
- `client_id`: the sessions on this device.

## Response

The body is a page of `SessionHistoryRow`:

- `plan_id` is the plan that holds the session.
- `user_id` is the session user.
- `client_id` is the device of the session.
- `max_duration` is the hard limit of the session, in seconds.
- `requested_at` is the time of the request.
- `started_at` is the time when the device took the session.
- `end_cause` tells how the session ended
  ([how a session ends](../sessions.md#how-a-session-ends)).
- `duration_secs` is the number of seconds from the start to the end.

`started_at` is `null` until the device takes the session. `end_cause` and
`duration_secs` are `null` until the session ends. A session that ended before
a device took it has an `end_cause` and a `null` `duration_secs`.

## Statuses

| Status | When |
|--------|------|
| 200 | A page of sessions, the newest request first |
| 400 | The request contains an invalid `user_id`, `client_id`, `limit`, or `cursor` |
| 403 | The caller does not hold `read_clients` |
| 404 | The server keeps no audit log: it has no `[database]` |
