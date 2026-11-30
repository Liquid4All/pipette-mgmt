# Sessions

A **session** gives one person exclusive, time-limited remote access to one
device. A session plan contains one job with the
[`session` benchmark](../benchmarks.md#215-session). The server files the plan
in the account's [session campaign](campaigns.md#session-campaigns).

- [`POST /api/v1/sessions`](sessions/open_session.md) files a session.
- [`GET /api/v1/sessions/{plan_id}`](sessions/get_session.md) reads a session.
- [`POST /api/v1/sessions/{plan_id}/cancel`](sessions/cancel_session.md)
  cancels a session.
- [`GET /api/v1/sessions`](sessions/list_sessions.md) lists the sessions of
  the fleet.

## Who may do what

- `open_sessions` opens a session on a device that the organization of the
  account owns. It also reads and cancels the sessions that the account
  opened.
- `open_any_sessions` opens a session on every device.
- `cancel_any_sessions` cancels every session.
- An account with `read_clients` can list the sessions of the fleet
  ([the session history](#the-session-history)).
- Only a person holds these permissions. No permission group below
  `server_admin` includes them.

When a request uses `open_sessions`, the device can claim the job only while
it belongs to the organization that filed the session.

The plan read permissions of the organization apply to the plan of a session
([session campaigns](campaigns.md#session-campaigns)). A member with
`read_plans` reads the session. The plan cancel route does not cancel a
session.

## The device

The device needs approved status. It also needs the `host_sessions` and
`perform_work` permissions ([device permissions](devices.md#device-permissions)). The
session job names the device in `clients`, so no other device claims it. The
queue ranks a session ahead of every benchmark job of the device. The device
finishes its current benchmark before the session starts.

## Secure Shell (SSH) keys

The server writes the SSH keys that may log in to the job `spec`, as
`authorized_keys`:

- Each machine key of the account: a registered key with no `expires_at`. An
  Ed25519 key of the account is a valid SSH key.
- The `ssh_public_key` of the request, if the request names one.

A key with an `expires_at` signs in one browser, and the browser keeps its
private key. SSH cannot use such a key, so the server leaves it out.
Include `ssh_public_key` if your account has no machine key, including if
you sign in only through Clerk.

## The ready report

When the session accepts a login, the device sends the ready report
([`PUT /plans/{job_id}/ready`](../httpapi.md#221-put-plansjob_idready)). The
report holds the address, the port, the login name, and the Ed25519 SSH host key. The
session read route gives the report to the session user.

## The limits

- **The hard limit.** The job's `spec.max_duration` limits the session duration
  in seconds. `session_max_duration_secs` sets the maximum value. The server
  refuses session heartbeats after the hard limit
  ([client integration §5](../client-integration.md#5-error-handling-and-retries)).
- **The wait.** The `expires_at` of the job is how long the session waits for
  its device. The default is 24 hours after the request.

## The session history

The server writes an [audit entry](orgs.md#the-audit-log) at each of these
session events.

| Entry | When | What it records |
|-------|------|-----------------|
| `session_requested` | The session route files the session | The session user, the device, and the hard limit |
| `session_started` | A claim gives the device the session's lease | The start of the lease |
| `session_ended` | The session ends | The cause, and the seconds from the start to the end |

Each entry names the plan, the job, the session user, and the device. Each
session gets one entry of each kind at most.
[`GET /api/v1/sessions`](sessions/list_sessions.md) lists the sessions from
these entries. The warehouse does not record every session: a cancel leaves
no record there ([session submission fields](../benchmarks.md#215-session)).

### How a session ends

| `cause` | What ended the session |
|---------|------------------------|
| `exited` | The session user ended the session from inside |
| `hard_limit` | The device ended the session at its hard limit |
| `cancelled` | A cancel. `queue-maintenance` records the end when it removes the job |
| `lease_lost` | The device lost its lease. A lease release, a device profile change, or an administrator's action on the device can also cause lease loss |
| `failed` | The device reported a failure, or the server found that no device can take the session |
| `expired` | No device took the session before its `expires_at` |

The device names `exited` or `hard_limit` in the `session_end` field of its
result. If the result has no `session_end`, the server compares the time from
the start with the hard limit. The duration starts at the start of the lease.
For a lost lease, the duration ends at the expiry of the last lease.

## Enable session filing

The server files no session while its config leaves `session_max_duration_secs`
unset. [Operations §3.6](../operations.md#36-roll-out-session-queue-rules)
gives the rollout steps.
