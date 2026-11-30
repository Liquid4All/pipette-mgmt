# `POST /api/v1/sessions/{plan_id}/cancel`

The server records a cancellation request for the session that the plan
`plan_id` holds. These accounts cancel a session:

- The account that opened the session, while it holds `open_sessions`.
- An account that holds `cancel_any_sessions`. This permission cancels every
  session.

[`POST /api/v1/plans/{plan_id}/cancel`](../plans/cancel_plan.md) does not
cancel a session.

The route writes the same cancellation marker as the plan cancellation route.
The next `queue-maintenance` run ends the session. The response body is
`PlanCancelRequested`. The server writes no new marker if a caller repeats the request.

The server returns the same `404` for a plan that does not exist, a plan that
is not a session, and a session that the caller cannot cancel.

## Statuses

| Status | When |
|--------|------|
| 202 | The server accepted this cancellation request or an earlier one |
| 400 | `plan_id` in the path contains characters outside `[A-Za-z0-9-]` |
| 403 | The caller holds neither `open_sessions` nor `cancel_any_sessions` |
| 404 | No such session, or the caller did not open it and does not hold `cancel_any_sessions` |
| 409 | The session ended: its plan is `complete`. Or an operator locked the session campaign |
