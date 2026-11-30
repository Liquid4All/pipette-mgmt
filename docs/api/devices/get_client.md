# `GET /api/v1/clients/{client_id}`

One client, as `ClientDetail` ([the OpenAPI document](../../httpapi.md#15-the-openapi-document)): the
row [`GET /api/v1/clients`](list_clients.md) lists, and what the caller may do to it
([The scope](../devices.md#the-scope)), so a page draws the forms the routes would take.
Same gate. Drawn, not enforced: each write decides again.

`may_open_session` indicates whether the caller and device meet the session
eligibility checks for [`POST /api/v1/sessions`](../sessions/open_session.md).
The server must enable session filing. The
caller's `open_sessions` or `open_any_sessions` must reach the device. The
device must have approved status and hold `host_sessions` and `perform_work`.
If the caller already has a session campaign in their organization, it must
be active.

`backlog_by_campaign` is the device's backlog by campaign
([what a device row carries](../devices.md#what-a-device-row-carries)). It names the campaigns that the caller
may read. The field `unreadable_job_count` sums the jobs of all other campaigns. It is
`null` before the first count, or if the server cannot read the count.

The static path [`/api/v1/clients/capabilities`](get_capability_vocabulary.md) takes precedence over
`{client_id}`.

"Out of reach" and "does not exist" are one answer.

## Statuses

| Status | When |
|--------|------|
