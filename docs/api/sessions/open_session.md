# `POST /api/v1/sessions`

The server files a session on the device that `client_id` identifies. The
account's [session campaign](../campaigns.md#session-campaigns) holds the plan
for that job. The first session creates the campaign. The caller needs
`open_sessions` for devices that their organization owns. Other devices
require `open_any_sessions`
([who may do what](../sessions.md#who-may-do-what)).

The server builds the job body:

- `clients` names the device.
- `spec.benchmark` is `session`.
- `spec.max_duration` is the smaller of the request's `max_duration` and the
  server setting `session_max_duration_secs`. A request with no `max_duration`
  gets the setting.
- `spec.authorized_keys` holds the SSH keys that may log in
  ([SSH keys](../sessions.md#secure-shell-ssh-keys)). Each key is one OpenSSH line.
- `spec.image` is the request's `image`, if the request names one.
- `expires_at` is the request's `expires_at`, or 24 hours after the request.
- `merge_duplicates` is `false`, so two sessions never share one job.

The server returns `201` with `plan_id`, `campaign_id`, and the effective
`max_duration` and `expires_at`. Cancel the plan to end the session.

## Statuses

| Status | When |
|--------|------|
| 201 | The server files the session |
| 400 | The body has invalid JSON or an unknown field. The request names an invalid `client_id`, a zero `max_duration`, or a past `expires_at`. The `ssh_public_key` field contains an invalid key or multiple keys. The account has no machine key and the request omits `ssh_public_key`. |
| 403 | The caller lacks `open_sessions`. Or the device is outside the caller's organization and the caller lacks `open_any_sessions`. Or the account belongs to no organization |
| 404 | No such device |
| 409 | The device lacks approved status, `host_sessions`, or `perform_work`. An operator locked or archived the session campaign. If another request updated the current plan during filing, send the request again. |
| 503 | The server configuration omits `session_max_duration_secs` |
