# `GET /api/v1/clients`

List the fleet. The HTTP form of `pipette-mgmt clients list`, and the
counterpart of [`GET /clients/me`](../../httpapi.md#23-get-clientsme): that route is a *device*
reading its own record, and this is an operator reading the fleet
([fleet disclosure](../devices.md#fleet-disclosure)).

`GET /api/v1/clients/capabilities` groups these flags by namespace and reports their
client counts across the fleet
([`GET /api/v1/clients/capabilities`](get_capability_vocabulary.md)). That route takes the same
fleet grant and the same `status` filter. Use `GET /api/v1/clients/capabilities` to
prepare a job's `requires` set. Use the client routes to identify clients with
a specific flag.

## Query parameters

The OpenAPI document ([the OpenAPI document](../../httpapi.md#15-the-openapi-document)) lists the parameters,
the repeatable capability and tag filters among them, with the paging of
[pagination](../../httpapi.md#13-pagination). An absent `status` means **every** status on this
route. `owned` and `org_id` are one choice: both together are a `400`.

The `org_id` filter accepts the caller's own organization. With `read_any_orgs`,
it accepts any organization. Like
[`GET /api/v1/orgs/{org_id}/clients`](list_org_clients.md), this endpoint returns
`404` if the organization does not exist or the caller cannot access it.

On [`GET /api/v1/campaigns`](../campaigns/list_campaigns.md), `org_id` limits the
results to one organization. The campaign endpoint returns an empty page if the
caller cannot access that organization.

**The app's fleet pages default to `approved` where this route defaults to
neither.** A fleet is read to see what can take work, so that is the page a
reader wants; narrowing a published JSON listing by default would quietly drop
rows from a program that was reading them all. The two are told apart by whether
`status` is present: absent takes the surface's default, and an explicitly empty
`status=` is a reader clearing the filter and means every status on both.

A selective filter can make the server read many more records than it
returns ([pagination](../../httpapi.md#13-pagination)). The cursor identifies the last key examined,
including one whose record did not match, so the next page resumes without
rescanning it.

Whitespace separates the flags in one occurrence. A comma cannot separate them:
a canonical flag can contain one, such as `device:iphone14,2`. For example,
`?any_of=gpu:a17pro+gpu:a18pro&any_of=runtime:llama_cpp` specifies two groups.
A flag must be canonical. The route rejects a flag that is not canonical with
`400`. A byte-exact capability comparison does not find such a flag.

**A capability query without `requires` matches nobody.** Every other clause
only narrows. The scheduler applies the same rule, so this route and
`clients list` agree. For example, `?any_of=gpu:a17pro` returns `200` with empty
`items`.

**Ordered ascending by `client_id`.** A client id is a `sha256` digest, so the
order carries no meaning of its own. What it has is stability: a row's page
never shifts because a machine elsewhere re-registered. Ordering by
registration time would read every record on every request.

## Response

The [pagination](../../httpapi.md#13-pagination) envelope, whose `items` are `ClientListRow`s in
the OpenAPI document ([the OpenAPI document](../../httpapi.md#15-the-openapi-document)): the stored client
record, plus what the server reads beside it (derived capabilities, tags,
permissions, the reindex flag, `last_seen_at` and `backlog`; see
[what a device row carries](../devices.md#what-a-device-row-carries)).
`contact_email` is there only for a caller that administers the device:
`manage_clients` over its organization's devices, or `manage_any_clients`
([visibility](../devices.md#what-a-device-row-carries)).

Unlike `GET /clients/me`, an unset `device_*` field is **omitted** rather than
emitted as `null`. That route is a published contract the `pipette-clients` crate
deserializes; this one is read by a human, for whom a field a machine never set
is noise.

## Statuses

| Status | When |
|--------|------|
| 200 | The [pagination](../../httpapi.md#13-pagination) envelope of `ClientListRow`s |
| 400 | `status` is invalid, `owned` is not `true` or `false`, `org_id` is not an `org_…` id, both `owned` and `org_id` are present, `limit` is zero or above the configured maximum, `cursor` is malformed, a tag is invalid, a capability flag is not canonical, or a flag list is empty |
| 403 | The caller has neither `read_clients` nor `read_any_clients` |
| 404 | The organization named by `org_id` does not exist, or the caller cannot access it |
