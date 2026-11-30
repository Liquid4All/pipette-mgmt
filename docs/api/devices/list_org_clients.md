# `GET /api/v1/orgs/{org_id}/clients`

The response is a `ClientViewPage` containing every device that the organization
owns in one page ([pagination](../../httpapi.md#13-pagination)). If you named
your organization by handle, get its `org_id` from
[`GET /api/v1/users/me`](../users/get_own_user.md). If you have roster access to
the target organization, you can also get its ID from
[`GET /api/v1/orgs/{org_id}`](../orgs/get_org.md) or a member row in
[`GET /api/v1/orgs/{org_id}/users`](../orgs/list_org_users.md).

The endpoint returns the organization's client records. It includes
`contact_email` only if the caller can administer devices in that organization
([device field visibility](../devices.md#what-a-device-row-carries)).
The caller can read its own organization's devices with `read_clients`.
The caller also needs `read_any_orgs` to read another organization's devices.

## Statuses

| Status | When |
|--------|------|
| 200 | The organization's devices, in one page |
| 400 | `org_id` is neither an organization id nor a handle |
| 403 | The caller lacks `read_clients` |
| 404 | The organization does not exist, or the caller cannot access it ([who may do what](../orgs.md#who-may-do-what)) |
