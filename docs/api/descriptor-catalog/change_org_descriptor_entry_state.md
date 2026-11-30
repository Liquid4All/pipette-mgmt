# `POST /api/v1/orgs/{org_id}/descriptor-catalog/{name}/state`

Change a runtime or model entry's state in the named organization. The path takes the
organization identifier (ID) and an unqualified catalog name. The caller needs
`edit_catalog` and membership, or `edit_any_catalog`.

Send one of these bodies:

- `{"action":"pin"}` or `{"action":"hide"}` requires an active entry.
- `{"action":"unpin"}` requires a pinned entry.
- `{"action":"unhide"}` requires a hidden entry.

Each action checks the current state before the change.

To permanently tombstone the entry, send
`{"action":"tombstone","confirmation":"<stored name>"}`. The confirmation
must match the stored name exactly, including its letter case. You cannot
recreate a tombstoned name in the same organization. A tombstone is for a
wrong descriptor. For a typo in a name, use
[`rename_org_descriptor_entry`](rename_org_descriptor_entry.md). For a typo in
a quantization label, use
[`relabel_org_descriptor_member`](relabel_org_descriptor_member.md). For a
wrong member of an entry with other members, use
[`remove_org_descriptor_member`](remove_org_descriptor_member.md). For an
entry that holds another flavor or quantization of another hand-made entry, rename it
to that entry's name, which merges the two.

## Statuses

| Status | When |
|--------|------|
| 204 | The state changed |
| 400 | The body is invalid or tombstone confirmation is absent or wrong |
| 409 | The entry is tombstoned or the current state does not allow the action |
