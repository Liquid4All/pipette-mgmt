# `POST /api/v1/orgs/{org_id}/descriptor-catalog`

Create a hand-made runtime entry or model entry in one organization. The path
takes the organization identifier (ID), not its slug. The caller needs
`edit_catalog` and membership in that organization, or `edit_any_catalog`.

The JavaScript Object Notation (JSON) body has a `name` and exactly one of these
nonempty ordered arrays:

- `runtimes`: each item is a runtime descriptor, as in a `catalog create` file.
- `models`: each item is `{"quantization": "q4_0", "model": { ... }}`. The
  `model` is the model table of a plan. The `quantization` label matches
  `[a-z0-9_]+(@[a-z0-9_]+)?`, for example `q4_k_m@unsloth`. The server derives
  the format from the model type.

The catalog name grammar: letters, digits, `.`, `_` and `-`, with single
spaces between them, starting with a letter or a digit, at most 200
characters. A name has no `:` or `/`, so `::` and `/` in a selector are
unambiguous.

The optional `family` sets the family of a model entry. It follows the catalog
name grammar. Without it, the family is the text of the name before its first
hyphen. A runtime entry refuses a `family`.

The optional `release_time` follows Request for Comments (RFC) 3339. Runtime
and model members can use vault resources owned by that organization. The
server checks each resource's owner, record, and pinned digest. A resource
that a user owns does not qualify. The server refuses a resource outside the
organization with the same message as a resource that does not exist. A
verified Hugging Face origin also lets a model member name result rows that
use the model's public alias.

A Hugging Face model member must name only public, ungated repositories. The
server asks Hugging Face about each repository without a token and pins each
revision to its commit. A branch such as `main` becomes the commit that it
names at that time. The API refuses a model with an `auth_token`.

```json
{
  "name": "AcmeLM-VL-3B",
  "models": [{
    "quantization": "q4_0",
    "model": {
      "type": "gguf_text", "source": "huggingface", "org": "acme",
      "repo_name": "AcmeLM-VL-3B-GGUF", "path": "AcmeLM-Q4_0.gguf"
    }
  }]
}
```

Use a name that no entry in this organization holds. Tombstoned entries also
reserve their names. Names in another organization or the global catalog do
not prevent creation. The response is the catalog entry view with its complete
`members` list and an `account:<user_id>` creator.

## Statuses

| Status | When |
|--------|------|
| 201 | The API created the entry |
| 400 | The body or a member fails catalog validation, or Hugging Face refuses a repository, or a repository is private or gated |
| 409 | An entry in this organization already holds the name |
| 502 | Hugging Face failed or limited the rate of the requests |
