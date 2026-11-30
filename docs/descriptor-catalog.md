# The descriptor catalog

The catalog gives runtime and model descriptors readable names. This document
holds what the catalog is and why it works the way it does. The mechanics have
one home each: [cli.md `pipette-mgmt catalog`](cli.md#pipette-mgmt-catalog)
for the host commands, [api/descriptor-catalog.md](api/descriptor-catalog.md)
for the routes, [plan-ingestion.md "Catalog names"](plan-ingestion.md#catalog-names)
for names in plans, which take the bare and qualified forms
([`global/<name>`, `<org-slug>/<name>`](api/descriptor-catalog/lookup_descriptor_names.md)),
[storage.md 4.5](storage.md#45-the-descriptor-catalog) and
[4.6](storage.md#46-the-run-evidence-index) for the tables, and
`DescriptorCatalogConfig` in `crates/pipette-core/src/config.rs` for the offer
rules, the importer and expiry. The descriptors themselves are
[warehouse.md](warehouse.md#model_descriptor--runtime_descriptor).

## Why names

- **A descriptor is exact, but a person cannot read it.** A plan, a job and a
  result row each carry the full runtime and model descriptors, for example
  `{"flavor":"macos-arm64","repository_url":"github.com/ggml-org/llama.cpp","repository_version":"b11669","source":"github_release","type":"llamacpp_cli_stock_tools"}`.
- **Upstream versions do not tell a person what they are.** llama.cpp publishes a
  `b<N>` build several times a day, and forks use git revisions such as
  `23dff81c4`. A stable release such as `v0.7.0` ships no binaries. Its only
  asset, `nightly-tag.txt`, names the `b<N>` build at the same commit.
- **One version is many descriptors.** A llama.cpp build is one descriptor per
  flavor, and a release has about 30 flavors.
- **Nobody could ask what is available.** The catalog lists the runtimes and
  models that a user can name, and which of them a given device can run.

## Principle

**A catalog name is a label on descriptors. It never replaces them.** Plans, jobs
and result rows carry the full descriptor and its digest. The catalog adds a
readable name on top.

| Property | Because |
|---|---|
| A new member never changes the member that a name selects for a device | a new member can only go at the end of the precedence |
| A result row shows which build ran | a row shows `name::flavor`, never the bare name |
| The catalog only names builds | the catalog stores no claim about success; run evidence comes from result rows and never selects an entry |
| Results from before the catalog can get names | the console looks up names by descriptor digest, exactly or through a vault model's verified Hugging Face alias |
| A stored plan never changes meaning | ingestion replaces each name with its descriptor before it stores the plan, so a later rename does not touch it |
| A device is offered only what it can run | offer rules deny by default |
| A name means the same thing to every reader of its scope | each scope has one namespace, and a reader outside an organization sees the qualified name |
| Catalog reads follow their scope | a global name names only public artifacts. Only the members of an organization and the holders of `edit_any_catalog` read an org entry |
| A plan that gives a name makes the same jobs as a plan that gives the descriptor | the catalog adds no eligibility clause and changes no matching rule |

**The catalog does not change matching or eligibility.** These stay exactly as
[plan-ingestion.md](plan-ingestion.md) describes them:

- the eligibility clauses of a job: `requires`, `any_of`, `clients`,
  `excludes`, `not_all_of` and `exclude_clients`;
- capability matching, which decides which device can claim a job;
- the planner's capability rules, which add `any_of` groups at expansion.

The catalog's own rules, the offer rules in the server configuration, decide
only two things: which members the catalog offers to a device, and which member
a name selects. A job never reads an offer rule.

## Reasons

- **The release time, not the creation time, orders the lists and drives
  expiry.** An entry from a backfill can name a release that is months older
  than the entry.
- **Docker vLLM and uv vLLM are separate entries.** They are different engines
  that give different numbers, and all members of one entry share one runtime
  type and one upstream version.
- **Importer patterns are reserved in the global scope only.** A reserved
  pattern stops a global hand-made name from colliding with a name that an
  importer creates later, and an importer writes only global entries.
- **Ingestion refuses rather than guesses.** An error that asks the author to
  choose is better than a run on a build that the author did not intend.
- **A row always shows `name::flavor`.** A CPU result and a CUDA result of one
  entry are different measurements.
- **Run evidence never selects an entry and has no hardware classes.** A class
  would make the evidence ambiguous again. If one is needed later, the flags
  that each finished run held (`submission_outcomes.run_flags`) are the input.
- **A quantization belongs to its format.** `q4_0` is a GGUF scheme and `4bit`
  an MLX scheme, so two quantizations in different formats are comparable at
  most, and a plan that compares formats names each member explicitly.
- **A speculative pair is an entry of its own.** The pair is a different
  configuration from the model alone.
- **A model selector always names its format and its quantization.** There is
  no default quantization.
- **A global name names only public artifacts.** A global name for a private
  artifact would show its existence to every reader. A repository that becomes
  private or gated after a global entry is created keeps its name, because the
  name showed nothing that was not public when the operator created it.

### Offer rules

- **Offer rules live in the server configuration.** The configuration is kept
  in git with the rest of the deployment, so a rule change has a review and a
  history. A rule describes hardware, and new hardware arrives faster than
  server releases.
- **They deny by default.** A member with no rule is not offered, so no
  exclusion rules are needed.
- **A rule change applies to every entry at once.** A rule is a fact about
  which build runs where, so a wrong rule was wrong for every old entry too,
  and the member a name selects can change with it.
- **The offer check runs at filing, and the job carries no offer rule.** A
  device can still claim the job later when the check no longer holds, as it
  can for a descriptor that an author writes; the client refuses a build it
  cannot run when it installs it.

The recommended rules for the two Apple runtimes:

- **Desktop MLX:** runtime type `mlx_macos_pipette`, flavor `macos-arm64`,
  requiring `os:macos` and `runtime:mlx`. MLX runs only on Apple silicon, so
  `runtime:mlx` also selects the architecture.
  [client-integration.md](client-integration.md) defines when a client reports
  that flag. Before you enable the rule, check that the desktop clients in the
  deployment report it.
- **Apple Foundation:** runtime type `apple_foundation` with no flavor,
  requiring `os:ios` and listing in `any_of` the iPhones that the planner's
  capability rules accept for Apple Foundation, the iPhone 15 Pro and each
  newer one. The offer then agrees with the jobs a plan makes. Add each new
  iPhone to the list.

A rule for an iOS app runtime can require `os:ios` or a `device:` flag, but not
a `chip:` flag. The iOS app derives its chip from a table of known models and
sends the raw machine identifier for a device newer than the table, and
`pipette-ios-proxy` sends no chip until it knows one, so the `chip:` flags of
iOS devices do not have one form.

A device behind `pipette-ios-proxy` reports the union of the runtime builds in
the app builds that its pool holds. The proxy installs the app whose runtime
the claimed job names, so the offered set does not shrink to whichever app is
installed now.

### The importer

- **A daily entry needs a complete build.** It names the newest build of the
  UTC day that has every flavor the importer tracks. A build with an absent
  flavor can be a broken build, so a day with no complete build gets no entry.
- **A daily build must be a few hours old**
  (`llamacpp_min_build_age_secs`). GitHub publishes a release before CI has
  uploaded all of its assets, so a younger build can look incomplete.
- **An unknown asset does not fail the run.** Upstream adds build variants
  often: on 2026-10-21, build `b11669` had 7 assets that the flavor table did
  not know, such as `ubuntu-cuda-13.4-x64`. The run records the asset and
  creates the entry from the known flavors. When a variant is needed, an
  operator adds its flavor to the table, and the next run or a `catalog
  refresh` adds the member.
- **The console warns when the last successful import is more than 36 hours
  old.** New entries keep appearing from earlier runs, so nothing else shows
  that the importer stopped.
- **Daily entries apply only to llama.cpp.** No other upstream publishes
  faster than about every two weeks.

### Renames and merges

- **A rename can merge two entries.** An operator sometimes creates an entry
  under a wrong name for another flavor or quantization of an existing
  hand-made entry. Renaming it to that entry's name moves its members to the
  end of the target, so a name that resolved before resolves to the same
  member after. A member with the same digest under a different label refuses
  the merge: relabel it first.
- **A rename changes the meaning of a plan file kept outside the server.** A
  stored plan holds descriptors, so it does not change. A copy kept elsewhere
  still gives the old name, which is then unknown, selects the global entry of
  that name, or selects an entry that took the name later.
- **A tombstone is for a wrong descriptor.** A typo in a name or a label is a
  rename or a relabel, a wrong member is a member removal, and another flavor
  or quantization of an existing entry is a merge.

## Model families

**A model entry belongs to one family, for example `LFM2.5`.** The model
pickers of the iOS and Android apps group entries by family, so a long list of
models becomes a short list of families. An operator can set the family of an
entry, for example to put `LFM2`, `LFM2.5` and `LFM3` in one `LFM` family. The
store keeps only the family that an operator set, so a rename changes the
default family.

**A family can have a logo**, one for each scope and family. An org entry uses
its organization's logo and falls back to the global one.

- A logo URI can be a data URI that holds the image, so a logo needs no image
  host. A remote logo is under `https://pipette.liquid.ai/logos/`, the one
  remote image source that the content security policy of the web console
  admits.
- A catalog read gives the SHA-256 of the logo URI instead of the URI. Several
  entries in a family can share a large data URI, and the digest keeps the
  response small. A changed logo has a new digest.
- The logo routes set `Cache-Control: private, no-store`, so an HTTP cache
  fetches the logo again under the caller's current access.
- A client shows a logo URI as an image only, because an SVG image can hold a
  script.
- The audit event for a logo change holds the whole URI, so an operator can
  see the logo that a change set. The log event gives only the digest.
- A logo can be set only for a family that a live model entry in the scope
  has. This catches a typo in the family. A logo stays after the last entry of
  its family is renamed or tombstoned, and has no effect until an entry has
  the family again.
- A move of an org entry to global scope copies the organization's logo for
  the family to global, unless global has one, so the entry shows the same
  logo after the move.

## What is deliberately not here

- **No global names for vault resources, private models or gated models.** An
  org entry can name the organization's own private artifacts.
- **No names for flags.** A name covers a descriptor. A name that covered
  `runtime_flags` too would repeat the flags in a longer string.
- **No names for one account.** An entry belongs to the global scope or to one
  organization. Every account belongs to an organization, and reads the
  global names and its organization's.
- **No move from global scope into an organization.** An operator can move an
  org entry to global scope
  ([`catalog move-to-global`](cli.md#pipette-mgmt-catalog)), but a global
  entry stays global. An organization that wants its own name for a global
  build creates an org entry with the same members, and the two names are
  synonyms.
- **No names in `requires`.** A plan selects a build when it names an entry, so
  a name in `requires` would add nothing.
- **No writes to global entries over HTTP.** `edit_catalog` and
  `edit_any_catalog` change org entries only. A global name is visible to every
  account, and the host CLI already has the authority.
- **No general digest aliases for display** (PIP-783, canceled). Only a vault
  model member carries an alias, its verified Hugging Face digest.
- **No artifact cache.** A copy of each build that ran is a separate design.

## Open

- **A scheduled importer run** in the deployment, with an alarm for a stale run
  (PIP-821).
- **An OVMS source for the importer** (PIP-786).
- **Two editing modes for a plan revision**, the stored document and a named
  view (PIP-787).
- **Lock targets and offer rules.** A uv runtime has no release artifact: its
  identity is a fully pinned requirements body, compiled for each target and
  fixed into the entry when it is created, because the transitive pins change
  over time. The compile targets and the offer rules describe the same
  platforms. One configuration section can possibly produce both, so that they
  cannot disagree.
- **Image digests.** A Docker tag can move, and a catalog name must not change
  meaning. A Docker descriptor needs an image digest before the catalog can
  name Docker builds. That is a change to the plan types.
- **A patch release after a newer release.** An upstream can publish
  `v2.4.1` after `v2.5.0`. By release time, `v2.4.1` is the newer of the two,
  so it can push `v2.5.0` out of "the two newest". The two-month window makes
  this rare. If it causes a problem, "newest" can use the version order for
  the upstreams whose versions sort.
- **Runtimes without a flavor.** `::` selects a member by its flavor. Some
  runtime types name their build target in another field: a uv vLLM runtime
  has `build`, and a uv ONNX GenAI runtime has `execution_provider`. Each
  runtime type needs one defined member key for `::` and for display.
