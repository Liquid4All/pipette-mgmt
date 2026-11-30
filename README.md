# pipette-mgmt

A Rust/axum HTTP service that runs benchmarks of models on edge devices. It
serves the benchmark catalog, files **plans** (the jobs a benchmark sweep
expands to) into **campaigns** that keep them revisable, queues the jobs, and
hands them to registered **devices**, which run them and submit measurements.
It scores eval completions through an upstream scoring service and writes the
results to a Parquet warehouse.

**Users** sign in, belong to **organizations**, and are granted permissions;
an organization owns the devices, campaigns and vault resources. The **vault**
holds private artifacts, such as a customer's own model weights, and serves them
only to their organization's devices. The **console app** at `/app/` is the web UI over the same API
([ui/README.md](ui/README.md)). Records
(accounts, organizations, devices, plans, campaigns, vault records) live on
PostgreSQL; the queue, submissions, warehouse and blobs live on an object store.

This is the server. The devices run the client, from the
[pipette-clients repo](https://github.com/Liquid4All/pipette-clients).

## Quick start

```bash
cargo build --release

# Copy the example config and seed the benchmark catalog. The asr_eval
# entries are organization data, not in this repository: a deployment puts
# each into its organization's private catalog with
# `pipette-mgmt orgs benchmarks put <org> <file>`.
cp examples/config.toml config.toml
mkdir -p sample_data
cp -r examples/benchmarks sample_data/benchmarks

# Start the HTTP server
./target/release/pipette-mgmt --config config.toml serve

# Process pending submissions (run via cron)
./target/release/pipette-mgmt --config config.toml process-submissions

# Score eval submissions, if enabled (run via cron)
./target/release/pipette-mgmt --config config.toml score-eval
```

The config path can also be set via `PIPETTE_MGMT_CONFIG` env var. See
[examples/config.toml](examples/config.toml) for a local starter config,
[crates/pipette-core/src/config.rs](crates/pipette-core/src/config.rs) for every
key, and [docs/operations.md](docs/operations.md) for production configuration
and scheduling.

## Documentation

Start with [architecture.md](docs/architecture.md) (the processes) and
[topology.md](docs/topology.md) (who exists, owns and may do what).
[CONTRIBUTING.md §4](CONTRIBUTING.md#4-where-documentation-lives) says what each
kind of document holds.

| Topic | Home | Also |
|---|---|---|
| `/api/v1` routes | [docs/api/](docs/api/), compiled into the OpenAPI document (`GET /api/v1/openapi.json`, rendered at `/docs/`, or `pipette-mgmt openapi --site`) | |
| Device protocol | [httpapi.md](docs/httpapi.md): what every route shares and the device routes | [client-integration.md](docs/client-integration.md): what a client implements |
| Identity, signing, permissions | [authentication.md](docs/authentication.md) | |
| Plans | [plan-ingestion.md](docs/plan-ingestion.md): expansion, ingestion rules, capability matching | |
| Job queue and claims | [queue.md](docs/queue.md) | |
| Records and object-store layout | [storage.md](docs/storage.md) | |
| Results warehouse | [warehouse.md](docs/warehouse.md) | [adding-a-metric.md](docs/adding-a-metric.md): a new measured field and its metric |
| Benchmarks and their payloads | [benchmarks.md](docs/benchmarks.md) | eval methodology in [docs/methodology/](docs/methodology/) |
| Private artifacts | [vault.md](docs/vault.md) | |
| Descriptor names | [descriptor-catalog.md](docs/descriptor-catalog.md) | |
| Corpora for clients | [dataset-delivery.md](docs/dataset-delivery.md) | |
| Scoring | [scoring-service.md](docs/scoring-service.md) | |
| Commands | [cli.md](docs/cli.md) | config keys in [config.rs](crates/pipette-core/src/config.rs) |
| Deployment, scheduling, runbooks, rollback | [operations.md](docs/operations.md) | |
| Building, testing, CI | [development.md](docs/development.md) | [ci/README.md](ci/README.md) for the checks |
| The console | [ui/README.md](ui/README.md) | |
| License notices | [third-party-attribution.md](docs/third-party-attribution.md) | |

Design notes for work not yet built go in `docs/design/`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local development, CI, and pull
request conventions. Please also review the [Code of Conduct](CODE_OF_CONDUCT.md)
and [Security Policy](SECURITY.md) before participating.

## License

Copyright 2026 Liquid AI, Inc.

Licensed under the Apache License, Version 2.0 (the "License"). You may not use
this project except in compliance with the License. You may obtain a copy of the
License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software distributed
under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.

See also [LICENSE](LICENSE), [NOTICE](NOTICE), and
[THIRD-PARTY-LICENSES.md](THIRD-PARTY-LICENSES.md).
