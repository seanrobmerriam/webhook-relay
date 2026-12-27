# webhook-relay

A webhook relay API in Rust. It takes in events, signs each delivery
following the [Standard Webhooks](https://www.standardwebhooks.com/) spec,
retries failures with exponential backoff and replays failed deliveries on
request.

Work in progress. The API contract is in [docs/API.md](docs/API.md).

```sh
cargo test
cargo run   # listens on 0.0.0.0:8080, override with BIND_ADDR
```
