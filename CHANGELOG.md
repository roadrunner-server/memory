# Changelog

## [6.0.4](https://github.com/roadrunner-server/memory/compare/v6.0.3...v6.0.4) (2026-12-29)


### Miscellaneous Chores

* **deps:** update endure to v2.7.3 ([ac0b4ab](https://github.com/roadrunner-server/memory/commit/ac0b4ab19a69340288257746e2af6e0988ddab27))

## 6.0.3 (2026-12-23)

### 🎯 Core

- 🐛 **KV memory TTL timers**: Replace per-key ticker goroutines in `memorykv` with `time.Time` deadlines and `time.AfterFunc` timers. Preserve sub-second `time.Duration` precision in `Set` and `MExpire` so 1-second RFC 3339 TTLs expire on time. Delete keys when the remaining TTL is zero or negative, and skip storage. Preserve stored values in `MExpire` and add deterministic `testing/synctest` and RPC regression tests. See [PR #282](https://github.com/roadrunner-server/memory/pull/282) and [roadrunner#2502](https://github.com/roadrunner-server/roadrunner/issues/2502).
- 📦 **Dependencies**: Update `google.golang.org/genproto`, test dependencies, and GitHub Actions workflows.

## 6.0.2 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate in-memory job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, allocate nil header maps in `Item.Requeue` before copying, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #278](https://github.com/roadrunner-server/memory/pull/278) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job context JSON encoding to `encoding/json/v2`. The JSON encoder encodes nil headers as empty objects and rejects invalid UTF-8 strings. See [PR #265](https://github.com/roadrunner-server/memory/pull/265).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update test dependencies (`goridge/v4` to `v4.0.1`, `http/v6` to `v6.1.2`, `jobs/v6` to `v6.1.2`, `pool/v2` to `v2.0.1`, and `rpc/v6` to `v6.0.1`).
