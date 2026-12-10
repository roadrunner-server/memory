# Changelog

## [6.0.2](https://github.com/roadrunner-server/memory/compare/v6.0.1...v6.0.2) (2026-12-10)


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#278](https://github.com/roadrunner-server/memory/issues/278)) ([93a6837](https://github.com/roadrunner-server/memory/commit/93a6837915963480a0906d64eeb511adc2fe41b3))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job context JSON encoding to `encoding/json/v2`. The JSON encoder encodes nil headers as empty objects and rejects invalid UTF-8 strings. See [PR #265](https://github.com/roadrunner-server/memory/pull/265).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update test dependencies (`goridge/v4` to `v4.0.1`, `http/v6` to `v6.1.2`, `jobs/v6` to `v6.1.2`, `pool/v2` to `v2.0.1`, and `rpc/v6` to `v6.0.1`).
