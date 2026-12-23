# Changelog

## [6.0.3](https://github.com/roadrunner-server/memory/compare/v6.0.2...v6.0.3) (2026-12-23)


### Bug Fixes

* **memorykv:** use duration-based timers and expire past TTLs ([c40adc1](https://github.com/roadrunner-server/memory/commit/c40adc1848a5de1e5822a093de7eb8e041755e9e))
* **memorykv:** use duration-based timers and expire past TTLs ([c40adc1](https://github.com/roadrunner-server/memory/commit/c40adc1848a5de1e5822a093de7eb8e041755e9e))
* **memorykv:** use duration-based timers and expire past TTLs ([b5fcd02](https://github.com/roadrunner-server/memory/commit/b5fcd022a931fa5b220175f97f77ffd9bbec4c36))

## 6.0.2 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate in-memory job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, allocate nil header maps in `Item.Requeue` before copying, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #278](https://github.com/roadrunner-server/memory/pull/278) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update OpenTelemetry packages to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate job context JSON encoding to `encoding/json/v2`. The JSON encoder encodes nil headers as empty objects and rejects invalid UTF-8 strings. See [PR #265](https://github.com/roadrunner-server/memory/pull/265).
- 📦 **Dependencies**: Update `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update test dependencies (`goridge/v4` to `v4.0.1`, `http/v6` to `v6.1.2`, `jobs/v6` to `v6.1.2`, `pool/v2` to `v2.0.1`, and `rpc/v6` to `v6.0.1`).
