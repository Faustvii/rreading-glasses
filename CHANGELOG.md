# Changelog

## [1.5.1](https://github.com/Faustvii/rreading-glasses/compare/v1.5.0...v1.5.1) (2026-12-15)


### Bug Fixes

* **gr:** treat Goodreads' plain-text "Page not found" as not-found ([#70](https://github.com/Faustvii/rreading-glasses/issues/70)) ([50d8ae1](https://github.com/Faustvii/rreading-glasses/commit/50d8ae154149aafe6bf702dc894b237c2772a20d))
* **infrastructure:** make the docker-compose stack start and use the fork's image ([#68](https://github.com/Faustvii/rreading-glasses/issues/68)) ([b92ed4b](https://github.com/Faustvii/rreading-glasses/commit/b92ed4b8cf4a4cb2863a992f2b83dfdadf18f043))

## [1.5.0](https://github.com/Faustvii/rreading-glasses/compare/v1.4.0...v1.5.0) (2026-12-14)


### Features

* **gr:** continue truncated author catalogues from the legacy XML author list ([#66](https://github.com/Faustvii/rreading-glasses/issues/66)) ([8fd7cc0](https://github.com/Faustvii/rreading-glasses/commit/8fd7cc0f3803f5c667527b8279cef709fe36cbdd))


### Bug Fixes

* **gr:** skip invalid books and replace a gone cached best book ([#65](https://github.com/Faustvii/rreading-glasses/issues/65)) ([60a347f](https://github.com/Faustvii/rreading-glasses/commit/60a347f1b09b2fbbfce3913be0768b15063c2a4b))

## [1.4.0](https://github.com/Faustvii/rreading-glasses/compare/v1.3.0...v1.4.0) (2026-12-14)


### Features

* **gr:** solve WAF challenges on the legacy Goodreads endpoints ([#61](https://github.com/Faustvii/rreading-glasses/issues/61)) ([9fa20bb](https://github.com/Faustvii/rreading-glasses/commit/9fa20bbbc91dab83a7036c18a1a968990f559727))

## [1.3.0](https://github.com/Faustvii/rreading-glasses/compare/v1.2.0...v1.3.0) (2026-11-21)


### Features

* **hardcover:** expose goodreads book ids mapped to a work ([#53](https://github.com/Faustvii/rreading-glasses/issues/53)) ([df3e0f3](https://github.com/Faustvii/rreading-glasses/commit/df3e0f3bc6572e951dffb455e1aed227cba4ffc9))

## [1.2.0](https://github.com/Faustvii/rreading-glasses/compare/v1.1.1...v1.2.0) (2026-11-16)


### Features

* **api:** report author catalog status and finish truncated catalogs ([#48](https://github.com/Faustvii/rreading-glasses/issues/48)) ([65f06db](https://github.com/Faustvii/rreading-glasses/commit/65f06dba3b1a8fa74c2bf24c694811a41f669d94))

## [1.1.1](https://github.com/Faustvii/rreading-glasses/compare/v1.1.0...v1.1.1) (2026-11-14)


### Bug Fixes

* **api:** respect hardcover quotas and preserve interrupted refreshes ([#35](https://github.com/Faustvii/rreading-glasses/issues/35)) ([c94134a](https://github.com/Faustvii/rreading-glasses/commit/c94134aa59fdac366971001f06adacb3a4bc18f9))
* **api:** update denormalization metrics when the queue changes ([#39](https://github.com/Faustvii/rreading-glasses/issues/39)) ([7565085](https://github.com/Faustvii/rreading-glasses/commit/75650851ffd28500aba668a71cad57a7f3ee69f4))

## [1.1.0](https://github.com/Faustvii/rreading-glasses/compare/v1.0.0...v1.1.0) (2026-11-13)


### Features

* **gr:** allow overriding upstream token and host via config ([#6](https://github.com/Faustvii/rreading-glasses/issues/6)) ([05feb35](https://github.com/Faustvii/rreading-glasses/commit/05feb3530eb3d551eeb354f37ef7754c549bf2f3))


### Bug Fixes

* **hardcover:** survive free-tier rate limits (upstream [#596](https://github.com/Faustvii/rreading-glasses/issues/596)) ([#15](https://github.com/Faustvii/rreading-glasses/issues/15)) ([adc0e71](https://github.com/Faustvii/rreading-glasses/commit/adc0e71dfd3b2f7ae71c0af9b04732b1424078e9))
* purge stale cache and port recommendation and logging fixes ([#16](https://github.com/Faustvii/rreading-glasses/issues/16)) ([5436760](https://github.com/Faustvii/rreading-glasses/commit/54367602c1f8dda1d0cff1d9d1c78f6082e2ce10))


### Miscellaneous Chores

* **ci:** fix version tag for release-please ([a8bc3a8](https://github.com/Faustvii/rreading-glasses/commit/a8bc3a8139703aa2d377fb34d5a51b5c06661118))


### Code Refactoring

* use standard library rand for query aliases ([#20](https://github.com/Faustvii/rreading-glasses/issues/20)) ([e9aa354](https://github.com/Faustvii/rreading-glasses/commit/e9aa3543c707dfa2d37151b89119e521248bf007))


### Tests

* bound incremental denormalization assertions ([#19](https://github.com/Faustvii/rreading-glasses/issues/19)) ([0510528](https://github.com/Faustvii/rreading-glasses/commit/0510528c75541ef56efc489eef159705f374e18e))

## 1.0.0 (2026-09-02)


### Features

* add ci container images and release-please workflow ([#1](https://github.com/Faustvii/rreading-glasses/issues/1)) ([045d676](https://github.com/Faustvii/rreading-glasses/commit/045d676b4adfc72ab319fa48e02f73d19a2a383a))


### Bug Fixes

* **gr:** accept fractional ratingsSum ([5733880](https://github.com/Faustvii/rreading-glasses/commit/573388075f6d96e4b51fc5e75a9cbe7cd6c1cfd2))
