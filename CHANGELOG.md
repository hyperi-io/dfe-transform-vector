# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [1.0.70](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.69...v1.0.70) (2026-12-22)

### What's Changed
* fix: rebuild on scalo 2.14.54 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/193
* fix: rebuild on scalo 2.14.55 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/194
* fix: rebuild on scalo 2.14.63 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/195
* fix: rebuild on scalo 2.14.64 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/196
* fix(deps): move to scalo 2.14.68 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/202
* fix(ci): grant id-token write for release signing by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/197
* fix(build): add pclmulqdq to the local x86_64 CPU floor by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/198
* fix(test): wait for the restart counter to move by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/201
* fix: add TLS to the gRPC Push listener and sink by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/199
* fix(kafka): read scalo's client tls section by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/200
* fix(kafka): give Vector's Kafka clients the TLS profile by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/203
* fix(deps): update rust-dependencies by @renovate[bot] in https://github.com/hyperi-io/dfe-transform-vector/pull/204
* fix(deps): move Vector to 0.62.0 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/206
* fix(security): move serde_json to 1.0.157 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/207
* fix: add production plaintext opt-ins by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/208
* fix(kafka): support scalo TLS exceptions per side by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/209
* fix(tls): add a releases exception to the version check by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/210
* fix(deps): move to scalo 2.14.74 and grippo 0.4.0 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/211
* fix(deps): move serde to 1.0.230 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/212
* fix(security): dead-letter an event too deep for Vector to decode by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/213
* fix(security): validate exporter and topics, DLQ rejected runs by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/214
* test(fuzz): add bridge and scrape fuzz targets by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/215
* fix: move to scalo 2.14.81 and grippo 0.5.0 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/218
* fix(deps): move to grippo 0.5.1 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/219
* fix(deps): move to grippo 0.5.4 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/220
* fix: remove dead code from the supervisor by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/221
* fix: load the config through scalo's typed loader by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/222
* fix: restart Vector on scalo's backoff schedule by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/223
* fix: read Vector's exposition with grippo by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/224
* fix(docs): redraw four diagrams to the house style by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/225
* test(bench): add the instr bench on bench-harness by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/226
* fix(deps): take scalo 2.14.83 and grippo 0.5.7 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/227
* fix(docs): name the Kafka TLS keys in the config schema by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/228
* fix(deps): move to scalo 2.14.84 and grippo 0.5.10 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/230

## [1.0.69](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.68...v1.0.69) (2026-12-01)

### What's Changed
* fix(docs): set the house diagram frontmatter and name caption elements by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/190
* fix: rebuild on scalo 2.14.48 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/191
* fix: rebuild on scalo 2.14.52 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/192

## [1.0.68](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.67...v1.0.68) (2026-11-27)

### What's Changed
* fix(deps): update rust-dependencies by @renovate[bot] in https://github.com/hyperi-io/dfe-transform-vector/pull/182
* fix: rebuild on scalo 2.14.34 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/183
* fix: rebuild on scalo 2.14.36 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/184
* fix: rebuild on scalo 2.14.37 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/185
* fix: rebuild on scalo 2.14.39 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/186
* fix: rebuild on scalo 2.14.40 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/187
* fix(pipelines): update the filebeat VRL commit by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/188
* fix: reject file, network and inflate VRL by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/189

## [1.0.67](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.66...v1.0.67) (2026-11-23)

### What's Changed
* docs(architecture): fix the pressure trigger docs by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/178
* fix(ci): default main releases to candidates by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/179
* fix: rebuild on scalo 2.14.33 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/180
* fix(deps): url 2.5.9 for RUSTSEC-2026-0592 by @catinspace-au in https://github.com/hyperi-io/dfe-transform-vector/pull/181

## [1.0.66](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.65...v1.0.66) (2026-11-19)

### Bug Fixes

* **filebeat:** drop the pipeline and its vrl checkout ([#168](https://github.com/hyperi-io/dfe-transform-vector/issues/168)) ([689d977](https://github.com/hyperi-io/dfe-transform-vector/commit/689d977b90e19ea37ad5291dfc196614cecc9a79))
* **filebeat:** restore the bundled pipeline and its e2e test ([fb97889](https://github.com/hyperi-io/dfe-transform-vector/commit/fb978892fac66ae1fd01b004075e77b5823909e5))
* **kafka:** set the producer batching delay once ([#166](https://github.com/hyperi-io/dfe-transform-vector/issues/166)) ([0a80701](https://github.com/hyperi-io/dfe-transform-vector/commit/0a80701472522aaf53016e869043641147f490dc))
* **kafka:** set the producer compression codec once ([#167](https://github.com/hyperi-io/dfe-transform-vector/issues/167)) ([3f83b17](https://github.com/hyperi-io/dfe-transform-vector/commit/3f83b170ef8228ff67e5ba3033e7cfceefb3a0ea))
* **security:** bump libz-sys to 1.1.33 ([9a5c451](https://github.com/hyperi-io/dfe-transform-vector/commit/9a5c451d8bb19aad66b81dac9b507ec71c62b068))
* **sink:** dead-letter records over the producer ceiling on bus ([#173](https://github.com/hyperi-io/dfe-transform-vector/issues/173)) ([e32c648](https://github.com/hyperi-io/dfe-transform-vector/commit/e32c6486df97c4b312c539285f11b40b1db22a77))
* **tests:** replay dfe-transform-vrl's synthetic filebeat cases ([#165](https://github.com/hyperi-io/dfe-transform-vector/issues/165)) ([6578941](https://github.com/hyperi-io/dfe-transform-vector/commit/65789419b2e617861adae6d46c9858e4e4e2bb83))
* **vector:** rebuild on scalo 2.14.32 ([6cab1cb](https://github.com/hyperi-io/dfe-transform-vector/commit/6cab1cb81d77ba473e9b7adf8815467f5eb1987c)), closes [#151](https://github.com/hyperi-io/dfe-transform-vector/issues/151)

## [1.0.65](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.64...v1.0.65) (2026-11-15)

### Bug Fixes

* **deps:** take rustix 1.1.6 ([ed6925e](https://github.com/hyperi-io/dfe-transform-vector/commit/ed6925ef39071c03c6617e895b3c63d5f4ff0d86))
* **scalo:** rebuild on 2.14.30 ([#163](https://github.com/hyperi-io/dfe-transform-vector/issues/163)) ([7441b42](https://github.com/hyperi-io/dfe-transform-vector/commit/7441b42bf235067a89c40aaa0967795149e742da))

## [1.0.64](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.63...v1.0.64) (2026-11-11)

### Bug Fixes

* **scalo:** rebuild on 2.14.29 ([46af5d5](https://github.com/hyperi-io/dfe-transform-vector/commit/46af5d522358c3e2c8fb8756cc550477e74a6710))

## [1.0.63](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.62...v1.0.63) (2026-11-10)

### Bug Fixes

* **ci:** drop Namespace runners, add test-tier ([a2629af](https://github.com/hyperi-io/dfe-transform-vector/commit/a2629afebc5a4e555030c6da2e2c8fa2ef6bdf20))
* **transform-vector:** rebuild on scalo 2.14.28 ([#149](https://github.com/hyperi-io/dfe-transform-vector/issues/149)) ([3b49ffe](https://github.com/hyperi-io/dfe-transform-vector/commit/3b49ffe179da522a5a4bb81927dffa8080d03d5d))

## [1.0.62](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.61...v1.0.62) (2026-11-09)

### Bug Fixes

* **deps:** update dependency vectordotdev/vector to v0.61.0 ([#145](https://github.com/hyperi-io/dfe-transform-vector/issues/145)) ([bb24b6a](https://github.com/hyperi-io/dfe-transform-vector/commit/bb24b6aa5b4e484409e1a720e6eae9cfede8bbed))
* **deps:** update rust-dependencies ([#144](https://github.com/hyperi-io/dfe-transform-vector/issues/144)) ([4e33928](https://github.com/hyperi-io/dfe-transform-vector/commit/4e3392843a1977bdf10b8b3a60a7d52b28ee94a7))
* **scalo:** rebuild on scalo 2.14.27 ([e481e89](https://github.com/hyperi-io/dfe-transform-vector/commit/e481e892973374f1bba218768183b48963d2c491))

## [1.0.61](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.60...v1.0.61) (2026-11-03)

### Bug Fixes

* rebuild on scalo 2.14.26 ([9999916](https://github.com/hyperi-io/dfe-transform-vector/commit/9999916d6609b4aa08604c4911dad67a44f453be))

## [1.0.60](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.59...v1.0.60) (2026-11-03)

### Bug Fixes

* **deps:** update pulldown-cmark to 0.13.6 ([668d37d](https://github.com/hyperi-io/dfe-transform-vector/commit/668d37dc12256c596534d84be6b5b0c0e6480e4c))
* read env under DFE_TRANSFORM_VECTOR_ only ([#141](https://github.com/hyperi-io/dfe-transform-vector/issues/141)) ([06e2cbd](https://github.com/hyperi-io/dfe-transform-vector/commit/06e2cbdbc393c20ef16ceefd00503d2f0020faaa))

## [1.0.59](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.58...v1.0.59) (2026-11-02)

### Bug Fixes

* **vector:** restore curl in the runtime image ([6998135](https://github.com/hyperi-io/dfe-transform-vector/commit/6998135ee95c0d6149daab78b4fa9b3032f1e69b))

## [1.0.58](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.57...v1.0.58) (2026-11-01)

### Bug Fixes

* keep secrets from Vector, refuse transform files that reach past their tables ([#136](https://github.com/hyperi-io/dfe-transform-vector/issues/136)) ([d7b3ea5](https://github.com/hyperi-io/dfe-transform-vector/commit/d7b3ea59be5fd5c60ba9321165956d461757e876))
* **vector:** repair reloads, update scalo 2.14.25 and add bridge DLQ ([#138](https://github.com/hyperi-io/dfe-transform-vector/issues/138)) ([cfeae6b](https://github.com/hyperi-io/dfe-transform-vector/commit/cfeae6b38fa15d3a01780cd495437ac86cd0ff2d))

## [1.0.57](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.56...v1.0.57) (2026-10-29)

### Bug Fixes

* 2.2.2 round on scalo 2.14.22 ([#134](https://github.com/hyperi-io/dfe-transform-vector/issues/134)) ([205eb6f](https://github.com/hyperi-io/dfe-transform-vector/commit/205eb6fd2596e31f58b76530efa191ae2491dc31))
* bring the clippy config to the baseline ([#133](https://github.com/hyperi-io/dfe-transform-vector/issues/133)) ([8502c73](https://github.com/hyperi-io/dfe-transform-vector/commit/8502c73d270afa7638f389de050cb3d012d702b6))
* install curl for the Vector download and purge it after ([#135](https://github.com/hyperi-io/dfe-transform-vector/issues/135)) ([6da907f](https://github.com/hyperi-io/dfe-transform-vector/commit/6da907fdc06b7497042e1297b28eed50a733cb91))

## [1.0.56](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.55...v1.0.56) (2026-10-28)

### Bug Fixes

* declare the repo classification as product ([#130](https://github.com/hyperi-io/dfe-transform-vector/issues/130)) ([fbd1118](https://github.com/hyperi-io/dfe-transform-vector/commit/fbd1118f91e1c9f10fee4d4e6f2ed0a52c98e573))
* **deps:** update Rust crate tokio to >=1.53.3, <2 ([#128](https://github.com/hyperi-io/dfe-transform-vector/issues/128)) ([c221ec1](https://github.com/hyperi-io/dfe-transform-vector/commit/c221ec1321eb74126ec98a49f94e683859728c5d))
* **deps:** update Rust crate tokio to >=1.54.1, <2 ([#129](https://github.com/hyperi-io/dfe-transform-vector/issues/129)) ([b51d431](https://github.com/hyperi-io/dfe-transform-vector/commit/b51d431134a9a4956b2855aa8927eab6ec5d947d))
* rebuild on scalo 2.14.21 ([c52e59a](https://github.com/hyperi-io/dfe-transform-vector/commit/c52e59a9c63058bd629ccce8dbab90314d832c64))
* take pulldown-cmark to 0.13.5 for RUSTSEC-2026-0414 ([#131](https://github.com/hyperi-io/dfe-transform-vector/issues/131)) ([5dd8e3e](https://github.com/hyperi-io/dfe-transform-vector/commit/5dd8e3e59949942ff1a12e64c8c41f92e5907cd4))

## [1.0.55](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.54...v1.0.55) (2026-10-24)

### Bug Fixes

* take scalo 2.14.20 ([#127](https://github.com/hyperi-io/dfe-transform-vector/issues/127)) ([bf300ee](https://github.com/hyperi-io/dfe-transform-vector/commit/bf300ee9513cda838c5ed52d6d36262a018bb49c))

## [1.0.54](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.53...v1.0.54) (2026-10-21)

### Bug Fixes

* rebuild on scalo 2.14.18 and vector 0.60.0 ([#124](https://github.com/hyperi-io/dfe-transform-vector/issues/124)) ([3095ab6](https://github.com/hyperi-io/dfe-transform-vector/commit/3095ab6df13ed2c639c1b38299c59c94db0b3b62))

## [1.0.53](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.52...v1.0.53) (2026-10-20)

### Bug Fixes

* accept grpc and kafka as transport names ([#125](https://github.com/hyperi-io/dfe-transform-vector/issues/125)) ([2d1faec](https://github.com/hyperi-io/dfe-transform-vector/commit/2d1faec4b8ba835474bc92fb0a44d49cbd88c356))

## [1.0.52](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.51...v1.0.52) (2026-10-17)

### Bug Fixes

* **deps:** update Rust crate tokio-util to >=0.7.20, <0.8 ([#121](https://github.com/hyperi-io/dfe-transform-vector/issues/121)) ([41d6c85](https://github.com/hyperi-io/dfe-transform-vector/commit/41d6c85566593779b22e8bd1b63f758d1650bff5))
* read the Kafka SASL mechanism from env ([#122](https://github.com/hyperi-io/dfe-transform-vector/issues/122)) ([e953fbb](https://github.com/hyperi-io/dfe-transform-vector/commit/e953fbbb6f350ee170fdeb3a1df3652214636eb0))
* rebuild on scalo 2.14.17 ([7998926](https://github.com/hyperi-io/dfe-transform-vector/commit/79989267b3bcd295551e150dea5cdc7ab051c6cc))

## [1.0.51](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.50...v1.0.51) (2026-10-15)

### Bug Fixes

* rebuild on scalo 2.14.15 and rustls 0.23.46 ([212ce8f](https://github.com/hyperi-io/dfe-transform-vector/commit/212ce8f9d50ae71355e30165263fb2d89a28fa2d))

## [1.0.50](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.49...v1.0.50) (2026-10-14)

### Bug Fixes

* rebuild on scalo 2.14.13 and build Vector config through it ([#119](https://github.com/hyperi-io/dfe-transform-vector/issues/119)) ([bb1d8e4](https://github.com/hyperi-io/dfe-transform-vector/commit/bb1d8e47fb5e0273aba5a8855e12d5d44356e5ff))

## [1.0.49](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.48...v1.0.49) (2026-10-13)

### Bug Fixes

* lift the Kafka sink record ceiling to 16 MiB ([#116](https://github.com/hyperi-io/dfe-transform-vector/issues/116)) ([2ddb624](https://github.com/hyperi-io/dfe-transform-vector/commit/2ddb6248915375c5cbdd6a0a8ef161f752df761a)), closes [#115](https://github.com/hyperi-io/dfe-transform-vector/issues/115)

## [1.0.48](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.47...v1.0.48) (2026-10-12)

### Bug Fixes

* rebuild on scalo 2.14.9 and ship Vector 0.59.0 ([822c398](https://github.com/hyperi-io/dfe-transform-vector/commit/822c398ac829fd300be77646c6f2a950540b9b26))

## [1.0.47](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.46...v1.0.47) (2026-10-11)

### Bug Fixes

* move to scalo 2.14.6, drop emit-chart ([1e1c5e5](https://github.com/hyperi-io/dfe-transform-vector/commit/1e1c5e5724478aaf9e45fe8d4815dfd801b02cbf))
* set the OCI title and description on the transform-vector deployment contract ([#111](https://github.com/hyperi-io/dfe-transform-vector/issues/111)) ([7f85bb2](https://github.com/hyperi-io/dfe-transform-vector/commit/7f85bb22a11837777228bc36ac59197b3b320f59))

## [1.0.46](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.45...v1.0.46) (2026-10-09)

### Bug Fixes

* emit deployment contract v4 ([#110](https://github.com/hyperi-io/dfe-transform-vector/issues/110)) ([a29e6ef](https://github.com/hyperi-io/dfe-transform-vector/commit/a29e6ef473dacba1114e09b028e4b2bfb073500b))

## [1.0.45](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.44...v1.0.45) (2026-10-06)

### Bug Fixes

* drop a private secret path and doc link ([#95](https://github.com/hyperi-io/dfe-transform-vector/issues/95)) ([b6191fd](https://github.com/hyperi-io/dfe-transform-vector/commit/b6191fd71dd67964feacbc1cca0c792fdfabde2c))
* drop the one-deployment manifests from the repo ([#102](https://github.com/hyperi-io/dfe-transform-vector/issues/102)) ([1dd7d6b](https://github.com/hyperi-io/dfe-transform-vector/commit/1dd7d6b63b7b30a243fba4e85e061fd6dac31944))
* hold generated Kafka clients to scalo's floor ([#103](https://github.com/hyperi-io/dfe-transform-vector/issues/103)) ([49d10c2](https://github.com/hyperi-io/dfe-transform-vector/commit/49d10c2dfbe84173536824247feb171c544d2406))
* honour the version-check opt-out ([#99](https://github.com/hyperi-io/dfe-transform-vector/issues/99)) ([0b8db69](https://github.com/hyperi-io/dfe-transform-vector/commit/0b8db6966017fda334a86cec49795e70816a6103)), closes [#98](https://github.com/hyperi-io/dfe-transform-vector/issues/98)
* move to scalo 2.14.1 and turn PGO and BOLT on for GA ([#106](https://github.com/hyperi-io/dfe-transform-vector/issues/106)) ([72f5b95](https://github.com/hyperi-io/dfe-transform-vector/commit/72f5b95b4ae0491241c73a66cea18d2948f6a9a6))
* ship the cargo config CI never had, and stop building BOLT we discard ([#82](https://github.com/hyperi-io/dfe-transform-vector/issues/82)) ([2242d0d](https://github.com/hyperi-io/dfe-transform-vector/commit/2242d0d50a48c6012b53bf8ecb98738b905d0f39)), closes [hyperi-ci#136](https://github.com/hyperi-io/hyperi-ci/issues/136) [dfe-engine#510](https://github.com/hyperi-io/dfe-engine/issues/510)
* stop treating refused work as success ([#101](https://github.com/hyperi-io/dfe-transform-vector/issues/101)) ([7ea8624](https://github.com/hyperi-io/dfe-transform-vector/commit/7ea86245e3b200b03ca09f9d08206f71b82c2588)), closes [#97](https://github.com/hyperi-io/dfe-transform-vector/issues/97) [#24](https://github.com/hyperi-io/dfe-transform-vector/issues/24)
* **test:** run the Kafka test brokers on the JVM image ([#100](https://github.com/hyperi-io/dfe-transform-vector/issues/100)) ([8a156ce](https://github.com/hyperi-io/dfe-transform-vector/commit/8a156ce2703bfde50a0b9ba39aa852bd241a83ae))
* verify the Vector tarball checksum before installing it ([#105](https://github.com/hyperi-io/dfe-transform-vector/issues/105)) ([0e1f1c6](https://github.com/hyperi-io/dfe-transform-vector/commit/0e1f1c627b5f116f05be3431481b356551330491))

## [1.0.44](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.43...v1.0.44) (2026-09-27)

### Bug Fixes

* clear the Quality advisory warning and find the pgo driver under CARGO_TARGET_DIR ([#93](https://github.com/hyperi-io/dfe-transform-vector/issues/93)) ([130d438](https://github.com/hyperi-io/dfe-transform-vector/commit/130d438895c6f58f5ba30e4f3aab0bb7fb49eb6d))
* keep startup vector validate off the broker ([#94](https://github.com/hyperi-io/dfe-transform-vector/issues/94)) ([21e52e1](https://github.com/hyperi-io/dfe-transform-vector/commit/21e52e1cb4aa955c9ecb3f97f13a1f3a76d881f2))

## [1.0.43](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.42...v1.0.43) (2026-09-27)

### Bug Fixes

* **chart:** scale on the auth the app uses, install with stock values, mark the secrets ([#90](https://github.com/hyperi-io/dfe-transform-vector/issues/90)) ([45ffb44](https://github.com/hyperi-io/dfe-transform-vector/commit/45ffb44be82b15a6e4dd7d104a81c11bfc50a776))
* rc.14 security and delivery fixes ([#91](https://github.com/hyperi-io/dfe-transform-vector/issues/91)) ([d54e012](https://github.com/hyperi-io/dfe-transform-vector/commit/d54e012f420761512c6b112f95a66505dbb12c01))

## [1.0.42](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.41...v1.0.42) (2026-09-24)

### Bug Fixes

* **chart:** let the KEDA Kafka scaler authenticate, and guard the chart ([#81](https://github.com/hyperi-io/dfe-transform-vector/issues/81)) ([6fa2714](https://github.com/hyperi-io/dfe-transform-vector/commit/6fa27148729c22fa620c3565ae96b1aaadd8ed27))
* **ci:** accept the unoptimised release consent inputs ([#89](https://github.com/hyperi-io/dfe-transform-vector/issues/89)) ([a0ac7ec](https://github.com/hyperi-io/dfe-transform-vector/commit/a0ac7ecb566bce59102d67832f784444e01f9db5))
* **ci:** skip PGO and BOLT for the rc.14 workstream ([#87](https://github.com/hyperi-io/dfe-transform-vector/issues/87)) ([fa27008](https://github.com/hyperi-io/dfe-transform-vector/commit/fa270086a649516e070c35ac59be908add4eaeec))
* **docs:** give the README a Context section and write the architecture doc ([#83](https://github.com/hyperi-io/dfe-transform-vector/issues/83)) ([f08d86f](https://github.com/hyperi-io/dfe-transform-vector/commit/f08d86f47c6d6fa9153ce927b5c9e77f3d02075e))
* **docs:** name scalo, not rustlib ([#86](https://github.com/hyperi-io/dfe-transform-vector/issues/86)) ([7591dc0](https://github.com/hyperi-io/dfe-transform-vector/commit/7591dc0c9dc7b1f586dac7636b39e295b06f9e91))

## [1.0.41](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.40...v1.0.41) (2026-09-15)

### Bug Fixes

* fill the metrics catalogue and keep the workload off ephemeral ports ([26eb6af](https://github.com/hyperi-io/dfe-transform-vector/commit/26eb6af9e7598c9943ca7bfb49ef178b62343a19)), closes [scalo-rs#102](https://github.com/hyperi-io/scalo-rs/issues/102)

## [1.0.40](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.39...v1.0.40) (2026-09-15)

### Bug Fixes

* pgo and bolt the supervisor's direct-transport path ([a76f2f9](https://github.com/hyperi-io/dfe-transform-vector/commit/a76f2f9cbc1c5edd4ae2b2ab61442ecd148fa33a))

## [1.0.39](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.38...v1.0.39) (2026-09-12)

### Bug Fixes

* **deps:** update dependency vectordotdev/vector to v0.58.0 ([#67](https://github.com/hyperi-io/dfe-transform-vector/issues/67)) ([bf928d3](https://github.com/hyperi-io/dfe-transform-vector/commit/bf928d3e49da5d900b0e062a405aed5c6a3590f4))
* **deps:** update rust-dependencies ([#43](https://github.com/hyperi-io/dfe-transform-vector/issues/43)) ([8ab2597](https://github.com/hyperi-io/dfe-transform-vector/commit/8ab25975f7fad3ecf09bdff144b8e552bff8de73))
* rebuild on scalo 2.12.2 ([6947108](https://github.com/hyperi-io/dfe-transform-vector/commit/6947108d2609866f4ffaf0b033a09efa9e7fd51a))

## [1.0.38](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.37...v1.0.38) (2026-09-10)

### Bug Fixes

* **config:** commit consumer offsets instead of only storing them ([c00b36b](https://github.com/hyperi-io/dfe-transform-vector/commit/c00b36b7da766f12dca2906b172d0249e7382816))
* **config:** settings a deployment writes now reach what they name ([87ab545](https://github.com/hyperi-io/dfe-transform-vector/commit/87ab5456e0221949f3d78011cb1083db1b16210b))
* **docs:** correct the readiness comment, generalise the kafka doc ([68f43b8](https://github.com/hyperi-io/dfe-transform-vector/commit/68f43b81dbe16611d4dde6839c9f356e707b81b6))

## [1.0.37](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.36...v1.0.37) (2026-09-09)

### Bug Fixes

* direct transport through a supervisor bridge, and copy-paste templates ([bcfcfbf](https://github.com/hyperi-io/dfe-transform-vector/commit/bcfcfbff357f90c028fb10382f15939d0d6a0033))

## [1.0.36](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.35...v1.0.36) (2026-09-07)

### Bug Fixes

* **metrics:** cap the vector exposition read and expire merged series ([405b641](https://github.com/hyperi-io/dfe-transform-vector/commit/405b641b43c065554e84cc7a2b3f14a5e757b9fd)), closes [#70](https://github.com/hyperi-io/dfe-transform-vector/issues/70)

## [1.0.35](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.34...v1.0.35) (2026-09-07)

### Bug Fixes

* **metrics:** merge vector's internal metrics into the scalo registry ([5e538d5](https://github.com/hyperi-io/dfe-transform-vector/commit/5e538d53e19ffbfe76224b6963c1fb46df70488e))
* **pipelines:** ship the filebeat pipeline with the vrl embedded and kafka in and out ([2227cda](https://github.com/hyperi-io/dfe-transform-vector/commit/2227cdaa022b88f9858550d02287c2781117376d))

## [1.0.34](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.33...v1.0.34) (2026-09-01)

### Bug Fixes

* readiness reports the subprocess, not the supervisor that outlives it ([3d93537](https://github.com/hyperi-io/dfe-transform-vector/commit/3d93537e982289e67678f804992d5ee777c7f8db))
* the reload loop stops manufacturing readiness it has not earned ([5c0bb5e](https://github.com/hyperi-io/dfe-transform-vector/commit/5c0bb5e96128bfd724bedec3fc5392b8357a4da2))

## [1.0.33](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.32...v1.0.33) (2026-08-31)

### Bug Fixes

* **ci:** require nextest rather than taking whatever the runner is carrying ([dcdcbc2](https://github.com/hyperi-io/dfe-transform-vector/commit/dcdcbc20c66c322112e329c83e08deaced3b2f47))
* **deps:** rkyv 0.8.18 clears the three August RUSTSECs ([e8a1233](https://github.com/hyperi-io/dfe-transform-vector/commit/e8a123307c0a69755baf1b96335b6ff024ac713c))
* keda scaler reads the source config, not a kafka block ([e03a573](https://github.com/hyperi-io/dfe-transform-vector/commit/e03a573274dddf113156965d1f05acc286193b7e))
* the filebeat corpus proved through the app, Vector and a real broker ([584a4a8](https://github.com/hyperi-io/dfe-transform-vector/commit/584a4a8917b6f474fd0526353afd290ab8c8b888))

## [1.0.32](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.31...v1.0.32) (2026-08-28)

### Bug Fixes

* version check on by default via the releases endpoint ([61d8f4c](https://github.com/hyperi-io/dfe-transform-vector/commit/61d8f4c661ef4b72b40c05c50caf229f30d9c49f))

## [1.0.31](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.30...v1.0.31) (2026-08-27)

### Bug Fixes

* scalo 2.10.14 + cascade-driven version check ([a86b488](https://github.com/hyperi-io/dfe-transform-vector/commit/a86b4885b1bbba7cacd71f5d76984ed230780348))

## [1.0.30](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.29...v1.0.30) (2026-08-23)

### Bug Fixes

* **deps:** clear the h2 advisory in the lock ([ed0b065](https://github.com/hyperi-io/dfe-transform-vector/commit/ed0b0653862a1af07b01b62dda51385a747c19f1))

## [1.0.29](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.28...v1.0.29) (2026-08-23)

### Bug Fixes

* **deps:** adopt scalo 2.10.13 ([#48](https://github.com/hyperi-io/dfe-transform-vector/issues/48)) ([565cff6](https://github.com/hyperi-io/dfe-transform-vector/commit/565cff6ff6cba82c34ba730faa518ff1dfd758bd))

## [1.0.28](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.27...v1.0.28) (2026-08-18)

## [1.0.27](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.26...v1.0.27) (2026-08-17)

## [1.0.26](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.25...v1.0.26) (2026-08-04)

## [1.0.25](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.24...v1.0.25) (2026-08-03)

## [1.0.13](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.12...v1.0.13) (2026-05-27)


### Bug Fixes

* adopt hyperi-ci 2.3 overlay framework — drop emit_dockerfile() override ([98605bb](https://github.com/hyperi-io/dfe-transform-vector/commit/98605bbc9b4f43934f27a304d17d2d93d9c338ab))
* **cli:** flatten StandardCommand for generate-artefacts + metrics-manifest ([c61d6f2](https://github.com/hyperi-io/dfe-transform-vector/commit/c61d6f2036246853fe34349211a7b548da9b5333))
* **deploy:** regenerate Dockerfile with Ubuntu 24.04 userdel fix ([16f1dbc](https://github.com/hyperi-io/dfe-transform-vector/commit/16f1dbcf134aaa87ef45e7c9a821847c6ef38912))
* **deps:** adopt rustlib v2.8.0 — remaining call sites ([e295d71](https://github.com/hyperi-io/dfe-transform-vector/commit/e295d718ab96cd64d36f2e825a8876235c57917f))
* **deps:** adopt rustlib v2.8.0 — typed metric label enums + generate_*() extra arg ([c15a905](https://github.com/hyperi-io/dfe-transform-vector/commit/c15a90531b44cfa46cab3ac3dfccd82777597e58))
* **deps:** bump hyperi-rustlib to >=2.7.1 ([7cd9b6a](https://github.com/hyperi-io/dfe-transform-vector/commit/7cd9b6ac8f55a5e2b1d8eec26b70d8185fba0f3f))
* **deps:** bump hyperi-rustlib to >=2.8.0 ([98f872b](https://github.com/hyperi-io/dfe-transform-vector/commit/98f872b783860ad933913c31e91961c38f4d3e89))
* **deps:** regenerate Dockerfile for rustlib v2.8.0 generator (em-dash to ASCII --) ([cd65dd2](https://github.com/hyperi-io/dfe-transform-vector/commit/cd65dd25374e035c62eef22bc624f3a424ac6465))
* download Vector binary inside image build instead of expecting CI to stage it ([e1eca41](https://github.com/hyperi-io/dfe-transform-vector/commit/e1eca41eebebc881888ae990655544264d18debd))
* **release:** force patch bump v1.0.13 ([a6f6264](https://github.com/hyperi-io/dfe-transform-vector/commit/a6f62644f57b7102bda9d6f1ee60be7f33fd6f0d))
* **release:** force patch bump v1.0.13 ([639662d](https://github.com/hyperi-io/dfe-transform-vector/commit/639662d88a658c4a1a29e2b637d7bf23bad7eae1))
* **release:** force patch bump v1.0.13 ([160bd31](https://github.com/hyperi-io/dfe-transform-vector/commit/160bd31009863b984496b9dcbb7c39ba7820cc9c))
* **release:** force patch bump v1.0.15 ([37b144c](https://github.com/hyperi-io/dfe-transform-vector/commit/37b144c982828742644ced840f78e2133a5b3c3b))
* **release:** retrigger publish under hyperi-ci v2.1.5 ([83e556b](https://github.com/hyperi-io/dfe-transform-vector/commit/83e556b406a67d299d172415c6f7d5d524cbfc11))
* **release:** retrigger publish under hyperi-ci v2.1.6 ([f6acfbf](https://github.com/hyperi-io/dfe-transform-vector/commit/f6acfbf8867712377ef1a8476bfa2766f4685899))
* restore Vector binary install, error on missing --config, standardise mount path ([8e3779a](https://github.com/hyperi-io/dfe-transform-vector/commit/8e3779a867c003c9f3549ded0f36114ceec45840))
* **test:** assert new Dockerfile shape (in-build Vector download) ([891a95c](https://github.com/hyperi-io/dfe-transform-vector/commit/891a95c7a90e0389a430dac67843913e0b76ed86))

## [1.0.13](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.12...v1.0.13) (2026-05-15)


### Bug Fixes

* adopt hyperi-ci 2.3 overlay framework — drop emit_dockerfile() override ([7a405ba](https://github.com/hyperi-io/dfe-transform-vector/commit/7a405ba7b8bace67a854af1f7f239eddb8e85251))
* **cli:** flatten StandardCommand for generate-artefacts + metrics-manifest ([59c0610](https://github.com/hyperi-io/dfe-transform-vector/commit/59c0610e198ea6dd6f6a97c1c06db952336ba536))
* **deploy:** regenerate Dockerfile with Ubuntu 24.04 userdel fix ([bd8b698](https://github.com/hyperi-io/dfe-transform-vector/commit/bd8b698aedfe95f35624a10618dceadcafcde5f1))
* **deps:** bump hyperi-rustlib to >=2.7.1 ([68c6ed1](https://github.com/hyperi-io/dfe-transform-vector/commit/68c6ed1606a3c10346d4e0aba9ee7a6a17234bd0))
* download Vector binary inside image build instead of expecting CI to stage it ([7a76fe5](https://github.com/hyperi-io/dfe-transform-vector/commit/7a76fe5114d5b2ac2f3177a39eeacb6f6c45a329))
* **release:** force patch bump v1.0.13 ([05b89fc](https://github.com/hyperi-io/dfe-transform-vector/commit/05b89fc35f81f8c80b44badd9c9e47033071dbc1))
* **release:** force patch bump v1.0.13 ([b26eef1](https://github.com/hyperi-io/dfe-transform-vector/commit/b26eef197957e73ac8dcaba6f4fbef66e17ef92c))
* **release:** force patch bump v1.0.13 ([ba184fb](https://github.com/hyperi-io/dfe-transform-vector/commit/ba184fb459ad003aa282c73ea40b4fde2bc63a83))
* **release:** retrigger publish under hyperi-ci v2.1.5 ([83235a0](https://github.com/hyperi-io/dfe-transform-vector/commit/83235a0c326dbcc2ea2ce4d0fe7afb66e61f1d03))
* **release:** retrigger publish under hyperi-ci v2.1.6 ([415f696](https://github.com/hyperi-io/dfe-transform-vector/commit/415f696acfbe6bf1c55faf411c6dcf15650427d4))
* **test:** assert new Dockerfile shape (in-build Vector download) ([dcbc243](https://github.com/hyperi-io/dfe-transform-vector/commit/dcbc24392afb98beca7feecdda647b7e7c8c60a3))

## [1.0.12](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.11...v1.0.12) (2026-05-02)


### Bug Fixes

* **deployment:** wire DfeApp::deployment_contract trait hook + bump rustlib to >=2.7.0 ([c240a1b](https://github.com/hyperi-io/dfe-transform-vector/commit/c240a1b460a1674cbb50ec27bbda9e95c4d53476))
* **deps:** pin rustlib to >=2.6.1 ([b92dc51](https://github.com/hyperi-io/dfe-transform-vector/commit/b92dc51efba53c1e1ae11ab970a2617623631a99))

## [1.0.11](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.10...v1.0.11) (2026-04-29)


### Bug Fixes

* **deps:** track rustlib 2.6.0 cli→cli-service rename ([0d29d4c](https://github.com/hyperi-io/dfe-transform-vector/commit/0d29d4c5252a2b14b42c7a30ff41185abca49f29))

## [1.0.10](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.9...v1.0.10) (2026-04-29)


### Bug Fixes

* **deps:** clear 9 security advisories via cargo update ([1185a86](https://github.com/hyperi-io/dfe-transform-vector/commit/1185a862958d6b468d7a011362e59fa93c515152))
* wire Tier 1 jemalloc allocator under feature flag ([fcf97c5](https://github.com/hyperi-io/dfe-transform-vector/commit/fcf97c53c3003c92d24092d710a665ea14584652))

## [1.0.9](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.8...v1.0.9) (2026-04-16)


### Bug Fixes

* add e2e tests with live-first testcontainers fallback ([df2f728](https://github.com/hyperi-io/dfe-transform-vector/commit/df2f728ec1689b209cd9e603ad26ad5e613c6287))

## [1.0.8](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.7...v1.0.8) (2026-04-16)


### Bug Fixes

* config validation hardening, metrics proxy fixes, deny.toml migration ([856aa7d](https://github.com/hyperi-io/dfe-transform-vector/commit/856aa7d8e0e057976a4e254a4b685539f4151344))

## [1.0.7](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.6...v1.0.7) (2026-04-16)


### Bug Fixes

* bump rustlib to v2.5.4, add breaking rule to releaserc ([05454e0](https://github.com/hyperi-io/dfe-transform-vector/commit/05454e046e46f708779a0854ca85f7ab3eb07419))

## [1.0.6](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.5...v1.0.6) (2026-04-02)


### Bug Fixes

* bump rustlib to v2.4.3, add debug/trace logging, fix SensitiveString in tests ([56806f5](https://github.com/hyperi-io/dfe-transform-vector/commit/56806f5455bf7b800d8b460411d7656b550e992b))
* update DfeMetrics::register() to pass &MetricsManager for manifest ([9f56d3c](https://github.com/hyperi-io/dfe-transform-vector/commit/9f56d3c9f888065743a176ee9e24b7ac53900c03))
* update to rustlib v2.x ServiceRuntime + deployment contract fields ([d74ea37](https://github.com/hyperi-io/dfe-transform-vector/commit/d74ea373be76ab74067e82c31d003db99976900e))

## [1.0.5](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.4...v1.0.5) (2026-03-29)


### Bug Fixes

* add log spam protection, security events, disable broken e2e test ([6782774](https://github.com/hyperi-io/dfe-transform-vector/commit/6782774470c8236aa23da64ff3ed594670e26c94))
* remove unused security self-import (clippy) ([35717cd](https://github.com/hyperi-io/dfe-transform-vector/commit/35717cd8da7acb75391337914f9548396d637a19))
* use process.shutdown security events for signals, clarify crash audit intent ([e05b7eb](https://github.com/hyperi-io/dfe-transform-vector/commit/e05b7eb1c733c4594bcb676c1abd4810dacf8942))

# [1.0.0-dev.8](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.7...v1.0.0-dev.8) (2026-03-25)


### Bug Fixes

* migrate health/metrics to rustlib HttpServer, add version-check, bump to >=1.19 ([95efad6](https://github.com/hyperi-io/dfe-transform-vector/commit/95efad6fd88d95699119745805857d6e40ebf83a))
* restructure tests to HyperI standards, add smoke and edge-case coverage ([b6d212e](https://github.com/hyperi-io/dfe-transform-vector/commit/b6d212e425e9ddd92661140cd12ef8d047dba8d2))

# [1.0.0-dev.7](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.6...v1.0.0-dev.7) (2026-03-21)


### Bug Fixes

* inline Renovate config (preset resolution broken) ([208d9ab](https://github.com/hyperi-io/dfe-transform-vector/commit/208d9ab2123e05a6a6351f48654aee00fac4544b))

# [1.0.0-dev.6](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.5...v1.0.0-dev.6) (2026-03-20)


### Bug Fixes

* migrate metrics from prometheus crate to MetricsManager ([cd087c4](https://github.com/hyperi-io/dfe-transform-vector/commit/cd087c4161380ccac7665a014c5bb2df8de15445))

# [1.0.0-dev.5](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.4...v1.0.0-dev.5) (2026-03-20)


### Bug Fixes

* migrate e2e tests to rustlib transport-kafka, bump rustlib to v1.16.7 ([da4584a](https://github.com/hyperi-io/dfe-transform-vector/commit/da4584a46002e1e81ffba26ddf737cd0e51b6e02))

# [1.0.0-dev.4](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.3...v1.0.0-dev.4) (2026-03-19)


### Bug Fixes

* add DfeSource convention, bump rustlib to v1.16.5 ([5bd7727](https://github.com/hyperi-io/dfe-transform-vector/commit/5bd7727e2bc105392d0b494e50efa67f9b2d39b3))

# [1.0.0-dev.3](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.2...v1.0.0-dev.3) (2026-03-19)


### Bug Fixes

* rustlib v1.16.3 observability remediation ([0bcab5a](https://github.com/hyperi-io/dfe-transform-vector/commit/0bcab5ae63654a2b39131057d389dbb02ce8b209))

# [1.0.0-dev.2](https://github.com/hyperi-io/dfe-transform-vector/compare/v1.0.0-dev.1...v1.0.0-dev.2) (2026-03-18)


### Bug Fixes

* code review remediation — lints, metrics, error handling, style ([045b0fc](https://github.com/hyperi-io/dfe-transform-vector/commit/045b0fcb9da427330dceed58e26d75a375343cd1))
* hot-reload allowlist — only transforms are safe, all else requires restart ([2bfef0f](https://github.com/hyperi-io/dfe-transform-vector/commit/2bfef0faf3be15a21924d889a88e5a4428c75fa7))

# 1.0.0-dev.1 (2026-03-17)


### Bug Fixes

* add build.type app, remove legacy publish workflow ([6ffbff3](https://github.com/hyperi-io/dfe-transform-vector/commit/6ffbff3bbd7b2f983c45bd1025cfe31099320f3e))
* add figment env cascade and flat env var overrides ([c06f75a](https://github.com/hyperi-io/dfe-transform-vector/commit/c06f75ab7bf2e2c5fc1b9b1983295f1a94077793))
* buffer config, Kafka production tuning, central librdkafka defaults [skip ci] ([573df67](https://github.com/hyperi-io/dfe-transform-vector/commit/573df67753d01a499be1e029df9224314f73337c))
* enable cross-compilation, container, and Helm publishing in CI ([e099958](https://github.com/hyperi-io/dfe-transform-vector/commit/e0999586d793deb3d491c91de948235c936053b8))
* exclude ai, ci, chart, docs dirs from cargo publish package [skip ci] ([cfb324b](https://github.com/hyperi-io/dfe-transform-vector/commit/cfb324bd8737768e661b1469d7738352d289b842))
* migrate to hyperi-ci, switch rustlib to crates.io ([1d02b06](https://github.com/hyperi-io/dfe-transform-vector/commit/1d02b06b0230869b91a6a5ac0d057790d26e4f43))
* use ubuntu 24.04 LTS base image in Dockerfile ([7a41141](https://github.com/hyperi-io/dfe-transform-vector/commit/7a41141debd0ede6244e0452bfb5879db1685a11))


### Features

* add config engine — YAML generation, transform loader, DAG wiring, assembler ([8fc3996](https://github.com/hyperi-io/dfe-transform-vector/commit/8fc39967a455cbdb619fe60a295f76aefad29cb3))
* add full big-dial config schema with validation ([ee89e22](https://github.com/hyperi-io/dfe-transform-vector/commit/ee89e22131c0d3f12143038008659a15b302ce05))
* add health and metrics HTTP servers ([3ab26eb](https://github.com/hyperi-io/dfe-transform-vector/commit/3ab26eb11e17328bbbbef7782c0ba06d0bd5e3de))
* add Helm chart with StatefulSet, KEDA, and PVC support ([1d1fc04](https://github.com/hyperi-io/dfe-transform-vector/commit/1d1fc0482003a8f1fc2b059f28fc7a5e21f9a6fb))
* add hot-reload system — poll-based file watcher + SIGHUP ([59779fd](https://github.com/hyperi-io/dfe-transform-vector/commit/59779fd68cc5f8675fbba23fb11d97fcfe34d226))
* add multi-stage Dockerfile with Vector binary ([2345818](https://github.com/hyperi-io/dfe-transform-vector/commit/234581801c788ae736461b20bd01c71b78db3f65))
* add Vector subprocess manager with lifecycle, signals, and crash recovery ([5067a8b](https://github.com/hyperi-io/dfe-transform-vector/commit/5067a8b389f10a47e07ab8e9140e53db11d68187))
* proxy Vector internal metrics from prometheus_exporter sink ([27be0a0](https://github.com/hyperi-io/dfe-transform-vector/commit/27be0a08e9e40f2b1300e10d4297378e6a4ca06e))
* rust project scaffold with config, CLI, and build tooling ([2008a04](https://github.com/hyperi-io/dfe-transform-vector/commit/2008a045869fc00aaf2b6d10fd90606967a1afee))
* wire hyperi-rustlib CLI and deployment modules ([4919a26](https://github.com/hyperi-io/dfe-transform-vector/commit/4919a262d415b02b5b4c486d4b0568188c246888))
* wire orchestrator loop in main — config, subprocess, health, metrics ([8f64aa0](https://github.com/hyperi-io/dfe-transform-vector/commit/8f64aa05ccdfe40a67d38413292c6b4efd365d69))

# Changelog
2026-05-15T03:15:52Z
