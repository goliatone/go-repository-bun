# Changelog

# [0.18.1](https://github.com/goliatone/go-repository-bun/compare/v0.18.0...v0.18.1) - (2026-12-23)

## <!-- 1 -->🐛 Bug Fixes

- Restore Go 1.23.4 compatibility for repository consumers ([6f1193c](https://github.com/goliatone/go-repository-bun/commit/6f1193ceabf0bb18a4a890b3c8199d125357e552))  - (goliatone)

# [0.18.0](https://github.com/goliatone/go-repository-bun/compare/v0.17.0...v0.18.0) - (2026-12-22)

## <!-- 0 -->🚀 Features

- Add scoped keyed repositories, trusted SQL and checked mutations ([28db806](https://github.com/goliatone/go-repository-bun/commit/28db8061b69f579d1622df19090cdb528d2e4dfa))  - (goliatone)

## <!-- 1 -->🐛 Bug Fixes

- Enforce protected model checks across repository capabilities ([56127b7](https://github.com/goliatone/go-repository-bun/commit/56127b7622611bcda74989444ecb67f04dc460cd))  - (goliatone)
- Run quality tools on Go 1.26 and preserve minimum-version checks ([aef813b](https://github.com/goliatone/go-repository-bun/commit/aef813b4df4e85ea721154a3420d98935eb15b82))  - (goliatone)
- Guard scoped identity and SQL results and require patched Go ([5b33af6](https://github.com/goliatone/go-repository-bun/commit/5b33af6e7d7525d6e991c8ac93f5fd2bb2dfaa9d))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.18.0 ([2fc5cdc](https://github.com/goliatone/go-repository-bun/commit/2fc5cdcfc20bac351869937af128b134eabb7f9e))  - (goliatone)

## <!-- 29 -->👷 CI/CD

- Update checkout and setup-go to the Node 24 actions ([0bc1643](https://github.com/goliatone/go-repository-bun/commit/0bc164327b638b36971f5bf95803d4a6ee78244a))  - (goliatone)
- Test Go 1.26.0 compatibility and pin quality checks to 1.26.12 ([a548764](https://github.com/goliatone/go-repository-bun/commit/a5487641ae6ffa8ab8edb14a4b66789b1decf852))  - (goliatone)

## <!-- 30 -->📝 Other

- PR [#5](https://github.com/goliatone/go-repository-bun/pull/5): scoped keyed repositories, trusted SQL and checked writes ([e680141](https://github.com/goliatone/go-repository-bun/commit/e6801410f17cd0c3c8789b5949d1fd450ddcdeb1))  - (goliatone)
- Merge main into scoped repository capabilities ([4d15568](https://github.com/goliatone/go-repository-bun/commit/4d1556845c44c1c083991d093c617a5e94c50a4d))  - (goliatone)

## <!-- 6 -->🧪 Testing

- Match Bun SQLite timestamp precision in scoped lookup ([9d20e74](https://github.com/goliatone/go-repository-bun/commit/9d20e74792930fd9b57fa81fab42c6b421d29dff))  - (goliatone)
- Make scoped resolver timestamps deterministic on SQLite ([fae9200](https://github.com/goliatone/go-repository-bun/commit/fae920032d0e5fd4d4f09e4c0519ece6001595e7))  - (goliatone)

# [0.17.0](https://github.com/goliatone/go-repository-bun/compare/v0.16.2...v0.17.0) - (2026-12-22)

## <!-- 1 -->🐛 Bug Fixes

- Stop failed releases and publish branch and tag atomically ([775c919](https://github.com/goliatone/go-repository-bun/commit/775c919c19194267237dffdbab943b9e4ccd5507))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.17.0 ([0d13710](https://github.com/goliatone/go-repository-bun/commit/0d13710442c436a545af54944e5ee263331bbe6a))  - (goliatone)

## <!-- 16 -->➕ Add

- Add checked field encryption and guard tagged Bun repository operations ([c1d9b4f](https://github.com/goliatone/go-repository-bun/commit/c1d9b4f398f213dd9ca47f71c3b7f95304b4512e))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update tests ([c2d143c](https://github.com/goliatone/go-repository-bun/commit/c2d143ce7abddceecd0636e80e71f84bf0b76bc0))  - (goliatone)

# [0.16.2](https://github.com/goliatone/go-repository-bun/compare/v0.16.1...v0.16.2) - (2026-10-15)

## <!-- 1 -->🐛 Bug Fixes

- Preserve scopes ([d0ec5e6](https://github.com/goliatone/go-repository-bun/commit/d0ec5e6c4ea90bb52bcf3b1158aa2c6369e96fdc))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.16.2 ([7b974a5](https://github.com/goliatone/go-repository-bun/commit/7b974a55ba7ca8bb5697ba5dd5bbe1cc28f71ec4))  - (goliatone)

# [0.16.1](https://github.com/goliatone/go-repository-bun/compare/v0.16.0...v0.16.1) - (2026-06-02)

## <!-- 1 -->🐛 Bug Fixes

- Clear remaining lint findings ([62d1261](https://github.com/goliatone/go-repository-bun/commit/62d1261be04bd39b8d0dbe38f8977a18aafa4ebb))  - (goliatone)
- Code quality ([6d2e213](https://github.com/goliatone/go-repository-bun/commit/6d2e2137e814b2c27c01d13d87b67e2d3abb9222))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.16.1 ([edb6510](https://github.com/goliatone/go-repository-bun/commit/edb65108a5eaf8d630ea790907ecc145efa0a018))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Add quality ci baselines ([06f1ed7](https://github.com/goliatone/go-repository-bun/commit/06f1ed795eeb9b1ec24a96bce1956dae700fb0b9))  - (goliatone)
- Setup linters ([3f4b01c](https://github.com/goliatone/go-repository-bun/commit/3f4b01ce8065afe6f7c52263ab9064dbf72fc68b))  - (goliatone)
- Update readme ([9a152cf](https://github.com/goliatone/go-repository-bun/commit/9a152cf69bd4d15f5b60f15405641ec2bca444b8))  - (goliatone)

# [0.16.0](https://github.com/goliatone/go-repository-bun/compare/v0.15.1...v0.16.0) - (2026-06-02)

## <!-- 12 -->🔖 Releases

- V0.16.0 ([d6170ae](https://github.com/goliatone/go-repository-bun/commit/d6170aea3c37d9e1b0c1d7d661aef06a31d7a8fc))  - (goliatone)

## <!-- 16 -->➕ Add

- Global scope management ([a270f98](https://github.com/goliatone/go-repository-bun/commit/a270f98d460fcc5b5ed001ad2043c5a99d283e86))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([43b63e1](https://github.com/goliatone/go-repository-bun/commit/43b63e1831a87f0a626b7e6ad55f30d4c160ab71))  - (goliatone)

# [0.15.1](https://github.com/goliatone/go-repository-bun/compare/v0.15.0...v0.15.1) - (2026-02-16)

## <!-- 1 -->🐛 Bug Fixes

- Sql input hardening for validation and safe fallbacks ([3d604ea](https://github.com/goliatone/go-repository-bun/commit/3d604ead3eceec419fb354e103e743124b5a920b))  - (goliatone)
- Remove dead code ([ff87276](https://github.com/goliatone/go-repository-bun/commit/ff87276abc12cbddf84c36aed7bcd062912d68fa))  - (goliatone)
- Scope fail closed by default ([5da720a](https://github.com/goliatone/go-repository-bun/commit/5da720a8eb1678832eb08c02464a40bf5f7c1da2))  - (goliatone)
- Numberic overvoew conversion in map patching ([543dbca](https://github.com/goliatone/go-repository-bun/commit/543dbca5c92eba53cbf944e23763a192b689acb7))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.15.1 ([a88397d](https://github.com/goliatone/go-repository-bun/commit/a88397d99b718a9acdac82f8c7af0e4b7b78eb71))  - (goliatone)

## <!-- 16 -->➕ Add

- Full table delte protection by default, with opt in ([c10346f](https://github.com/goliatone/go-repository-bun/commit/c10346f37bd9db291df1c2dd0882bc2b4183e4eb))  - (goliatone)
- Query safety ([30a891d](https://github.com/goliatone/go-repository-bun/commit/30a891d5fea72267ad38dddfed16154134c50376))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([3421ae0](https://github.com/goliatone/go-repository-bun/commit/3421ae0210b7160e376fab0690600ea8424ca3ce))  - (goliatone)
- Update test ([9bafd74](https://github.com/goliatone/go-repository-bun/commit/9bafd74717017fc6858e10dfe8a17c9964003738))  - (goliatone)

# [0.15.0](https://github.com/goliatone/go-repository-bun/compare/v0.14.1...v0.15.0) - (2026-02-16)

## <!-- 12 -->🔖 Releases

- V0.15.0 ([cdd29ff](https://github.com/goliatone/go-repository-bun/commit/cdd29ff2e9c1e7cb521f73b48c62199459a0d8f9))  - (goliatone)

# [0.14.1](https://github.com/goliatone/go-repository-bun/compare/v0.14.0...v0.14.1) - (2026-02-16)

## <!-- 12 -->🔖 Releases

- V0.14.1 ([4af6c99](https://github.com/goliatone/go-repository-bun/commit/4af6c9947f8c859f4287dc87eb203b82d6119c64))  - (goliatone)

## <!-- 16 -->➕ Add

- Record lookup rsolver ([8d9e049](https://github.com/goliatone/go-repository-bun/commit/8d9e049dbd47e783e9a0c46774a69fb02b1c1b0e))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([bc66eaa](https://github.com/goliatone/go-repository-bun/commit/bc66eaa546b5d504ec686956a866b37852795b77))  - (goliatone)

# [0.14.0](https://github.com/goliatone/go-repository-bun/compare/v0.13.0...v0.14.0) - (2026-02-13)

## <!-- 12 -->🔖 Releases

- V0.14.0 ([9f84c7e](https://github.com/goliatone/go-repository-bun/commit/9f84c7ed76b02fc6ac795390b8043f81362547a0))  - (goliatone)

## <!-- 16 -->➕ Add

- Preserve old values ([2a98671](https://github.com/goliatone/go-repository-bun/commit/2a986716e052a57debe2f2529653d058542ae88a))  - (goliatone)
- Repo options to control limit, offset values ([bb08476](https://github.com/goliatone/go-repository-bun/commit/bb08476fc7b80e485828198911bca754386f56e3))  - (goliatone)
- Repo options ([7512311](https://github.com/goliatone/go-repository-bun/commit/7512311ea01f1ffb0f85257ae39b7cd6a8876cc2))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([90e91db](https://github.com/goliatone/go-repository-bun/commit/90e91dbe0c433432ce2ea02b95149624e3a6ffe8))  - (goliatone)

# [0.13.0](https://github.com/goliatone/go-repository-bun/compare/v0.12.0...v0.13.0) - (2026-02-09)

## <!-- 12 -->🔖 Releases

- V0.13.0 ([e54f2d9](https://github.com/goliatone/go-repository-bun/commit/e54f2d9658bd1663bf29e789dcdcbb8e9c8728fd))  - (goliatone)

## <!-- 16 -->➕ Add

- Map error helper ([b3282ce](https://github.com/goliatone/go-repository-bun/commit/b3282ce7fe3129623f7038c47db9f17f08b01091))  - (goliatone)
- Map helpers ([862cdd0](https://github.com/goliatone/go-repository-bun/commit/862cdd0dab8ab6e8b667b691ef036abd1210a2f5))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update deps ([898c78c](https://github.com/goliatone/go-repository-bun/commit/898c78c7ceda8ae1dd3386d0980464e9fa317c68))  - (goliatone)
- Update readme ([f9e6d51](https://github.com/goliatone/go-repository-bun/commit/f9e6d518ce037d46ef32b8be25c2a60dd6beacef))  - (goliatone)

# [0.12.0](https://github.com/goliatone/go-repository-bun/compare/v0.11.0...v0.12.0) - (2026-01-14)

## <!-- 12 -->🔖 Releases

- V0.12.0 ([3c89bd7](https://github.com/goliatone/go-repository-bun/commit/3c89bd7574a462c477d930d3c106fc436df1956a))  - (goliatone)

## <!-- 16 -->➕ Add

- New constructor for taking otpions ([b799f17](https://github.com/goliatone/go-repository-bun/commit/b799f17dfe91cdfb7b8f960c98f2984902a38f93))  - (goliatone)
- Options to configure nil hooks handler ([003b84d](https://github.com/goliatone/go-repository-bun/commit/003b84dd6138cc3c5470213c8deba0cba4b37071))  - (goliatone)
- Options for hooks ([e512d83](https://github.com/goliatone/go-repository-bun/commit/e512d833df4a91efca45968636223a3a24bb86a8))  - (goliatone)
- DBProvider interface ([e973735](https://github.com/goliatone/go-repository-bun/commit/e9737351af6ba840b256eb342f3efb46e8240b81))  - (goliatone)
- Repository hooks for debug ([a4d58f5](https://github.com/goliatone/go-repository-bun/commit/a4d58f5f95bcf4d2f535e801552e976a696df1d5))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update tests ([f7e3a8e](https://github.com/goliatone/go-repository-bun/commit/f7e3a8e22a447b7a75e9acadad581e6445e4cff1))  - (goliatone)

# [0.11.0](https://github.com/goliatone/go-repository-bun/compare/v0.10.0...v0.11.0) - (2026-01-09)

## <!-- 12 -->🔖 Releases

- V0.11.0 ([9068866](https://github.com/goliatone/go-repository-bun/commit/9068866d90c474637729d7c3ab62c2d49e80368a))  - (goliatone)

## <!-- 16 -->➕ Add

- Update return order by id ([f12b29e](https://github.com/goliatone/go-repository-bun/commit/f12b29e55480a5549e9b0e1a27b86909961337d4))  - (goliatone)
- Insert return order by id ([761f324](https://github.com/goliatone/go-repository-bun/commit/761f32425ae0ad56b2a84e8c8fb2aeb19d50012d))  - (goliatone)
- Delete criteria helpers for delete columsn ([4010e42](https://github.com/goliatone/go-repository-bun/commit/4010e425d1d5e36da4609400964f9e800c941807))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([5502a63](https://github.com/goliatone/go-repository-bun/commit/5502a63db935357de9746d92361e4faeaa4875f1))  - (goliatone)
- Update tests ([7d713c0](https://github.com/goliatone/go-repository-bun/commit/7d713c0e016cd4c7d46084c38f929075dfba0c0a))  - (goliatone)

# [0.10.0](https://github.com/goliatone/go-repository-bun/compare/v0.9.0...v0.10.0) - (2025-12-10)

## <!-- 12 -->🔖 Releases

- V0.10.0 ([2a799bb](https://github.com/goliatone/go-repository-bun/commit/2a799bb5bb09357c875a761196b8f0c02e9b750b))  - (goliatone)

## <!-- 16 -->➕ Add

- JSON query helpers ([ccc4e9a](https://github.com/goliatone/go-repository-bun/commit/ccc4e9a80f22ca788bdbfeb242a8061ac6d59061))  - (goliatone)

# [0.9.0](https://github.com/goliatone/go-repository-bun/compare/v0.8.0...v0.9.0) - (2025-11-10)

## <!-- 12 -->🔖 Releases

- V0.9.0 ([7701774](https://github.com/goliatone/go-repository-bun/commit/770177479d92cd8069a0764977f2c074a4cf707c))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([65823f4](https://github.com/goliatone/go-repository-bun/commit/65823f45ea8c12389b2d9993acd1d37886006551))  - (goliatone)

# [0.8.0](https://github.com/goliatone/go-repository-bun/compare/v0.7.0...v0.8.0) - (2025-11-10)

## <!-- 12 -->🔖 Releases

- V0.8.0 ([6cb4a62](https://github.com/goliatone/go-repository-bun/commit/6cb4a62c333182ec493b53d408daf00b50c59657))  - (goliatone)

## <!-- 16 -->➕ Add

- ResolvIdentifier to support flexible column lookcup ([3d3580a](https://github.com/goliatone/go-repository-bun/commit/3d3580a7b5ce5e4d308e9ad7febfae7a87a535a7))  - (goliatone)
- WithSoftDelete ([f1f9d99](https://github.com/goliatone/go-repository-bun/commit/f1f9d997f5764f2deb03b919398ca9c2cdfd7818))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([35beb3f](https://github.com/goliatone/go-repository-bun/commit/35beb3f7bb34b21a78076ee0ab8c3cac0e940166))  - (goliatone)

# [0.7.0](https://github.com/goliatone/go-repository-bun/compare/v0.6.0...v0.7.0) - (2025-10-24)

## <!-- 1 -->🐛 Bug Fixes

- Validate scope names before adding ([f7b9b5a](https://github.com/goliatone/go-repository-bun/commit/f7b9b5a9b4de89a2e46cfd025bfcf0027a462136))  - (goliatone)
- Skip zero values optional ([0113c51](https://github.com/goliatone/go-repository-bun/commit/0113c51b7736e012cc454375ae9396ce4f4af010))  - (goliatone)
- Select edge cases ([f5db4d3](https://github.com/goliatone/go-repository-bun/commit/f5db4d3a8d2b178f0de29863d058ff2a66e595d8))  - (goliatone)
- Ensure retryable errors are configured ok ([d1d2b55](https://github.com/goliatone/go-repository-bun/commit/d1d2b55b420b59f7d0cb4d7e32d50c03685140d0))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.7.0 ([c5c2257](https://github.com/goliatone/go-repository-bun/commit/c5c22573eacccd5109489314960a7536f38c3850))  - (goliatone)

## <!-- 16 -->➕ Add

- ScopeByField helper ([ca22a20](https://github.com/goliatone/go-repository-bun/commit/ca22a20021d86b5c1dc0f21c4a5bb8be47023a8c))  - (goliatone)
- Scope feature ([28a33dc](https://github.com/goliatone/go-repository-bun/commit/28a33dc4ddb7eed36a038f6b4dffb996dd981e95))  - (goliatone)

## <!-- 30 -->📝 Other

- PR [#3](https://github.com/goliatone/go-repository-bun/pull/3): Add scopes ([78bc942](https://github.com/goliatone/go-repository-bun/commit/78bc942a4b943d4b67896330ae913e09176160a2))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update tests ([0107cd2](https://github.com/goliatone/go-repository-bun/commit/0107cd2b863dffeafc0e2007f02fab61da87c28f))  - (goliatone)
- Update readme ([691801d](https://github.com/goliatone/go-repository-bun/commit/691801d1441ee6a14057844d8989d6ff054cbf29))  - (goliatone)

# [0.6.0](https://github.com/goliatone/go-repository-bun/compare/v0.5.4...v0.6.0) - (2025-10-17)

## <!-- 1 -->🐛 Bug Fixes

- Fields cache ([ad5f689](https://github.com/goliatone/go-repository-bun/commit/ad5f689f64aa8f832bd5f80a82ba6b32ac5a2d5c))  - (goliatone)
- Cache invalidation for model fields ([0252766](https://github.com/goliatone/go-repository-bun/commit/0252766d778597157a7b8307a9903dde4801346f))  - (goliatone)
- Select criteria for subqueries ([81792e7](https://github.com/goliatone/go-repository-bun/commit/81792e7e05bc172ba09de535e311196e45a479e8))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.6.0 ([4086e16](https://github.com/goliatone/go-repository-bun/commit/4086e165a3e304372bc57fd7210980d04cd9f000))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update tests ([7f56044](https://github.com/goliatone/go-repository-bun/commit/7f56044758b07e89b38ba897ea1fa09d0fba531c))  - (goliatone)

# [0.5.4](https://github.com/goliatone/go-repository-bun/compare/v0.5.3...v0.5.4) - (2025-10-17)

## <!-- 1 -->🐛 Bug Fixes

- Select subquery to accept alias ([2354616](https://github.com/goliatone/go-repository-bun/commit/2354616719d376d587ebab60e8b322a1d69cd014))  - (goliatone)
- Do not override configured column when value is UUID ([832464a](https://github.com/goliatone/go-repository-bun/commit/832464a336203cd91daebeda4c9b4377b2e50ab7))  - (goliatone)
- Typo in table extration, fallback for name ([f406630](https://github.com/goliatone/go-repository-bun/commit/f40663012fcfc55644bf33e227c11e03a7abb020))  - (goliatone)
- Update release task ([0aa662c](https://github.com/goliatone/go-repository-bun/commit/0aa662c2bed89218134aa6020a848050042066e8))  - (goliatone)

## <!-- 12 -->🔖 Releases

- V0.5.4 ([8bc2b83](https://github.com/goliatone/go-repository-bun/commit/8bc2b831a73c207fdc9cd645b1ee16f40a60b0bb))  - (goliatone)

## <!-- 22 -->🚧 WIP

- Release manager meta ([e78f04d](https://github.com/goliatone/go-repository-bun/commit/e78f04d8a5b77e3b59be9607ebaf66a9a901640c))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.5.3 ([1fffe51](https://github.com/goliatone/go-repository-bun/commit/1fffe5112f69dfb247aa461eb916c00e8e57e1af))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update tests ([daf6f13](https://github.com/goliatone/go-repository-bun/commit/daf6f13c8a936afd10e25b8dba4435add6e0ad6d))  - (goliatone)

# [0.5.3](https://github.com/goliatone/go-repository-bun/compare/v0.5.2...v0.5.3) - (2025-10-16)

## <!-- 1 -->🐛 Bug Fixes

- Existing records for repo. fix: normalize errors ([17146ed](https://github.com/goliatone/go-repository-bun/commit/17146ed76357eddfeb935587a75465e52675a1c1))  - (goliatone)
- Handle table suffix ([0891bdb](https://github.com/goliatone/go-repository-bun/commit/0891bdbd5130f4c82d583d39dd8d85464d37a696))  - (goliatone)
- Normalize wrapped errors ([faa3616](https://github.com/goliatone/go-repository-bun/commit/faa3616229eb2db063f0ddc5b8a83f8235ae4fc6))  - (goliatone)
- Use mapError. fix: use tx in DeleteManyTx ([4516e67](https://github.com/goliatone/go-repository-bun/commit/4516e67b40ce447e7bb3d04dc6337983e6122264))  - (goliatone)
- Insert column use safe insert formatting ([2b5b44e](https://github.com/goliatone/go-repository-bun/commit/2b5b44e29e9d48c8fe4d4507fbffa2241058d7fd))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version: v0.5.3 ([8739af9](https://github.com/goliatone/go-repository-bun/commit/8739af90100a1d6aefeea9606ba74d1df63e4b6d))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.5.2 ([6c34030](https://github.com/goliatone/go-repository-bun/commit/6c34030b9cf8560509c3ad654e084ad7cabe0c44))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([b584ff5](https://github.com/goliatone/go-repository-bun/commit/b584ff53d75f4b0b7550c90b1e1c199217d7a941))  - (goliatone)

# [0.5.2](https://github.com/goliatone/go-repository-bun/compare/v0.5.1...v0.5.2) - (2025-08-23)

## <!-- 13 -->📦 Bumps

- Bump version: v0.5.2 ([c2d3677](https://github.com/goliatone/go-repository-bun/commit/c2d3677eca21621f74a0d04016945df256120aa5))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.5.1 ([b67bde8](https://github.com/goliatone/go-repository-bun/commit/b67bde8372742f3fb607f01abb7a98b14399f890))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update deps ([28caa45](https://github.com/goliatone/go-repository-bun/commit/28caa45532933f3a401733c343f8b1d753654df8))  - (goliatone)

# [0.5.1](https://github.com/goliatone/go-repository-bun/compare/v0.5.0...v0.5.1) - (2025-08-23)

## <!-- 13 -->📦 Bumps

- Bump version: v0.5.1 ([55ffe17](https://github.com/goliatone/go-repository-bun/commit/55ffe17db86103f615324a5abdb3ca76ba3834ea))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.5.0 ([bdff120](https://github.com/goliatone/go-repository-bun/commit/bdff120d34f0cde56869e71744b9da2da267fde6))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update deps ([fbfd230](https://github.com/goliatone/go-repository-bun/commit/fbfd230c83ea6f31bcd62415451919c85fabf65e))  - (goliatone)

# [0.5.0](https://github.com/goliatone/go-repository-bun/compare/v0.4.3...v0.5.0) - (2025-08-23)

## <!-- 13 -->📦 Bumps

- Bump version: v0.5.0 ([de20a51](https://github.com/goliatone/go-repository-bun/commit/de20a519e4f63715501059f9ad6d1a1496e9d7ab))  - (goliatone)

## <!-- 16 -->➕ Add

- Types for itnerfaces ([47bd8e5](https://github.com/goliatone/go-repository-bun/commit/47bd8e54a5bb873ad5544890086958f48eb71bd4))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.4.3 ([bff3e91](https://github.com/goliatone/go-repository-bun/commit/bff3e91c7c2c655b35b11f35ee2170e43f172692))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([c7e8ebd](https://github.com/goliatone/go-repository-bun/commit/c7e8ebd222eddef0884b5d252d6a9c16c9f10985))  - (goliatone)

# [0.4.3](https://github.com/goliatone/go-repository-bun/compare/v0.4.2...v0.4.3) - (2025-06-24)

## <!-- 1 -->🐛 Bug Fixes

- Make DetectDriver available ([581b3d3](https://github.com/goliatone/go-repository-bun/commit/581b3d3a3e738b4819bfd4567e8a3eda3fe064e7))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version: v0.4.3 ([e24ce80](https://github.com/goliatone/go-repository-bun/commit/e24ce80ce0551cf6e3a9da2b676f135efd0ec0a8))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.4.2 ([66ccb3f](https://github.com/goliatone/go-repository-bun/commit/66ccb3f82580d95767845cb739490fb0f8fa5cf6))  - (goliatone)

# [0.4.2](https://github.com/goliatone/go-repository-bun/compare/v0.4.1...v0.4.2) - (2025-06-24)

## <!-- 13 -->📦 Bumps

- Bump version: v0.4.2 ([061b769](https://github.com/goliatone/go-repository-bun/commit/061b7695e09e0e19262d5fff6014cf6301def616))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.4.1 ([f08f23b](https://github.com/goliatone/go-repository-bun/commit/f08f23ba09be1cb961c8b0bfdb681ae7c93f8515))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([d91297f](https://github.com/goliatone/go-repository-bun/commit/d91297fe2f31a01d7de136e1062c589ba54a2207))  - (goliatone)

# [0.4.1](https://github.com/goliatone/go-repository-bun/compare/v0.4.0...v0.4.1) - (2025-06-24)

## <!-- 13 -->📦 Bumps

- Bump version: v0.4.1 ([3479e4e](https://github.com/goliatone/go-repository-bun/commit/3479e4ea2492e72cb23dcb64ea7dd3804b37e1a7))  - (goliatone)

## <!-- 16 -->➕ Add

- New record not found func ([15b1334](https://github.com/goliatone/go-repository-bun/commit/15b133469414fddedad9ebe8b5cca240a1d99861))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.4.0 ([ef51069](https://github.com/goliatone/go-repository-bun/commit/ef510693a54fa93f71f767383dae79ecca4c44ae))  - (goliatone)

# [0.4.0](https://github.com/goliatone/go-repository-bun/compare/v0.3.0...v0.4.0) - (2025-06-24)

## <!-- 1 -->🐛 Bug Fixes

- Errors check on categories ([7dac11c](https://github.com/goliatone/go-repository-bun/commit/7dac11cd4ed3fa0cfa0e26c0f7e2157e58c33fee))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version: v0.4.0 ([2e417bf](https://github.com/goliatone/go-repository-bun/commit/2e417bfa16843b5802c9ef1210fbabcfcbf96e40))  - (goliatone)

## <!-- 16 -->➕ Add

- Error tests ([0fd1b60](https://github.com/goliatone/go-repository-bun/commit/0fd1b60936d88aecf2a5257a560a61ead3fc93b6))  - (goliatone)

## <!-- 2 -->🚜 Refactor

- Move category check to errors ([63cb1b7](https://github.com/goliatone/go-repository-bun/commit/63cb1b7520a663b249316f1d83b84f5997ff682f))  - (goliatone)
- Move check function to utils ([7d84d3b](https://github.com/goliatone/go-repository-bun/commit/7d84d3be0fe00c3a77e4ba14f99cce5151112c8f))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.3.0 ([f7803ee](https://github.com/goliatone/go-repository-bun/commit/f7803eefce920505947234bd518f0fde9f412039))  - (goliatone)

# [0.3.0](https://github.com/goliatone/go-repository-bun/compare/v0.2.0...v0.3.0) - (2025-06-24)

## <!-- 1 -->🐛 Bug Fixes

- Changelog filter duplicated message ([58dd64e](https://github.com/goliatone/go-repository-bun/commit/58dd64ee3bc462488e0e6fda5ea6620492402357))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version: v0.3.0 ([8ae8a06](https://github.com/goliatone/go-repository-bun/commit/8ae8a0675381a45bd0110a70e3deed99ec417104))  - (goliatone)

## <!-- 22 -->🚧 WIP

- Integrate errors ([c1cd5a4](https://github.com/goliatone/go-repository-bun/commit/c1cd5a489cd6570f7ac12a65c490471dab79cb78))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.2.0 ([21b07f7](https://github.com/goliatone/go-repository-bun/commit/21b07f7fbb8f6f047885dc1d01d619206b79001b))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Update readme ([7c5b8a9](https://github.com/goliatone/go-repository-bun/commit/7c5b8a9a5a874ca9cdea05f15f38a9a2ceb8c769))  - (goliatone)

# [0.2.0](https://github.com/goliatone/go-repository-bun/compare/v0.1.0...v0.2.0) - (2025-04-09)

## <!-- 13 -->📦 Bumps

- Bump version: v0.2.0 ([85f79f4](https://github.com/goliatone/go-repository-bun/commit/85f79f41c8015a3067ef6252b7984e64231108ab))  - (goliatone)

## <!-- 16 -->➕ Add

- New update criteria ([6efc7f5](https://github.com/goliatone/go-repository-bun/commit/6efc7f52c509998e70b7128b8e6a4cf5a6767329))  - (goliatone)
- New select criteria ([39685f0](https://github.com/goliatone/go-repository-bun/commit/39685f0d747cbd3193eab5a4d282ac99c1439d2c))  - (goliatone)

## <!-- 22 -->🚧 WIP

- Meta implementation ([21fadc6](https://github.com/goliatone/go-repository-bun/commit/21fadc6857fbfb44a4a5ca62397f875140433fe7))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.1.0 ([fdc13df](https://github.com/goliatone/go-repository-bun/commit/fdc13df29fbb745d30676b99385d4fc96bbbe416))  - (goliatone)

## <!-- 30 -->📝 Other

- PR [#2](https://github.com/goliatone/go-repository-bun/pull/2): new criteria ([71840a8](https://github.com/goliatone/go-repository-bun/commit/71840a82af7ec38bc72fcdb7146452364430693b))  - (goliatone)

# [0.1.0](https://github.com/goliatone/go-repository-bun/compare/v0.0.5...v0.1.0) - (2025-03-19)

## <!-- 1 -->🐛 Bug Fixes

- Remove quote all ([ee08e54](https://github.com/goliatone/go-repository-bun/commit/ee08e541c52fda8bc4668f6314730deabf9ec6c7))  - (goliatone)
- Ensure that we check records length ([a7e4090](https://github.com/goliatone/go-repository-bun/commit/a7e40900cfa80f669a9ea4f1532da7a0beb8ea00))  - (goliatone)
- Doc example ([440a1cf](https://github.com/goliatone/go-repository-bun/commit/440a1cf98a6fd0313b4af3e2190160ff39ffa456))  - (goliatone)
- Remove non relevant update criteria ([84a3d28](https://github.com/goliatone/go-repository-bun/commit/84a3d282761c10d7c55f6e4104b15968f11223ea))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version: v0.1.0 ([7c1431f](https://github.com/goliatone/go-repository-bun/commit/7c1431f0f89dff954b59edd072322dbcc03c0a4a))  - (goliatone)

## <!-- 16 -->➕ Add

- New select queries ([3100276](https://github.com/goliatone/go-repository-bun/commit/3100276428381dbfa9e2aa37105ed895ae8a872a))  - (goliatone)
- Repo should have RawTX method ([dfb4a58](https://github.com/goliatone/go-repository-bun/commit/dfb4a5837b68ca254d35c8e10b3a304c3d359251))  - (goliatone)
- QuoteAll helper func ([ce8b73d](https://github.com/goliatone/go-repository-bun/commit/ce8b73d92a26dc904fbb8a5dd39a5986fcff2083))  - (goliatone)
- Insert criteria ([b407d78](https://github.com/goliatone/go-repository-bun/commit/b407d78baeb0b7039b618dd3ffa2f7f785d3aa65))  - (goliatone)
- SelectIsNull and SelectOrNotNull ([c28e0b7](https://github.com/goliatone/go-repository-bun/commit/c28e0b7e96bbe587b65cc4dd45c2f4498ed400b7))  - (goliatone)
- Count, Batch methods ([f671fde](https://github.com/goliatone/go-repository-bun/commit/f671fde94ada03140f10cd41fc804ac6c9a49886))  - (goliatone)

## <!-- 2 -->🚜 Refactor

- Rename Relation and Paginate to use Select prefix ([9f73387](https://github.com/goliatone/go-repository-bun/commit/9f7338708f19cd3161aa027195b46f49a8bb5538))  - (goliatone)

## <!-- 22 -->🚧 WIP

- GetField metod to repo ([889c6ef](https://github.com/goliatone/go-repository-bun/commit/889c6efe7caf93281f5cd8e1ae2d8a88c28ef89d))  - (goliatone)
- Batch methods ([127d3ce](https://github.com/goliatone/go-repository-bun/commit/127d3cec87b31a47ad1bfbad37c1528b05e99b8b))  - (goliatone)
- Add metadata inspector ([3cac8b6](https://github.com/goliatone/go-repository-bun/commit/3cac8b665bc86a6642d467a481a384fdb10b9b3e))  - (goliatone)
- Upsert many ([406b3fd](https://github.com/goliatone/go-repository-bun/commit/406b3fd169fbafd7764369bbca18c7e02a7334ff))  - (goliatone)

## <!-- 3 -->📚 Documentation

- Update changelog for v0.0.5 ([faa1563](https://github.com/goliatone/go-repository-bun/commit/faa156328eac58cec76f10be21e64ebffceebf84))  - (goliatone)

## <!-- 30 -->📝 Other

- PR [#1](https://github.com/goliatone/go-repository-bun/pull/1): batch methods ([248495c](https://github.com/goliatone/go-repository-bun/commit/248495cc5a76170af8dc9403d9f16818b0d793cd))  - (goliatone)

# [0.0.5](https://github.com/goliatone/go-repository-bun/compare/v0.0.4...v0.0.5) - (2024-12-07)

## <!-- 1 -->🐛 Bug Fixes

- Refactored handlers to access set id ([bad2dfd](https://github.com/goliatone/go-repository-bun/commit/bad2dfd653ab2ab227d71b8b171f3b0354fae2c6))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version: v0.0.5 ([f5785e5](https://github.com/goliatone/go-repository-bun/commit/f5785e50b9e78f41d17326ae63f57579113ed684))  - (goliatone)

## <!-- 16 -->➕ Add

- Expose Handlers instead of SetID ([83d7a06](https://github.com/goliatone/go-repository-bun/commit/83d7a067709ad727847691fd289231c514745ecf))  - (goliatone)

## <!-- 26 -->🔄 Update

- Update version 0.0.4 ([1448d93](https://github.com/goliatone/go-repository-bun/commit/1448d930c580ef3b9f431dad87ab974ad1782f64))  - (goliatone)

# [0.0.4](https://github.com/goliatone/go-repository-bun/compare/v0.0.3...v0.0.4) - (2024-11-29)

## <!-- 1 -->🐛 Bug Fixes

- Expose SetID method ([25aad88](https://github.com/goliatone/go-repository-bun/commit/25aad88f8d9bddbb5962064c85fc198a56df10d3))  - (goliatone)

## <!-- 13 -->📦 Bumps

- Bump version ([85e1882](https://github.com/goliatone/go-repository-bun/commit/85e188287a7a472d144b4598e93d9da12ec32258))  - (goliatone)

# [0.0.3](https://github.com/goliatone/go-repository-bun/compare/v0.0.2...v0.0.3) - (2024-11-29)

## <!-- 1 -->🐛 Bug Fixes

- Use transaction in Tx method ([da8af82](https://github.com/goliatone/go-repository-bun/commit/da8af82fe3f3c1964c6af97082c0e377f5e99a4c))  - (goliatone)

## <!-- 16 -->➕ Add

- Test List methods. fix: drop tables in each iteration ([5abda95](https://github.com/goliatone/go-repository-bun/commit/5abda957e2ce5347c175181139617981b6325a43))  - (goliatone)
- List and listtx methods ([bbfcc5d](https://github.com/goliatone/go-repository-bun/commit/bbfcc5de02a828bf7959bf54084029132d585508))  - (goliatone)
- Changelog support ([7b56e9b](https://github.com/goliatone/go-repository-bun/commit/7b56e9b159efc5be00aaebbba44868ce1c34d319))  - (goliatone)
- Cliff config ([ed5fe90](https://github.com/goliatone/go-repository-bun/commit/ed5fe90d37790e399c2c4feeb6dd6b53121c3970))  - (goliatone)

# [0.0.2](https://github.com/goliatone/go-repository-bun/compare/v0.0.1...v0.0.2) - (2024-11-29)

## <!-- 1 -->🐛 Bug Fixes

- Bump version in file ([1a8a21f](https://github.com/goliatone/go-repository-bun/commit/1a8a21fe7d54bd0839cf7535410dc98ef32e895d))  - (goliatone)

## <!-- 16 -->➕ Add

- Missing methods to get CRUD support ([85fecb7](https://github.com/goliatone/go-repository-bun/commit/85fecb7d2686d43a1acf23cbc108414763f993aa))  - (goliatone)

# [0.0.1](https://github.com/goliatone/go-repository-bun/tree/v0.0.1) - (2024-11-29)

## <!-- 14 -->🎉 Initial Commit

- Initial commit ([dfbfd5e](https://github.com/goliatone/go-repository-bun/commit/dfbfd5ea54607d6aa222383840c48a92b3e1bfc6))  - (goliatone)

## <!-- 16 -->➕ Add

- Test upserts ([a4b0fe9](https://github.com/goliatone/go-repository-bun/commit/a4b0fe9e11e9213088e2ea6a6bc9aaf0fa319616))  - (goliatone)
- Tests ([c086018](https://github.com/goliatone/go-repository-bun/commit/c0860189a124f32bf4dcb5e4e3ce0cce014a9c40))  - (goliatone)
- Utilities ([0d403df](https://github.com/goliatone/go-repository-bun/commit/0d403df5965df92f1a83a40b6428071d47c5e48c))  - (goliatone)
- Get identifier ([92f811a](https://github.com/goliatone/go-repository-bun/commit/92f811abecca56d554f8c555e704576a51112a80))  - (goliatone)
- Repo use generic struct for handlers ([898d785](https://github.com/goliatone/go-repository-bun/commit/898d785881f751679281a3dca125b1b2064a33f4))  - (goliatone)
- Query update criteria ([7dc66ff](https://github.com/goliatone/go-repository-bun/commit/7dc66ff6225b29ca7a890a686cd60ae69afa9ccc))  - (goliatone)
- Query select criteria ([9c2c974](https://github.com/goliatone/go-repository-bun/commit/9c2c97426b449ff337731b6e5651325564c31459))  - (goliatone)
- Delete criteria ([2c1e5ec](https://github.com/goliatone/go-repository-bun/commit/2c1e5eced48766dd76140daa583481fff29f049b))  - (goliatone)

## <!-- 7 -->⚙️ Miscellaneous Tasks

- Add readme ([ab91017](https://github.com/goliatone/go-repository-bun/commit/ab91017fe05d7da50f9a53ec2518a9b68c06c5f1))  - (goliatone)
- Test deps ([67c0772](https://github.com/goliatone/go-repository-bun/commit/67c0772f5552102cc21a35332b1b2801a6f1a934))  - (goliatone)

<!-- generated by git-cliff -->
