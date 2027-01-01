# Changelog

## [4.1.3](https://github.com/efcasado/pulsar-elixir/compare/v4.1.2...v4.1.3) (2027-01-01)


### Performance Improvements

* **consumer:** decode a message's properties together ([#445](https://github.com/efcasado/pulsar-elixir/issues/445)) ([687efca](https://github.com/efcasado/pulsar-elixir/commit/687efcadaaec99b3b08659fce05ee718059f6c7b))
* **consumer:** decode message properties faster ([#442](https://github.com/efcasado/pulsar-elixir/issues/442)) ([88eef42](https://github.com/efcasado/pulsar-elixir/commit/88eef4204a7c84c0cf03330bb07182ad64d3fb17))
* **producer:** hand over the receipts of one read together ([#444](https://github.com/efcasado/pulsar-elixir/issues/444)) ([09959b1](https://github.com/efcasado/pulsar-elixir/commit/09959b11756cf9cd9ad07954733cdd13b5e63567))
* **producer:** write the metadata of messages without a struct ([#441](https://github.com/efcasado/pulsar-elixir/issues/441)) ([e2ce749](https://github.com/efcasado/pulsar-elixir/commit/e2ce749e0ec8da409fc579f891816e26fac3a6d4))


### Dependencies

* bump jdx/mise-action from 5.7.1 to 5.8.0 ([#440](https://github.com/efcasado/pulsar-elixir/issues/440)) ([a069530](https://github.com/efcasado/pulsar-elixir/commit/a0695305a95d423c03cde04f82e7adc667407cd5))


### Code Refactoring

* **protocol:** read and write message metadata in one module ([#446](https://github.com/efcasado/pulsar-elixir/issues/446)) ([60cd589](https://github.com/efcasado/pulsar-elixir/commit/60cd589273c285ae710f08b6a269ebfa37f0d711))

## [4.1.2](https://github.com/efcasado/pulsar-elixir/compare/v4.1.1...v4.1.2) (2026-12-31)


### Performance Improvements

* **producer:** check and encode a message's key and properties faster ([#438](https://github.com/efcasado/pulsar-elixir/issues/438)) ([f80cae9](https://github.com/efcasado/pulsar-elixir/commit/f80cae95547dd0a7ced0e5176f234363f4e12091))

## [4.1.1](https://github.com/efcasado/pulsar-elixir/compare/v4.1.0...v4.1.1) (2026-12-31)


### Performance Improvements

* **producer:** encode a message's options in the process that sends it ([#435](https://github.com/efcasado/pulsar-elixir/issues/435)) ([477487f](https://github.com/efcasado/pulsar-elixir/commit/477487fb8b77135f0368bfb98ff9913454d9602e))


### Dependencies

* bump actions/configure-pages from 5 to 6 ([#431](https://github.com/efcasado/pulsar-elixir/issues/431)) ([359712f](https://github.com/efcasado/pulsar-elixir/commit/359712f32689ad29f416ebbdf9cc1312c32defea))
* bump actions/deploy-pages from 4 to 5 ([#430](https://github.com/efcasado/pulsar-elixir/issues/430)) ([f7eef6c](https://github.com/efcasado/pulsar-elixir/commit/f7eef6cb58e3067348933a88828c33fd03206bad))
* bump actions/upload-pages-artifact from 4 to 5 ([#432](https://github.com/efcasado/pulsar-elixir/issues/432)) ([eef5c00](https://github.com/efcasado/pulsar-elixir/commit/eef5c001a73b650b310821a5bec038d3180116eb))


### Documentation

* add a landing page on GitHub Pages ([#429](https://github.com/efcasado/pulsar-elixir/issues/429)) ([7a6cb5e](https://github.com/efcasado/pulsar-elixir/commit/7a6cb5ed098641fe0b7801769afa159cf736fced))
* add the logo to the README and HexDocs ([#427](https://github.com/efcasado/pulsar-elixir/issues/427)) ([60bfeea](https://github.com/efcasado/pulsar-elixir/commit/60bfeeac7595cb4d3778c92f6803b9e2660e0731))
* make the landing page's main drawing smaller on desktop ([#433](https://github.com/efcasado/pulsar-elixir/issues/433)) ([470fdfe](https://github.com/efcasado/pulsar-elixir/commit/470fdfec54060a9c35a2e533421102e752fe5f73))
* show only the section pills on desktop ([#434](https://github.com/efcasado/pulsar-elixir/issues/434)) ([e679316](https://github.com/efcasado/pulsar-elixir/commit/e679316778bf236800503f78f901983f3977a0db))


### Tests

* do not take a controller's lookups for its worker's ([#437](https://github.com/efcasado/pulsar-elixir/issues/437)) ([3a713a8](https://github.com/efcasado/pulsar-elixir/commit/3a713a8ebc0623d4515c9386b43c639e064fe93f))
* **producer:** queue for the topic again before the standby leaves ([#436](https://github.com/efcasado/pulsar-elixir/issues/436)) ([7845f15](https://github.com/efcasado/pulsar-elixir/commit/7845f15d5e21429eec55b55e34afdac41de60b7e))

## [4.1.0](https://github.com/efcasado/pulsar-elixir/compare/v4.0.0...v4.1.0) (2026-12-30)


### Features

* **consumer:** buffer acknowledgements by default ([#361](https://github.com/efcasado/pulsar-elixir/issues/361)) ([b4c8ff0](https://github.com/efcasado/pulsar-elixir/commit/b4c8ff0ec7ce5670623ad15b42ef44fce553c78a))
* **producer:** let send/3 wait for the worker it needs ([#379](https://github.com/efcasado/pulsar-elixir/issues/379)) ([4052950](https://github.com/efcasado/pulsar-elixir/commit/405295001d023ebcec486af73486d1e6b3c88a67))


### Bug Fixes

* **broker:** retry topic lookup when the connection is killed ([#409](https://github.com/efcasado/pulsar-elixir/issues/409)) ([24c367b](https://github.com/efcasado/pulsar-elixir/commit/24c367be6178ba3120f46cbf68d4bb45da60fe90))
* **client:** reject incomplete auth options instead of connecting unauthenticated ([#364](https://github.com/efcasado/pulsar-elixir/issues/364)) ([4653d0c](https://github.com/efcasado/pulsar-elixir/commit/4653d0cf6d11113941c19fa0eec43e37c932f614))
* **consumer:** recover a stream consumer whose topic is created again ([#368](https://github.com/efcasado/pulsar-elixir/issues/368)) ([90ba47d](https://github.com/efcasado/pulsar-elixir/commit/90ba47db61a32e022b4192f39e13c799c8176790))
* **producer:** do not write to a connection before registering with it again ([#394](https://github.com/efcasado/pulsar-elixir/issues/394)) ([37251ef](https://github.com/efcasado/pulsar-elixir/commit/37251ef3a68a580a95dc59482f42dd1d9b659a18))
* **producer:** number held sends once the producer is ready again ([#375](https://github.com/efcasado/pulsar-elixir/issues/375)) ([79748c1](https://github.com/efcasado/pulsar-elixir/commit/79748c16d0773ac82351f4c7fbf02cfbf07a1c22))
* **producer:** resume a queued producer after what the broker stored meanwhile ([2d6e472](https://github.com/efcasado/pulsar-elixir/commit/2d6e4723588515780863b61f324456aebb6268a8))
* **producer:** send every chunk a queued producer held ([11d4fe0](https://github.com/efcasado/pulsar-elixir/commit/11d4fe0ac694bad047a6d64e70162c9782fcf831))


### Performance Improvements

* **broker:** encode commands in the processes that send them ([#349](https://github.com/efcasado/pulsar-elixir/issues/349)) ([8337375](https://github.com/efcasado/pulsar-elixir/commit/83373757e0fa00b399aa6bdc069afa0f45cb73c8))
* **broker:** start connections with a heap of 88 kB ([#425](https://github.com/efcasado/pulsar-elixir/issues/425)) ([167da54](https://github.com/efcasado/pulsar-elixir/commit/167da54b2328a3c04e4da84698f8fb7a9939bc98))
* check UTF-8 in the callers of a producer and give connections a larger heap ([#424](https://github.com/efcasado/pulsar-elixir/issues/424)) ([e324724](https://github.com/efcasado/pulsar-elixir/commit/e324724eae6f253a750c312e2cf01d4d30fc64b0))
* **client:** build the names of a client's registries once ([#401](https://github.com/efcasado/pulsar-elixir/issues/401)) ([90b85d5](https://github.com/efcasado/pulsar-elixir/commit/90b85d5558f570bb823fa63d398597567a500c7b))
* **consumer:** acknowledge a fully handled batch as one entry ([#405](https://github.com/efcasado/pulsar-elixir/issues/405)) ([4929bb1](https://github.com/efcasado/pulsar-elixir/commit/4929bb168b6aaf7234f8060cf8337e2d524afa3f))
* **consumer:** avoid decoding message metadata twice ([#418](https://github.com/efcasado/pulsar-elixir/issues/418)) ([9506df9](https://github.com/efcasado/pulsar-elixir/commit/9506df946d629a25cac204b4d4db0fdcf03ec533))
* **consumer:** decode a batched message's metadata directly ([#404](https://github.com/efcasado/pulsar-elixir/issues/404)) ([3eada95](https://github.com/efcasado/pulsar-elixir/commit/3eada9510ac563eb5c9f51092eb8d1eb52bebfdc))
* **consumer:** decode messages in the consumer worker ([#350](https://github.com/efcasado/pulsar-elixir/issues/350)) ([fb654a7](https://github.com/efcasado/pulsar-elixir/commit/fb654a76d43f27fbbb18460129728dce915a8b04))
* **consumer:** reduce CPU use when decoding batched messages ([#414](https://github.com/efcasado/pulsar-elixir/issues/414)) ([a578a21](https://github.com/efcasado/pulsar-elixir/commit/a578a2167f2268288464e06dfefa61388cf07f08))
* **consumer:** reduce work per message in batched deliveries ([#411](https://github.com/efcasado/pulsar-elixir/issues/411)) ([63553b2](https://github.com/efcasado/pulsar-elixir/commit/63553b29db4958488870e00e7b00e222de729e55))
* **producer:** copy a batch's payloads once ([#391](https://github.com/efcasado/pulsar-elixir/issues/391)) ([b417730](https://github.com/efcasado/pulsar-elixir/commit/b4177300f9a2a609fab5791ac833d5cd7f1b86ed))
* **producer:** decode unbatched send receipts directly ([23fbefe](https://github.com/efcasado/pulsar-elixir/commit/23fbefe871547125a24f165ff843ed63956dc88f))
* **producer:** do not pick a partition at random when there is only one ([#406](https://github.com/efcasado/pulsar-elixir/issues/406)) ([d926b54](https://github.com/efcasado/pulsar-elixir/commit/d926b54b1d63671b911c42b76989b353f348d8a8))
* **producer:** encode a batched message's metadata without visiting every field ([#396](https://github.com/efcasado/pulsar-elixir/issues/396)) ([09541aa](https://github.com/efcasado/pulsar-elixir/commit/09541aa513ccd0533e524cc98083f014924c566f))
* **producer:** encode plain send commands and message metadata directly ([65a584c](https://github.com/efcasado/pulsar-elixir/commit/65a584cf9a328b8b52d1683cfdf1c140c0543ba6))
* **producer:** find a send's worker without calling its supervisors ([#380](https://github.com/efcasado/pulsar-elixir/issues/380)) ([2579a28](https://github.com/efcasado/pulsar-elixir/commit/2579a285df33cecb7957ba04750127f2eccc3253))
* **producer:** find the worker of a send by name without asking the producer ([#399](https://github.com/efcasado/pulsar-elixir/issues/399)) ([07cdffa](https://github.com/efcasado/pulsar-elixir/commit/07cdffa640c7a62cb119f0ed13507fb77e17dbdd))
* **producer:** keep the batch in a map of its own ([#408](https://github.com/efcasado/pulsar-elixir/issues/408)) ([0e41dfd](https://github.com/efcasado/pulsar-elixir/commit/0e41dfdb4af9151dca2e6dfc7cd3ec6d9a0dc06e))
* **producer:** read another process once per send instead of twice ([#392](https://github.com/efcasado/pulsar-elixir/issues/392)) ([b06e14a](https://github.com/efcasado/pulsar-elixir/commit/b06e14a74f42880109e805b7dfe933884e5f09e0))
* **producer:** reduce CPU use when publishing batches ([#415](https://github.com/efcasado/pulsar-elixir/issues/415)) ([a3dc498](https://github.com/efcasado/pulsar-elixir/commit/a3dc49887ffeb6ce981d73fd98a9410d3f026601))
* **producer:** reduce CPU use when publishing messages with keys and properties ([#421](https://github.com/efcasado/pulsar-elixir/issues/421)) ([fa59c09](https://github.com/efcasado/pulsar-elixir/commit/fa59c091ae9095512445d0b61efdd92aea03d3d4))
* **producer:** send frames as iodata ([#416](https://github.com/efcasado/pulsar-elixir/issues/416)) ([1f4c053](https://github.com/efcasado/pulsar-elixir/commit/1f4c053254f117b4933d7fd47d182c5a30e08db9))
* **producer:** send without waiting to see whether the worker is alive ([#395](https://github.com/efcasado/pulsar-elixir/issues/395)) ([b2f0e1d](https://github.com/efcasado/pulsar-elixir/commit/b2f0e1d80e064b8a9b9779972d2724e6152514cd))
* **producer:** skip the router lookup on classic sends ([#407](https://github.com/efcasado/pulsar-elixir/issues/407)) ([5dc096c](https://github.com/efcasado/pulsar-elixir/commit/5dc096cb0b55bf4912d178dff57451eaed22f65a))
* **producer:** start a message's metadata from a constant ([#402](https://github.com/efcasado/pulsar-elixir/issues/402)) ([87f3a98](https://github.com/efcasado/pulsar-elixir/commit/87f3a98c58e2fe03c37b9355ddcb0f159ab11306))
* **producer:** write the frames of waiting sends together ([#393](https://github.com/efcasado/pulsar-elixir/issues/393)) ([96a039a](https://github.com/efcasado/pulsar-elixir/commit/96a039aca2c778403e27c96fa30c81d81455df18))
* **protocol:** compile a codec for messages sent and received ([#419](https://github.com/efcasado/pulsar-elixir/issues/419)) ([987d25c](https://github.com/efcasado/pulsar-elixir/commit/987d25cd5f3076150e0ee178ad69833d3e2547f7))
* **protocol:** encode commands without visiting every BaseCommand field ([#378](https://github.com/efcasado/pulsar-elixir/issues/378)) ([5a64b11](https://github.com/efcasado/pulsar-elixir/commit/5a64b11db7c9709fe122b154d248a3fa10dfec94))


### Dependencies

* bump dorny/test-reporter from 3.3.1 to 3.3.3 ([#413](https://github.com/efcasado/pulsar-elixir/issues/413)) ([be2b58b](https://github.com/efcasado/pulsar-elixir/commit/be2b58b9dce498ddf453d816ab2742efd9df87c4))
* bump jdx/mise-action from 5.6.0 to 5.6.1 ([#362](https://github.com/efcasado/pulsar-elixir/issues/362)) ([43b7f34](https://github.com/efcasado/pulsar-elixir/commit/43b7f34668d33296e3cbfc035433cd11e0c77e12))
* bump jdx/mise-action from 5.6.1 to 5.6.2 ([#363](https://github.com/efcasado/pulsar-elixir/issues/363)) ([d95ae6f](https://github.com/efcasado/pulsar-elixir/commit/d95ae6f49462de073741e9a39d837944b2946852))
* bump jdx/mise-action from 5.6.2 to 5.7.0 ([#412](https://github.com/efcasado/pulsar-elixir/issues/412)) ([0f64fa6](https://github.com/efcasado/pulsar-elixir/commit/0f64fa6aa3b3dad2d01b6fa3d1ab1d4b709c7e41))
* bump jdx/mise-action from 5.7.0 to 5.7.1 ([#420](https://github.com/efcasado/pulsar-elixir/issues/420)) ([3c53ac4](https://github.com/efcasado/pulsar-elixir/commit/3c53ac44ae1fc8c96580761f2d024004fe6e82bb))
* bump pulsar and its protocol to 5.0.2 ([#366](https://github.com/efcasado/pulsar-elixir/issues/366)) ([68795c5](https://github.com/efcasado/pulsar-elixir/commit/68795c554fcf2292d65a771c2e2c95d3dd70f71b))


### Documentation

* **agents:** make simplicity an explicit design and review criterion ([#381](https://github.com/efcasado/pulsar-elixir/issues/381)) ([2e7fbb5](https://github.com/efcasado/pulsar-elixir/commit/2e7fbb5c3e5fd48b87b686ec7c0fbb96a3c27618))
* **client:** shorten the auth option description ([c791597](https://github.com/efcasado/pulsar-elixir/commit/c791597fc9d1a5b536c5d8dd5150d4b341caf9e0))
* link the benchmark results from the README ([#422](https://github.com/efcasado/pulsar-elixir/issues/422)) ([b012b2f](https://github.com/efcasado/pulsar-elixir/commit/b012b2fdfc37e0c0499aff1a5ec430dad9b1e683))


### Code Refactoring

* **broker:** forward commands to consumers and producers in one place ([#426](https://github.com/efcasado/pulsar-elixir/issues/426)) ([d1b9938](https://github.com/efcasado/pulsar-elixir/commit/d1b99381d9ae8f2a15c15c3f5e8ff40be6e8aa5a))
* **broker:** remove duplicate and dead code ([a9c840a](https://github.com/efcasado/pulsar-elixir/commit/a9c840aa6a3d01c447afbb271f8b5776d4e6cdce))
* **client:** collect failed declarations in one bootstrap pass ([#389](https://github.com/efcasado/pulsar-elixir/issues/389)) ([e66587b](https://github.com/efcasado/pulsar-elixir/commit/e66587bb0904c8620e750c892f386c7c0ef6afbc))
* **consumer:** grant permits from one snapshot of the topology ([#384](https://github.com/efcasado/pulsar-elixir/issues/384)) ([e5a23ed](https://github.com/efcasado/pulsar-elixir/commit/e5a23ed31365bec98c3b0cd23f88eb89d0ce7e4f))
* **consumer:** simplify chunk reassembly ([#385](https://github.com/efcasado/pulsar-elixir/issues/385)) ([265cca4](https://github.com/efcasado/pulsar-elixir/commit/265cca4e17184917d83d234fe7f1a0eb515f0228))
* inline helpers that obscure their callers ([#400](https://github.com/efcasado/pulsar-elixir/issues/400)) ([a24fd90](https://github.com/efcasado/pulsar-elixir/commit/a24fd9001c5cf0c7995a00116e4f9769ff6b535b))
* **options:** normalize nil limits and simplify the reader's options ([#377](https://github.com/efcasado/pulsar-elixir/issues/377)) ([6212239](https://github.com/efcasado/pulsar-elixir/commit/6212239247c32e9d16ee6cdcde0f07f25f114347))
* **producer:** count each send once at admission ([#398](https://github.com/efcasado/pulsar-elixir/issues/398)) ([cb187c4](https://github.com/efcasado/pulsar-elixir/commit/cb187c4c6bdfe519641daf578884949486efe319))
* **producer:** keep pending sends in a struct of their own ([#369](https://github.com/efcasado/pulsar-elixir/issues/369)) ([c7e72bf](https://github.com/efcasado/pulsar-elixir/commit/c7e72bf1aef9f315c6a72f4a321a91992690ff66))
* **producer:** move batch encoding out of the worker ([#371](https://github.com/efcasado/pulsar-elixir/issues/371)) ([a5f706b](https://github.com/efcasado/pulsar-elixir/commit/a5f706b34858b1e3949270c3e4465bddd8a8c9bb))
* **producer:** move chunk splitting and compression out of the worker ([#372](https://github.com/efcasado/pulsar-elixir/issues/372)) ([e1105c0](https://github.com/efcasado/pulsar-elixir/commit/e1105c0458ecb3f55616c6b129d498847a655cbe))
* **producer:** replace the worker's lifecycle flags with a phase ([#374](https://github.com/efcasado/pulsar-elixir/issues/374)) ([ef539eb](https://github.com/efcasado/pulsar-elixir/commit/ef539eb4b6506af4c5c3765b40473103593733de))
* **producer:** simplify scalable router readiness and send ordering ([#388](https://github.com/efcasado/pulsar-elixir/issues/388)) ([000a154](https://github.com/efcasado/pulsar-elixir/commit/000a154829ef5cf957471033507dceb8d15f3ddf))
* **reader:** remove the redundant message buffer ([#382](https://github.com/efcasado/pulsar-elixir/issues/382)) ([2e349fb](https://github.com/efcasado/pulsar-elixir/commit/2e349fb9e16cc1da3cabe2e4df448b1c0c6968ff))
* share repeated callback, exit and child spec code ([#367](https://github.com/efcasado/pulsar-elixir/issues/367)) ([b0c7720](https://github.com/efcasado/pulsar-elixir/commit/b0c77209760bc31e163bfe3f553e3318fd4ca85f))
* **topology:** ask workers and routers for readiness the same way ([#383](https://github.com/efcasado/pulsar-elixir/issues/383)) ([0360e5e](https://github.com/efcasado/pulsar-elixir/commit/0360e5e7a7490a05060f1e6b65dbf407499b0129))
* **topology:** simplify partition reconciliation ([#387](https://github.com/efcasado/pulsar-elixir/issues/387)) ([d92823b](https://github.com/efcasado/pulsar-elixir/commit/d92823b7d8bb14edc3587632e41b4969b536897a))
* **topology:** use one deadline for readiness checks and retries ([#390](https://github.com/efcasado/pulsar-elixir/issues/390)) ([4ac8133](https://github.com/efcasado/pulsar-elixir/commit/4ac81339ef92056c2b4745280707204d7776b270))


### Tests

* **broker:** cover close and error events on the current socket ([2524b15](https://github.com/efcasado/pulsar-elixir/commit/2524b150a8732773f9931389652425b42307a1d3))
* **producer:** ignore disconnects of other tests' producers ([#397](https://github.com/efcasado/pulsar-elixir/issues/397)) ([004e396](https://github.com/efcasado/pulsar-elixir/commit/004e3966a88e6f87a050ce8428eaf35ed8d51775))
* **producer:** keep what the unload test published until it is read back ([#376](https://github.com/efcasado/pulsar-elixir/issues/376)) ([2bfcb1a](https://github.com/efcasado/pulsar-elixir/commit/2bfcb1a47829a81940bc886b89d1296886f7ee28))


### Miscellaneous Chores

* **bench:** add a consumer drain benchmark ([#351](https://github.com/efcasado/pulsar-elixir/issues/351)) ([26562e3](https://github.com/efcasado/pulsar-elixir/commit/26562e398134a56080d48df120b4ebcc78815a4d))
* **bench:** keep one set of results per benchmark ([#359](https://github.com/efcasado/pulsar-elixir/issues/359)) ([bb70df3](https://github.com/efcasado/pulsar-elixir/commit/bb70df3fe279d00e4a5907725159cf07c0f345bd))

## [4.0.0](https://github.com/efcasado/pulsar-elixir/compare/v3.3.1...v4.0.0) (2026-12-12)


### ⚠ BREAKING CHANGES

* **consumer:** a dead letter producer's broker name drops -atom or -string, as in orders-dead-letter-producer-<id>-1. An atom and a string with the same text give the same name, so two consumers named that way under one client cannot share a dead letter topic.
* **producer:** keep topic epochs per worker rather than per client ([#331](https://github.com/efcasado/pulsar-elixir/issues/331))
* a resource the broker refuses no longer exits. Code that waited for its root or client to go down must call await_ready/2 with a timeout instead, which returns
* consumer_count is no longer a supported consumer option.

### Features

* **consumer:** add scalable stream consumers ([#262](https://github.com/efcasado/pulsar-elixir/issues/262)) ([4a1deec](https://github.com/efcasado/pulsar-elixir/commit/4a1deecfd2e30bcad37c8bc374cb4abf3d55cb14))
* **consumer:** consume regular topics through the scalable path ([#304](https://github.com/efcasado/pulsar-elixir/issues/304)) ([82f7840](https://github.com/efcasado/pulsar-elixir/commit/82f7840b431479bde927d7609e11620c6412cab2))
* **consumer:** consume scalable topics with Pulsar.QueueConsumer ([#258](https://github.com/efcasado/pulsar-elixir/issues/258)) ([9a7380a](https://github.com/efcasado/pulsar-elixir/commit/9a7380a514091141a5c67a8f0eb07937046d9100))
* **consumer:** dead letter topics for queue consumers and scalable topics ([#312](https://github.com/efcasado/pulsar-elixir/issues/312)) ([19d453a](https://github.com/efcasado/pulsar-elixir/commit/19d453adef4ea0892bd2f9e17a1b00ffc6b7aca9))
* **producer:** batch scalable topics by entry bucket ([#278](https://github.com/efcasado/pulsar-elixir/issues/278)) ([a9d0c6a](https://github.com/efcasado/pulsar-elixir/commit/a9d0c6a29cb3bea45ede7b09cb1d43b64003f543))
* **producer:** bound a batch by bytes, not only by message count ([#281](https://github.com/efcasado/pulsar-elixir/issues/281)) ([bdf452f](https://github.com/efcasado/pulsar-elixir/commit/bdf452f15db77059537f13baa180fa62ec4d77e2))
* **producer:** keep unacknowledged sends across a broker disconnect ([#269](https://github.com/efcasado/pulsar-elixir/issues/269)) ([69a298d](https://github.com/efcasado/pulsar-elixir/commit/69a298de330776fc27e0c43c5383ae5b7b42628d))
* **producer:** publish to regular topics through the scalable path ([#307](https://github.com/efcasado/pulsar-elixir/issues/307)) ([1cbbfde](https://github.com/efcasado/pulsar-elixir/commit/1cbbfdea05905a04201645ceb7d395cb25d8d8c2))
* **producer:** publish to scalable topics ([#270](https://github.com/efcasado/pulsar-elixir/issues/270)) ([ef958d7](https://github.com/efcasado/pulsar-elixir/commit/ef958d7cd43e89212796237d83b05cb2d907f787))
* **topology:** report reconciliation for scalable producers and stream consumers ([#298](https://github.com/efcasado/pulsar-elixir/issues/298)) ([4dae791](https://github.com/efcasado/pulsar-elixir/commit/4dae791ba793f66f737f8a0ef20576566fad44c0))


### Bug Fixes

* **broker:** leave no scalable session behind when its open times out ([#335](https://github.com/efcasado/pulsar-elixir/issues/335)) ([285c315](https://github.com/efcasado/pulsar-elixir/commit/285c315425b803c0afdd9d536f8ec40b0b9ac93d))
* **consumer:** batch index acks over-count messages acked in one call ([#355](https://github.com/efcasado/pulsar-elixir/issues/355)) ([77a0fab](https://github.com/efcasado/pulsar-elixir/commit/77a0fab0d7911189058836ad61d5ec60108d4732))
* **consumer:** consumer stalls when a batch exceeds its flow refill ([#354](https://github.com/efcasado/pulsar-elixir/issues/354)) ([2e3b179](https://github.com/efcasado/pulsar-elixir/commit/2e3b1798fe4ee803f1fde182c7f7cbd2c675befd))
* **consumer:** find the dead letter producer without asking the root ([#313](https://github.com/efcasado/pulsar-elixir/issues/313)) ([b94620f](https://github.com/efcasado/pulsar-elixir/commit/b94620f96f97052d101f09bbbe4f3711aca75dad))
* **consumer:** hand a callback's {:continue, term} to handle_continue/2 ([#329](https://github.com/efcasado/pulsar-elixir/issues/329)) ([c6bb23c](https://github.com/efcasado/pulsar-elixir/commit/c6bb23c924d83add7d412bf3f7a692321d8f0523))
* **consumer:** handle worker exits during manual acknowledgement ([#261](https://github.com/efcasado/pulsar-elixir/issues/261)) ([ff90f0a](https://github.com/efcasado/pulsar-elixir/commit/ff90f0afb464ab25d0b89bc25dcdc4786c038c7b))
* **consumer:** read a batched message's keys and properties from it alone ([#280](https://github.com/efcasado/pulsar-elixir/issues/280)) ([9af09ac](https://github.com/efcasado/pulsar-elixir/commit/9af09acc2ecebd6103cf0cff7fa2a66b9d4af8a4))
* **consumer:** seek a durable subscription once ([#286](https://github.com/efcasado/pulsar-elixir/issues/286)) ([10e4eca](https://github.com/efcasado/pulsar-elixir/commit/10e4eca3753861befa9ebb1248ac8996979b4422))
* **consumer:** worker exits when the broker refuses a seek ([#352](https://github.com/efcasado/pulsar-elixir/issues/352)) ([251608b](https://github.com/efcasado/pulsar-elixir/commit/251608b4c44927afe8dfda06f6f6c256b96910c4))
* **producer:** answer a batch's callers when the broker reports a send error for it ([#283](https://github.com/efcasado/pulsar-elixir/issues/283)) ([7438b09](https://github.com/efcasado/pulsar-elixir/commit/7438b09de23b7825ef57f2789f4c9d50c94e1aca))
* **producer:** ask again when the broker drops a queued producer ([#345](https://github.com/efcasado/pulsar-elixir/issues/345)) ([d1f4ebf](https://github.com/efcasado/pulsar-elixir/commit/d1f4ebfe32f82d407711715231186a76f3abc38a))
* **producer:** ignore a CloseProducer from a connection the producer has left ([#332](https://github.com/efcasado/pulsar-elixir/issues/332)) ([5369ff9](https://github.com/efcasado/pulsar-elixir/commit/5369ff9185b1c36798a315c48cb14d92effbf841))
* **producer:** ignore a send error from a connection the producer has left ([#333](https://github.com/efcasado/pulsar-elixir/issues/333)) ([b141c49](https://github.com/efcasado/pulsar-elixir/commit/b141c495a1ac57652ef1461a1f2dea191ae25f89))
* **producer:** keep topic epochs per worker rather than per client ([#331](https://github.com/efcasado/pulsar-elixir/issues/331)) ([8e435b0](https://github.com/efcasado/pulsar-elixir/commit/8e435b0fdcdfb9489c12391c05279a14d4e9c4b6))
* **producer:** leave the connections a producer no longer uses after a send error or refused registration ([#337](https://github.com/efcasado/pulsar-elixir/issues/337)) ([ee0c7f2](https://github.com/efcasado/pulsar-elixir/commit/ee0c7f25834709ac8e83bbf643355a18108e7b2c))
* **producer:** never refuse a send a scalable producer already accepted ([#338](https://github.com/efcasado/pulsar-elixir/issues/338)) ([e471729](https://github.com/efcasado/pulsar-elixir/commit/e47172926acd7d90797ea6441d42a05b2ed2f1a3))
* retry a broker's refusal in place instead of escalating ([#315](https://github.com/efcasado/pulsar-elixir/issues/315)) ([65d1b76](https://github.com/efcasado/pulsar-elixir/commit/65d1b76669e0c2040feb2260c409965adfb1f078))
* **topology:** ignore older layouts for queue consumers ([#288](https://github.com/efcasado/pulsar-elixir/issues/288)) ([de7aaa2](https://github.com/efcasado/pulsar-elixir/commit/de7aaa272efa17431c83231433b66fb8c933d72f))


### Dependencies

* bump dorny/test-reporter from 3.2.0 to 3.3.1 ([#341](https://github.com/efcasado/pulsar-elixir/issues/341)) ([0df08c0](https://github.com/efcasado/pulsar-elixir/commit/0df08c0bf4a6691e919a5580f3dc7a2d5ceeb8af))
* bump jdx/mise-action from 5.3.0 to 5.4.0 ([#289](https://github.com/efcasado/pulsar-elixir/issues/289)) ([06ad751](https://github.com/efcasado/pulsar-elixir/commit/06ad751c9244c27e6fdf0e1129d9f898feccb684))
* bump jdx/mise-action from 5.4.0 to 5.5.0 ([#303](https://github.com/efcasado/pulsar-elixir/issues/303)) ([f1fd1e6](https://github.com/efcasado/pulsar-elixir/commit/f1fd1e64a9a023968c0cf1d8cc1f7a5b7c112996))
* bump jdx/mise-action from 5.5.0 to 5.6.0 ([#353](https://github.com/efcasado/pulsar-elixir/issues/353)) ([d9885f1](https://github.com/efcasado/pulsar-elixir/commit/d9885f1aa1172af377774b24d7fedd0c38072261))
* bump pulsar protocol to pulsar 5.0.1 ([#256](https://github.com/efcasado/pulsar-elixir/issues/256)) ([85db607](https://github.com/efcasado/pulsar-elixir/commit/85db607627a4c57ac274b61e0a3d1cb0ee8e0f3e))
* require protobuf 0.17.1 ([#339](https://github.com/efcasado/pulsar-elixir/issues/339)) ([256d981](https://github.com/efcasado/pulsar-elixir/commit/256d9814a138344d28e187c6c8a0f5c92db31b4b))


### Documentation

* cover producer recovery and dead letter producer names in the 4.0 upgrade guide ([a81782e](https://github.com/efcasado/pulsar-elixir/commit/a81782eea155804090effd4f20edc8d1266a5bb4))
* restructure the scalable topics guide ([#343](https://github.com/efcasado/pulsar-elixir/issues/343)) ([682e5b4](https://github.com/efcasado/pulsar-elixir/commit/682e5b4df5a2c1e2cf849e11772c9a7c724a5f51))
* set up repository agent workflows ([#320](https://github.com/efcasado/pulsar-elixir/issues/320)) ([fc49ab4](https://github.com/efcasado/pulsar-elixir/commit/fc49ab4bb1909a2e5f4a4d4b1af0ce7684e5e598))
* split the architecture guide's scalable topics section ([#344](https://github.com/efcasado/pulsar-elixir/issues/344)) ([1d0d669](https://github.com/efcasado/pulsar-elixir/commit/1d0d669a4f2260cb7db28d37820cbe4283672143))


### Code Refactoring

* **broker:** keep every registration in one table ([#334](https://github.com/efcasado/pulsar-elixir/issues/334)) ([a8301e0](https://github.com/efcasado/pulsar-elixir/commit/a8301e07e78437ff50a612d2627d7093136bb70c))
* **consumer:** consume scalable topics with Pulsar.Consumer ([#296](https://github.com/efcasado/pulsar-elixir/issues/296)) ([ebdd8ea](https://github.com/efcasado/pulsar-elixir/commit/ebdd8ea71bcb5c49eaaed5fd1bd8fdbb0544e747))
* **consumer:** extract the delivery path from the consumer worker ([#264](https://github.com/efcasado/pulsar-elixir/issues/264)) ([a0a7f10](https://github.com/efcasado/pulsar-elixir/commit/a0a7f10413f6e550cb1089dfa53bfe12e17129b1))
* **consumer:** name a dead letter producer after its consumer alone ([d529dd1](https://github.com/efcasado/pulsar-elixir/commit/d529dd17fb48dbd325f9e1741503106c70362327))
* **consumer:** share callback dispatch between consumer workers ([#266](https://github.com/efcasado/pulsar-elixir/issues/266)) ([cc38f1d](https://github.com/efcasado/pulsar-elixir/commit/cc38f1db51cf7cc87c152c9006a5b7c97c7731b1))
* **consumer:** share subscribing between the queue and stream workers ([#294](https://github.com/efcasado/pulsar-elixir/issues/294)) ([db61135](https://github.com/efcasado/pulsar-elixir/commit/db611350ce7a53299daf0f24cf15ee8dbf00a5eb))
* **consumer:** simplify Consumer.StreamWorker delivery and assignment ([#330](https://github.com/efcasado/pulsar-elixir/issues/330)) ([302d75d](https://github.com/efcasado/pulsar-elixir/commit/302d75dfa0335233795fa571fba4e56e77c5b923))
* **consumer:** simplify Consumer.Worker startup and batch delivery ([#326](https://github.com/efcasado/pulsar-elixir/issues/326)) ([8e0c7fd](https://github.com/efcasado/pulsar-elixir/commit/8e0c7fdd2763a70db44df9dc8011ff9d53c62b6b))
* **producer:** give each scalable producer rule one owner ([#275](https://github.com/efcasado/pulsar-elixir/issues/275)) ([ed163a7](https://github.com/efcasado/pulsar-elixir/commit/ed163a7e5ca869b2e3309cf468b7b4b5972eca78))
* **producer:** simplify Producer.Router routing and expiry ([#328](https://github.com/efcasado/pulsar-elixir/issues/328)) ([7309ef3](https://github.com/efcasado/pulsar-elixir/commit/7309ef3f8f24046d702a3c67e3d11ffe3be69f4b))
* **producer:** simplify Producer.Worker without changing behavior ([#325](https://github.com/efcasado/pulsar-elixir/issues/325)) ([1006daa](https://github.com/efcasado/pulsar-elixir/commit/1006daa161ce5a29a51c11f4868a261cd24f16cd))
* replace consumer_count with separately named consumers ([#220](https://github.com/efcasado/pulsar-elixir/issues/220)) ([18e4ff9](https://github.com/efcasado/pulsar-elixir/commit/18e4ff939820dbf0a40ba2fca69d40f6477973c9))
* **topology:** drop the dead letter attach's unused root and pick a controller strategy by type ([b9971d4](https://github.com/efcasado/pulsar-elixir/commit/b9971d427bf3b5277de08e772d7fdbc6ca176ee9))
* **topology:** name the controller strategies after the resources that use them ([#342](https://github.com/efcasado/pulsar-elixir/issues/342)) ([d2941f1](https://github.com/efcasado/pulsar-elixir/commit/d2941f1910419adf01083d49e2e7a57413943337))
* **topology:** simplify scalable topic bookkeeping ([#291](https://github.com/efcasado/pulsar-elixir/issues/291)) ([77cab8a](https://github.com/efcasado/pulsar-elixir/commit/77cab8a510078905e9b3d9e0fdd8c7d56543f48d))
* **topology:** simplify the topology controllers ([#299](https://github.com/efcasado/pulsar-elixir/issues/299)) ([eb5bd0b](https://github.com/efcasado/pulsar-elixir/commit/eb5bd0bdcea7b2fb8c580a9c225fef0206ff956c))
* **topology:** split the controller's protocols into modules of their own ([#276](https://github.com/efcasado/pulsar-elixir/issues/276)) ([36556b2](https://github.com/efcasado/pulsar-elixir/commit/36556b27c075c9f71590990eb690159e3bee3194))


### Tests

* await producers before publishing in integration tests ([#314](https://github.com/efcasado/pulsar-elixir/issues/314)) ([9f111db](https://github.com/efcasado/pulsar-elixir/commit/9f111db2ade84ce353177b8c5e26fe1b086eb950))
* **broker:** cover a stream subscribe whose open times out ([#336](https://github.com/efcasado/pulsar-elixir/issues/336)) ([93246c6](https://github.com/efcasado/pulsar-elixir/commit/93246c688df25b8bc83ccc856c499efee714c049))
* **consumer:** consume a migrated topic with a queue consumer ([#302](https://github.com/efcasado/pulsar-elixir/issues/302)) ([f3bc25a](https://github.com/efcasado/pulsar-elixir/commit/f3bc25a7f1ad12e228515b2d46ab2dc55145f156))
* cover stream consumers of a migrated topic ([#310](https://github.com/efcasado/pulsar-elixir/issues/310)) ([48bcca4](https://github.com/efcasado/pulsar-elixir/commit/48bcca43a1ae061f23ed30609e20ba29482f897c))
* isolate integration test namespaces ([#290](https://github.com/efcasado/pulsar-elixir/issues/290)) ([263aa53](https://github.com/efcasado/pulsar-elixir/commit/263aa5385ceb04d85caec61d4faba1c7b772f1fd))
* make the scalable topic tests read as documentation ([#308](https://github.com/efcasado/pulsar-elixir/issues/308)) ([fbf3964](https://github.com/efcasado/pulsar-elixir/commit/fbf396469b7dd9413dfee123a7f5cb7faf9fd9db))
* publish to scalable topics through the producer ([#272](https://github.com/efcasado/pulsar-elixir/issues/272)) ([809e478](https://github.com/efcasado/pulsar-elixir/commit/809e4787de4f6e94b379667182a426b616376044))
* run the integration cluster on Oxia with scalable topic helpers ([#257](https://github.com/efcasado/pulsar-elixir/issues/257)) ([5553267](https://github.com/efcasado/pulsar-elixir/commit/55532674cea4e035d24ee26bfa043827a05ae151))
* tolerate the scalable topic delete race in external-mode cleanup ([#306](https://github.com/efcasado/pulsar-elixir/issues/306)) ([5e7ba09](https://github.com/efcasado/pulsar-elixir/commit/5e7ba09baa393ce346eef1434045eb619469e431))


### Miscellaneous Chores

* **consumer:** remove comments that restate the code ([#322](https://github.com/efcasado/pulsar-elixir/issues/322)) ([90c00ce](https://github.com/efcasado/pulsar-elixir/commit/90c00cee7eb6d7eef0a02d1de62224c7f62cd5ee))
* focus PR verification on reviewer evidence ([#327](https://github.com/efcasado/pulsar-elixir/issues/327)) ([f03efa2](https://github.com/efcasado/pulsar-elixir/commit/f03efa290851fe6a563505757f81d2c7fdc6a93f))
* **producer:** remove comments that restate the code ([#321](https://github.com/efcasado/pulsar-elixir/issues/321)) ([57c9ee5](https://github.com/efcasado/pulsar-elixir/commit/57c9ee526a41b04841078a7dd050d71d746b43ad))
* remove comments that restate the code ([#324](https://github.com/efcasado/pulsar-elixir/issues/324)) ([9b8ab54](https://github.com/efcasado/pulsar-elixir/commit/9b8ab544fe3d96cb335af6a17493932cd86d48cc))

## [3.3.1](https://github.com/efcasado/pulsar-elixir/compare/v3.3.0...v3.3.1) (2026-11-28)


### Bug Fixes

* keep consumer and producer facades to their own workers ([#247](https://github.com/efcasado/pulsar-elixir/issues/247)) ([4be8eb0](https://github.com/efcasado/pulsar-elixir/commit/4be8eb086c818387cf4bf210594aefb0c0c866b8))
* **producer:** unique broker names for default-named and dead letter producers ([#246](https://github.com/efcasado/pulsar-elixir/issues/246)) ([c10dde5](https://github.com/efcasado/pulsar-elixir/commit/c10dde5b040da43ba39a1f89c95d2731c29be7bb))


### Dependencies

* bump jdx/mise-action from 5.2.10 to 5.3.0 ([#252](https://github.com/efcasado/pulsar-elixir/issues/252)) ([e655e62](https://github.com/efcasado/pulsar-elixir/commit/e655e62be1b3ca8df617ef17689ddf4b8d6d0f04))
* bump jdx/mise-action from 5.2.4 to 5.2.5 ([#242](https://github.com/efcasado/pulsar-elixir/issues/242)) ([3dbfd3e](https://github.com/efcasado/pulsar-elixir/commit/3dbfd3e5aa0cceeb70fb9e1b71f20f42deba47e6))
* bump jdx/mise-action from 5.2.5 to 5.2.6 ([#244](https://github.com/efcasado/pulsar-elixir/issues/244)) ([55c44ad](https://github.com/efcasado/pulsar-elixir/commit/55c44adc95bfb0e1db586808777697ec06d48f5f))
* bump jdx/mise-action from 5.2.6 to 5.2.7 ([#245](https://github.com/efcasado/pulsar-elixir/issues/245)) ([f842646](https://github.com/efcasado/pulsar-elixir/commit/f8426462b973163f6e64184e9d4c890e7a18945d))
* bump jdx/mise-action from 5.2.7 to 5.2.8 ([#248](https://github.com/efcasado/pulsar-elixir/issues/248)) ([688a03e](https://github.com/efcasado/pulsar-elixir/commit/688a03e84677291ef5dcd1d51fb6218400f2cb38))
* bump jdx/mise-action from 5.2.8 to 5.2.9 ([#250](https://github.com/efcasado/pulsar-elixir/issues/250)) ([4e666b1](https://github.com/efcasado/pulsar-elixir/commit/4e666b11282f0b6d15fcc7363f40937a18227ac5))
* bump jdx/mise-action from 5.2.9 to 5.2.10 ([#251](https://github.com/efcasado/pulsar-elixir/issues/251)) ([5e09524](https://github.com/efcasado/pulsar-elixir/commit/5e095249da95563b0dae70e9dfd4c9f449609949))


### Documentation

* add contributor guide and pull request template ([#254](https://github.com/efcasado/pulsar-elixir/issues/254)) ([38878ce](https://github.com/efcasado/pulsar-elixir/commit/38878ce80c8cf4763a199fbc0663707efbfa86bb))


### Miscellaneous Chores

* simpler pulsar cluster setup ([#253](https://github.com/efcasado/pulsar-elixir/issues/253)) ([e07fae4](https://github.com/efcasado/pulsar-elixir/commit/e07fae400fdf969542de614613dad999366b4b20))

## [3.3.0](https://github.com/efcasado/pulsar-elixir/compare/v3.2.0...v3.3.0) (2026-11-01)


### Features

* replace ezstd with OTP's native zstd ([#225](https://github.com/efcasado/pulsar-elixir/issues/225)) ([99450f8](https://github.com/efcasado/pulsar-elixir/commit/99450f87ce2809dbfa8b58acb3af9aadbd801fe6))


### Dependencies

* bump apachepulsar/pulsar from 4.2.4 to 5.0.0 ([#234](https://github.com/efcasado/pulsar-elixir/issues/234)) ([447f43c](https://github.com/efcasado/pulsar-elixir/commit/447f43cc41ce11dcc0437ed86cbc49d06278568e))
* bump apachepulsar/pulsar from 5.0.0 to 5.0.1 ([#240](https://github.com/efcasado/pulsar-elixir/issues/240)) ([705a240](https://github.com/efcasado/pulsar-elixir/commit/705a240fbef270951b9a172df356fa8ea55506fe))
* bump dorny/test-reporter from 3.0.0 to 3.2.0 ([#232](https://github.com/efcasado/pulsar-elixir/issues/232)) ([8775083](https://github.com/efcasado/pulsar-elixir/commit/877508352b19e0003843a2f31fe6c574828cf326))
* bump jdx/mise-action from 4.3.0 to 5.0.0 ([#230](https://github.com/efcasado/pulsar-elixir/issues/230)) ([c7a6b95](https://github.com/efcasado/pulsar-elixir/commit/c7a6b959c46a14a61b670a630d7da92bd3544667))
* bump jdx/mise-action from 5.0.0 to 5.0.1 ([#231](https://github.com/efcasado/pulsar-elixir/issues/231)) ([8a70496](https://github.com/efcasado/pulsar-elixir/commit/8a70496cc61df2fe49b419fea7a2fb4129bac220))
* bump jdx/mise-action from 5.0.1 to 5.1.1 ([#233](https://github.com/efcasado/pulsar-elixir/issues/233)) ([43ee024](https://github.com/efcasado/pulsar-elixir/commit/43ee0248b3e20ceec863ccb8cd5b4597e43c038c))
* bump jdx/mise-action from 5.1.1 to 5.1.2 ([#235](https://github.com/efcasado/pulsar-elixir/issues/235)) ([7732d4b](https://github.com/efcasado/pulsar-elixir/commit/7732d4b892afb893cad9bfedb45eafda1c39c17e))
* bump jdx/mise-action from 5.1.2 to 5.2.1 ([#237](https://github.com/efcasado/pulsar-elixir/issues/237)) ([fed2a58](https://github.com/efcasado/pulsar-elixir/commit/fed2a58463c6fc90407655138ed2ab76788672ba))
* bump jdx/mise-action from 5.2.1 to 5.2.3 ([#239](https://github.com/efcasado/pulsar-elixir/issues/239)) ([ba1b47a](https://github.com/efcasado/pulsar-elixir/commit/ba1b47a4f1f44bd0c8c32c093654584f49c60cad))
* bump jdx/mise-action from 5.2.3 to 5.2.4 ([#241](https://github.com/efcasado/pulsar-elixir/issues/241)) ([ac554d5](https://github.com/efcasado/pulsar-elixir/commit/ac554d5cada5872f7a2361771035ade1e735f4e6))

## [3.2.0](https://github.com/efcasado/pulsar-elixir/compare/v3.1.1...v3.2.0) (2026-09-15)


### Features

* **client:** broker connection pools ([#221](https://github.com/efcasado/pulsar-elixir/issues/221)) ([8ea9b54](https://github.com/efcasado/pulsar-elixir/commit/8ea9b54e877f636df9af702630e6d4dafedff3c2))


### Dependencies

* bump dialyxir from 1.4.7 to 1.4.8 ([#224](https://github.com/efcasado/pulsar-elixir/issues/224)) ([58e653f](https://github.com/efcasado/pulsar-elixir/commit/58e653f954996ad229b9686e3ebd25018af90efb))
* bump ex_doc from 0.40.3 to 0.40.4 ([#222](https://github.com/efcasado/pulsar-elixir/issues/222)) ([28e6ace](https://github.com/efcasado/pulsar-elixir/commit/28e6ace72ef290e502efa562717b80b1092b0238))

## [3.1.1](https://github.com/efcasado/pulsar-elixir/compare/v3.1.0...v3.1.1) (2026-08-29)


### Bug Fixes

* **consumer:** charge chunk permits on arrival ([4cb41db](https://github.com/efcasado/pulsar-elixir/commit/4cb41db7ab358917e24efce95adf76f569a80c04))
* **reader:** enforce inactivity timeout during permit reports ([fc9bb6f](https://github.com/efcasado/pulsar-elixir/commit/fc9bb6fac289730c31b2dbe9ea3416d219ebcd08))


### Dependencies

* bump jdx/mise-action from 4.2.5 to 4.3.0 ([#219](https://github.com/efcasado/pulsar-elixir/issues/219)) ([6308492](https://github.com/efcasado/pulsar-elixir/commit/6308492b4a8a391848106ab4893f98cef90a3146))

## [3.1.0](https://github.com/efcasado/pulsar-elixir/compare/v3.0.1...v3.1.0) (2026-08-26)


### Features

* **client:** make restart intensity configurable ([019e6ad](https://github.com/efcasado/pulsar-elixir/commit/019e6ad50d390fd692986a3193a40d6d65b6e7f4))
* **consumer:** add cumulative acknowledgement ([318c8a7](https://github.com/efcasado/pulsar-elixir/commit/318c8a7b97394838e0c6d56622c367dc781bba41))
* **consumer:** report reaching the end of a terminated topic ([#196](https://github.com/efcasado/pulsar-elixir/issues/196)) ([5bc1936](https://github.com/efcasado/pulsar-elixir/commit/5bc1936a811d146a88836315c0c11b7942d1fdf5))
* route invalid messages through callback ([#214](https://github.com/efcasado/pulsar-elixir/issues/214)) ([a8d8bb0](https://github.com/efcasado/pulsar-elixir/commit/a8d8bb0e684a3855af861848b44d430ffacaa22f))


### Bug Fixes

* **broker:** a close-on-exit ack was logged as an unknown request ([#197](https://github.com/efcasado/pulsar-elixir/issues/197)) ([8034d33](https://github.com/efcasado/pulsar-elixir/commit/8034d331b71bb1ad37661683b746d27e308dd08e))
* **consumer:** recover from a payload that cannot be decompressed ([#204](https://github.com/efcasado/pulsar-elixir/issues/204)) ([1cf1c5c](https://github.com/efcasado/pulsar-elixir/commit/1cf1c5c47db7c1ec8f0a7f93f62a64974c71429b))
* **consumer:** run terminate/2 when a worker is stopped ([6655b63](https://github.com/efcasado/pulsar-elixir/commit/6655b6340fbac7b7a773561aca4992ee967db69e))
* **reader:** fail when a non-durable worker is lost ([#213](https://github.com/efcasado/pulsar-elixir/issues/213)) ([cd60627](https://github.com/efcasado/pulsar-elixir/commit/cd6062741530c4e64214a50c4e7e9c03501d59f4))
* **reader:** give each reader a subscription name no other node will pick ([c77aa4e](https://github.com/efcasado/pulsar-elixir/commit/c77aa4e52147be893670c967e15d89c8ac30cfc9))
* restore graceful completion and metadata retry semantics ([21721a0](https://github.com/efcasado/pulsar-elixir/commit/21721a0a627d549c5d03b89628e6d8643afd00cf))
* **topology:** escalate every resource that cannot run ([b8c3e62](https://github.com/efcasado/pulsar-elixir/commit/b8c3e6202b3a6873da0896083a786f35d593308e))
* **topology:** leave a group that stopped intentionally stopped ([efe1f6f](https://github.com/efcasado/pulsar-elixir/commit/efe1f6fd21f434e9aa84d20dd61984eb662fe652))


### Dependencies

* bump castore from 1.0.20 to 1.0.21 ([#208](https://github.com/efcasado/pulsar-elixir/issues/208)) ([2356b2d](https://github.com/efcasado/pulsar-elixir/commit/2356b2dada6409f261c08515564fa184ded76af3))
* bump jdx/mise-action from 4.2.4 to 4.2.5 ([#209](https://github.com/efcasado/pulsar-elixir/issues/209)) ([edcc939](https://github.com/efcasado/pulsar-elixir/commit/edcc9391db89baf3a2fac7229f9630b11cff2c00))


### Documentation

* add a 2.x to 3.0 upgrade guide ([#200](https://github.com/efcasado/pulsar-elixir/issues/200)) ([c8224bf](https://github.com/efcasado/pulsar-elixir/commit/c8224bf2f367f76145787165a29c8c055deb79c0))
* add acknowledgement and redelivery guide ([0cf4362](https://github.com/efcasado/pulsar-elixir/commit/0cf4362f077074177c2a825b0f87c1e248b57a2f))
* shorten upgrade to 3.x guide ([946a73c](https://github.com/efcasado/pulsar-elixir/commit/946a73cc48b9959372e9d6d2686e4c281a93b20f))


### Code Refactoring

* simplify resource shutdown and worker startup ([fd91c46](https://github.com/efcasado/pulsar-elixir/commit/fd91c464c6b1bf2e05af424c6874eab2e572f49c))
* **test:** stop using Utils.wait_for/2 ([#215](https://github.com/efcasado/pulsar-elixir/issues/215)) ([50ae4b1](https://github.com/efcasado/pulsar-elixir/commit/50ae4b1f9daa93fc430b68c4e8c0994b4b1d837c))
* **topology:** separate reading a tree from being one ([3c2c7c7](https://github.com/efcasado/pulsar-elixir/commit/3c2c7c7d057dd47fc437b0a4f3e48522c61b5b86))


### Tests

* cleaner and improved tests ([#207](https://github.com/efcasado/pulsar-elixir/issues/207)) ([82c251b](https://github.com/efcasado/pulsar-elixir/commit/82c251bd3f1a86e13ec4f86f7345f2d6854949c2))
* **consumer:** cover that stopping a consumer removes it ([#199](https://github.com/efcasado/pulsar-elixir/issues/199)) ([75826cb](https://github.com/efcasado/pulsar-elixir/commit/75826cb49d9a9c52a34233fab599668af324d8cd))
* fix flaky cumulative ack test ([#216](https://github.com/efcasado/pulsar-elixir/issues/216)) ([78f3e4f](https://github.com/efcasado/pulsar-elixir/commit/78f3e4f6c08b683be8776556941214e3a160f3ef))
* keep a resource that cannot run off a shared client ([7e9e6aa](https://github.com/efcasado/pulsar-elixir/commit/7e9e6aa62c4c3790f609aeac0ec9fb5e72587047))
* **producer:** wait for the deduplicated event instead of racing it ([#201](https://github.com/efcasado/pulsar-elixir/issues/201)) ([625aae4](https://github.com/efcasado/pulsar-elixir/commit/625aae405836e3e3e55dbb6e6a1a75b7321282b4))


### Miscellaneous Chores

* add AGENTS.md ([03d64d4](https://github.com/efcasado/pulsar-elixir/commit/03d64d46f6bbc23c4fa490eade929f954683f6d9))

## [3.0.1](https://github.com/efcasado/pulsar-elixir/compare/v3.0.0...v3.0.1) (2026-08-15)


### Bug Fixes

* **consumer:** manual flow control stalled on uncounted permits ([#191](https://github.com/efcasado/pulsar-elixir/issues/191)) ([994385b](https://github.com/efcasado/pulsar-elixir/commit/994385b50142821dd0b93d2d722d67fbb58cae92))

## [3.0.0](https://github.com/efcasado/pulsar-elixir/compare/v2.11.1...v3.0.0) (2026-08-15)


### ⚠ BREAKING CHANGES

* remove producer_count option ([#187](https://github.com/efcasado/pulsar-elixir/issues/187))
* **chunking:** chunked messages are not wire-compatible ([#177](https://github.com/efcasado/pulsar-elixir/issues/177))
* **producer:** route partition keys with a Pulsar hashing scheme ([#176](https://github.com/efcasado/pulsar-elixir/issues/176))
* **options:** downcase enum option atoms ([#171](https://github.com/efcasado/pulsar-elixir/issues/171))
* make Pulsar.Message independent of batching and chunking ([#170](https://github.com/efcasado/pulsar-elixir/issues/170))
* **consumer:** pass the resolved topic and subscription to callback ([#169](https://github.com/efcasado/pulsar-elixir/issues/169))
* make Client, Consumer, and Producer the public API ([#164](https://github.com/efcasado/pulsar-elixir/issues/164))

### Features

* **consumer:** add handle_invalid_message/2 ([31cfddf](https://github.com/efcasado/pulsar-elixir/commit/31cfddfefd4ce242ca7279ac4cc9e12a4b9ac7de))
* **consumer:** pass the resolved topic and subscription to callback ([#169](https://github.com/efcasado/pulsar-elixir/issues/169)) ([59444de](https://github.com/efcasado/pulsar-elixir/commit/59444de470bc5ee4d07cd01b56f0f3d53c918a56))
* **producer:** async send ([#186](https://github.com/efcasado/pulsar-elixir/issues/186)) ([81d403d](https://github.com/efcasado/pulsar-elixir/commit/81d403da611bceb11f80776e5474fecbcd71811e))
* **producer:** key-based batching ([#183](https://github.com/efcasado/pulsar-elixir/issues/183)) ([d2f44bd](https://github.com/efcasado/pulsar-elixir/commit/d2f44bd2021289fbc156668ce6d3bee5c9965054))
* **producer:** send timeout and backpressure ([#185](https://github.com/efcasado/pulsar-elixir/issues/185)) ([6ceefb5](https://github.com/efcasado/pulsar-elixir/commit/6ceefb568cb290fa89378b44f5ff498eb5db6e13))


### Bug Fixes

* **application:** stop dropping unknown client options ([e43d308](https://github.com/efcasado/pulsar-elixir/commit/e43d3080e5aa3624c3a974cadce93eb90c62dce4))
* **broker:** accept general socket option lists ([1b60c63](https://github.com/efcasado/pulsar-elixir/commit/1b60c639c887147f0c939dfc86775ad525a13eeb))
* **broker:** broker crashes on unexpected info messages ([#161](https://github.com/efcasado/pulsar-elixir/issues/161)) ([5989995](https://github.com/efcasado/pulsar-elixir/commit/5989995575cfa6ae25236c5f290ac10180bfc62f))
* **broker:** ignore events from stale sockets ([73434b4](https://github.com/efcasado/pulsar-elixir/commit/73434b4fbb44ab6e4232a2d8b2ba066c2f6d75af))
* **broker:** stale parse buffer desyncs the stream on reconnect ([d5552a1](https://github.com/efcasado/pulsar-elixir/commit/d5552a14e714b06ce38a139fe6bc7527c8222fc0))
* **chunking:** chunked messages are not wire-compatible ([#177](https://github.com/efcasado/pulsar-elixir/issues/177)) ([83f52eb](https://github.com/efcasado/pulsar-elixir/commit/83f52eb46730f5bcb20315565fd18a8265b764e5))
* **client:** accept :infinity as a connection timeout ([9e48526](https://github.com/efcasado/pulsar-elixir/commit/9e4852699b6946c524eef0c48f6f4ee8a0e3552e))
* **consumer:** a batch index ack acknowledged the whole batch ([#179](https://github.com/efcasado/pulsar-elixir/issues/179)) ([39e8b1b](https://github.com/efcasado/pulsar-elixir/commit/39e8b1b324581d25271c2322507c96e030a04fcb))
* **consumer:** deliver unverifiable messages instead of dropping the connection ([d4b9229](https://github.com/efcasado/pulsar-elixir/commit/d4b922987b69f27e31e7317c843c430c9c185684))
* **consumer:** give invalid messages their payload ([99d2284](https://github.com/efcasado/pulsar-elixir/commit/99d22844286e5ab397b338156729dea6369c7451))
* **consumer:** stop :name naming both the group and the consumers ([136ccc4](https://github.com/efcasado/pulsar-elixir/commit/136ccc4b1c744d009c6dbad562a8d9f3f2a63155))
* **consumer:** supervise the dead letter producer under its consumer ([#172](https://github.com/efcasado/pulsar-elixir/issues/172)) ([7395f53](https://github.com/efcasado/pulsar-elixir/commit/7395f53f64f0810e085f9d4e0c1146685cac4dcd))
* **producer:** a batch carried no key for Key_Shared to dispatch on ([#182](https://github.com/efcasado/pulsar-elixir/issues/182)) ([d0fbc0a](https://github.com/efcasado/pulsar-elixir/commit/d0fbc0aa773458c4d2d87fc1327c24443692127a))
* **producer:** a batching producer dropped delayed delivery ([#181](https://github.com/efcasado/pulsar-elixir/issues/181)) ([4c9324c](https://github.com/efcasado/pulsar-elixir/commit/4c9324c57b123042eef5f26afa9fcfc41ff579c7))
* **producer:** advertise the full sequence id range of a batch ([1c0cabd](https://github.com/efcasado/pulsar-elixir/commit/1c0cabd6373937b113f60b5c714ec9ae5ba43783))
* **producer:** deduplicated sends reported as stored messages ([664926d](https://github.com/efcasado/pulsar-elixir/commit/664926d013ae322d9d07fe82040d50341505ff81))
* **producer:** route partition keys with a Pulsar hashing scheme ([#176](https://github.com/efcasado/pulsar-elixir/issues/176)) ([eb3eb13](https://github.com/efcasado/pulsar-elixir/commit/eb3eb13c2f116e6980d14a664455261acfa4a9c2))
* **producer:** silent data loss after producer restart ([a68bb69](https://github.com/efcasado/pulsar-elixir/commit/a68bb69daf3de88b0e21580d383e3487ed50866d))
* **protocol:** accept message frames without a checksum ([86f4825](https://github.com/efcasado/pulsar-elixir/commit/86f4825e9f69efd45c51100f23384d4cbfa50ed0))
* **protocol:** bound the frame size read off the wire ([7c7d7fd](https://github.com/efcasado/pulsar-elixir/commit/7c7d7fde2c281c3026143fac6cdf68a9f1fffef6))
* **protocol:** crash on unsupported inbound command types ([6333aba](https://github.com/efcasado/pulsar-elixir/commit/6333aba2236a3ac211e7452bf7a95a6c3e848b8b))
* **protocol:** decode/1 raises and kills the connection ([e51f49c](https://github.com/efcasado/pulsar-elixir/commit/e51f49c79db81e1578966bd2379e25b4b2e03a04))
* **protocol:** reject BaseCommands missing their command ([ff0c5f9](https://github.com/efcasado/pulsar-elixir/commit/ff0c5f9de2a0891ff8a07da32a8f311833444b86))
* **protocol:** verify the CRC32C checksum on inbound message frames ([c90ce8c](https://github.com/efcasado/pulsar-elixir/commit/c90ce8ce004fe1cc50a82fefb07df662487ef78f))


### Performance Improvements

* **protocol:** copy a frame once rather than once per packet ([1b484f1](https://github.com/efcasado/pulsar-elixir/commit/1b484f12934066f50ad1cbac351080d6fae9596a))


### Dependencies

* bump apachepulsar/pulsar from 4.2.3 to 4.2.4 ([#174](https://github.com/efcasado/pulsar-elixir/issues/174)) ([b97b864](https://github.com/efcasado/pulsar-elixir/commit/b97b864c3565afc6175d735e83c4a99cb402b800))
* bump jdx/mise-action from 4 to 4.2.3 ([#175](https://github.com/efcasado/pulsar-elixir/issues/175)) ([bfa974f](https://github.com/efcasado/pulsar-elixir/commit/bfa974f7fc7793e17f6a1584e3e7d3ee67edf63a))
* bump jdx/mise-action from 4.2.3 to 4.2.4 ([#180](https://github.com/efcasado/pulsar-elixir/issues/180)) ([0969a29](https://github.com/efcasado/pulsar-elixir/commit/0969a292f48114836f61eafbd26a375afb7958c4))
* bump styler from 1.11.0 to 1.12.2 ([#167](https://github.com/efcasado/pulsar-elixir/issues/167)) ([8357854](https://github.com/efcasado/pulsar-elixir/commit/8357854011679c11c0d6ec74b944bb801fe406ae))


### Documentation

* batching guide ([#184](https://github.com/efcasado/pulsar-elixir/issues/184)) ([bb021de](https://github.com/efcasado/pulsar-elixir/commit/bb021de40152c44fe63695f660e570135dd7590e))
* update feature-matrix in readme file ([56f8413](https://github.com/efcasado/pulsar-elixir/commit/56f8413e97e5fa7369c3ebe24a2e5ddb4adfa490))


### Code Refactoring

* **client:** validate options against a schema ([bb4349e](https://github.com/efcasado/pulsar-elixir/commit/bb4349e3467d6f372e3a2714806957652c212e82))
* **consumer:** validate options against a schema ([389fae3](https://github.com/efcasado/pulsar-elixir/commit/389fae36dcccea0cfb4a8acbc1b3c8c378f94a80))
* make Client, Consumer, and Producer the public API ([#164](https://github.com/efcasado/pulsar-elixir/issues/164)) ([b353b19](https://github.com/efcasado/pulsar-elixir/commit/b353b1918d0dfc940d320cb5debceec5cb887f26))
* make Pulsar.Message independent of batching and chunking ([#170](https://github.com/efcasado/pulsar-elixir/issues/170)) ([6cdd75a](https://github.com/efcasado/pulsar-elixir/commit/6cdd75a7a98f822504b32537072653a0cc98e580))
* **options:** downcase enum option atoms ([#171](https://github.com/efcasado/pulsar-elixir/issues/171)) ([0d2f381](https://github.com/efcasado/pulsar-elixir/commit/0d2f381ea5c8e39a851cf73a48cb9b97cd6f3158))
* **producer:** validate options against a schema ([f10d3f3](https://github.com/efcasado/pulsar-elixir/commit/f10d3f37af0c4fba440d76da99c39ed2aa2aea30))
* **protocol:** fold encode_message into encode ([f2ba4ff](https://github.com/efcasado/pulsar-elixir/commit/f2ba4ff36e18d5bfdb1cf3a37df43a0b7ce56cdb))
* **reader:** validate options against a schema ([09e99b4](https://github.com/efcasado/pulsar-elixir/commit/09e99b4390bc01065ba40fb16c3b134b3497d674))
* remove producer_count option ([#187](https://github.com/efcasado/pulsar-elixir/issues/187)) ([2737c2a](https://github.com/efcasado/pulsar-elixir/commit/2737c2a2f59698abd25db169c5c3af2c2d6d0325))


### Tests

* add connection reset tests ([3b848ae](https://github.com/efcasado/pulsar-elixir/commit/3b848aef0d6a6e32b12af5027ddf876a9fa3fcd4))
* add unit tests for the binary protocol ([c7deb74](https://github.com/efcasado/pulsar-elixir/commit/c7deb7436d4af2868ae0d6fab84ef13de223b0b0))


### Miscellaneous Chores

* auto-update version on new release ([af0e77f](https://github.com/efcasado/pulsar-elixir/commit/af0e77f583e6bcf61f810114f8ab63a3bace812d))

## [2.11.1](https://github.com/efcasado/pulsar-elixir/compare/v2.11.0...v2.11.1) (2026-07-17)


### Dependencies

* bump castore from 1.0.19 to 1.0.20 ([#157](https://github.com/efcasado/pulsar-elixir/issues/157)) ([b60252d](https://github.com/efcasado/pulsar-elixir/commit/b60252d6edba7d12bbfe072443a1d3a09ee6f1ff))

## [2.11.0](https://github.com/efcasado/pulsar-elixir/compare/v2.10.1...v2.11.0) (2026-07-13)


### Features

* add became_{active, passive}/1 callbacks for failover consumers ([#155](https://github.com/efcasado/pulsar-elixir/issues/155)) ([07584dd](https://github.com/efcasado/pulsar-elixir/commit/07584dd023d395b502c60a6c04692df34279668a))


### Dependencies

* bump actions/cache from 5 to 6 ([#150](https://github.com/efcasado/pulsar-elixir/issues/150)) ([2beb6f1](https://github.com/efcasado/pulsar-elixir/commit/2beb6f114ca0c202e6ad635970901e12c8efe2da))
* bump apachepulsar/pulsar from 4.2.2 to 4.2.3 ([#154](https://github.com/efcasado/pulsar-elixir/issues/154)) ([7d063eb](https://github.com/efcasado/pulsar-elixir/commit/7d063eb6f2d10b96358a98b82c97cfe8d4c6729e))
* bump nimble_lz4 from 1.1.0 to 1.2.0 ([#153](https://github.com/efcasado/pulsar-elixir/issues/153)) ([88aa5c2](https://github.com/efcasado/pulsar-elixir/commit/88aa5c290e5f9ce0207ff03297d1288b56d1812e))

## [2.10.1](https://github.com/efcasado/pulsar-elixir/compare/v2.10.0...v2.10.1) (2026-06-19)


### Dependencies

* bump protobuf from 0.16.1 to 0.17.0 ([e49cbc7](https://github.com/efcasado/pulsar-elixir/commit/e49cbc71abe649fc9fd23e6024815589317d456e))
* **ci:** bump actions/checkout from 6 to 7 ([#149](https://github.com/efcasado/pulsar-elixir/issues/149)) ([1cda711](https://github.com/efcasado/pulsar-elixir/commit/1cda7114dd22f5e3df276eb243f8c0865b55589e))
* **ci:** bump apachepulsar/pulsar from 4.2.1 to 4.2.2 ([#147](https://github.com/efcasado/pulsar-elixir/issues/147)) ([20200b3](https://github.com/efcasado/pulsar-elixir/commit/20200b365f2c8925e82618bd8e336af3e25cab9f))

## [2.10.0](https://github.com/efcasado/pulsar-elixir/compare/v2.9.0...v2.10.0) (2026-06-07)


### Features

* ability to fetch a consumer's fully resolved topic ([b13bcab](https://github.com/efcasado/pulsar-elixir/commit/b13bcab5424aabe442d8063b64cdf4fb1d94d1af))


### Code Refactoring

* dedicated application callback module ([e2dd713](https://github.com/efcasado/pulsar-elixir/commit/e2dd713b2c2e044e4a965aa021d609a33c38aec0))


### Continuous Integration

* simplify and pin pulsar setup in docker-compose ([ff405fb](https://github.com/efcasado/pulsar-elixir/commit/ff405fb74f684e29a5c30520f36a77a04dd96a81))

## [2.9.0](https://github.com/efcasado/pulsar-elixir/compare/v2.8.19...v2.9.0) (2026-06-06)


### Features

* partition auto-discovery ([73df1cd](https://github.com/efcasado/pulsar-elixir/commit/73df1cdf4e1cdc95b9fbf8522c6926325557c3f0))


### Bug Fixes

* configurable partition auto-discovery interval ([935567b](https://github.com/efcasado/pulsar-elixir/commit/935567b6315328e64ff9fa9680b03a538fcae9c7))
* **producer:** routing bug on topics with 10+ partitions ([a255bc8](https://github.com/efcasado/pulsar-elixir/commit/a255bc8fe5954a9844d25b544c360b602f488a5e))


### Tests

* **consumer:** improve test reliability ([c99e44a](https://github.com/efcasado/pulsar-elixir/commit/c99e44aab1f70c6e71d5ed9266066d714d0561ff))


### Continuous Integration

* limit test concurrency to improve ci reliability ([adaae35](https://github.com/efcasado/pulsar-elixir/commit/adaae35fd96191ff3c69960a4fd261f1bf5acb1e))

## [2.8.19](https://github.com/efcasado/pulsar-elixir/compare/v2.8.18...v2.8.19) (2026-06-05)


### Dependencies

* bump credo from 1.7.18 to 1.7.19 ([#127](https://github.com/efcasado/pulsar-elixir/issues/127)) ([e3ff5fc](https://github.com/efcasado/pulsar-elixir/commit/e3ff5fcca83d1cf712f99acd20363ad197927858))
* bump erlang and elixir versions to 29 and 1.20 ([953a9a8](https://github.com/efcasado/pulsar-elixir/commit/953a9a8e5173564c0d6a6568e8a0a197151edeaa))
* bump oauth2 from 2.1.0 to 2.1.1 ([#124](https://github.com/efcasado/pulsar-elixir/issues/124)) ([25e78e3](https://github.com/efcasado/pulsar-elixir/commit/25e78e3f82469f4b9e7c1231adde36c62a829ed6))
* bump protobuf from 0.16.0 to 0.16.1 ([6a21a12](https://github.com/efcasado/pulsar-elixir/commit/6a21a12ea1f5ef61d35dcd638987926b0e72a05b))
* bump pulsar protocol to pulsar 4.2.1 ([#136](https://github.com/efcasado/pulsar-elixir/issues/136)) ([41af52f](https://github.com/efcasado/pulsar-elixir/commit/41af52fcbecad6401cb63ad32c1e92421311d5c3))
* **ci:** bump actions/cache from 4 to 5 ([#132](https://github.com/efcasado/pulsar-elixir/issues/132)) ([ed8c07f](https://github.com/efcasado/pulsar-elixir/commit/ed8c07f6518a3e74347c92ff78a82b30f1000690))
* **ci:** bump actions/checkout from 4 to 6 ([#133](https://github.com/efcasado/pulsar-elixir/issues/133)) ([6540d2c](https://github.com/efcasado/pulsar-elixir/commit/6540d2c0ffbeeb9a41034fb80c3c86ac4dd5a7fa))
* **ci:** bump dorny/test-reporter from 2.2.0 to 3.0.0 ([#135](https://github.com/efcasado/pulsar-elixir/issues/135)) ([d5721bf](https://github.com/efcasado/pulsar-elixir/commit/d5721bf41c67a8bd362d074a78ea405027578b9b))
* **ci:** bump jdx/mise-action from 2 to 4 ([#134](https://github.com/efcasado/pulsar-elixir/issues/134)) ([e5626b3](https://github.com/efcasado/pulsar-elixir/commit/e5626b36ff1c93d742db1479365aa0a15900ccdb))


### Build System

* use mix dependency to generate protobuf modules ([9d78579](https://github.com/efcasado/pulsar-elixir/commit/9d78579d2dd293e01180c4d5344939d5e635b122))


### Continuous Integration

* configure dependabot to bump gha dependencies ([817cde9](https://github.com/efcasado/pulsar-elixir/commit/817cde9b7e71cb5473af7d2d9fa4b586faac2763))
* fix issue with parallel coveralls jobs ([98cac09](https://github.com/efcasado/pulsar-elixir/commit/98cac09d1f3f13240fc984b0f7feda23c6121da3))
* fix typo in dialyzer plt cache key ([3a64326](https://github.com/efcasado/pulsar-elixir/commit/3a64326fa61dce13d6e2496d075936e732ce4fa6))
* migrate releases to release-please ([9e6d60f](https://github.com/efcasado/pulsar-elixir/commit/9e6d60fd92f25c88efac2c305b09b6b213db25bb))
* migrate releases to release-please ([#126](https://github.com/efcasado/pulsar-elixir/issues/126)) ([9eeaa5c](https://github.com/efcasado/pulsar-elixir/commit/9eeaa5c2d08ca08c7517cb3a021ca4e6f2f9f0d6))
* migrate releases to release-please ([#128](https://github.com/efcasado/pulsar-elixir/issues/128)) ([0a1675e](https://github.com/efcasado/pulsar-elixir/commit/0a1675ede89c8203e2dcd342245ce9f1e6f7f642))

## [2.8.18](https://github.com/efcasado/pulsar-elixir/compare/v2.8.17...v2.8.18) (2026-05-30)

## [2.8.17](https://github.com/efcasado/pulsar-elixir/compare/v2.8.16...v2.8.17) (2026-05-21)

## [2.8.16](https://github.com/efcasado/pulsar-elixir/compare/v2.8.15...v2.8.16) (2026-05-21)

## [2.8.15](https://github.com/efcasado/pulsar-elixir/compare/v2.8.14...v2.8.15) (2026-05-21)

## [2.8.14](https://github.com/efcasado/pulsar-elixir/compare/v2.8.13...v2.8.14) (2026-05-21)

## [2.8.13](https://github.com/efcasado/pulsar-elixir/compare/v2.8.12...v2.8.13) (2026-04-11)

## [2.8.12](https://github.com/efcasado/pulsar-elixir/compare/v2.8.11...v2.8.12) (2026-03-19)

## [2.8.11](https://github.com/efcasado/pulsar-elixir/compare/v2.8.10...v2.8.11) (2026-03-10)

## [2.8.10](https://github.com/efcasado/pulsar-elixir/compare/v2.8.9...v2.8.10) (2026-03-04)

## [2.8.9](https://github.com/efcasado/pulsar-elixir/compare/v2.8.8...v2.8.9) (2026-02-27)

## [2.8.8](https://github.com/efcasado/pulsar-elixir/compare/v2.8.7...v2.8.8) (2026-02-19)

## [2.8.7](https://github.com/efcasado/pulsar-elixir/compare/v2.8.6...v2.8.7) (2026-02-04)

### Bug Fixes

* cannot start multiple clients from configuration ([#108](https://github.com/efcasado/pulsar-elixir/issues/108)) ([35e640b](https://github.com/efcasado/pulsar-elixir/commit/35e640bc4f75b053bfb87a4e0d77d603c48bc218))

## [2.8.6](https://github.com/efcasado/pulsar-elixir/compare/v2.8.5...v2.8.6) (2026-02-03)

## [2.8.5](https://github.com/efcasado/pulsar-elixir/compare/v2.8.4...v2.8.5) (2026-01-29)

## [2.8.4](https://github.com/efcasado/pulsar-elixir/compare/v2.8.3...v2.8.4) (2026-01-25)

## [2.8.3](https://github.com/efcasado/pulsar-elixir/compare/v2.8.2...v2.8.3) (2026-01-21)

## [2.8.2](https://github.com/efcasado/pulsar-elixir/compare/v2.8.1...v2.8.2) (2026-01-09)

### Bug Fixes

* dangling tcp connections ([dc51ea5](https://github.com/efcasado/pulsar-elixir/commit/dc51ea5aa91dc5ad1ea7c520a2fddbea1d0a9c7b))

## [2.8.1](https://github.com/efcasado/pulsar-elixir/compare/v2.8.0...v2.8.1) (2026-01-09)

## [2.8.0](https://github.com/efcasado/pulsar-elixir/compare/v2.7.0...v2.8.0) (2026-01-09)

### Features

* pulsar schemas ([#97](https://github.com/efcasado/pulsar-elixir/issues/97)) ([9014553](https://github.com/efcasado/pulsar-elixir/commit/90145537fe2b3bd297cbb7cc8fadf11c42f0ff8a))

## [2.7.0](https://github.com/efcasado/pulsar-elixir/compare/v2.6.1...v2.7.0) (2026-01-05)

### Features

* reader interface ([#99](https://github.com/efcasado/pulsar-elixir/issues/99)) ([e5ea8f1](https://github.com/efcasado/pulsar-elixir/commit/e5ea8f1513ff530a902aef2cfb400bf7237e750c))

## [2.6.1](https://github.com/efcasado/pulsar-elixir/compare/v2.6.0...v2.6.1) (2025-12-27)

## [2.6.0](https://github.com/efcasado/pulsar-elixir/compare/v2.5.1...v2.6.0) (2025-12-15)

### Features

* batching for producers ([#96](https://github.com/efcasado/pulsar-elixir/issues/96)) ([729c8fc](https://github.com/efcasado/pulsar-elixir/commit/729c8fcc86e8332be7ec95e9887459eee296dac6))

## [2.5.1](https://github.com/efcasado/pulsar-elixir/compare/v2.5.0...v2.5.1) (2025-12-10)

### Bug Fixes

* unnamed consumers ([#94](https://github.com/efcasado/pulsar-elixir/issues/94)) ([d87f08e](https://github.com/efcasado/pulsar-elixir/commit/d87f08e75d896afa3e5be135839b8f6d7d5fe30c))

## [2.5.0](https://github.com/efcasado/pulsar-elixir/compare/v2.4.0...v2.5.0) (2025-12-09)

### Features

* compacted consumers ([#92](https://github.com/efcasado/pulsar-elixir/issues/92)) ([871f92c](https://github.com/efcasado/pulsar-elixir/commit/871f92c3e7d3e7dac80c6bdb5ac587cc0ad289e1))

## [2.4.0](https://github.com/efcasado/pulsar-elixir/compare/v2.3.0...v2.4.0) (2025-12-09)

### Features

* support message chunking ([#91](https://github.com/efcasado/pulsar-elixir/issues/91)) ([59c56c8](https://github.com/efcasado/pulsar-elixir/commit/59c56c8631500c424fb9d4053b329e70993bcbff))

## [2.3.0](https://github.com/efcasado/pulsar-elixir/compare/v2.2.7...v2.3.0) (2025-12-06)

### Features

* partitioned producers ([#82](https://github.com/efcasado/pulsar-elixir/issues/82)) ([4716ae5](https://github.com/efcasado/pulsar-elixir/commit/4716ae53a76f02f78c2d59b681094ef952579e52))

## [2.2.7](https://github.com/efcasado/pulsar-elixir/compare/v2.2.6...v2.2.7) (2025-12-06)

## [2.2.6](https://github.com/efcasado/pulsar-elixir/compare/v2.2.5...v2.2.6) (2025-12-05)

### Bug Fixes

* **build:** wrong protoc-gen-elixir path ([099b4b6](https://github.com/efcasado/pulsar-elixir/commit/099b4b633bac78d8e49156c9ce45e0dab2151c58))
* regenerate protobuf models ([e9c4225](https://github.com/efcasado/pulsar-elixir/commit/e9c42253184e03db060a7c85be4244171a3fc633))

## [2.2.5](https://github.com/efcasado/pulsar-elixir/compare/v2.2.4...v2.2.5) (2025-12-05)

## [2.2.4](https://github.com/efcasado/pulsar-elixir/compare/v2.2.3...v2.2.4) (2025-12-04)

## [2.2.3](https://github.com/efcasado/pulsar-elixir/compare/v2.2.2...v2.2.3) (2025-12-04)

### Bug Fixes

* better ssl defaults using castore ([1c20a54](https://github.com/efcasado/pulsar-elixir/commit/1c20a54e70eb0b80720a3cfe97985af4578332ae))

## [2.2.2](https://github.com/efcasado/pulsar-elixir/compare/v2.2.1...v2.2.2) (2025-12-04)

## [2.2.1](https://github.com/efcasado/pulsar-elixir/compare/v2.2.0...v2.2.1) (2025-12-03)

### Bug Fixes

* **broadway:** stale consumer when using DLQ policy ([b03d3f8](https://github.com/efcasado/pulsar-elixir/commit/b03d3f81e46b2703c7c7fe908836c00cbbbe7ee1))

## [2.2.0](https://github.com/efcasado/pulsar-elixir/compare/v2.1.1...v2.2.0) (2025-12-03)

### Features

* **producer:** support additional delivery options ([#76](https://github.com/efcasado/pulsar-elixir/issues/76)) ([fcff5ae](https://github.com/efcasado/pulsar-elixir/commit/fcff5ae3ccecc66f1fe0351eb2d572d258bd521f))

## [2.1.1](https://github.com/efcasado/pulsar-elixir/compare/v2.1.0...v2.1.1) (2025-12-03)

## [2.1.0](https://github.com/efcasado/pulsar-elixir/compare/v2.0.0...v2.1.0) (2025-12-01)

### Features

* producer access modes ([#38](https://github.com/efcasado/pulsar-elixir/issues/38)) ([b0eebbb](https://github.com/efcasado/pulsar-elixir/commit/b0eebbb03cce4af6fe13b3f143818fe763091ee8))

## [2.0.0](https://github.com/efcasado/pulsar-elixir/compare/v1.2.1...v2.0.0) (2025-11-30)

### ⚠ BREAKING CHANGES

* use struct for consumed messages

### Features

* use struct for consumed messages ([8b0b6cd](https://github.com/efcasado/pulsar-elixir/commit/8b0b6cd2f451b7135389d072fb58aa8ed94c70d4))

## [1.2.1](https://github.com/efcasado/pulsar-elixir/compare/v1.2.0...v1.2.1) (2025-11-29)

## [1.2.0](https://github.com/efcasado/pulsar-elixir/compare/v1.1.0...v1.2.0) (2025-11-29)

### Features

* exec callback's init upon successful subscription ([0dd20ee](https://github.com/efcasado/pulsar-elixir/commit/0dd20ee06e6cf73ea9cf6ef8f7e61f9ffaa9afbc))
* graceful client shutdown ([ff6b1ec](https://github.com/efcasado/pulsar-elixir/commit/ff6b1ec014f549087e0be5d19247fcc30007cfce))

### Bug Fixes

* broker api does not support non-default clients ([e4fbf76](https://github.com/efcasado/pulsar-elixir/commit/e4fbf7603ca378ad4c9ae1573bbdc6c220be875e))
* dlq producer started within wrong client ([7019c32](https://github.com/efcasado/pulsar-elixir/commit/7019c32f3746c180123c0438cc03dce8c91ef331))

## [1.1.0](https://github.com/efcasado/pulsar-elixir/compare/v1.0.1...v1.1.0) (2025-11-24)

### Features

* promote consumer callback behavior to a macro ([c27a183](https://github.com/efcasado/pulsar-elixir/commit/c27a183eecd5a979d4fbd570ee07919f1392c9d2))

## [1.0.1](https://github.com/efcasado/pulsar-elixir/compare/v1.0.0...v1.0.1) (2025-11-23)

## 1.0.0 (2025-11-23)

### ✨ Features

* add support for a variety of subscription options ([#21](https://github.com/efcasado/pulsar-elixir/issues/21)) ([c0e351d](https://github.com/efcasado/pulsar-elixir/commit/c0e351deac411939f3c9725384f801d2965a4ff5))
* add support for DLQ topics ([f3d6885](https://github.com/efcasado/pulsar-elixir/commit/f3d6885ab4e01752fbb165008f50c23d6edcc7a8))
* add support for nacking messages ([74e516f](https://github.com/efcasado/pulsar-elixir/commit/74e516f1840cdacb47d259c441ba2c56c4dbd231))
* add support for partitioned topics ([8928ba8](https://github.com/efcasado/pulsar-elixir/commit/8928ba85ed120fa652de3fea20ec43c162b8a141))
* basic producer support ([b35a627](https://github.com/efcasado/pulsar-elixir/commit/b35a627e9c272ce91a6e2dc9d091c9e34c1dd90d))
* batch acknowledgements ([ec1ef27](https://github.com/efcasado/pulsar-elixir/commit/ec1ef278ad1ff6e83c30d3a723072db3d6d72234))
* broadway support ([#48](https://github.com/efcasado/pulsar-elixir/issues/48)) ([3b4f162](https://github.com/efcasado/pulsar-elixir/commit/3b4f162a0c8e69506e33cc81c1bf9eb87e1f8643))
* broker-initiated consumer and producer closures ([dc8ce61](https://github.com/efcasado/pulsar-elixir/commit/dc8ce6106549cc895dce9454eaecc906f0394782))
* configurable flow control ([ce608dd](https://github.com/efcasado/pulsar-elixir/commit/ce608ddb1249b6f7fe24452448cdd3c4c700be83))
* consumer group and partitioned consumer abstractions ([#36](https://github.com/efcasado/pulsar-elixir/issues/36)) ([61db170](https://github.com/efcasado/pulsar-elixir/commit/61db1706774ce2f90335c137dff3fcae9dea8ed8))
* consumer groups ([a8783f6](https://github.com/efcasado/pulsar-elixir/commit/a8783f63254c3b5d3b08e14857fcab7cee0e3640))
* graceful shutdown ([a1973d0](https://github.com/efcasado/pulsar-elixir/commit/a1973d014092a33f643934956ca3f81ddaebe600))
* multi-client architecture ([#50](https://github.com/efcasado/pulsar-elixir/issues/50)) ([33687a0](https://github.com/efcasado/pulsar-elixir/commit/33687a05ab634f1c28ee8dadfaeb3e426b6ddcf0))
* support batched messages in consumers ([f8fef69](https://github.com/efcasado/pulsar-elixir/commit/f8fef6983f4a9cb7f60b5a58e682f2af5f1cf7e0))
* support message compression ([ba84919](https://github.com/efcasado/pulsar-elixir/commit/ba84919ad9dc4053d2baa57d992a05fb9c773151))

### 🐛 Bug Fixes

* async acking and flow control ([7eaba3c](https://github.com/efcasado/pulsar-elixir/commit/7eaba3c13aceb55a2f591affad02fc6b50641575))
* async acknowledgements ([1ac4fe1](https://github.com/efcasado/pulsar-elixir/commit/1ac4fe19d4419a72156ffe63984e6f49c1479a91))
* async manual acks ([c70e5b0](https://github.com/efcasado/pulsar-elixir/commit/c70e5b00cdf06e99195703c38bcd0a5dccae6d08))
* broker not ready for for partitioned topic check ([cba0096](https://github.com/efcasado/pulsar-elixir/commit/cba0096c1455f5e697756791441679f52d10c3b9))
* cannot seek subscription in consumer with multiple workers ([3f18fb8](https://github.com/efcasado/pulsar-elixir/commit/3f18fb8b9d0bfafdd812e1de56d082ce6d53aa44))
* cannot set start_delay_ms using application env ([b6e48af](https://github.com/efcasado/pulsar-elixir/commit/b6e48afdc78846baaba5ad1aac9f1c952a4c387a))
* concurrent named consumers not starting due to name clash ([88421fc](https://github.com/efcasado/pulsar-elixir/commit/88421fc17e54d89007f16d38faf51046897fb3aa))
* configurable start up delay ([#32](https://github.com/efcasado/pulsar-elixir/issues/32)) ([1bc5c7b](https://github.com/efcasado/pulsar-elixir/commit/1bc5c7bee3acf7c71f8ccc3d43368f8b6a5e4431))
* do not ignore broker opts from config ([cd49e1d](https://github.com/efcasado/pulsar-elixir/commit/cd49e1d24865ae3f8528ff95973eec42a0508cf2))
* do not start consumers if cannot subscribe to topic ([b1b5e73](https://github.com/efcasado/pulsar-elixir/commit/b1b5e73ac3342b5d7f5769577f0096f43fb3854b))
* flow control issues when consuming batched messages ([527fe98](https://github.com/efcasado/pulsar-elixir/commit/527fe98eadbe95a06541c8e9d65f3de02d8d90e9))
* force-reply to pending requests ([c2419f2](https://github.com/efcasado/pulsar-elixir/commit/c2419f2f5e0245f4715ff0e9dca6db6d81a455aa))
* handle incomplete messages from the broker ([f4789a8](https://github.com/efcasado/pulsar-elixir/commit/f4789a879d816e73bb202d88f3d56dff4b3c732c))
* message not uncompressed when missing broker metadata ([6aba8e3](https://github.com/efcasado/pulsar-elixir/commit/6aba8e3bab143c1c229d0b2f50c8cfe6ede13bbe))
* nested opts not passed to consumers/producers ([5050df1](https://github.com/efcasado/pulsar-elixir/commit/5050df1b63127de63311c75b487f75607febeca2))
* OAuth2 settings examples in README ([#51](https://github.com/efcasado/pulsar-elixir/issues/51)) ([963e55c](https://github.com/efcasado/pulsar-elixir/commit/963e55c96f28f1d160c2519410991602396f5314))
* overloaded broker during startup ([dbb4bc6](https://github.com/efcasado/pulsar-elixir/commit/dbb4bc6ab556eb069dfcf4cb1d153b427f365c3f))
* parallelize processing of messages ([#49](https://github.com/efcasado/pulsar-elixir/issues/49)) ([ed695b1](https://github.com/efcasado/pulsar-elixir/commit/ed695b1b95fa55f29c1b095e48c73dfabd76cc7a))
* producers cannot be start using Pulsar.start/1 ([40ef2bb](https://github.com/efcasado/pulsar-elixir/commit/40ef2bb167036d9d8e79836af5e2115603501d8f))
* rework consumer/producer startup logic ([6d0e464](https://github.com/efcasado/pulsar-elixir/commit/6d0e4646e84dbb4d3a22ed04863c605d08c1ed37))
* safer default for secure tls connections ([#33](https://github.com/efcasado/pulsar-elixir/issues/33)) ([5563aac](https://github.com/efcasado/pulsar-elixir/commit/5563aac858a372bfe31d70f5bffaaf6f02c2e0f0))
* slow broker reconnects ([806b295](https://github.com/efcasado/pulsar-elixir/commit/806b29561a615b1625db071543fbde29c2de643f))
* verbose logs when consumer in crash loop ([f25bc2e](https://github.com/efcasado/pulsar-elixir/commit/f25bc2eac0b8d39aa3a604d30525bcaa0c0de38f))
* zombie consumer due to race condition ([5677dd0](https://github.com/efcasado/pulsar-elixir/commit/5677dd08ec8f1e7da0f81cb4bd3daa76949d4703))

### 🛠 Builds

* re-organize consumer tests to speed-up builds ([#35](https://github.com/efcasado/pulsar-elixir/issues/35)) ([3887fa3](https://github.com/efcasado/pulsar-elixir/commit/3887fa32c0ef79e2f7da2a7c0b7118c157cf95ca))
* start/stop pulsar cluster only once per build ([3dc4b23](https://github.com/efcasado/pulsar-elixir/commit/3dc4b23daf009aeb3ea82b281f24ce6b73e2f07f))

### 📦 Code Refactoring

* client architecture ([#58](https://github.com/efcasado/pulsar-elixir/issues/58)) ([f1d501d](https://github.com/efcasado/pulsar-elixir/commit/f1d501df0b2783211d620ccc2df4e14d72556ed6))
* move topic lookup logic to service discovery module ([ef7028c](https://github.com/efcasado/pulsar-elixir/commit/ef7028cce4cc4672631c6e9690124939e7a7f281))

### ⚙️ Continuous Integrations

* automated releases ([6f6415d](https://github.com/efcasado/pulsar-elixir/commit/6f6415dc8c54d88ee1d0a9b75c4777d229ddaea5))
* automated releases ([9d2cce1](https://github.com/efcasado/pulsar-elixir/commit/9d2cce1879505efee05d121931b86f9f79d5b20c))
* bump insurgent/conventional-changelog-preset version [skip ci] ([b36ffae](https://github.com/efcasado/pulsar-elixir/commit/b36ffae02c2df570326b00dac369b89f0e5a750e))
* set up initial gha workflow ([a478891](https://github.com/efcasado/pulsar-elixir/commit/a47889156aff94c5cf9b85929a36a59623f8a3af))

### ♻️ Chores

* add 'features' section to readme ([11c29f7](https://github.com/efcasado/pulsar-elixir/commit/11c29f797ce7225caf84bfe1592cd31c605bbfed))
* add 'testing' section to readme ([fb66a04](https://github.com/efcasado/pulsar-elixir/commit/fb66a0425bd919df37c040e0143cdda4422ffbf3))
* bump pulsar version ([46eca44](https://github.com/efcasado/pulsar-elixir/commit/46eca442fe6996bb8f3c266ab0aeaa2b7ee31f09))
* **ci:** run only one build per branch ([ef9eb54](https://github.com/efcasado/pulsar-elixir/commit/ef9eb546c0f07d8fbe16c18a30dd69c205610c33))
* end-to-end example ([f65ea58](https://github.com/efcasado/pulsar-elixir/commit/f65ea58c2e9e80de32a342abd2280ab20c425063))
* format codebase using styler ([32179f0](https://github.com/efcasado/pulsar-elixir/commit/32179f092a07c9b3a146f40c67a2549f431a521e))
* run mix format ([cb8edd7](https://github.com/efcasado/pulsar-elixir/commit/cb8edd719390f2044fc0aee77a9fc077e1d1ebeb))
* set log level to info when running tests ([fa0948a](https://github.com/efcasado/pulsar-elixir/commit/fa0948aba41c584a3f57e5804da63280e1f595cb))
* update readme ([5a37af0](https://github.com/efcasado/pulsar-elixir/commit/5a37af083fb937644a42bbcfaf62c486972540e8))
* update readme ([027cae0](https://github.com/efcasado/pulsar-elixir/commit/027cae00760b93f33a7607e4329580271801937d))
* update readme ([75f787e](https://github.com/efcasado/pulsar-elixir/commit/75f787edc61aba48016323fd3e76338446b53b7f))
* update README.md ([74d46ec](https://github.com/efcasado/pulsar-elixir/commit/74d46ec5ea05b821c3f18645d3b086aa6def596b))
* use mise to configure development environment ([76d7b5a](https://github.com/efcasado/pulsar-elixir/commit/76d7b5affb8a515485f71bc12bd69bc0710f736b))
