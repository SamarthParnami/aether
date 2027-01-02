# Changelog

## 0.1.0 (2027-01-02)


### New

* **client:** createClient signs a Room in with getToken ([#174](https://github.com/SamarthParnami/aether/issues/174)) ([d855e8f](https://github.com/SamarthParnami/aether/commit/d855e8fda07456306048f0c113ae23c0296c12ca))
* **client:** many Rooms on one connection, for backends ([#202](https://github.com/SamarthParnami/aether/issues/202)) ([4e5a511](https://github.com/SamarthParnami/aether/commit/4e5a51140912445c36be27e6e6758b3715b1fc61))
* **client:** offline, keep only the newest unsent write for the same thing ([#175](https://github.com/SamarthParnami/aether/issues/175)) ([76738fc](https://github.com/SamarthParnami/aether/commit/76738fc4f41f701b3e365d28bd6d5562cffd0f18))
* **client:** one platform layer, so the SDK starts without a page ([#166](https://github.com/SamarthParnami/aether/issues/166)) ([838075b](https://github.com/SamarthParnami/aether/commit/838075b4a0725ac018598436f783ecf57c85f86e))
* **client:** tell the app and the next dial why the connection closed ([#167](https://github.com/SamarthParnami/aether/issues/167)) ([adbead4](https://github.com/SamarthParnami/aether/commit/adbead4a59ab821e7e9a94290a53e9078381f02e))
* **client:** the next token takes over on the open connection ([#192](https://github.com/SamarthParnami/aether/issues/192)) ([d0ca9c0](https://github.com/SamarthParnami/aether/commit/d0ca9c00bc5a49c65618ad50abd01dafaaf8b7a3))
* **gateway:** remove a person from a room, which the room remembers ([#197](https://github.com/SamarthParnami/aether/issues/197)) ([a24ac7c](https://github.com/SamarthParnami/aether/commit/a24ac7cd87b84c6cbb77173a45235bcc8dcad295))
* **python:** aether-rt, with tokens.create for asyncio and plain code ([#188](https://github.com/SamarthParnami/aether/issues/188)) ([3c1ae01](https://github.com/SamarthParnami/aether/commit/3c1ae0141821f4cebc45d48664f56003b09fa7fa))
* **python:** aether.room, to act in a room without joining it ([#196](https://github.com/SamarthParnami/aether/issues/196)) ([2abc58d](https://github.com/SamarthParnami/aether/commit/2abc58db8ffec0b79a922b9cc30b0e2c5bb46ce6))
* **python:** join a room and stay in it ([#205](https://github.com/SamarthParnami/aether/issues/205)) ([be51181](https://github.com/SamarthParnami/aether/commit/be5118172da8f2ca74d1a1bfa875b0c9148bf0ae))
* **react-native:** a package for phones, with a client that knows the background ([#176](https://github.com/SamarthParnami/aether/issues/176)) ([4ee6ebd](https://github.com/SamarthParnami/aether/commit/4ee6ebd01051accb431605b2e412438f020168fd))
* **roomruntime:** snapshot, compact and resume below the floor ([#140](https://github.com/SamarthParnami/aether/issues/140)) ([4cd0232](https://github.com/SamarthParnami/aether/commit/4cd023234aafbc7f2b82dc26e697616aea1d6665))
* **sdk:** packages that can go to npm, and a limit on their size ([#185](https://github.com/SamarthParnami/aether/issues/185)) ([85ad93d](https://github.com/SamarthParnami/aether/commit/85ad93d3b99975bc41872537651c8d51be8fcfa9))
* **sdk:** removeParticipant, and a RemovedError for who was removed ([#198](https://github.com/SamarthParnami/aether/issues/198)) ([eb28788](https://github.com/SamarthParnami/aether/commit/eb28788a55ee89ad4d0fd5bd0126f44dbe8bef85))
* **server:** @aether-rt/server, with tokens.create ([#183](https://github.com/SamarthParnami/aether/issues/183)) ([0f744b1](https://github.com/SamarthParnami/aether/commit/0f744b112fd28faa08d6fcbc32564d152c723b9b))
* **server:** aether.room, to act in a room without joining it ([#195](https://github.com/SamarthParnami/aether/issues/195)) ([69a9219](https://github.com/SamarthParnami/aether/commit/69a9219cf55941f6013ec4b0b5236d8f8235d1ff))
* **server:** join a room and stay in it ([#203](https://github.com/SamarthParnami/aether/issues/203)) ([f581df6](https://github.com/SamarthParnami/aether/commit/f581df6dddef0201979e4b355b7de7a8c91e193a))


### Fixed

* small findings of the reviews of snapshots, many rooms and live rooms ([#206](https://github.com/SamarthParnami/aether/issues/206)) ([303d350](https://github.com/SamarthParnami/aether/commit/303d35092cf018866494851dfade0d31a0be1c86))
