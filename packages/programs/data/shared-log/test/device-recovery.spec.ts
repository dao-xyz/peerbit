import { generateKeyPair } from "@libp2p/crypto/keys";
import { randomBytes } from "@peerbit/crypto";
import { delay, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { Peerbit } from "peerbit";
import { createRustPeerbitOptions } from "peerbit/rust";
import { RequestIPruneV2 } from "../src/exchange-heads.js";
import { MAX_U64 } from "../src/integers.js";
import type { TransportMessage } from "../src/message.js";
import type { SyncProfileEvent } from "../src/sync/index.js";
import {
	collectMessages,
	getReceivedHeads,
	isExchangeHeadsMessage,
} from "./utils.js";
import { EventStore } from "./utils/stores/index.js";

class Device {
	peer!: Peerbit;
	store!: EventStore<string, any>;
	private readonly unreachable = new Set<Device>();

	constructor(
		readonly options: {
			native: boolean;
			storeId: Uint8Array;
			privateKey: Awaited<ReturnType<typeof generateKeyPair>>;
			directory?: string;
		},
	) {}

	async start(
		replicate: { factor: number } | false = { factor: 1 },
		whileOpening?: () => Promise<void>,
	) {
		const { native, storeId, privateKey, directory } = this.options;
		const deny = (id: Peerbit["peerId"]) =>
			[...this.unreachable].some(({ peer }) => peer.peerId.equals(id));
		this.peer = await Peerbit.create({
			...(native ? createRustPeerbitOptions({ network: false }) : {}),
			directory,
			libp2p: {
				privateKey,
				connectionGater: {
					denyDialPeer: deny,
					denyInboundUpgradedConnection: deny,
				},
			},
		});
		this.store = new EventStore<string, any>({ id: storeId });
		if (whileOpening) {
			// The device can be reached here, but does not replicate anew yet.
			const log = this.store.log as any;
			const openFanoutChannel = log._openFanoutChannel.bind(log);
			log._openFanoutChannel = async (...args: unknown[]) => {
				await whileOpening();
				return openFanoutChannel(...args);
			};
		}
		await this.peer.open(this.store, {
			args: {
				replicate,
				timeUntilRoleMaturity: 0,
				...(native
					? { nativeGraph: true, nativeBackbone: { optional: false } }
					: {}),
			},
		});
	}

	async connect(other: Device) {
		this.unreachable.delete(other);
		other.unreachable.delete(this);
		// A dial that started while they were apart can still fail this one.
		await waitForResolved(() => this.peer.dial(other.peer.getMultiaddrs()));
	}

	async disconnect(other: Device) {
		this.unreachable.add(other);
		other.unreachable.add(this);
		await Promise.all([
			this.peer.libp2p.hangUp(other.peer.peerId),
			other.peer.libp2p.hangUp(this.peer.peerId),
		]);
	}

	async write(value: string) {
		const { entry } = await this.store.add(value, { meta: { next: [] } });
		return entry.hash;
	}

	async hashes() {
		return (await this.store.log.log.toArray()).map(({ hash }) => hash).sort();
	}

	/** Loses some of the messages that this device gets from now on. */
	lose(isLost: (message: TransportMessage, from: string) => boolean) {
		const { log } = this.store;
		const onMessage = log.onMessage;
		log.onMessage = async (message, context) => {
			if (!isLost(message, context.from!.hashcode())) {
				return onMessage.call(log, message, context);
			}
		};
	}
}

describe("device recovery", function () {
	this.timeout(120_000);

	for (const native of [false, true]) {
		const storage = native ? "native" : "default";
		describe(`with ${storage} storage`, () => {
			let devices: Device[];
			let directories: string[];
			let written: string[];

			const startAll = async (
				count: number,
				{ persisted = false, connected = true } = {},
			) => {
				const storeId = randomBytes(32);
				for (let i = 0; i < count; i++) {
					let directory: string | undefined;
					if (persisted) {
						directory = await fs.mkdtemp(path.join(os.tmpdir(), "device-"));
						directories.push(directory);
					}
					const privateKey = await generateKeyPair("Ed25519");
					const device = new Device({ native, storeId, privateKey, directory });
					await device.start();
					devices.push(device);
				}
				if (connected) {
					for (const [i, device] of devices.entries()) {
						for (const other of devices.slice(0, i)) {
							await device.connect(other);
						}
					}
				}
				return devices;
			};

			const write = async (device: Device, value: string) => {
				written.push(await device.write(value));
			};

			const expectUpToDate = (...devices: Device[]) =>
				waitForResolved(
					async () => {
						for (const device of devices) {
							expect(await device.hashes()).to.deep.equal([...written].sort());
						}
					},
					{ timeout: 5_000 },
				);

			beforeEach(() => {
				devices = [];
				directories = [];
				written = [];
			});

			afterEach(async () => {
				await Promise.all(devices.map(({ peer }) => peer.stop()));
				for (const directory of directories) {
					await fs.rm(directory, { recursive: true, force: true });
				}
			});

			it("sends a new device every entry once", async () => {
				const [a, b] = await startAll(2, { connected: false });
				// One question does not cover this many.
				for (let i = 0; i < 9_000; i++) await write(a!, String(i));
				const received = collectMessages(b!.store.log);
				await b!.connect(a!);
				await waitForResolved(
					() => expect(b!.store.log.log.length).to.equal(written.length),
					{ timeout: 60_000 },
				);
				await delay(1_000);
				const hashes = getReceivedHeads(received).map(
					({ entry }) => entry.hash,
				);
				expect(hashes.sort()).to.deep.equal(written.sort());
				await expectUpToDate(a!, b!);
			});

			it("brings devices up to date each time they meet again", async () => {
				const [a, b] = await startAll(2);
				await write(a!, "together");
				await expectUpToDate(a!, b!);
				// A short cut does not end the session, a long one does.
				for (const apartMs of [0, 1_000, 12_000]) {
					await a!.disconnect(b!);
					await write(a!, `a, apart for ${apartMs} ms`);
					await write(b!, `b, apart for ${apartMs} ms`);
					await delay(apartMs);
					await a!.connect(b!);
					await expectUpToDate(a!, b!);
				}
			});

			it("sends what a device wrote before it restarted", async () => {
				const [a, b] = await startAll(2, { persisted: true });
				await write(a!, "together");
				await expectUpToDate(a!, b!);
				await a!.disconnect(b!);
				await write(a!, "a, before it restarts");
				await write(b!, "b, while a restarts");
				await a!.peer.stop();
				await a!.start();
				await b!.connect(a!);
				await expectUpToDate(a!, b!);
			});

			it("keeps what arrives while a restarted device still opens", async () => {
				const [a, b] = await startAll(2, { persisted: true });
				await write(a!, "together");
				await expectUpToDate(a!, b!);
				await b!.peer.stop();
				await write(a!, "a, while b restarts");
				await b!.start({ factor: 1 }, async () => {
					await b!.connect(a!);
					await expectUpToDate(b!);
				});
				const { _checkedPrune: removals } = b!.store.log as any;
				expect(written.filter((hash) => removals.hasActiveWork(hash))).to.be
					.empty;
			});

			if (!native) {
				it("converts what an older version has stored", async () => {
					const [device] = await startAll(1, { persisted: true });
					for (let i = 0; i < 10; i++) await write(device!, String(i));
					const rows = async () => {
						const index = device!.store.log.entryCoordinatesIndex;
						const all = (await index.iterate().all()).map(({ value }) => value);
						return all.sort((a, b) => (a.hash < b.hash ? -1 : 1));
					};
					const converted = await rows();
					for (const row of await rows()) {
						row.hashNumber = MAX_U64 - BigInt(row.hashNumber);
						await device!.store.log.entryCoordinatesIndex.put(row);
					}
					await device!.peer.stop();
					await device!.start();
					expect(await rows()).to.deep.equal(converted);
					// Hash numbers have the order of the hashes.
					const numbers = converted.map(({ hashNumber }) => hashNumber);
					expect(numbers).to.deep.equal(
						[...numbers].sort((a, b) => (a < b ? -1 : 1)),
					);
				});
			}

			it("sends everything to a device once it replicates", async () => {
				const [a, b] = await startAll(2);
				await a!.disconnect(b!);
				await b!.peer.stop();
				await b!.start(false);
				await b!.connect(a!);
				for (let i = 0; i < 10; i++) await write(a!, String(i));
				await delay(1_000);
				expect(await b!.hashes()).to.be.empty;
				await b!.store.log.replicate({ factor: 1 });
				await expectUpToDate(a!, b!);
			});

			it("does not go through its entries when a device joins or leaves", async () => {
				const [a, b, c] = await startAll(3, { connected: false });
				await b!.connect(a!);
				for (let i = 0; i < 10; i++) await write(a!, String(i));
				await expectUpToDate(a!, b!);
				const examined: (number | undefined)[] = [];
				(a!.store.log as any)._logProperties.sync = {
					profile: ({ name, entries }: SyncProfileEvent) => {
						if (name === "sharedLog.placement.pass") examined.push(entries);
					},
				};
				await c!.connect(a!);
				await expectUpToDate(a!, b!, c!);
				await waitForResolved(() => expect(examined).to.deep.equal([0]));
				await c!.peer.stop();
				await waitForResolved(() => expect(examined).to.deep.equal([0, 0]));
			});

			it("keeps what it was about to remove once it replicates again", async () => {
				const [a, b] = await startAll(2);
				await write(a!, "together");
				await expectUpToDate(a!, b!);
				// Without an answer, the entry is not removed yet.
				b!.lose((message) => message instanceof RequestIPruneV2);
				await a!.store.log.unreplicate();
				const { _checkedPrune: removals } = a!.store.log as any;
				await waitForResolved(() =>
					expect(removals.hashes()).to.deep.equal(written),
				);
				await a!.store.log.replicate({ factor: 1 });
				await waitForResolved(() => expect(removals.hashes()).to.be.empty);
				await expectUpToDate(a!, b!);
			});

			it("stops offering entries to a device that no longer replicates", async () => {
				const [a, b, c] = await startAll(3);
				await write(a!, "together");
				await expectUpToDate(a!, b!, c!);
				c!.lose(isExchangeHeadsMessage);
				await write(a!, "not for c");
				await expectUpToDate(a!, b!);
				const { peers } = (a!.store.log as any)._repair;
				const hash = c!.peer.identity.publicKey.hashcode();
				await waitForResolved(() =>
					expect(peers.get(hash)?.offers.size).to.equal(1),
				);
				await c!.store.log.unreplicate();
				await waitForResolved(() => expect(peers.has(hash)).to.be.false);
			});

			it("sends everything again to a device that lost its storage", async () => {
				const [a, b] = await startAll(2);
				for (let i = 0; i < 10; i++) await write(a!, String(i));
				await expectUpToDate(a!, b!);
				await b!.peer.stop();
				await b!.start();
				expect(await b!.hashes()).to.be.empty;
				await b!.connect(a!);
				await expectUpToDate(a!, b!);
			});

			it("passes on what a device wrote that does not know everyone", async () => {
				const [writer, known, ...others] = await startAll(4, {
					connected: false,
				});
				await writer!.store.log.unreplicate();
				const knownHash = known!.peer.identity.publicKey.hashcode();
				writer!.lose((_message, from) => from !== knownHash);
				for (const [i, device] of [known!, ...others].entries()) {
					for (const other of devices.slice(0, i + 1)) {
						await device.connect(other);
					}
				}
				await waitForResolved(async () => {
					for (const [i, { store }] of devices.entries()) {
						const { size } = await store.log.getReplicators();
						expect(size).to.equal(i === 0 ? 1 : 3);
					}
				});
				await write(writer!, "for everyone");
				await expectUpToDate(known!, ...others);
			});

			it("passes on what another device wrote", async () => {
				const [a, b, c] = await startAll(3);
				await write(a!, "together");
				await expectUpToDate(a!, b!, c!);

				await Promise.all([b!.disconnect(a!), b!.disconnect(c!)]);
				await write(c!, "c, while b is away");
				await write(b!, "b, while it is away");
				await waitForResolved(async () =>
					expect(await a!.hashes()).to.have.length(2),
				);
				await c!.disconnect(a!);
				await b!.connect(a!);
				await expectUpToDate(a!, b!);

				await b!.disconnect(a!);
				await b!.connect(c!);
				await expectUpToDate(a!, b!, c!);
			});
		});
	}
});
