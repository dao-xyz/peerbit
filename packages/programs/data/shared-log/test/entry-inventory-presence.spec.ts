import { deserialize, serialize } from "@dao-xyz/borsh";
import { calculateRawCid } from "@peerbit/blocks-interface";
import { Ed25519Keypair } from "@peerbit/crypto";
import { toId } from "@peerbit/indexer-interface";
import { SilentDelivery } from "@peerbit/stream-interface";
import { TestSession } from "@peerbit/test-utils";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import {
	SYNC_CAPABILITY_ENTRY_INVENTORY,
	SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
} from "../src/exchange-heads.js";
import { TransportMessage } from "../src/message.js";
import {
	ConfirmEntriesMessage,
	ENTRY_INVENTORY_PAGE_SIZE,
	RequestEntryInventoryV1,
	RequestPersistedEntriesV1,
} from "../src/sync/simple.js";
import { EventStore } from "./utils/stores/index.js";

describe("entry inventory correlated presence", function () {
	this.timeout(60_000);
	let session: TestSession | undefined;
	let sandbox: sinon.SinonSandbox;
	let releases: (() => void)[];
	let pending: Promise<unknown>[];

	beforeEach(() => {
		sandbox = sinon.createSandbox();
		releases = [];
		pending = [];
	});

	afterEach(async () => {
		for (const release of releases) release();
		await Promise.allSettled(pending);
		sandbox.restore();
		await session?.stop();
		session = undefined;
	});

	const track = <T>(promise: Promise<T>) => {
		void promise.catch(() => {});
		pending.push(promise);
		return promise;
	};
	const gate = () => {
		const deferred = pDefer<void>();
		releases.push(() => deferred.resolve());
		return deferred;
	};
	const request = (hashes: string[], expectedReceiverSession = 1n) =>
		new RequestEntryInventoryV1({ hashes, expectedReceiverSession });
	const context = { message: { header: { session: 1n } } };
	const lane = { fromHash: "inventory-peer" };
	const newHash = async (index: number) =>
		(await calculateRawCid(new TextEncoder().encode(`inventory-${index}`))).cid;

	const openStore = async () => {
		session = await TestSession.disconnected(1);
		return session.peers[0].open(new EventStore<string, any>(), {
			args: { replicate: 1, timeUntilRoleMaturity: 0 },
		});
	};
	// Isolate storage/ingress assertions from transport setup. The wire tests below
	// retain the real session gate and negotiated capabilities.
	const allowInventorySession = (log: any) => {
		log._peerSyncCapabilities.set(
			lane.fromHash,
			SYNC_CAPABILITY_ENTRY_INVENTORY,
		);
		return sandbox
			.stub(log, "isEntryPresenceRequestSessionCurrent")
			.returns(true);
	};
	const fullReadSpies = (log: any) => [
		sandbox.spy(log.log.entryIndex, "getShallow"),
		sandbox.spy(
			log._coordinates,
			"getAuthoritativeCoordinateEntryForInventory",
		),
		sandbox.spy(log._coordinates, "materializeResidentCoordinateEntry"),
	];
	const presenceSpies = (log: any) => [
		...fullReadSpies(log),
		sandbox.spy(log.log.entryIndex, "hasShallowRow"),
		sandbox.spy(log._coordinates, "hasAuthoritativeCoordinateForInventory"),
	];
	const storageSpies = (log: any) => [
		sandbox.spy(log.remoteBlocks.localStore, "hasMany"),
		...presenceSpies(log),
		sandbox.spy(log, "withReplicationRangeMutationQueue"),
	];
	const expectNoStorage = (spies: sinon.SinonSpy[]) => {
		for (const spy of spies) expect(spy.notCalled).to.equal(true);
	};

	const openPair = async () => {
		session = await TestSession.connected(2);
		const args = {
			replicate: 1,
			replicas: { min: 2 },
			timeUntilRoleMaturity: 0,
		};
		const writer = await session.peers[0].open(new EventStore<string, any>(), {
			args,
		});
		const receiver = await EventStore.open<EventStore<string, any>>(
			writer.address!,
			session.peers[1],
			{ args },
		);
		await waitForResolved(
			() => {
				for (const [host, remote] of [
					[writer, receiver],
					[receiver, writer],
				]) {
					const log = host.log as any;
					const peerHash = remote.node.identity.publicKey.hashcode();
					expect(
						log._peerSyncCapabilities.get(peerHash) &
							SYNC_CAPABILITY_ENTRY_INVENTORY,
					).to.equal(SYNC_CAPABILITY_ENTRY_INVENTORY);
					expect(
						log._peerSyncCapabilities.get(peerHash) &
							SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
					).to.equal(0);
					expect(
						log._v2Receive.isCurrentActive({
							peerHash,
							peerSession: log._peerSessions.current(peerHash),
							receiveEpoch: log._peerSessions.receiveEpoch(peerHash),
							senderTransportSession:
								log._peerSyncCapabilitySessions.get(peerHash),
						}),
					).to.equal(true);
				}
			},
			{ timeout: 15_000 },
		);
		return { writer, receiver };
	};

	it("pins the bounded inventory capability and request variant [0,14]", () => {
		expect(SYNC_CAPABILITY_ENTRY_INVENTORY).to.equal(1 << 7);
		expect(ENTRY_INVENTORY_PAGE_SIZE).to.equal(128);
		const original = request(["a", "bc"], 0x0102030405060708n);
		const bytes = serialize(original);
		expect(Buffer.from(bytes).toString("hex")).to.equal(
			"00000e0807060504030201020000000100000061020000006263",
		);
		const decoded = deserialize(bytes, TransportMessage);
		expect(decoded).to.be.instanceOf(RequestEntryInventoryV1);
		expect(
			(decoded as RequestEntryInventoryV1).expectedReceiverSession,
		).to.equal(original.expectedReceiverSession);
		expect((decoded as RequestEntryInventoryV1).hashes).to.deep.equal(
			original.hashes,
		);
	});

	it("reports only the block/lower/authoritative-coordinate intersection, without durability work", async () => {
		const store = await openStore();
		const log = store.log as any;
		const lower = log.log.entryIndex;
		// Hold only background projection scheduling: these are genuinely accepted
		// lower entries, but their raw index rows have not been flushed yet.
		const schedule = sandbox.stub(lower, "schedulePendingIndexWriteFlush");
		const hashes: string[] = [];
		for (let index = 0; index < 5; index++) {
			hashes.push(
				(await store.add(`present-${index}`, { meta: { next: [] } })).entry
					.hash,
			);
		}
		allowInventorySession(log);
		await waitForResolved(() =>
			expect(lower.captureMutationGeneration()).to.not.equal(undefined),
		);
		const hasRow = lower.hasShallowRow.bind(lower);
		const hasCoordinate =
			log._coordinates.hasAuthoritativeCoordinateForInventory.bind(
				log._coordinates,
			);
		for (const hash of hashes) {
			expect(await log.remoteBlocks.localStore.has(hash)).to.equal(true);
			expect(await lower.properties.index.get(toId(hash))).to.equal(undefined);
			expect(lower.pendingIndexWrites.has(hash)).to.equal(true);
			expect(await lower.getShallow(hash)).to.exist;
			expect(
				await log._coordinates.getAuthoritativeCoordinateEntryForInventory(
					hash,
				),
			).to.exist;
			expect(await hasRow(hash)).to.equal(true);
			expect(await hasCoordinate(hash)).to.equal(true);
		}
		const absent = await newHash(0);
		expect(await hasRow(absent)).to.equal(false);
		expect(await hasCoordinate(absent)).to.equal(false);
		expect(schedule.callCount).to.equal(5);
		const fullReads = fullReadSpies(log);
		const blocks = sandbox
			.stub(log.remoteBlocks.localStore, "hasMany")
			.resolves([true, false, true, true, true]);
		const rows = sandbox
			.stub(lower, "hasShallowRow")
			.callsFake((hash) => (hash === hashes[2] ? false : hasRow(hash)));
		const coordinates = sandbox
			.stub(log._coordinates, "hasAuthoritativeCoordinateForInventory")
			.callsFake((hash) =>
				hash === hashes[3] ? Promise.resolve(false) : hasCoordinate(hash),
			);
		sandbox
			.stub(log._checkedPrune, "hasActiveWork")
			.callsFake((hash) => hash === hashes[4]);
		const flush = sandbox.spy(lower, "flushPendingWrites");
		const journal = sandbox.spy(
			log._coordinates,
			"flushNativeBackboneCoordinateJournal",
		);
		const durable = sandbox.spy(log, "resolvePersistedReceiptStorage");
		const mutation = sandbox.spy(log, "withReplicationRangeMutationQueue");
		expect(log._persistedReceiptStorage).to.equal(undefined);

		const response = await log.handleRequestEntryInventoryV1(
			request(hashes),
			context,
			lane,
		);
		expect(response).to.be.instanceOf(ConfirmEntriesMessage);
		expect(response.hashes).to.deep.equal([hashes[0]]);
		expect(blocks.calledOnceWithExactly(hashes)).to.equal(true);
		const expectedReads = hashes
			.filter((_, i) => i !== 1)
			.map((hash) => [hash]);
		expect(rows.args).to.deep.equal(expectedReads);
		expect(coordinates.args).to.deep.equal(expectedReads);
		expectNoStorage(fullReads);
		for (const spy of [flush, journal, durable, mutation])
			expect(spy.notCalled).to.equal(true);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("withholds an earlier hash if pruning starts while reading the rest of the page", async () => {
		const store = await openStore();
		const log = store.log as any;
		const first = (await store.add("first", { meta: { next: [] } })).entry.hash;
		const second = (await store.add("second", { meta: { next: [] } })).entry
			.hash;
		allowInventorySession(log);
		const lower = log.log.entryIndex;
		await waitForResolved(() =>
			expect(lower.captureMutationGeneration()).to.not.equal(undefined),
		);
		const read = lower.hasShallowRow.bind(lower);
		const entered = gate();
		const release = gate();
		sandbox.stub(lower, "hasShallowRow").callsFake(async (hash) => {
			if (hash === second) {
				entered.resolve();
				await release.promise;
			}
			return read(hash);
		});
		const pruning = sandbox
			.stub(log._checkedPrune, "hasActiveWork")
			.returns(false);
		const response = track(
			log.handleRequestEntryInventoryV1(
				request([first, second]),
				context,
				lane,
			),
		);
		await entered.promise;
		pruning.withArgs(first).returns(true);
		release.resolve();
		expect(((await response) as ConfirmEntriesMessage).hashes).to.deep.equal([
			second,
		]);
	});

	it("rejects empty, duplicate, malformed and oversized hashes before reads or locks", async () => {
		const log = (await openStore()).log as any;
		allowInventorySession(log);
		const hash = await newHash(0);
		const spies = storageSpies(log);
		const ingress = sandbox.spy(log, "admitPersistedReceiptIngress");
		const oversized = await Promise.all(
			Array.from({ length: 129 }, (_, i) => newHash(i)),
		);
		for (const hashes of [
			[],
			[hash, hash],
			["not-a-cid"],
			[""],
			["x".repeat(16_385)],
			oversized,
		]) {
			expect(
				await log.handleRequestEntryInventoryV1(request(hashes), context, lane),
			).to.equal(undefined);
		}
		expect(ingress.callCount).to.equal(6);
		expectNoStorage(spies);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("accepts exactly one 128-hash page and skips lower reads for absent blocks", async () => {
		const log = (await openStore()).log as any;
		allowInventorySession(log);
		const hashes = await Promise.all(
			Array.from({ length: 128 }, (_, i) => newHash(i)),
		);
		const blocks = sandbox
			.stub(log.remoteBlocks.localStore, "hasMany")
			.resolves(hashes.map(() => false));
		const reads = presenceSpies(log);
		const response = await log.handleRequestEntryInventoryV1(
			request(hashes),
			context,
			lane,
		);
		expect(response.hashes).to.deep.equal([]);
		expect(blocks.calledOnceWithExactly(hashes)).to.equal(true);
		expectNoStorage(reads);
	});

	it("does not admit work for a peer without the inventory capability", async () => {
		const log = (await openStore()).log as any;
		allowInventorySession(log);
		log._peerSyncCapabilities.delete(lane.fromHash);
		const spies = storageSpies(log);
		const ingress = sandbox.spy(log, "admitPersistedReceiptIngress");
		expect(
			await log.handleRequestEntryInventoryV1(
				request([await newHash(0)]),
				context,
				lane,
			),
		).to.equal(undefined);
		expect(ingress.notCalled).to.equal(true);
		expectNoStorage(spies);
	});

	it("shares ingress credits with persisted receipts instead of creating a second quota", async () => {
		const log = (await openStore()).log as any;
		allowInventorySession(log);
		sandbox.stub(log, "isPersistedReceiptRequestSessionCurrent").returns(true);
		sandbox.stub(Date, "now").returns(1_000_000);
		const spies = storageSpies(log);
		for (let index = 0; index < 16; index++) {
			expect(
				await log.handleRequestEntryInventoryV1(
					request(["not-a-cid"]),
					context,
					lane,
				),
			).to.equal(undefined);
		}
		expect(
			await log.handleRequestPersistedEntriesV1(
				new RequestPersistedEntriesV1({
					expectedReceiverSession: 1n,
					hashes: [await newHash(0)],
				}),
				context,
				lane,
			),
		).to.equal(undefined);
		expectNoStorage(spies);
	});

	const fillSlots = async (includeInventory = true) => {
		const log = (await openStore()).log as any;
		allowInventorySession(log);
		const current = sandbox
			.stub(log, "isPersistedReceiptRequestSessionCurrent")
			.returns(true);
		const ingress = sandbox.spy(log, "admitPersistedReceiptIngress");
		const held = [gate(), gate()];
		const blocks = sandbox.stub(log.remoteBlocks.localStore, "hasMany");
		for (const [index, hold] of held.entries()) {
			blocks.onCall(index).callsFake(async () => {
				await hold.promise;
				return [false];
			});
		}
		blocks.resolves([false]);
		const hashes = [await newHash(0)];
		const receipt = (
			lease = new AbortController(),
			ownership = new AbortController(),
		) =>
			track<ConfirmEntriesMessage | undefined>(
				log.handleRequestPersistedEntriesV1(
					new RequestPersistedEntriesV1({
						expectedReceiverSession: 1n,
						hashes,
					}),
					context,
					{ ...lane, lease, ownershipLifecycleController: ownership },
				),
			);
		const first = includeInventory
			? track(log.handleRequestEntryInventoryV1(request(hashes), context, lane))
			: receipt();
		const second = receipt();
		expect(blocks.calledTwice).to.equal(true);
		return { log, receipt, current, blocks, ingress, held, first, second };
	};

	it("hands off the first freed receipt slot without increasing work or charging twice", async () => {
		const { log, receipt, blocks, ingress, held, first, second } =
			await fillSlots();
		const waiting = receipt();
		expect(await receipt()).to.equal(undefined); // one waiter only
		expect(blocks.calledTwice).to.equal(true);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(2);
		held[1]!.resolve(); // inventory is still running
		await second;
		expect((await waiting)?.hashes).to.deep.equal([]);
		expect(blocks.calledThrice).to.equal(true);
		expect(ingress.callCount).to.equal(4);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(1);
		held[0]!.resolve();
		await first;
		expect(log._persistedReceiptRequestsInFlight.size).to.equal(0);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("keeps receipt-only saturation quiet without parking another receipt", async () => {
		const { receipt, blocks, held } = await fillSlots(false);
		const overflow = receipt();
		held[0]!.resolve();
		expect(await overflow).to.equal(undefined);
		expect(blocks.calledTwice).to.equal(true);
	});

	it("frees a waiting receipt on cancellation or expiry and rechecks its session on handoff", async () => {
		const { receipt, current, blocks, held, first, second, log } =
			await fillSlots();
		const clock = sandbox.useFakeTimers({
			toFake: ["setTimeout", "clearTimeout"],
		});
		for (const source of ["lease", "ownership", "timeout"]) {
			const lease = new AbortController();
			const ownership = new AbortController();
			const waiting = receipt(lease, ownership);
			expect(clock.countTimers()).to.equal(1);
			if (source === "lease") lease.abort();
			else if (source === "ownership") ownership.abort();
			else clock.tick(250);
			expect(await waiting).to.equal(undefined);
			expect(clock.countTimers()).to.equal(0);
			expect(log._persistedReceiptRequestsInFlightTotal).to.equal(2);
		}
		const stale = receipt();
		current.returns(false);
		held[0]!.resolve();
		await first;
		expect(await stale).to.equal(undefined);
		expect(clock.countTimers()).to.equal(0);
		expect(blocks.calledTwice).to.equal(true);
		held[1]!.resolve();
		await second;
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("does not read when the lower mutation generation cannot be captured", async () => {
		const log = (await openStore()).log as any;
		allowInventorySession(log);
		sandbox
			.stub(log.log.entryIndex, "captureMutationGeneration")
			.returns(undefined);
		const spies = storageSpies(log);
		const response = await log.handleRequestEntryInventoryV1(
			request([await newHash(0)]),
			context,
			lane,
		);
		expect(response.hashes).to.deep.equal([]);
		expectNoStorage(spies);
	});

	it("answers a disjoint page during a join but never reads a page containing a locked parent", async () => {
		const store = await openStore();
		const log = store.log as any;
		const hash = (await store.add("present")).entry.hash;
		allowInventorySession(log);
		const lower = log.log.entryIndex;
		const entry = await newHash(1);
		const parent = await newHash(2);
		await waitForResolved(() =>
			expect(lower.captureMutationGeneration()).to.not.equal(undefined),
		);
		const owner = await log.log.lockJoinBatch(
			[{ hash: entry, meta: { next: [parent] } }],
			new Set([entry]),
			lower.captureMutationGeneration(),
		);
		try {
			const read = (hashes: string[]) =>
				log.handleRequestEntryInventoryV1(request(hashes), context, lane);
			const spies = storageSpies(log);
			for (const held of [parent, entry])
				expect((await read([hash, held])).hashes).to.deep.equal([]);
			expectNoStorage(spies);
			expect((await read([hash])).hashes).to.deep.equal([hash]);
			expect(spies[0]!.calledOnce).to.equal(true);
			expect(lower.captureMutationGeneration()).to.equal(undefined);
			expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
		} finally {
			lower.releaseHashMutationLocks(owner);
		}
	});

	it("invalidates a disjoint reply on a new admission even after both owners release", async () => {
		const store = await openStore();
		const log = store.log as any;
		const hash = (await store.add("before-admission")).entry.hash;
		allowInventorySession(log);
		const lower = log.log.entryIndex;
		await waitForResolved(() =>
			expect(lower.captureMutationGeneration()).to.not.equal(undefined),
		);
		const owner = await lower.acquireHashMutationLocks([await newHash(1)]);
		lower.allowDisjointInventory(owner);
		const readGate = gate();
		const blocks = sandbox
			.stub(log.remoteBlocks.localStore, "hasMany")
			.callsFake(async () => {
				await readGate.promise;
				return [true];
			});
		const response = track(
			log.handleRequestEntryInventoryV1(request([hash]), context, lane),
		);
		try {
			expect(blocks.calledOnce).to.equal(true);
			const later = await lower.acquireHashMutationLocks([await newHash(2)]);
			lower.releaseHashMutationLocks(later);
		} finally {
			lower.releaseHashMutationLocks(owner);
			readGate.resolve();
		}
		expect(((await response) as ConfirmEntriesMessage).hashes).to.deep.equal(
			[],
		);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("discards presence if a real lower mutation crosses the awaited block read", async () => {
		const store = await openStore();
		const log = store.log as any;
		const hash = (await store.add("before-read")).entry.hash;
		allowInventorySession(log);
		const lower = log.log.entryIndex;
		await waitForResolved(() =>
			expect(lower.captureMutationGeneration()).to.not.equal(undefined),
		);
		const readGate = gate();
		const original = log.remoteBlocks.localStore.hasMany.bind(
			log.remoteBlocks.localStore,
		);
		const blocks = sandbox
			.stub(log.remoteBlocks.localStore, "hasMany")
			.callsFake(async (value) => {
				const hashes = value as string[];
				if (hashes.length === 1 && hashes[0] === hash) await readGate.promise;
				return original(hashes);
			});
		const response = track(
			log.handleRequestEntryInventoryV1(request([hash]), context, lane),
		);
		await waitForResolved(() => expect(blocks.called).to.equal(true));
		await store.add("intervening-write");
		readGate.resolve();
		expect(((await response) as ConfirmEntriesMessage).hashes).to.deep.equal(
			[],
		);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("drops a reply when its current-session fence becomes stale and releases the in-flight slot", async () => {
		const log = (await openStore()).log as any;
		const current = allowInventorySession(log);
		const readGate = gate();
		const blocks = sandbox
			.stub(log.remoteBlocks.localStore, "hasMany")
			.callsFake(async () => {
				await readGate.promise;
				return [true];
			});
		const response = track(
			log.handleRequestEntryInventoryV1(
				request([await newHash(0)]),
				context,
				lane,
			),
		);
		await waitForResolved(() => expect(blocks.calledOnce).to.equal(true));
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(1);
		current.returns(false);
		readGate.resolve();
		expect(((await response) as ConfirmEntriesMessage).hashes).to.deep.equal(
			[],
		);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
		expect(log._persistedReceiptRequestsInFlight.has(lane.fromHash)).to.equal(
			false,
		);
	});

	it("rejects a stale receiver session before ingress or local reads", async () => {
		const { writer, receiver } = await openPair();
		const log = receiver.log as any;
		const fromHash = writer.node.identity.publicKey.hashcode();
		const realContext = {
			from: writer.node.identity.publicKey,
			message: {
				header: { session: (writer.log as any).ownTransportSession() },
			},
		};
		const realLane = {
			fromHash,
			session: log._peerSessions.current(fromHash),
			receiveEpoch: log._peerSessions.receiveEpoch(fromHash),
			ownershipLifecycleController: log.captureReplicationOwnershipLifecycle(),
		};
		const hash = await newHash(0);
		expect(
			log.isEntryPresenceRequestSessionCurrent(
				request([hash], log.ownTransportSession()),
				realContext,
				realLane,
			),
		).to.equal(true);
		const spies = storageSpies(log);
		const ingress = sandbox.spy(log, "admitPersistedReceiptIngress");
		expect(
			await log.handleRequestEntryInventoryV1(
				request([hash], log.ownTransportSession() + 1n),
				realContext,
				realLane,
			),
		).to.equal(undefined);
		expect(ingress.notCalled).to.equal(true);
		expectNoStorage(spies);
	});

	it("offers only missing join repairs after a correlated inventory reply", async () => {
		const { writer, receiver } = await openPair();
		const log = writer.log as any;
		const remote = receiver.log as any;
		const peer = receiver.node.identity.publicKey.hashcode();
		// Keep reconnect inventory and scheduled sweeps from racing this dispatch.
		log._entryInventoryRecovery.close();
		sandbox.stub(log, "dispatchMaybeMissingEntries");
		// Independent heads let the receiver join alternating entries without
		// fetching any others.
		const entries = [];
		for (let i = 0; i < 12; i++) {
			const { entry } = await writer.add(`join-inventory-${i}`, {
				target: "none",
				meta: { next: [] },
			});
			entries.push(entry);
		}
		const held = entries.filter((_, i) => i % 2 === 0);
		await receiver.log.join(held);
		const hashes = entries.map((entry) => entry.hash);
		const missing = hashes.filter((_, i) => i % 2 === 1);
		const frontier = new Map();
		for (const hash of hashes) {
			const coordinate =
				await log._coordinates.getAuthoritativeCoordinateEntryForInventory(
					hash,
				);
			expect(coordinate).to.exist;
			frontier.set(hash, coordinate);
		}
		await waitForResolved(
			() => {
				expect(
					log.currentReplicationPeerSession(
						peer,
						SYNC_CAPABILITY_ENTRY_INVENTORY,
					),
					"writer has a current inventory-capable replicator",
				).to.exist;
				for (const host of [log, remote]) {
					expect(
						host.isReceiveOwnershipSnapshotStable(
							host._instanceLifecycle._receiveOwnershipRevision ?? 0,
						),
					).to.equal(true);
					expect(host.log.entryIndex.captureMutationGeneration()).to.not.equal(
						undefined,
					);
				}
			},
			{ timeout: 15_000 },
		);
		expect(
			log._peerSessions.current(peer).hasPredecessor,
			"first session",
		).to.equal(false);
		log.removeEntriesKnownByPeer(hashes, peer);
		const mode = "join-authoritative";
		expect(
			log._repairFrontierBypassKnownPeersByMode.get(mode).has(peer),
		).to.equal(false);
		const churn = new Map(frontier);
		log._repairFrontierByMode.get(mode).set(peer, frontier);
		log._repairFrontierByMode.get("churn").set(peer, churn);
		const inventory = sandbox.spy(remote, "handleRequestEntryInventoryV1");
		const receipts = sandbox.spy(remote, "handleRequestPersistedEntriesV1");
		const push = sandbox.stub(log, "pushRepairEntries").resolves();

		const controller = log.captureReplicationOwnershipLifecycle();
		await log.probeJoinRepairInventory(peer, frontier, controller).settled;
		await log.sendMaybeMissingEntriesNow(
			peer,
			frontier,
			{ mode, transport: "simple", bypassRecentDedupe: true },
			controller,
		);

		expect(inventory.callCount, "received inventory requests").to.equal(1);
		const probe = inventory.firstCall.args[0] as RequestEntryInventoryV1;
		expect(probe).to.be.instanceOf(RequestEntryInventoryV1);
		expect(probe.hashes).to.deep.equal(hashes);
		const reply = await inventory.firstCall.returnValue;
		expect(reply).to.be.instanceOf(ConfirmEntriesMessage);
		expect((reply as ConfirmEntriesMessage).hashes).to.deep.equal(
			held.map((entry) => entry.hash),
		);
		expect(push.calledOnce).to.equal(true);
		expect(push.firstCall.args[0]).to.equal(peer);
		const offered = push.firstCall.args[1] as ReadonlyMap<string, unknown>;
		expect([...offered.keys()]).to.deep.equal(missing);
		expect([...frontier.keys()]).to.deep.equal(missing);
		expect([...churn.keys()]).to.deep.equal(hashes);
		expect(receipts.notCalled).to.equal(true);
		for (const hash of hashes) {
			expect(log.isEntryKnownByPeer(hash, peer)).to.equal(false);
		}
	});

	it("correlates out-of-order RPC replies and ignores an uncorrelated confirmation", async () => {
		const { writer, receiver } = await openPair();
		const receiverLog = receiver.log as any;
		const writerLog = writer.log as any;
		const hashes = [
			(await writer.add("first-inventory", { meta: { next: [] } })).entry.hash,
			(await writer.add("second-inventory", { meta: { next: [] } })).entry.hash,
		];
		await waitForResolved(
			async () => {
				for (const hash of hashes) {
					expect(await receiverLog.log.entryIndex.getShallow(hash)).to.exist;
					expect(
						await receiverLog._coordinates.getAuthoritativeCoordinateEntryForInventory(
							hash,
						),
					).to.exist;
				}
				expect(
					receiverLog.log.entryIndex.captureMutationGeneration(),
				).to.not.equal(undefined);
			},
			{ timeout: 15_000 },
		);
		expect(receiverLog._persistedReceiptStorage).to.equal(undefined);
		const gates = [gate(), gate()];
		const entered = new Map<string, ConfirmEntriesMessage | undefined>();
		const original =
			receiverLog.handleRequestEntryInventoryV1.bind(receiverLog);
		sandbox
			.stub(receiverLog, "handleRequestEntryInventoryV1")
			.callsFake(async (...args: any[]) => {
				const result = await original(...args);
				const hash = args[0].hashes[0];
				const index = hashes.indexOf(hash);
				if (args[0].hashes.length !== 1 || index < 0) return result;
				entered.set(hash, result);
				await gates[index].promise;
				return result;
			});
		let unsolicitedSeen = false;
		const onMessage = writerLog.onMessage.bind(writerLog);
		sandbox.stub(writerLog, "onMessage").callsFake(async (message, ctx) => {
			const result = await onMessage(message, ctx);
			if (
				message instanceof ConfirmEntriesMessage &&
				message.hashes.join() === [...hashes].reverse().join()
			) {
				unsolicitedSeen = true;
			}
			return result;
		});
		let firstResolved = false;
		const ask = (hash: string) =>
			track(
				writer.log.rpc.request(
					request([hash], receiverLog.ownTransportSession()),
					{
						mode: new SilentDelivery({
							to: [receiver.node.identity.publicKey],
							redundancy: 1,
						}),
						amount: 1,
						timeout: 10_000,
					},
				),
			);
		const first = ask(hashes[0]).then((result) => {
			firstResolved = true;
			return result;
		});
		track(first);
		const second = ask(hashes[1]);
		await waitForResolved(() => expect(entered.size).to.equal(2), {
			timeout: 5_000,
		});
		for (const hash of hashes)
			expect(entered.get(hash)?.hashes).to.deep.equal([hash]);
		await receiver.log.rpc.send(
			new ConfirmEntriesMessage({ hashes: [...hashes].reverse() }),
			{
				mode: new SilentDelivery({
					to: [writer.node.identity.publicKey],
					redundancy: 1,
				}),
			},
		);
		await waitForResolved(() => expect(unsolicitedSeen).to.equal(true), {
			timeout: 5_000,
		});
		expect(firstResolved).to.equal(false);
		gates[1].resolve();
		const secondReplies = await second;
		expect(firstResolved).to.equal(false);
		expect(secondReplies).to.have.length(1);
		expect(
			(secondReplies[0].response as ConfirmEntriesMessage).hashes,
		).to.deep.equal([hashes[1]]);
		expect(
			secondReplies[0].from?.equals(receiver.node.identity.publicKey),
		).to.equal(true);
		gates[0].resolve();
		const firstReplies = await first;
		expect(firstReplies).to.have.length(1);
		expect(
			(firstReplies[0].response as ConfirmEntriesMessage).hashes,
		).to.deep.equal([hashes[0]]);
	});

	// Seeds one kept confirmation for the peer. These tests only check that the
	// record is dropped, so its scope need not match a live inventory pass.
	const keepConfirmation = (log: any, peerHash: string) => {
		log._entryInventoryConfirmed.set(peerHash, {
			session: log._peerSessions.current(peerHash),
			transportSession: 1n,
			receiveEpoch: log._peerSessions.receiveEpoch(peerHash),
			revision: log._instanceLifecycle._receiveOwnershipRevision,
			lower: log.log.entryIndex,
			hashes: new Set(["held-entry"]),
		});
		log._entryInventoryConfirmedTotal = 1;
	};

	it("drops kept inventory confirmations when the peer subscribes again", async () => {
		const log = (await openStore()).log as any;
		const remote = (await Ed25519Keypair.create()).publicKey;
		const remoteHash = remote.hashcode();
		sandbox.stub(log.rpc, "send").resolves([]);
		const subscribe = (transportSession: bigint) =>
			log._onSubscription({
				detail: {
					from: remote,
					topics: [log.topic],
					session: transportSession,
				},
			});
		await subscribe(1n);
		const opened = log._peerSessions.current(remoteHash);
		expect(opened?.phase).to.equal("open");
		keepConfirmation(log, remoteHash);
		// A newer transport can announce a subscription without an unsubscribe.
		await subscribe(2n);
		expect(log._peerSessions.current(remoteHash)).to.not.equal(opened);
		expect(
			log._entryInventoryConfirmed.has(remoteHash),
			"record after the peer subscribed again",
		).to.equal(false);
		expect(log._entryInventoryConfirmedTotal).to.equal(0);
	});

	it("drops kept inventory confirmations when the log closes", async () => {
		const store = await openStore();
		const log = store.log as any;
		expect(log._entryInventoryConfirmed).to.be.instanceOf(Map);
		keepConfirmation(log, "departed-peer");
		await store.close();
		expect(log._entryInventoryConfirmed.size).to.equal(0);
		expect(log._entryInventoryConfirmedTotal).to.equal(0);
	});
});
