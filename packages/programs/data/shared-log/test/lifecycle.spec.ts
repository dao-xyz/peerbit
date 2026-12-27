// Include test utilities
import { Ed25519Keypair } from "@peerbit/crypto";
import { TerminalOperationNotStartedError } from "@peerbit/program";
import { TestSession } from "@peerbit/test-utils";
import { delay, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import {
	AllReplicatingSegmentsMessage,
	RequestReplicationInfoMessage,
	ResponseRoleMessage,
} from "../src/replication.js";
import { MISSING, OfferEntries } from "../src/sync/repair.js";
import { EventStore } from "./utils/stores/index.js";

describe("lifecycle", () => {
	let session: TestSession;

	afterEach(async () => {
		await session.stop();
	});

	describe("close", () => {
		it("will close all indices", async () => {
			session = await TestSession.connected(1);
			const store = new EventStore();
			const db = await session.peers[0].open(store);
			const stopEntryCoordinatesIndex = sinon.spy(
				db.log.entryCoordinatesIndex,
				"stop",
			);
			const stopReplicationIndex = sinon.spy(db.log.replicationIndex, "stop");
			const closeLog = sinon.spy(db.log, "close");
			await db.close();
			expect(stopEntryCoordinatesIndex.called).to.be.true;
			expect(stopReplicationIndex.called).to.be.true;
			expect(closeLog.called).to.be.true;
		});

		for (const target of [
			"entry coordinates index",
			"replication range index",
		] as const) {
			it(`retains a failed ${target} stop for the exact close retry`, async () => {
				session = await TestSession.connected(1);
				const db = await session.peers[0].open(new EventStore());
				const sharedLog = db.log as any;
				const index =
					target === "entry coordinates index"
						? sharedLog.entryCoordinatesIndex
						: sharedLog.replicationIndex;
				const originalStop = index.stop.bind(index);
				const cleanupError = new Error(`injected ${target} close failure`);
				let attempts = 0;
				index.stop = async () => {
					attempts += 1;
					if (attempts === 1) throw cleanupError;
					await originalStop();
				};

				await expect(db.close()).to.be.rejectedWith(cleanupError.message);
				expect(
					target === "entry coordinates index"
						? sharedLog._entryCoordinatesIndex
						: sharedLog._replicationRangeIndex,
				).to.equal(index);

				await db.close();
				expect(attempts).to.equal(2);
			});
		}

		it("closing does not affect other instances", async () => {
			session = await TestSession.connected(1);
			const db = await session.peers[0].open(new EventStore());
			const db2 = await session.peers[0].open(new EventStore());
			await db2.add("hello");

			await db.close();
			expect((await db2.iterator({ limit: -1 })).collect()).to.have.length(1);
		});
	});

	it("keeps overlapping program policies protected after one append rejects", async () => {
		session = await TestSession.disconnected(1);
		const entered = pDefer<void>();
		const release = pDefer<void>();
		let first = true;
		const db = await session.peers[0].open(new EventStore(), {
			args: {
				canAppend: async () => {
					if (!first) throw new Error("policy failure");
					first = false;
					entered.resolve();
					await release.promise;
					return true;
				},
			},
		});
		const pending = db.add("first", { meta: { next: [] } });
		try {
			await entered.promise;
			await expect(db.add("second", { meta: { next: [] } })).to.be.rejectedWith(
				"policy failure",
			);
			await expect(db.log.close()).to.be.rejectedWith(
				TerminalOperationNotStartedError,
			);
		} finally {
			release.resolve();
			await pending;
		}
		expect(await db.close()).to.be.true;
	});

	it("does not enter a local observer after close wins admission", async () => {
		session = await TestSession.disconnected(1);
		const db = await session.peers[0].open(new EventStore());
		const observer = sinon.spy();
		const entered = pDefer<void>();
		const release = pDefer<void>();
		sinon.stub(db.log, "onChange").callsFake(() => {
			entered.resolve();
			return release.promise;
		});
		const append = db.add("first", { onChange: observer });
		await entered.promise;
		release.resolve();
		const closing = db.log.close(db);
		await expect(append).to.be.rejectedWith(TerminalOperationNotStartedError);
		expect(await closing).to.be.true;
		expect(observer.called).to.be.false;
	});

	for (const operation of ["close", "drop"] as const) {
		for (const hook of ["canAppend", "onChange"] as const) {
			it(`rejects ${operation} during a local ${hook} before touching live storage`, async () => {
				session = await TestSession.disconnected(1);
				const db = await session.peers[0].open(new EventStore());
				const { entry } = await db.add("first");
				const log = db.log;
				const stop = sinon.spy((log as any).remoteBlocks, "stop");
				const drop = sinon.spy(log.entryCoordinatesIndex, "drop");
				const callback = async () => {
					await Promise.resolve();
					await expect(log[operation]()).to.be.rejectedWith(
						TerminalOperationNotStartedError,
					);
					expect(log.closed).to.be.false;
					expect(log.log.closed).to.be.false;
					expect(stop.called || drop.called).to.be.false;
					return true;
				};
				const append = sinon.spy(callback);
				const result = await db.add("second", {
					meta: { next: [entry] },
					[hook]: append,
				});
				expect(append.calledOnce).to.be.true;
				expect(await log.log.blocks.has(result.entry.hash)).to.be.true;
				expect(await db[operation]()).to.be.true;
				expect(stop.called).to.be.true;
			});
		}

		it(`${operation} drains an admitted subscription callback before retiring replication state`, async () => {
			session = await TestSession.connected(2);
			const db = await session.peers[0].open(new EventStore(), {
				args: { replicate: { factor: 1 } },
			});
			const sharedLog = db.log as any;
			const remoteKey = session.peers[1].identity.publicKey;
			const remoteHash = remoteKey.hashcode();
			const replicationSegments = await sharedLog.getMyReplicationSegments();
			expect(replicationSegments).to.have.length(1);

			// The default-mode subscription callback awaits the per-peer receive
			// drain before the V2 capability path runs; gate it there to hold the
			// admitted callback mid-flight.
			let markDrainStarted!: () => void;
			const drainStarted = new Promise<void>((resolve) => {
				markDrainStarted = resolve;
			});
			let releaseDrain!: () => void;
			const drainGate = new Promise<void>((resolve) => {
				releaseDrain = resolve;
			});
			const originalDrain = sharedLog.drainPeerReceiveHandlers.bind(sharedLog);
			const drain = sinon
				.stub(sharedLog, "drainPeerReceiveHandlers")
				.callsFake(async (...args: unknown[]) => {
					const peerHash = args[0] as string;
					if (peerHash === remoteHash) {
						markDrainStarted();
						await drainGate;
					}
					return originalDrain(peerHash);
				});
			const sent: unknown[] = [];
			const send = sinon
				.stub(sharedLog.rpc, "send")
				.callsFake(async (message: unknown) => {
					sent.push(message);
					return [] as any;
				});
			const replicationIndex = sharedLog.replicationIndex;
			const retire = sinon.spy(
				replicationIndex,
				operation === "close" ? "stop" : "drop",
			);

			try {
				(sharedLog as any)._onSubscriptionFn(
					new CustomEvent("subscribe", {
						detail: {
							from: remoteKey,
							topics: [sharedLog.topic],
						},
					}),
				);
				await drainStarted;

				let terminalSettled = false;
				const terminating = db[operation]().then(() => {
					terminalSettled = true;
				});
				await waitForResolved(
					() => expect(sharedLog.acceptsParentAttachments).to.be.false,
				);
				// The admitted callback is still parked: terminal retirement must
				// stay blocked behind its drain, not merely lose a race.
				await delay(50);
				expect(terminalSettled).to.be.false;
				expect(retire.called).to.be.false;

				releaseDrain();
				await terminating;

				// Terminal drain must settle every admitted subscription callback
				// before replication state retires.
				expect(retire.calledOnce).to.be.true;
				// Default mode publishes no legacy replication-info frames at all.
				expect(
					sent.filter(
						(message) =>
							message instanceof AllReplicatingSegmentsMessage ||
							message instanceof ResponseRoleMessage ||
							message instanceof RequestReplicationInfoMessage,
					),
				).to.have.length(0);
			} finally {
				releaseDrain();
				drain.restore();
				send.restore();
			}
		});
	}

	for (const operation of ["close", "drop"] as const) {
		it(`${operation} stops repairing before subscription callbacks drain`, async () => {
			session = await TestSession.connected(1);
			const db = await session.peers[0].open(new EventStore());
			const sharedLog = db.log as any;
			const repair = sharedLog._repair;
			const drain = sinon
				.stub(sharedLog, "drainSubscriptionChangeCallbacks")
				.callsFake(async () => {
					repair.compare("late-subscription-target");
					expect(repair.peers.size).to.equal(0);
				});
			try {
				await db[operation]();
				expect(drain.calledOnce).to.be.true;
			} finally {
				drain.restore();
			}
		});
	}

	for (const operation of ["close", "drop"] as const) {
		it(`${operation} uses only the V2 replication-info terminal path by default`, async () => {
			session = await TestSession.connected(2);
			const db = await session.peers[0].open(new EventStore(), {
				args: { replicate: { factor: 1 } },
			});
			const sharedLog = db.log as any;
			const sent: unknown[] = [];
			const send = sinon
				.stub(sharedLog.rpc, "send")
				.callsFake(async (message) => {
					sent.push(message);
					return [] as any;
				});
			const v2Terminal = sinon
				.stub(sharedLog._v2Send, "sendTerminalReset")
				.resolves();

			try {
				await db[operation]();
				expect(v2Terminal.calledOnce).to.be.true;
				expect(
					sent.filter(
						(message) =>
							message instanceof AllReplicatingSegmentsMessage &&
							message.segments.length === 0,
					),
				).to.have.length(0);
			} finally {
				send.restore();
				v2Terminal.restore();
			}
		});
	}

	for (const operation of ["close", "drop"] as const) {
		it(`${operation} drains an admitted subscription callback before the V2 terminal reset`, async () => {
			session = await TestSession.connected(2);
			const db = await session.peers[0].open(new EventStore(), {
				args: { replicate: { factor: 1 } },
			});
			const sharedLog = db.log as any;
			const remoteKey = session.peers[1].identity.publicKey;
			const remoteHash = remoteKey.hashcode();
			const order: string[] = [];
			let markDrainStarted!: () => void;
			const drainStarted = new Promise<void>((resolve) => {
				markDrainStarted = resolve;
			});
			let releaseDrain!: () => void;
			const drainGate = new Promise<void>((resolve) => {
				releaseDrain = resolve;
			});
			const originalDrain = sharedLog.drainPeerReceiveHandlers.bind(sharedLog);
			const drain = sinon
				.stub(sharedLog, "drainPeerReceiveHandlers")
				.callsFake(async (...args: unknown[]) => {
					const peerHash = args[0] as string;
					if (peerHash === remoteHash) {
						markDrainStarted();
						await drainGate;
						order.push("subscription-drained");
					}
					return originalDrain(peerHash);
				});
			const sent: unknown[] = [];
			const send = sinon
				.stub(sharedLog.rpc, "send")
				.callsFake(async (message: unknown) => {
					sent.push(message);
					return [] as any;
				});
			const v2Terminal = sinon
				.stub(sharedLog._v2Send, "sendTerminalReset")
				.callsFake(async () => {
					order.push("v2-terminal-reset");
				});
			let terminating: Promise<unknown> | undefined;

			try {
				(sharedLog as any)._onSubscriptionFn(
					new CustomEvent("subscribe", {
						detail: {
							from: remoteKey,
							topics: [sharedLog.topic],
						},
					}),
				);
				await drainStarted;

				let terminalSettled = false;
				terminating = db[operation]().then(() => {
					terminalSettled = true;
				});
				await waitForResolved(
					() => expect(sharedLog.acceptsParentAttachments).to.be.false,
				);
				// The admitted callback is still parked: the terminal reset must
				// stay blocked behind its drain, not merely lose a race.
				await delay(50);
				expect(terminalSettled).to.be.false;
				// The V2 terminal reset must not run while the admitted callback
				// is still draining.
				expect(order).to.deep.equal([]);

				releaseDrain();
				await terminating;
				expect(order).to.deep.equal([
					"subscription-drained",
					"v2-terminal-reset",
				]);
				expect(v2Terminal.calledOnce).to.be.true;
				// Default mode publishes no legacy terminal frames.
				expect(
					sent.filter(
						(message) => message instanceof AllReplicatingSegmentsMessage,
					),
				).to.have.length(0);
			} finally {
				releaseDrain();
				await terminating?.catch(() => {});
				drain.restore();
				send.restore();
				v2Terminal.restore();
			}
		});
	}

	for (const operation of ["close", "drop"] as const) {
		it(`${operation} cancels entries that are on their way to a peer`, async () => {
			session = await TestSession.disconnected(1);
			const db = await session.peers[0].open(new EventStore(), {
				args: { replicate: false },
			});
			const repair = (db.log as any)._repair;
			const sending = pDefer<AbortSignal>();
			sinon.stub(repair.deps, "isReady").returns(true);
			sinon.stub(repair.deps, "ask").resolves(Uint8Array.of(MISSING));
			sinon
				.stub(repair.deps, "present")
				.callsFake(async (hashes) => new Set(hashes as string[]));
			sinon.stub(repair.deps, "send").callsFake((...args) => {
				sending.resolve(args[2] as AbortSignal);
				return new Promise(() => {});
			});
			repair.offer("peer", [{ hash: "hash", key: 1n }]);
			const signal = await sending.promise;
			expect(signal.aborted).to.be.false;
			await db[operation]();
			expect(signal.aborted).to.be.true;
		});
	}

	it("clears active receive leases across a drained close and default reopen", async () => {
		// Relocated B12 pin: the unique `_activeReceiveHandlersByPeer` reopen
		// assertion previously lived only inside a compatibility-9 test. The
		// behavior is mode-independent — a parked receive handler holds its lease,
		// close() drains it, and a reopened instance starts with zero active leases.
		session = await TestSession.connected(1);
		const db = await session.peers[0].open(new EventStore());
		const sharedLog = db.log as any;
		const entered = pDefer<void>();
		const gate = pDefer<void>();
		sinon.stub(sharedLog._repair, "answer").callsFake(async () => {
			entered.resolve();
			await gate.promise;
		});
		const requester = (await Ed25519Keypair.create()).publicKey;
		let receive: Promise<unknown> | undefined;
		let closing: Promise<unknown> | undefined;

		try {
			receive = sharedLog.onMessage(
				new OfferEntries({ keys: BigUint64Array.of(1n) }),
				{
					from: requester,
				} as any,
			);
			await entered.promise;
			expect(sharedLog._activeReceiveHandlersByPeer.size).to.equal(1);

			let closeSettled = false;
			closing = db.close().then(() => {
				closeSettled = true;
			});
			await waitForResolved(
				() => expect(sharedLog.acceptsParentAttachments).to.be.false,
			);
			await delay(20);
			expect(closeSettled).to.be.false;

			gate.resolve();
			await Promise.all([receive, closing]);

			await session.peers[0].open(db);
			expect(sharedLog._activeReceiveHandlersByPeer.size).to.equal(0);
		} finally {
			gate.resolve();
			await receive?.catch(() => {});
			await closing?.catch(() => {});
		}
	});

	for (const operation of ["close", "drop"] as const) {
		it(`${operation} rejects an invalid owner before SharedLog teardown`, async () => {
			session = await TestSession.connected(1);
			const db = await session.peers[0].open(new EventStore<string, any>());
			const invalidOwner = new EventStore<string, any>();
			const sharedLog = db.log;
			const lowerLog = sharedLog.log;
			const entryCoordinatesIndex = sharedLog.entryCoordinatesIndex;
			const replicationIndex = sharedLog.replicationIndex;
			const subscriptions = (sharedLog.node.services.pubsub as any)[
				"subscriptions"
			];
			const subscriptionCounter = subscriptions.get(
				sharedLog.rpc.topic,
			)?.counter;
			const replicationSegments = await sharedLog.getMyReplicationSegments();
			const { entry: before } = await db.add("before");
			const sandbox = sinon.createSandbox();
			const lowerClose = sandbox.spy(lowerLog, "close");
			const lowerDrop = sandbox.spy(lowerLog, "drop");
			const entryStop = sandbox.spy(entryCoordinatesIndex, "stop");
			const entryDrop = sandbox.spy(entryCoordinatesIndex, "drop");
			const replicationStop = sandbox.spy(replicationIndex, "stop");
			const replicationDrop = sandbox.spy(replicationIndex, "drop");

			try {
				await expect(sharedLog[operation](invalidOwner)).to.be.rejectedWith(
					TerminalOperationNotStartedError,
					"Could not find from in parents",
				);
				expect(sharedLog.closed).to.be.false;
				expect(sharedLog.parents).to.deep.equal([db]);
				expect(lowerClose.called).to.be.false;
				expect(lowerDrop.called).to.be.false;
				expect(entryStop.called).to.be.false;
				expect(entryDrop.called).to.be.false;
				expect(replicationStop.called).to.be.false;
				expect(replicationDrop.called).to.be.false;
				expect(sharedLog.entryCoordinatesIndex).to.equal(entryCoordinatesIndex);
				expect(sharedLog.replicationIndex).to.equal(replicationIndex);
				expect(await sharedLog.isReplicating()).to.be.true;
				expect(await sharedLog.getMyReplicationSegments()).to.deep.equal(
					replicationSegments,
				);
				expect(subscriptions.get(sharedLog.rpc.topic)?.counter).to.equal(
					subscriptionCounter,
				);

				const { entry: after } = await db.add("after");
				expect(await lowerLog.has(before.hash)).to.be.true;
				expect(await lowerLog.has(after.hash)).to.be.true;
				expect((await db.iterator({ limit: -1 })).collect()).to.have.length(2);
				expect(await entryCoordinatesIndex.count()).to.equal(1);
				expect(await replicationIndex.count()).to.equal(1);
			} finally {
				sandbox.restore();
			}
		});

		it(`${operation} releases one owner reference without changing live SharedLog state`, async () => {
			session = await TestSession.connected(1);
			const db = await session.peers[0].open(new EventStore<string, any>());
			const sharedLog = db.log;
			await session.peers[0].open(sharedLog, {
				parent: db as any,
				existing: "reuse",
			});
			expect(sharedLog.parents).to.deep.equal([db, db]);
			expect(db.children.filter((child) => child === sharedLog)).to.have.length(
				2,
			);

			const lowerLog = sharedLog.log;
			const entryCoordinatesIndex = sharedLog.entryCoordinatesIndex;
			const replicationIndex = sharedLog.replicationIndex;
			const subscriptions = (sharedLog.node.services.pubsub as any)[
				"subscriptions"
			];
			const subscriptionCounter = subscriptions.get(
				sharedLog.rpc.topic,
			)?.counter;
			const replicationSegments = await sharedLog.getMyReplicationSegments();
			const { entry: before } = await db.add("before");
			const sandbox = sinon.createSandbox();
			const lowerClose = sandbox.spy(lowerLog, "close");
			const lowerDrop = sandbox.spy(lowerLog, "drop");
			const entryStop = sandbox.spy(entryCoordinatesIndex, "stop");
			const entryDrop = sandbox.spy(entryCoordinatesIndex, "drop");
			const replicationStop = sandbox.spy(replicationIndex, "stop");
			const replicationDrop = sandbox.spy(replicationIndex, "drop");

			try {
				expect(await sharedLog[operation](db)).to.be.false;
				expect(sharedLog.closed).to.be.false;
				expect(sharedLog.parents).to.deep.equal([db]);
				expect(
					db.children.filter((child) => child === sharedLog),
				).to.have.length(1);
				expect(lowerClose.called).to.be.false;
				expect(lowerDrop.called).to.be.false;
				expect(entryStop.called).to.be.false;
				expect(entryDrop.called).to.be.false;
				expect(replicationStop.called).to.be.false;
				expect(replicationDrop.called).to.be.false;
				expect(sharedLog.entryCoordinatesIndex).to.equal(entryCoordinatesIndex);
				expect(sharedLog.replicationIndex).to.equal(replicationIndex);
				expect(await sharedLog.isReplicating()).to.be.true;
				expect(await sharedLog.getMyReplicationSegments()).to.deep.equal(
					replicationSegments,
				);
				expect(subscriptions.get(sharedLog.rpc.topic)?.counter).to.equal(
					subscriptionCounter,
				);

				const { entry: after } = await db.add("after");
				expect(await lowerLog.has(before.hash)).to.be.true;
				expect(await lowerLog.has(after.hash)).to.be.true;
				expect((await db.iterator({ limit: -1 })).collect()).to.have.length(2);
				expect(await entryCoordinatesIndex.count()).to.equal(1);
				expect(await replicationIndex.count()).to.equal(1);
			} finally {
				sandbox.restore();
			}
		});
	}

	describe("drop", () => {
		it("rejects a fresh drop after clean close without erasing the lower log", async () => {
			session = await TestSession.connected(1);
			const db = await session.peers[0].open(new EventStore());
			const { entry } = await db.add("keep-after-close");
			const sharedLog = db.log;
			const lowerDrop = sinon.spy(sharedLog.log, "drop");
			try {
				await sharedLog.close(db);
				expect(await sharedLog.log.has(entry.hash)).to.be.true;

				await expect(sharedLog.drop()).to.be.rejectedWith(
					"Program is closed, can not drop",
				);
				expect(lowerDrop.called).to.be.false;
				expect(await sharedLog.log.has(entry.hash)).to.be.true;
			} finally {
				lowerDrop.restore();
			}
		});

		it("will drop all data", async () => {
			session = await TestSession.connected(1);
			const store = new EventStore();
			const db = await session.peers[0].open(store);
			await db.log.replicate({ factor: 0.3, offset: 0.3 });
			await db.log.replicate({ factor: 0.6, offset: 0.6 });
			await db.add("hello");
			await db.drop();

			const reopen = await session.peers[0].open(store);
			expect((await reopen.iterator({ limit: -1 })).collect()).to.have.length(
				0,
			);
			expect(await reopen.log.entryCoordinatesIndex.count()).to.equal(0);
			expect(await reopen.log.replicationIndex.count()).to.equal(1);
		});

		it("open cloned after dropped", async () => {
			session = await TestSession.connected(1);
			const store = new EventStore();
			const db = await session.peers[0].open(store);
			await db.add("hello");
			await db.drop();

			const reopen = await session.peers[0].open(store.clone());
			expect((await reopen.iterator({ limit: -1 })).collect()).to.have.length(
				0,
			);
		});
	});

	describe("replicators", () => {
		it("uses existing subsription", async () => {
			session = await TestSession.connected(2);

			const store = new EventStore();
			const db1 = await session.peers[0].open(store);
			await session.peers[1].services.pubsub.requestSubscribers(db1.log.topic);
			await waitForResolved(async () =>
				expect(
					(await session.peers[1].services.pubsub.getSubscribers(
						db1.log.topic,
					))!.find((x) => x.equals(session.peers[0].identity.publicKey)),
				),
			);

			// Adding a delay is necessary so that old subscription messages are not flowing around
			// so that we are sure the we are "really" using existing subscriptions on start to build replicator set
			await delay(1000);

			const db2 = await session.peers[1].open(store.clone());
			await waitForResolved(async () =>
				expect([...(await db1.log.getReplicators())]).to.have.members(
					session.peers.map((x) => x.identity.publicKey.hashcode()),
				),
			);
			await waitForResolved(async () =>
				expect([...(await db2.log.getReplicators())]).to.have.members(
					session.peers.map((x) => x.identity.publicKey.hashcode()),
				),
			);
		});

		it("skips the afterOpen snapshot fallback for a live-rotated session", async () => {
			session = await TestSession.connected(2);
			const remote = session.peers[1].identity.publicKey;
			const remoteHash = remote.hashcode();

			// Hold the authoritative open-time subscriber snapshot so the live
			// subscribe callback races ahead of the afterOpen fallback loop.
			let releaseSnapshot!: (subscribers: any[]) => void;
			const snapshot = new Promise<any[]>((resolve) => {
				releaseSnapshot = resolve;
			});
			const getSubscribers = sinon
				.stub(session.peers[0].services.pubsub, "getSubscribers")
				.returns(snapshot as any);

			const store = new EventStore();
			const openPromise = session.peers[0].open(store, {
				args: { replicate: false, timeUntilRoleMaturity: 0 },
			});
			try {
				await waitForResolved(() => expect(getSubscribers.called).to.be.true);
				const log = store.log as any;
				sinon.stub(log.rpc, "send").resolves([] as any);
				const subscriptionChange = sinon.spy(log, "handleSubscriptionChange");

				// The live subscribe callback rotates and opens the session first.
				await log._onSubscription({
					detail: { from: remote, topics: [log.topic] },
				} as any);
				const liveSession = log._peerSessions.current(remoteHash);
				expect(liveSession?.phase).to.equal("open");
				expect(subscriptionChange.callCount).to.equal(1);

				// The signed capability binding this session establishes must
				// survive the stale snapshot fallback below.
				log._peerSyncCapabilitySessions.set(remoteHash, 42n);
				log._peerSyncCapabilityTimestamps.set(remoteHash, 7n);

				// Now the snapshot reports the same peer: the fallback observes a
				// current session, so it must not rotate a duplicate session.
				releaseSnapshot([remote]);
				await openPromise;
				await delay(100);

				expect(subscriptionChange.callCount).to.equal(1);
				expect(log._peerSessions.current(remoteHash)).to.equal(liveSession);
				expect(log._peerSyncCapabilitySessions.get(remoteHash)).to.equal(42n);
				expect(log._peerSyncCapabilityTimestamps.get(remoteHash)).to.equal(7n);
			} finally {
				releaseSnapshot([]);
				await openPromise.catch(() => undefined);
				getSubscribers.restore();
			}
		});

		it("forgets what it exchanged with a peer that leaves", async () => {
			session = await TestSession.connected(2);
			const db1 = await session.peers[0].open(new EventStore<string, any>());
			const db2 = await session.peers[1].open(db1.clone());
			await db1.log.waitForReplicator(session.peers[1].identity.publicKey);

			const forget = sinon.spy((db1.log as any)._repair, "forget");
			await db2.close();
			await waitForResolved(
				() =>
					expect(
						forget.calledWith(session.peers[1].identity.publicKey.hashcode()),
					).to.be.true,
			);
		});
	});

	describe("prune", () => {
		it("prune after close is no-op", async () => {
			session = await TestSession.connected(1);
			const store = new EventStore();
			const db = await session.peers[0].open(store);
			const { entry } = await db.add("hello");
			await db.close();
			let pruneMap = new Map([[entry.hash, { entry, leaders: new Map() }]]);
			let t0 = +new Date();
			await Promise.all(db.log.prune(pruneMap));
			let t1 = +new Date();
			expect(t1 - t0).to.be.lessThan(100);
		});
	});
});
