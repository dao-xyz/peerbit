import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import { SharedLog } from "../src/index.js";
import { AbsoluteReplicas, encodeReplicas } from "../src/replication.js";
import {
	ConfirmEntriesMessage,
	type RequestEntryInventoryV1,
} from "../src/sync/simple.js";

describe("entry inventory join repair", () => {
	const peer = "join-target";
	const mode = "join-authoritative";
	const present = (hashes: string[], from = peer, session = 1n) => [
		{
			response: new ConfirmEntriesMessage({ hashes }),
			from: { hashcode: () => from },
			message: { header: { session } },
		},
	];
	const harness = (count = 12, repairMode: string = mode) => {
		const hashes = Array.from({ length: count }, (_, i) => `entry-${i}`);
		const frontier = new Map(hashes.map((hash) => [hash, { hash }]));
		const targets = new Map([[peer, frontier]]);
		const controller = new AbortController();
		const session = {
			peerSession: { hasPredecessor: false },
			capabilitySession: 1n,
			receiveEpoch: {},
		};
		const current = sinon.stub().returns(session);
		const reserve = sinon.stub().returns(0);
		const send = sinon.stub().resolves();
		const request = sinon
			.stub()
			.callsFake(async (page: RequestEntryInventoryV1, options: any) => {
				options.onPhysicalSettlement(Promise.resolve());
				return present(page.hashes);
			});
		const bypass = new Set<string>();
		const log = Object.create(SharedLog.prototype) as any;
		Object.assign(log, {
			log: { entryIndex: {} },
			rpc: { request },
			_repairFrontierByMode: new Map([
				[mode, targets],
				[repairMode, targets],
			]),
			_repairFrontierBypassKnownPeersByMode: new Map([[mode, bypass]]),
			_repairFrontierActiveTargetsByMode: new Map([[repairMode, new Map()]]),
			_repairRetryTimers: new Set(),
			_recentRepairDispatch: new Map(),
			_repairMetrics: {
				[repairMode]: {
					dispatches: 0,
					entries: 0,
					simpleFallbackPasses: 0,
					ratelessFirstPasses: 0,
				},
			},
			isRepairLifecycleActive: () => !controller.signal.aborted,
			isReceiveOwnershipSnapshotStable: () => true,
			isEntryKnownByPeer: () => false,
			currentReplicationPeerSession: current,
			reservePersistedReceiptEgress: reserve,
			sendRepairEntriesWithTransport: send,
		});
		return {
			log,
			bypass,
			controller,
			hashes,
			frontier,
			targets,
			session,
			current,
			reserve,
			send,
			request,
			probe: () => log.probeJoinRepairInventory(peer, frontier, controller),
			start: () =>
				log.ensureRepairFrontierRunner(
					repairMode,
					peer,
					[0, 1_000],
					controller,
				),
		};
	};

	it("keeps all work on invalid or lost replies and retries only valid empty pages", async () => {
		for (const [fault, response] of Object.entries({
			lost: [],
			empty: present([]),
			malformed: [{ ...present([])[0], response: { hashes: ["entry-0"] } }],
			duplicate: present(["entry-0", "entry-0"]),
			unrequested: present(["entry-0", "other"]),
			sender: present(["entry-0"], "other"),
			session: present(["entry-0"], peer, 2n),
			multiple: [...present(["entry-0"]), ...present(["entry-1"])],
		})) {
			const h = harness();
			h.request.resolves(response);
			await h.probe().settled;
			expect(h.request.callCount, fault).to.equal(fault === "empty" ? 2 : 1);
			expect([...h.frontier.keys()], fault).to.deep.equal(h.hashes);
		}
	});

	it("never delays the scheduled fallback and holds the slot until physical settlement", async () => {
		const clock = sinon.useFakeTimers({
			toFake: ["setTimeout", "clearTimeout"],
		});
		const physical = pDefer<void>();
		const reply = pDefer<ReturnType<typeof present>>();
		const h = harness();
		h.request.onFirstCall().callsFake((_page, options) => {
			options.onPhysicalSettlement(physical.promise);
			return reply.promise;
		});
		try {
			h.start();
			await clock.tickAsync(0);
			await clock.tickAsync(499);
			expect(h.send.calledOnce).to.equal(true);
			expect(h.send.firstCall.args[2]).to.equal("rateless");
			const signal = h.request.firstCall.args[1].signal;
			expect(signal.aborted).to.equal(false);
			await clock.tickAsync(1);
			expect(signal.aborted).to.equal(true);
			reply.resolve(present(h.hashes));
			await clock.tickAsync(499);
			expect(h.send.calledOnce).to.equal(true);
			await clock.tickAsync(1);
			expect(h.send.calledTwice).to.equal(true);
			expect(h.send.secondCall.args[2]).to.equal("simple");
			expect([...h.send.secondCall.args[1].keys()]).to.deep.equal(h.hashes);
			expect(h.request.calledOnce).to.equal(true);
			physical.resolve();
			await clock.tickAsync(0);
			expect([...h.frontier.keys()]).to.deep.equal(h.hashes);
			await h.probe().settled;
			expect(h.request.calledTwice).to.equal(true);
			expect(h.frontier.size).to.equal(0);
		} finally {
			h.controller.abort();
			reply.resolve([]);
			physical.resolve();
			clock.restore();
		}
	});

	it("discards replies after session, frontier, ownership or lifecycle changes", async () => {
		for (const change of [
			"peerSession",
			"receiveEpoch",
			"frontier",
			"ownership",
			"prune",
			"bypass",
			"close",
			"lower",
		]) {
			const h = harness();
			const probe = h.probe();
			expect(h.request.calledOnce, change).to.equal(true);
			if (change === "peerSession" || change === "receiveEpoch")
				h.current.returns({ ...h.session, [change]: { ...h.session[change] } });
			if (change === "frontier") h.targets.set(peer, new Map(h.frontier));
			if (change === "ownership")
				h.log.isReceiveOwnershipSnapshotStable = () => false;
			if (change === "lower") h.log.log.entryIndex = {};
			if (change === "close") h.controller.abort();
			if (change === "prune") h.log._joinInventoryProbes.get(peer).abort();
			if (change === "bypass") h.bypass.add(peer);
			await probe.settled;
			expect([...h.frontier.keys()], change).to.deep.equal(h.hashes);
			expect([...h.targets.get(peer)!.keys()], change).to.deep.equal(h.hashes);
		}
	});

	for (const replace of [false, true]) {
		it(`rechecks a ${replace ? "replaced" : "refilled"} join frontier without delaying missing entries`, async () => {
			const clock = sinon.useFakeTimers({
				toFake: ["setTimeout", "clearTimeout"],
			});
			const h = harness();
			try {
				h.request.onFirstCall().resolves(present(h.hashes.slice(1)));
				h.log.ensureRepairFrontierRunner(
					mode,
					peer,
					[0, 1000, 3000],
					h.controller,
				);
				await clock.tickAsync(1000);
				expect([...h.send.secondCall.args[1].keys()]).to.deep.equal([
					h.hashes[0],
				]);
				// A later sweep queues fresh work during the two-second wait.
				// The peer has since lost a previously confirmed entry.
				await clock.tickAsync(1000);
				if (replace) h.targets.delete(peer);
				const rebuilt = new Map(h.hashes.map((hash) => [hash, { hash }]));
				h.log.queueRepairFrontierEntries(mode, peer, rebuilt, {}, h.controller);
				h.request.resolves(present(h.hashes.slice(1, -1)));
				await clock.tickAsync(999);
				expect(h.send.calledTwice).to.equal(true);
				await clock.tickAsync(1);
				expect(h.request.secondCall.args[0].hashes).to.deep.equal(
					h.hashes.slice(1),
				);
				expect([...h.send.thirdCall.args[1].keys()]).to.deep.equal([
					h.hashes[0],
					h.hashes.at(-1),
				]);
				expect(h.request.callCount).to.equal(2);
			} finally {
				h.controller.abort();
				clock.restore();
			}
		});
	}

	it("prioritizes repeated work beyond the page cap only in the same peer session", async () => {
		for (const reset of [false, true]) {
			const h = harness();
			await h.probe().settled;
			expect(h.frontier.size).to.equal(0);
			const backlog = Array.from({ length: 400 }, (_, i) => "new-" + i);
			for (const hash of [...backlog, ...h.hashes])
				h.frontier.set(hash, { hash });
			h.targets.set(peer, h.frontier);
			if (reset)
				h.current.returns({
					...h.session,
					peerSession: { ...h.session.peerSession },
				});
			await h.probe().settled;
			expect(h.request.callCount).to.equal(4);
			const first = h.request.secondCall.args[0].hashes;
			expect(first.slice(0, h.hashes.length)).to.deep.equal(
				reset ? backlog.slice(0, h.hashes.length) : h.hashes,
			);
			expect(h.frontier.size).to.equal(28);
			for (const hash of h.hashes) expect(h.frontier.has(hash)).to.equal(reset);
		}
	});

	it("sends previously confirmed entries on schedule when the fresh reply is lost", async () => {
		const clock = sinon.useFakeTimers({
			toFake: ["setTimeout", "clearTimeout"],
		});
		const h = harness();
		try {
			h.start();
			await clock.tickAsync(100);
			expect(h.frontier.size).to.equal(0);
			h.request.resolves([]);
			const rebuilt = new Map(h.hashes.map((hash) => [hash, { hash }]));
			h.log.queueRepairFrontierEntries(mode, peer, rebuilt, {}, h.controller);
			await clock.tickAsync(899);
			expect(h.request.calledTwice).to.equal(true);
			expect(h.send.calledOnce).to.equal(true);
			await clock.tickAsync(1);
			expect([...h.send.secondCall.args[1].keys()]).to.deep.equal(h.hashes);
		} finally {
			h.controller.abort();
			clock.restore();
		}
	});

	it("falls back to FIFO priority when a recheck no longer confirms the old backlog", async () => {
		const h = harness(384);
		await h.probe().settled;
		const backlog = Array.from({ length: 384 }, (_, i) => "new-" + i);
		for (const hash of [...backlog, ...h.hashes])
			h.frontier.set(hash, { hash });
		h.targets.set(peer, h.frontier);
		h.request.resolves(present([]));
		await h.log.probeJoinRepairInventory(
			peer,
			h.frontier,
			h.controller,
			"priority",
		).settled;
		expect(h.request.callCount).to.equal(7);
		expect(h.frontier.size).to.equal(768);
		h.request.callsFake(async (page: RequestEntryInventoryV1) =>
			present(page.hashes),
		);
		await h.probe().settled;
		expect([...h.frontier.keys()]).to.deep.equal(h.hashes);
	});

	it("ignores a recheck that finishes after the retry deadline", async () => {
		const clock = sinon.useFakeTimers({
			toFake: ["setTimeout", "clearTimeout"],
		});
		const h = harness();
		const reply = pDefer<ReturnType<typeof present>>();
		try {
			h.start();
			await clock.tickAsync(100);
			h.request.onSecondCall().returns(reply.promise);
			const rebuilt = new Map(h.hashes.map((hash) => [hash, { hash }]));
			h.log.queueRepairFrontierEntries(mode, peer, rebuilt, {}, h.controller);
			await clock.tickAsync(899);
			const signal = h.request.secondCall.args[1].signal;
			expect(signal.aborted).to.equal(false);
			await clock.tickAsync(1);
			expect(signal.aborted).to.equal(true);
			expect([...h.send.secondCall.args[1].keys()]).to.deep.equal(h.hashes);
			reply.resolve(present(h.hashes));
			await clock.tickAsync(0);
			expect([...h.targets.get(peer)!.keys()]).to.deep.equal(h.hashes);
		} finally {
			h.controller.abort();
			reply.resolve([]);
			clock.restore();
		}
	});

	it("does not restore a confirmed batch when the same join sweep finishes", async () => {
		const h = harness();
		const data = encodeReplicas(new AbsoluteReplicas(3));
		const batch = (hashes: string[]) =>
			hashes.map((hash) => ({ value: { hash, meta: { data } } }));
		const first = h.hashes.slice(0, 8);
		const tail = h.hashes.slice(8);
		const runner = sinon.stub();
		const next = sinon.stub();
		next.onFirstCall().resolves(batch(first));
		next.onSecondCall().callsFake(async () => {
			// While the scan is between pages, the peer confirms all but
			// one entry of the first batch. Keep that missing entry pending.
			h.request.resolves(present(first.slice(1)));
			await h.probe().settled;
			return batch(tail);
		});
		const close = sinon.stub().resolves();
		h.frontier.clear();
		Object.assign(h.log, {
			node: { identity: { publicKey: { hashcode: () => "self" } } },
			_coordinates: {},
			_entryCoordinatesIndex: {
				iterate: () => ({ next, done: () => next.calledTwice, close }),
			},
			_repairSweepPendingModes: new Set([mode]),
			_repairSweepPendingPeersByMode: new Map([[mode, new Set([peer])]]),
			_repairSweepBypassKnownPeersByMode: new Map(),
			_repairSweepOptimisticGidPeersPending: new Map(),
			joinWarmup: { _repairSweepWarmupSessionByTarget: new Map() },
			getFullReplicaRepairCandidates: async () => new Set([peer]),
			planRepairDispatchBatch: async ({
				entries,
			}: {
				entries: { hash: string }[];
			}) =>
				new Map([
					[mode, new Map([[peer, entries.map((entry) => entry.hash)]])],
				]),
			repairSweepTargetBufferSize: first.length,
			ensureRepairFrontierRunner: runner,
		});
		await h.log.runRepairSweep(h.controller);
		expect(close.calledOnce).to.equal(true);
		expect(h.request.calledOnce).to.equal(true);
		expect(runner.calledTwice).to.equal(true);
		expect([...h.targets.get(peer)!.keys()]).to.deep.equal([first[0], ...tail]);
	});

	it("does not retire replacement work for the same hash", async () => {
		const h = harness();
		const replacement = { hash: "entry-0" };
		const probe = h.probe();
		h.frontier.set(replacement.hash, replacement);
		await probe.settled;
		expect(h.frontier.size).to.equal(1);
		expect(h.frontier.get(replacement.hash)).to.equal(replacement);
	});

	it("keeps the normal path for bypass, successor, churn, old peers and busy admission", async () => {
		for (const reason of ["bypass", "successor", "churn", "busy", "old"]) {
			const h = harness(12, reason === "churn" ? "churn" : mode);
			if (reason === "bypass") h.bypass.add(peer);
			if (reason === "old") h.current.returns(undefined);
			h.session.peerSession.hasPredecessor = reason === "successor";
			if (reason === "busy") h.reserve.returns(100);
			const clock = sinon.useFakeTimers({
				toFake: ["setTimeout", "clearTimeout"],
			});
			try {
				h.start();
				await clock.tickAsync(0);
				await clock.tickAsync(1_000);
				expect(h.request.notCalled, reason).to.equal(true);
				expect(h.send.calledTwice, reason).to.equal(true);
				expect([...h.send.secondCall.args[1].keys()], reason).to.deep.equal(
					h.hashes,
				);
			} finally {
				h.controller.abort();
				clock.restore();
			}
		}
	});

	for (const scenario of [
		"hit",
		"late",
		"partial",
		"session",
		"replaced",
		"busy",
		"changed",
	]) {
		it(`continues only a full, current join probe within the original retry window (${scenario})`, async () => {
			const clock = sinon.useFakeTimers({
				toFake: ["setTimeout", "clearTimeout"],
			});
			const h = harness(512);
			const reply = pDefer<ReturnType<typeof present>>();
			const hold = pDefer<void>();
			const suffix = h.hashes.slice(384);
			const missing = suffix.slice(64);
			// Isolate the first simple offer from the next wait and probe.
			h.send.onSecondCall().returns(hold.promise);
			if (scenario === "partial")
				h.request.onThirdCall().resolves(present(h.hashes.slice(256, 383)));
			if (scenario === "changed")
				h.request
					.onThirdCall()
					.callsFake(async (page: RequestEntryInventoryV1) => {
						const hash = h.hashes[383]!;
						h.frontier.set(hash, { hash });
						return present(page.hashes);
					});
			h.request.onCall(3).callsFake((_page, options) => {
				options.onPhysicalSettlement(Promise.resolve());
				return reply.promise;
			});
			try {
				h.start();
				await clock.tickAsync(499);
				expect(h.request.callCount).to.equal(3);
				if (scenario === "session")
					h.current.returns({ ...h.session, receiveEpoch: {} });
				if (scenario === "replaced") h.targets.set(peer, new Map(h.frontier));
				if (scenario === "busy") h.reserve.returns(100);
				await clock.tickAsync(1);
				const continued = scenario === "hit" || scenario === "late";
				expect(h.request.callCount).to.equal(continued ? 4 : 3);
				expect(h.reserve.callCount).to.equal(
					continued || scenario === "busy" ? 4 : 3,
				);
				if (continued)
					expect(h.request.getCall(3).args[0].hashes).to.deep.equal(suffix);
				if (scenario === "hit") reply.resolve(present(suffix.slice(0, 64)));
				await clock.tickAsync(499);
				expect(h.send.calledOnce).to.equal(true);
				await clock.tickAsync(1);
				expect(h.send.secondCall.args[2]).to.equal("simple");
				const expected =
					scenario === "hit"
						? missing
						: scenario === "partial" || scenario === "changed"
							? h.hashes.slice(383)
							: suffix;
				expect([...h.send.secondCall.args[1].keys()]).to.deep.equal(expected);
				if (scenario === "late") {
					expect(h.request.getCall(3).args[1].signal.aborted).to.equal(true);
					reply.resolve(present(suffix));
					await clock.tickAsync(0);
					expect([...h.frontier.keys()]).to.deep.equal(suffix);
				}
			} finally {
				h.controller.abort();
				reply.resolve([]);
				hold.resolve();
				await clock.tickAsync(0);
				clock.restore();
			}
		});
	}

	it("keeps requeued hashes first and bounds the scan behind them", async () => {
		const clock = sinon.useFakeTimers({
			toFake: ["setTimeout", "clearTimeout"],
		});
		const h = harness(4_000);
		try {
			h.start();
			await clock.tickAsync(499);
			const first = h.hashes[0]!;
			h.frontier.set(first, { hash: first });
			const unknown = new Set([first, ...h.hashes.slice(384, 400)]);
			h.log.isEntryKnownByPeer = sinon.spy(
				(hash: string) => !unknown.has(hash),
			);
			await clock.tickAsync(1);
			expect(h.request.callCount).to.equal(4);
			expect(h.request.getCall(3).args[0].hashes).to.deep.equal([
				first,
				...h.hashes.slice(384, 400),
			]);
			expect(h.log.isEntryKnownByPeer.callCount).to.equal(1 + 8 * 384);
		} finally {
			h.controller.abort();
			clock.restore();
		}
	});

	it("checks at most three pages of 128 with only one empty retry across pages", async () => {
		const h = harness(400);
		h.request.onFirstCall().resolves(present([]));
		h.request.onThirdCall().resolves(present([]));
		await h.probe().settled;
		expect(h.request.callCount).to.equal(4);
		for (const [i, page] of [0, 0, 1, 2].entries()) {
			const call = h.request.getCall(i);
			expect(call.args[0].expectedReceiverSession).to.equal(1n);
			expect(call.args[0].hashes).to.deep.equal(
				h.hashes.slice(page * 128, (page + 1) * 128),
			);
		}
		expect([...h.frontier.keys()]).to.deep.equal([
			...h.hashes.slice(128, 256),
			...h.hashes.slice(384),
		]);
	});
});
