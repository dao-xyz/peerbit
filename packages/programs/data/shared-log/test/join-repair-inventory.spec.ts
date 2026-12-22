import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import { SharedLog } from "../src/index.js";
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
