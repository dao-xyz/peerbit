import { deserialize, serialize } from "@dao-xyz/borsh";
import { AnyBlockStore } from "@peerbit/blocks";
import { Ed25519Keypair } from "@peerbit/crypto";
import { Entry, Log } from "@peerbit/log";
import { expect } from "chai";
import { EntryWithRefs } from "../src/exchange-heads.js";
import type { PeerSession } from "../src/peer-session.js";
import {
	HistoryWindowCredit,
	captureAppendHistory,
	historyWindow,
} from "../src/sync/append-history.js";
import {
	MAX_APPEND_PREDECESSORS,
	MAX_APPEND_PREDECESSOR_BYTES,
	prepareAppendPredecessors,
} from "../src/sync/append-predecessors.js";
import {
	HISTORY_FRAME,
	HistoryReceives,
	preparePlainHistory,
} from "../src/sync/history-receive.js";

describe("append predecessor bounds", function () {
	this.timeout(30_000);
	let store: AnyBlockStore;
	let log: Log<Uint8Array>;

	beforeEach(async () => {
		store = new AnyBlockStore();
		await store.start();
		log = new Log();
		await log.open(store, await Ed25519Keypair.create(), {
			appendDurability: "strict",
			nativeGraph: false,
		});
	});

	afterEach(async () => {
		await log.close();
		await store.stop();
	});

	const append = async (count = 3, padding = 0) => {
		const { entries } = await log.appendMany(
			Array.from({ length: count }, (_, i) =>
				i === 0 ? new Uint8Array(1 + padding) : Uint8Array.of(i),
			),
			{ meta: { next: [] } },
		);
		return entries.map((entry) => ({ entry }));
	};
	const current = () => true;

	it("captures bounded contiguous windows with exactly one lookahead", async () => {
		const added = await append(MAX_APPEND_PREDECESSORS + 2);
		expect(captureAppendHistory(added.slice(0, 1))).to.be.undefined;
		const history = captureAppendHistory(added)!;
		const first = historyWindow(history, history.start);
		const second = historyWindow(history, history.start + history.window);
		expect(first.hashes).to.have.length(MAX_APPEND_PREDECESSORS + 1);
		expect(first.headHash).to.equal(second.hashes[0]);
		expect([...first.hashes.slice(0, -1), ...second.hashes]).to.deep.equal(
			added.map((a) => a.entry.hash),
		);
		expect(captureAppendHistory([added[0]!, added[2]!])).to.be.undefined;
	});

	const captureAppendChain = (added: Awaited<ReturnType<typeof append>>) => ({
		hashes: added.map(({ entry }) => entry.hash),
		headHash: added.at(-1)!.entry.hash,
		gid: added.at(-1)!.entry.meta.gid,
	});

	it("limits both stored bytes and the larger signed offer including hashes", async () => {
		// Calibrate with the same chain shape so the stored blocks fit, but
		// adding hashes and wrappers costs more than omitting the final head.
		const count = 32;
		const base = await append(count);
		const padding =
			MAX_APPEND_PREDECESSOR_BYTES -
			base.reduce((n, { entry }) => n + entry.size, 0) -
			128;
		const chain = captureAppendChain(await append(count, padding))!;
		expect(chain).to.exist;
		const blocks = await store.getMany([...chain.hashes]);
		expect(await prepareAppendPredecessors(chain, blocks, current)).to.be
			.undefined;
		expect(captureAppendHistory(await append(count, padding + 512))).to.be
			.undefined;
	});

	it("uses the captured chain even if the caller changes the reported head", async () => {
		const added = await append();
		const history = captureAppendHistory(added)!;
		const tip = added[2]!.entry.hash;
		added[2]!.entry.hash = added[0]!.entry.hash;
		const chain = historyWindow(history, history.start);
		const blocks = await store.getMany([...chain.hashes]);
		const prepared = await prepareAppendPredecessors(chain, blocks, current);
		expect(prepared?.head.hash).to.equal(tip);
		expect(
			prepared?.message.heads.map(({ entry }) => entry.hash),
		).to.deep.equal(chain.hashes.slice(0, -1));
	});

	it("rejects a missing predecessor, a changed head block and a gap in an otherwise valid chain", async () => {
		const added = await append();
		const chain = captureAppendChain(added)!;
		const [first, second, head] = await store.getMany([...chain.hashes]);
		expect(
			await prepareAppendPredecessors(chain, [first, undefined, head], current),
		).to.be.undefined;
		expect(
			await prepareAppendPredecessors(chain, [first, second, first], current),
		).to.be.undefined;
		const gap = captureAppendChain([added[0]!, added[2]!])!;
		expect(await prepareAppendPredecessors(gap, [first, head], current)).to.be
			.undefined;
	});

	it("withdraws an offer when ownership changes during preparation", async () => {
		const chain = captureAppendChain(await append())!;
		const blocks = await store.getMany([...chain.hashes]);
		let owned = true;
		const pending = prepareAppendPredecessors(chain, blocks, () => owned);
		owned = false;
		expect(await pending).to.be.undefined;
	});

	it("requires every hash from each captured sender and transport before advancing", async () => {
		const credit = new HistoryWindowCredit("tip", 7);
		const recipients = ["alice", "bob"].map((peer) => ({
			peer,
			peerSession: {} as PeerSession,
			capabilitySession: 11n,
			receiveEpoch: null,
		}));
		let ready = false;
		const pending = credit.expect(recipients, ["a", "b"]).then(() => {
			ready = true;
		});
		credit.confirm("alice", 11n, ["a", "b"]);
		const alice = recipients[0]!;
		expect(credit.covers("alice", alice)).to.be.true;
		expect(credit.covers("alice", undefined)).to.be.false;
		expect(credit.covers("alice", recipients[1])).to.be.false;
		expect(credit.covers("alice", { ...alice, receiveEpoch: {} })).to.be.false;
		expect(credit.covers("alice", { ...alice, capabilitySession: 12n })).to.be
			.false;
		credit.confirm("bob", 11n, ["b", "b"]);
		credit.confirm("bob", 10n, ["a"]);
		credit.confirm("alice", 11n, ["a"]);
		await Promise.resolve();
		expect(ready).to.be.false;
		credit.confirm("bob", 11n, ["a"]);
		await pending;
		expect(credit.covers("alice", alice)).to.be.false;
	});

	it("reserves a published window for at most one matching direct successor", async () => {
		const history = captureAppendHistory(await append())!;
		const credit = new HistoryWindowCredit("tip", 7);
		const target = {
			peer: "alice",
			peerSession: {} as PeerSession,
			capabilitySession: 1n,
			receiveEpoch: null,
		};
		const next = {
			...history,
			start: 1,
			superseded: ["tip", ...history.superseded],
		};
		void credit.expect([target], ["a"]);
		expect(credit.takeSuccessor(next, 7, [target])).to.be.undefined;
		const settled = Promise.resolve(true);
		credit.allowSuccessor(settled);
		expect(credit.takeSuccessor(history, 7, [target])).to.be.undefined;
		expect(credit.takeSuccessor({ ...next, start: 2 }, 7, [target])).to.be
			.undefined;
		expect(credit.takeSuccessor(next, 8, [target])).to.be.undefined;
		expect(credit.takeSuccessor(next, 7, [])).to.be.undefined;
		expect(credit.takeSuccessor(next, 7, [{ ...target, receiveEpoch: {} }])).to
			.be.undefined;
		expect(credit.takeSuccessor(next, 7, [target])).to.equal(settled);
		expect(credit.takeSuccessor(next, 7, [target])).to.be.undefined;
		credit.cancel();
	});

	it("reserves the plain root pair budget for four grouped entries, never history", async () => {
		const makeHeads = async (size: number, count = 4) => {
			const heads = [];
			for (let i = 0; i < count; i++) {
				const { entry } = await log.append(new Uint8Array(size).fill(i), {
					meta: { next: [] },
				});
				heads.push(
					new EntryWithRefs({
						entry: deserialize(serialize(entry), Entry),
						gidRefrences: [],
					}),
				);
			}
			return heads;
		};
		const heads = await makeHeads(64 * 1024);
		let calls = 0;
		const accept = async () => {
			calls++;
			return true;
		};
		expect(await preparePlainHistory(heads)).to.be.undefined;
		expect(await preparePlainHistory(heads, accept)).to.be.undefined;
		expect(await preparePlainHistory(heads, undefined, "pairs")).to.be
			.undefined;
		expect(
			await preparePlainHistory(await makeHeads(68 * 1024), accept, "pairs"),
		).to.be.undefined;
		for (const batch of [
			await makeHeads(16 * 1024),
			await makeHeads(14 * 1024, 7),
			await makeHeads(256, 49),
		]) {
			expect(await preparePlainHistory(batch, accept, "singletons")).to.be
				.undefined;
			expect(batch.some(({ entry }) => Entry.hasPreparedBlock(entry))).to.be
				.false;
		}
		expect(calls).to.equal(0);
		expect(await preparePlainHistory(heads, async () => false, "pairs")).to.be
			.undefined;
		expect(heads.some(({ entry }) => Entry.hasPreparedBlock(entry))).to.be
			.false;
		expect(await preparePlainHistory(heads, accept, "pairs")).to.be.true;
		expect(calls).to.equal(1);
		expect(heads.every(({ entry }) => Entry.hasPreparedBlock(entry))).to.be
			.true;
	});

	it("keeps prepared history bytes private after a grouping hook retains its input", async () => {
		const chain = captureAppendChain(await append());
		const blocks = await store.getMany([...chain.hashes]);
		const { message } = (await prepareAppendPredecessors(
			chain,
			blocks,
			current,
		))!;
		let retained!: Uint8Array;
		const prepared = await preparePlainHistory(message.heads, async (input) => {
			retained = input[0]!;
			return true;
		});
		expect(prepared).to.be.true;
		const expected = Uint8Array.from(retained);
		retained[0] ^= 1;
		const stored = Entry.getPreparedStorageBytes(message.heads[0]!.entry)!;
		expect(Uint8Array.from(stored)).to.deep.equal(expected);
	});

	it("waits only for matching in-flight parents and releases waiters on abort or completion", async () => {
		const chain = captureAppendChain(await append());
		const blocks = await store.getMany([...chain.hashes]);
		const prepared = (await prepareAppendPredecessors(
			chain,
			blocks,
			current,
			true,
		))!;
		const receive = new HistoryReceives();
		const session = {} as PeerSession;
		const abort = new AbortController();
		const frame = prepared.rawMessage!;
		frame.reserved[0] |= HISTORY_FRAME;
		const done = receive.begin(frame, session, 1n)!;
		const parent = () => chain.hashes[1];
		expect(
			receive.waitForParent(
				session,
				1n,
				() => {
					throw new Error("metadata not decrypted yet");
				},
				abort.signal,
			),
		).to.be.undefined;
		expect(receive.waitForParent({} as PeerSession, 1n, parent, abort.signal))
			.to.be.undefined;
		expect(receive.waitForParent(session, 2n, parent, abort.signal)).to.be
			.undefined;
		expect(
			receive.waitForParent(session, 1n, () => chain.headHash, abort.signal),
		).to.be.undefined;
		const pending = receive.waitForParent(session, 1n, parent, abort.signal);
		expect(pending).to.exist;
		abort.abort();
		await pending;
		const again = receive.waitForParent(
			session,
			1n,
			parent,
			new AbortController().signal,
		);
		expect(again).to.exist;
		done();
		await again;
		expect(
			receive.waitForParent(session, 1n, parent, new AbortController().signal),
		).to.be.undefined;
		prepared.message.heads[0]!.entry.hash = chain.headHash;
		let rejected = false;
		try {
			await preparePlainHistory(prepared.message.heads);
		} catch {
			rejected = true;
		}
		expect(rejected).to.be.true;
	});
});
