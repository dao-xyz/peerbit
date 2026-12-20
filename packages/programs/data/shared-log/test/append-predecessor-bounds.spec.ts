import { AnyBlockStore } from "@peerbit/blocks";
import { Ed25519Keypair } from "@peerbit/crypto";
import { Log } from "@peerbit/log";
import { expect } from "chai";
import {
	MAX_APPEND_PREDECESSORS,
	MAX_APPEND_PREDECESSOR_BYTES,
	captureAppendChain,
	prepareAppendPredecessors,
} from "../src/sync/append-predecessors.js";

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

	it("captures complete batches up to the predecessor limit, never a suffix", async () => {
		const added = await append(MAX_APPEND_PREDECESSORS + 2);
		expect(captureAppendChain(added.slice(0, 1))).to.be.undefined;
		expect(captureAppendChain(added.slice(0, -1))?.hashes).to.have.length(
			MAX_APPEND_PREDECESSORS + 1,
		);
		expect(captureAppendChain(added)).to.be.undefined;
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
		expect(captureAppendChain(await append(count, padding + 512))).to.be
			.undefined;
	});

	it("uses the captured chain even if the caller changes the reported head", async () => {
		const added = await append();
		const chain = captureAppendChain(added)!;
		const tip = added[2]!.entry.hash;
		added[2]!.entry.hash = added[0]!.entry.hash;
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
});
