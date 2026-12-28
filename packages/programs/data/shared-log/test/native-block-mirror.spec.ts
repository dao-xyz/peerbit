import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import { NativeDurableCommitError } from "../src/errors.js";
import { NativeBackboneWriteThroughBlockStore } from "../src/native-write-through-block-store.js";

describe("receive admission — native columnar block persistence", () => {
	const fixture = () => {
		const gates = Array.from({ length: 6 }, () => pDefer<void>());
		const starts = gates.map(() => pDefer<void>());
		const calls: Array<Array<readonly [string, Uint8Array]>> = [];
		const native = { putKnownManyColumns: (cids: string[]) => cids };
		const durable = {
			stop: sinon.stub().resolves(),
			crashSafeDurability: { barrier: sinon.stub().resolves() },
			putKnownMany: (blocks: Array<readonly [string, Uint8Array]>) => {
				const i = calls.push(blocks) - 1;
				starts[i]!.resolve();
				return gates[i]!.promise;
			},
		};
		const store = new NativeBackboneWriteThroughBlockStore(
			native as any,
			durable as any,
		);
		const submit = (cid: string, bytes: Uint8Array = new Uint8Array([7])) => {
			expect(store.putKnownManyColumns([cid], [bytes])).to.deep.equal([cid]);
			return store.waitForDurableWrites();
		};
		return { gates, starts, calls, durable, store, submit };
	};

	it("owns the bytes of a direct batch until the durable store consumes them", async () => {
		const { gates, calls, store } = fixture();
		const first = Buffer.from([8, 9]).subarray(1);
		const second = Uint8Array.of(7);
		store.putKnownManyColumns(["a", "b"], [first, second]);
		first[0] = 0;
		second[0] = 0;
		gates[0]!.resolve();
		await store.waitForDurableWrites();
		expect(calls[0]!.map(([cid, value]) => [cid, ...value])).to.deep.equal([
			["a", 9],
			["b", 7],
		]);
	});

	it("drains the follow-up group before publication, a crash-safe barrier or stop", async () => {
		const { gates, starts, calls, durable, store, submit } = fixture();
		const a = submit("a");
		const bytes = Buffer.from([8, 9]).subarray(1);
		const b = submit("b", bytes);
		const c = submit("c");
		expect(store.putKnownManyColumns([], [])).to.deep.equal([]);
		bytes[0] = 0;
		expect(calls).to.have.length(1);
		const barrier = store.crashSafeDurability!.barrier();
		const stop = store.stop();
		gates[0]!.resolve();
		await starts[1]!.promise;
		expect(calls[1]!.map(([cid, value]) => [cid, ...value])).to.deep.equal([
			["b", 9],
			["c", 7],
		]);
		expect(durable.stop.called).to.equal(false);
		expect(durable.crashSafeDurability.barrier.called).to.equal(false);
		gates[1]!.resolve();
		await Promise.all([a, b, c, barrier, stop]);
		expect(durable.stop.calledOnce).to.equal(true);
		expect(durable.crashSafeDurability.barrier.calledOnce).to.equal(true);
	});

	it("starts a second batch by end of turn but still fences its publication on the first", async () => {
		const { gates, starts, calls, submit, store, durable } = fixture();
		const a = submit("a").catch((e) => e);
		const b = submit("b").catch((e) => e);
		const c = submit("c").catch((e) => e);
		const stop = store.stop().catch((e) => e);
		await starts[1]!.promise;
		expect(calls[1]!.map(([cid]) => cid)).to.deep.equal(["b", "c"]);
		gates[1]!.resolve();
		await new Promise<void>((resolve) => setTimeout(resolve, 0));
		expect(durable.stop.called).to.equal(false);
		gates[0]!.reject(new Error("first failed"));
		const failure = await a;
		expect(failure).to.be.instanceOf(NativeDurableCommitError);
		expect(await b).to.equal(failure);
		expect(await c).to.equal(failure);
		expect(await stop).to.equal(failure);
		expect(calls).to.have.length(2);
	});

	it("poisons every waiter on grouped failure, including close", async () => {
		const { gates, starts, store, submit } = fixture();
		const a = submit("a").catch((e) => e);
		const b = submit("b").catch((e) => e);
		const c = submit("c").catch((e) => e);
		const stop = store.stop().catch((e) => e);
		gates[0]!.resolve();
		await starts[1]!.promise;
		const disk = new Error("sync failed");
		gates[1]!.reject(disk);
		const failure = await b;
		expect(failure).to.be.instanceOf(NativeDurableCommitError);
		expect(failure.cause).to.equal(disk);
		expect(failure.failedCids).to.deep.equal(["b", "c"]);
		expect(await a).to.equal(failure);
		expect(await c).to.equal(failure);
		expect(await stop).to.equal(failure);
		expect(() =>
			store.putKnownManyColumns(["late"], [new Uint8Array()]),
		).to.throw(failure);
	});

	it("does not start a pending group after its predecessor poisons the store", async () => {
		const { gates, calls, submit } = fixture();
		const a = submit("a").catch((e) => e);
		const b = submit("b").catch((e) => e);
		gates[0]!.reject(new Error("first failed"));
		const failure = await b;
		expect(failure).to.be.instanceOf(NativeDurableCommitError);
		expect(await a).to.equal(failure);
		expect(failure.failedCids).to.include.members(["a", "b"]);
		expect(calls).to.have.length(1);
	});

	it("fences an overflowing write on synchronous failure of the queued batch", async () => {
		const { gates, durable, submit } = fixture();
		const a = submit("a").catch((e) => e);
		const b = submit("b", new Uint8Array(4 * 1024 * 1024)).catch((e) => e);
		const fail = sinon
			.stub(durable, "putKnownMany")
			.throws(new Error("synchronous failure"));
		expect(() => submit("overflow")).to.throw(NativeDurableCommitError);
		expect(fail.calledOnce).to.equal(true);
		gates[0]!.resolve();
		const failure = await b;
		expect(await a).to.equal(failure);
		expect(failure.failedCids).to.have.members(["b", "overflow"]);
	});

	for (const count of [1, 256]) {
		it(
			"seals a full group before the next write at the " +
				(count === 1 ? "byte" : "count") +
				" cap",
			async () => {
				const { gates, calls, store, submit } = fixture();
				const a = submit("a");
				const cids = Array.from({ length: count }, (_, i) => "group-" + i);
				store.putKnownManyColumns(
					cids,
					cids.map(() => new Uint8Array(count === 1 ? 4 * 1024 * 1024 : 1)),
				);
				const pending = submit("next");
				expect(calls.map((batch) => batch.map(([cid]) => cid))).to.deep.equal([
					["a"],
					cids,
					["next"],
				]);
				gates[2]!.resolve();
				gates[1]!.resolve();
				gates[0]!.resolve();
				await Promise.all([a, pending]);
			},
		);
	}
});
