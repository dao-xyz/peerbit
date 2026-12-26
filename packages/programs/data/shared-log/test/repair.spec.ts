import { deserialize, serialize } from "@dao-xyz/borsh";
import { expect } from "chai";
import sinon from "sinon";
import { TransportMessage } from "../src/message.js";
import {
	CompareBuckets,
	type HeldEntry,
	MAX_OFFERED_ENTRIES,
	OfferEntries,
	Repair,
	type RepairDeps,
} from "../src/sync/repair.js";

const LATENCY_MS = 5;
const ANSWER_TIMEOUT_MS = 10_000;

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** A number spread over all 64 bits, like the start of a digest. */
const keyAt = (i: number) =>
	BigInt.asUintN(64, (BigInt(i) + 1n) * 0x9e3779b97f4a7c15n);

const hashOf = (key: bigint) => key.toString(16);

const entries = (from: number, to: number) =>
	Array.from({ length: to - from }, (_, i) => hashOf(keyAt(from + i)));

class Device {
	readonly log = new Set<string>();
	readonly repair: Repair;
	/** Every push to another device, whether it arrived or not. */
	readonly sent: { to: string; hashes: string[] }[] = [];
	readonly asked: (CompareBuckets | OfferEntries)[] = [];
	readonly errors: unknown[] = [];

	ready = true;
	answers = true;
	/** Peers whose state this device does not know yet. */
	readonly unknown = new Set<string>();
	/** Whether a push from this device arrives. */
	delivers: (hashes: string[]) => boolean = () => true;
	/** Whether this device takes an entry that arrives. */
	takes: (hash: string) => boolean = () => true;
	/** Which entries another device should hold; all if undefined. */
	assigned?: (peer: string, hash: string) => boolean;

	constructor(
		readonly name: string,
		readonly network: Map<string, Device>,
		readonly positionBits: RepairDeps["positionBits"] = 64,
	) {
		network.set(name, this);
		const position = (key: bigint) => key >> BigInt(64 - positionBits);
		const held = (from: bigint, to?: bigint) =>
			[...this.log]
				.map((hash): HeldEntry => ({ hash, key: BigInt("0x" + hash) }))
				.filter(
					({ key }) =>
						position(key) >= from && (to === undefined || position(key) < to),
				)
				.sort((a, b) => (position(a.key) < position(b.key) ? -1 : 1));
		this.repair = new Repair({
			positionBits,
			count: async () => this.log.size,
			held: async (from, to, limit) => held(from, to).slice(0, limit),
			heldFor: async (peer, from, to) => ({
				entries: held(from, to).filter(
					({ hash }) => this.assigned?.(peer, hash) ?? true,
				),
				all: this.assigned === undefined,
			}),
			keyOf: (hash) => BigInt("0x" + hash),
			isLeaving: () => false,
			present: async (hashes) =>
				new Set(hashes.filter((hash) => this.log.has(hash))),
			send: async (to, hashes) => {
				this.sent.push({ to, hashes });
				if (this.delivers(hashes)) {
					void wait(LATENCY_MS).then(() =>
						network.get(to)?.receive(this.name, hashes),
					);
				}
			},
			ask: async (to, question) => {
				this.asked.push(question);
				const peer = network.get(to);
				if (!peer?.answers) {
					await wait(ANSWER_TIMEOUT_MS);
					return;
				}
				await wait(LATENCY_MS);
				const received = deserialize(serialize(question), TransportMessage);
				const answer = await peer.repair.answer(
					this.name,
					received as typeof question,
				);
				return answer.states;
			},
			isReady: (peer) => this.ready && !this.unknown.has(peer),
			compareAfter: () => 0,
			onError: (error) => this.errors.push(error),
		});
	}

	add(hashes: Iterable<string>) {
		for (const hash of hashes) this.log.add(hash);
		return this;
	}

	receive(from: string, hashes: string[]) {
		const taken = hashes.filter((hash) => this.takes(hash));
		this.add(taken);
		this.repair.received(from, taken);
		this.network.get(from)?.repair.confirm(this.name, taken);
	}

	sentTo(peer: string) {
		return this.sent.flatMap(({ to, hashes }) => (to === peer ? hashes : []));
	}

	get offered() {
		return this.asked.flatMap((question) =>
			question instanceof OfferEntries ? [...question.keys] : [],
		);
	}
}

describe("repair", () => {
	let clock: sinon.SinonFakeTimers;
	let devices: Map<string, Device>;

	const device = (name: string, positionBits?: 32 | 64) =>
		new Device(name, devices, positionBits);

	const expectSame = (a: Device, b: Device) =>
		expect([...a.log].sort()).to.deep.equal([...b.log].sort());

	beforeEach(() => {
		clock = sinon.useFakeTimers({
			now: 1e12,
			toFake: ["setTimeout", "clearTimeout", "Date"],
		});
		devices = new Map();
	});

	afterEach(() => {
		for (const { repair, errors } of devices.values()) {
			repair.close();
			expect(errors).to.deep.equal([]);
		}
		clock.restore();
	});

	it("sends a new device every entry once", async () => {
		const a = device("a").add(entries(0, 20_000));
		const b = device("b");
		a.repair.compare("b");
		b.repair.compare("a");
		await clock.tickAsync(5_000);
		expectSame(a, b);
		expect(a.sentTo("b")).to.have.length(20_000);
		expect(b.sent).to.be.empty;
	});

	it("offers nothing to a device that has the same entries", async () => {
		const a = device("a").add(entries(0, 20_000));
		device("b").add(entries(0, 20_000));
		a.repair.compare("b");
		await clock.tickAsync(5_000);
		expect(a.offered).to.be.empty;
		expect(a.sent).to.be.empty;
		const bytes = a.asked.reduce((sum, q) => sum + serialize(q).length, 0);
		expect(bytes).to.be.within(1, 10_000);
	});

	for (const positionBits of [32, 64] as const) {
		it(`finds what each device lacks with ${positionBits}-bit positions`, async () => {
			const a = device("a", positionBits).add(entries(0, 5_010));
			const b = device("b", positionBits).add(entries(10, 5_020));
			a.repair.compare("b");
			b.repair.compare("a");
			await clock.tickAsync(5_000);
			expectSame(a, b);
			expect(a.sentTo("b")).to.have.members(entries(0, 10));
			expect(b.sentTo("a")).to.have.members(entries(5_010, 5_020));
			expect(a.offered.length).to.be.lessThan(1_000);
		});
	}

	it("tells entries at the same position apart", async () => {
		const at = (low: bigint) => hashOf((7n << 32n) | low);
		const a = device("a", 32).add([at(1n), at(2n), at(3n)]);
		const b = device("b", 32).add([at(2n), at(4n)]);
		a.repair.compare("b");
		b.repair.compare("a");
		await clock.tickAsync(5_000);
		expectSame(a, b);
		expect(a.sentTo("b")).to.have.members([at(1n), at(3n)]);
		expect(b.sentTo("a")).to.deep.equal([at(4n)]);
	});

	it("offers a partial replica only what it should hold", async () => {
		const all = entries(0, 2_000);
		const assigned = new Set(all.slice(0, 600));
		const a = device("a").add(all);
		const b = device("b").add(all.slice(0, 100));
		a.assigned = (_, hash) => assigned.has(hash);
		a.repair.compare("b");
		await clock.tickAsync(5_000);
		expect([...b.log]).to.have.members([...assigned]);
		expect(a.sentTo("b")).to.have.members(all.slice(100, 600));
	});

	it("sends entries again that got lost", async () => {
		const a = device("a").add(entries(0, 600));
		const b = device("b");
		a.delivers = () => a.sent.length !== 2;
		a.repair.compare("b");
		await clock.tickAsync(5_000);
		expect(b.log.size).to.be.lessThan(600);
		await clock.tickAsync(10_000);
		expectSame(a, b);
		expect(a.sentTo("b")).to.have.length(600 + a.sent[1]!.hashes.length);
	});

	it("sends entries again at once over a new connection", async () => {
		const a = device("a").add(entries(0, 600));
		const b = device("b");
		a.delivers = () => false;
		a.repair.compare("b");
		await clock.tickAsync(100);
		expect(a.sentTo("b")).to.have.length(600);
		a.delivers = () => true;
		a.repair.connected("b");
		await clock.tickAsync(100);
		expectSame(a, b);
		expect(a.sentTo("b")).to.have.length(1_200);
	});

	it("remembers over a new connection what a device was offered", async () => {
		const [extra] = entries(0, 1);
		const a = device("a").add([extra!]);
		const b = device("b");
		a.assigned = () => false;
		a.repair.offer("b", [{ hash: extra!, key: keyAt(0) }], 60_000);
		a.repair.connected("b");
		await clock.tickAsync(100);
		expectSame(a, b);
	});

	it("does not get an entry from two devices", async () => {
		const a = device("a").add(entries(0, 3_000));
		const b = device("b").add(entries(1_000, 4_000));
		const c = device("c");
		a.repair.compare("c");
		b.repair.compare("c");
		await clock.tickAsync(5_000);
		expect(c.log.size).to.equal(4_000);
		expect(a.sentTo("c").length + b.sentTo("c").length).to.equal(4_000);
	});

	it("answers a device at once, and then waits for what it sends", async () => {
		const a = device("a").add(entries(0, 100));
		const b = device("b").add(entries(0, 100));
		const c = device("c");
		c.unknown.add("a");
		a.delivers = () => false;
		a.repair.compare("c");
		await clock.tickAsync(100);
		expect(a.sentTo("c")).to.have.length(100);
		c.unknown.clear();
		c.repair.connected("a");
		b.repair.compare("c");
		await clock.tickAsync(5_000);
		expect(b.sent).to.be.empty;
		await clock.tickAsync(20_000);
		expectSame(b, c);
	});

	for (const again of ["sends something", "comes back"]) {
		it(`waits for a device that was late again once it ${again}`, async () => {
			const a = device("a").add(entries(0, 100));
			const c = device("c");
			a.delivers = () => false;
			a.repair.compare("c");
			await clock.tickAsync(11_000);
			expect(a.sentTo("c")).to.have.length(200);
			expect(c.repair.senders()).to.be.empty;
			if (again === "sends something") {
				a.delivers = () => true;
				await clock.tickAsync(20_000);
				expectSame(a, c);
				a.delivers = () => false;
				a.add(entries(100, 200)).repair.compare("c");
			} else {
				c.repair.forget("a");
				a.repair.connected("c");
			}
			await clock.tickAsync(100);
			expect(c.repair.senders()).to.deep.equal(["a"]);
		});
	}

	it("does not wait for entries from a device that may not replicate", async () => {
		const a = device("a").add(entries(0, 100));
		const b = device("b").add(entries(0, 100));
		const c = device("c");
		c.unknown.add("a");
		a.delivers = () => false;
		a.repair.compare("c");
		await clock.tickAsync(100);
		expect(a.sentTo("c")).to.have.length(100);
		expect(c.repair.senders()).to.be.empty;
		b.repair.compare("c");
		await clock.tickAsync(100);
		expectSame(b, c);
	});

	it("gets entries from another device when the first one leaves", async () => {
		const a = device("a").add(entries(0, 3_000));
		const b = device("b").add(entries(0, 3_000));
		const c = device("c");
		a.delivers = () => a.sent.length < 3;
		a.repair.compare("c");
		await clock.tickAsync(LATENCY_MS * 4);
		b.repair.compare("c");
		await clock.tickAsync(1_000);
		expect(c.log.size).to.be.within(1, 2_999);
		a.repair.close();
		c.repair.forget("a");
		await clock.tickAsync(10_000);
		expectSame(b, c);
	});

	it("offers an entry that is on its way only if it is not confirmed", async () => {
		const [confirmed, lost] = entries(0, 2);
		const a = device("a").add([confirmed, lost]);
		const b = device("b").add([confirmed]);
		a.repair.offer("b", [confirmed, lost].map(toHeld), 500);
		await clock.tickAsync(100);
		a.repair.confirm("b", [confirmed]);
		await clock.tickAsync(350);
		expect(a.asked).to.be.empty;
		await clock.tickAsync(1_000);
		expect(a.offered).to.deep.equal([toHeld(lost).key]);
		expect(a.sentTo("b")).to.deep.equal([lost]);
		expectSame(a, b);
	});

	it("asks at once about entries that were on their way at the same time", async () => {
		const sent = entries(0, 100);
		const a = device("a").add(sent);
		device("b").add(sent);
		for (const hash of sent) {
			a.repair.offer("b", [toHeld(hash)], 500);
			await clock.tickAsync(10);
		}
		await clock.tickAsync(1_000);
		expect(a.offered).to.have.length(100);
		expect(a.asked).to.have.length.within(4, 5);
	});

	it("does not send an entry that was removed meanwhile", async () => {
		const [kept, removed] = entries(0, 2);
		const a = device("a").add([kept, removed]);
		device("b");
		a.repair.offer("b", [kept, removed].map(toHeld), 500);
		await clock.tickAsync(100);
		a.log.delete(removed);
		await clock.tickAsync(60_000);
		expect(a.sentTo("b")).to.deep.equal([kept]);
		expect(a.offered).to.have.members(
			[kept, removed].map((h) => toHeld(h).key),
		);
	});

	it("gives a busy device time to confirm", async () => {
		const appended = entries(0, 100);
		const a = device("a").add(appended);
		device("b").add(appended);
		a.repair.offer("b", appended.map(toHeld), 500);
		for (const hash of appended) {
			await clock.tickAsync(100);
			a.repair.confirm("b", [hash]);
		}
		await clock.tickAsync(1_000);
		expect(a.asked).to.be.empty;
	});

	it("offers a lost entry to a device that is always busy", async () => {
		const [lost] = entries(0, 1);
		const a = device("a").add([lost]);
		const b = device("b");
		a.repair.offer("b", [toHeld(lost)], 500);
		for (let i = 0; i < 400; i++) {
			await clock.tickAsync(100);
			a.repair.confirm("b", entries(1_000 + i, 1_001 + i));
		}
		expectSame(a, b);
	});

	it("compares all entries when too many are offered one by one", async () => {
		const count = MAX_OFFERED_ENTRIES * 2;
		const a = device("a").add(entries(0, count));
		const b = device("b");
		for (const hash of a.log) a.repair.offer("b", [toHeld(hash)], 500);
		await clock.tickAsync(20_000);
		expectSame(a, b);
		expect(a.sentTo("b")).to.have.length(count);
	});

	it("offers what one device lacks to the devices that follow", async () => {
		const [entry] = entries(0, 1);
		const a = device("a").add([entry]);
		const [b, c, d] = ["b", "c", "d"].map((name) => device(name));
		d!.add([entry]);
		device("e");
		a.repair.offer("b", [toHeld(entry)], 500, ["c", "d", "e"]);
		await clock.tickAsync(1_000);
		expect(a.sent.map(({ to }) => to)).to.deep.equal(["b", "c"]);
		for (const other of [b!, c!, d!]) expectSame(a, other);
		// The one that has it knows about those after it.
		expect(a.asked).to.have.length(3);
	});

	it("goes on to the devices that follow over a new connection", async () => {
		const [entry] = entries(0, 1);
		const a = device("a").add([entry]);
		device("b");
		const c = device("c");
		a.repair.offer("b", [toHeld(entry)], 500, ["c"]);
		a.repair.connected("b");
		await clock.tickAsync(1_000);
		expectSame(a, c);
	});

	it("compares all entries with the devices that follow when there are many", async () => {
		const count = MAX_OFFERED_ENTRIES * 2;
		const a = device("a").add(entries(0, count));
		const others = ["b", "c"].map((name) => device(name));
		for (const hash of a.log) a.repair.offer("b", [toHeld(hash)], 500, ["c"]);
		await clock.tickAsync(30_000);
		for (const other of others) expectSame(a, other);
	});

	it("stops sending an entry that the other device does not take", async () => {
		const [taken, refused] = entries(0, 2);
		const a = device("a").add([taken, refused]);
		const b = device("b");
		b.takes = (hash) => hash === taken;
		a.repair.compare("b");
		await clock.tickAsync(3_600_000);
		expect([...b.log]).to.deep.equal([taken]);
		expect(a.sentTo("b").filter((hash) => hash === taken)).to.have.length(1);
		expect(a.sentTo("b").filter((hash) => hash === refused)).to.have.length(5);
	});

	it("does not send an entry again that a device should no longer hold", async () => {
		const [hash] = entries(0, 1);
		const a = device("a").add([hash]);
		device("b").takes = () => false;
		a.repair.offer("b", [toHeld(hash)]);
		await clock.tickAsync(100);
		expect(a.sentTo("b")).to.deep.equal([hash]);
		a.repair.withdraw(hash, (peer) => peer === "b");
		await clock.tickAsync(600_000);
		expect(a.sentTo("b")).to.deep.equal([hash]);
	});

	it("knows who is sending entries", async () => {
		const a = device("a").add(entries(0, 10));
		const b = device("b");
		a.delivers = () => false;
		a.repair.compare("b");
		await clock.tickAsync(100);
		expect(b.repair.senders()).to.deep.equal(["a"]);
		expect(a.repair.senders()).to.be.empty;
		a.delivers = () => true;
		await clock.tickAsync(11_000);
		expectSame(a, b);
		expect(b.repair.senders()).to.be.empty;
	});

	it("limits how much is on its way", async () => {
		const a = device("a").add(entries(0, 8_000));
		const b = device("b");
		a.delivers = () => false;
		a.repair.compare("b");
		await clock.tickAsync(5_000);
		expect(a.sentTo("b").length).to.be.within(2_048, 2_048 + 256);
		a.delivers = () => true;
		await clock.tickAsync(60_000);
		expectSame(a, b);
	});

	it("asks a device that does not answer less and less often", async () => {
		const a = device("a").add(entries(0, 10));
		const b = device("b");
		b.answers = false;
		a.repair.compare("b");
		await clock.tickAsync(600_000);
		expect(a.asked.length).to.be.within(5, 20);
		b.answers = true;
		a.repair.retry("b");
		await clock.tickAsync(ANSWER_TIMEOUT_MS + 100);
		expectSame(a, b);
	});

	it("waits until the other device is ready", async () => {
		const a = device("a").add(entries(0, 10));
		const b = device("b");
		a.ready = false;
		a.repair.compare("b");
		await clock.tickAsync(30_000);
		expect(a.asked).to.be.empty;
		a.ready = true;
		a.repair.retry("b");
		await clock.tickAsync(100);
		expectSame(a, b);
	});

	it("still compares while new entries keep arriving", async () => {
		const missing = entries(0, 10);
		const a = device("a").add(missing);
		const b = device("b");
		a.repair.compare("b");
		for (let i = 0; i < 400; i++) {
			const [hash] = entries(1_000 + i, 1_001 + i);
			a.add([hash]);
			b.add([hash]);
			a.repair.offer("b", [toHeld(hash)], 500);
			await clock.tickAsync(50);
			a.repair.confirm("b", [hash]);
		}
		expectSame(a, b);
		expect(a.sentTo("b")).to.have.members(missing);
	});

	it("does nothing for a device that left", async () => {
		const a = device("a").add(entries(0, 5_000));
		device("b");
		a.repair.compare("b");
		await clock.tickAsync(LATENCY_MS * 3);
		a.repair.forget("b");
		const { length } = a.sent;
		expect(length).to.be.greaterThan(0);
		await clock.tickAsync(60_000);
		expect(a.sent).to.have.length(length);
		a.repair.close();
		a.repair.compare("b");
		await clock.tickAsync(60_000);
		expect(a.sent).to.have.length(length);
	});

	it("does not answer a question that makes no sense", async () => {
		const a = device("a").add(entries(0, 100));
		const answer = async (question: CompareBuckets | OfferEntries) =>
			(await a.repair.answer("b", question)).states.length;
		const sums = (length: number) => new BigUint64Array(length);
		for (const question of [
			new CompareBuckets({ bits: 33, first: 0, sums: sums(1) }),
			new CompareBuckets({ bits: 1, first: 1, sums: sums(2) }),
			new CompareBuckets({ bits: 20, first: 0, sums: sums(257) }),
			new OfferEntries({ keys: sums(MAX_OFFERED_ENTRIES + 1) }),
		]) {
			expect(await answer(question)).to.equal(0);
		}
		expect(
			await answer(new CompareBuckets({ bits: 1, first: 0, sums: sums(2) })),
		).to.equal(2);
	});
});

const toHeld = (hash: string): HeldEntry => ({
	hash,
	key: BigInt("0x" + hash),
});
