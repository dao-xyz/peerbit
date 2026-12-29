import { field, variant, vec } from "@dao-xyz/borsh";
import { AccessError } from "@peerbit/crypto";
import { toId } from "@peerbit/indexer-interface";
import { type Entry, Timestamp } from "@peerbit/log";
import { TestSession } from "@peerbit/test-utils";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import sinon from "sinon";
import { Documents, type Operation } from "../src/index.js";
import type { DocumentTransformFacts } from "../src/transform.js";
import { Document, TestStore } from "./data.js";

@variant("received_projection")
class Projection {
	@field({ type: "string" })
	id: string;

	@field({ type: "string" })
	name: string;

	@field({ type: vec("string") })
	tags: string[];

	constructor(document: Document) {
		this.id = document.id;
		this.name = document.name ?? "";
		this.tags = document.tags;
	}
}

describe("received documents", () => {
	let session: TestSession;

	beforeEach(async () => {
		session = await TestSession.connected(2);
	});

	afterEach(async () => {
		sinon.restore();
		await session.stop();
	});

	const receive = (
		store: TestStore<any>,
		entries: Entry<Operation>[],
	): Promise<void> =>
		store.docs.handleChanges({
			added: entries.map((entry) => ({ head: true, entry })),
			removed: [],
		});

	const getName = async (store: TestStore<any>, id = "1") =>
		(await store.docs.index.get(id, { local: true, remote: false }))?.name;

	/** Two versions of a document whose writers did not know of each other. */
	const writeVersions = async (
		store: TestStore<any>,
		id = "1",
	): Promise<Record<"older" | "newer", Entry<Operation>>> => {
		const write = async (name: string) =>
			(
				await store.docs.put(new Document({ id, name }), {
					target: "none",
					unique: true,
				})
			).entry;
		return { older: await write("older"), newer: await write("newer") };
	};

	const openStores = async (properties: { immutable?: boolean } = {}) => {
		const args = { replicate: false } as const;
		const source = await session.peers[0].open(
			new TestStore({ docs: new Documents<Document>(properties) }),
			{ args },
		);
		const target = await session.peers[1].open(source.clone(), { args });
		return { source, target };
	};

	it("writes the documents of a change together", async () => {
		const transformed: string[] = [];
		const signed: boolean[] = [];
		const source = await session.peers[0].open(
			new TestStore<Projection>({
				docs: new Documents<Document, Projection>(),
			}),
			{
				args: {
					replicate: false,
					index: { type: Projection, transform: (doc) => new Projection(doc) },
				},
			},
		);
		const target = await session.peers[1].open(source.clone(), {
			args: {
				replicate: false,
				index: {
					type: Projection,
					transform: async (
						document: Document,
						_context,
						facts?: DocumentTransformFacts,
					) => {
						transformed.push(document.id);
						signed.push(
							facts!.entryPublicKeys![0]!.equals(
								source.node.identity.publicKey,
							),
						);
						await Promise.resolve();
						return new Projection(document);
					},
				},
			},
		});
		const events: string[][] = [];
		target.docs.events.addEventListener("change", (event) => {
			events.push(event.detail.added.map(({ id, name }) => `${id} ${name}`));
		});
		const index = target.docs.index.index;
		const put = sinon.spy(index, "put");
		const putBatch = sinon.spy(index, "putBatch");
		const get = sinon.spy(index, "get");
		const getMany = sinon.spy(index, "getMany");

		const write = async (names: Record<string, string>) =>
			(
				await source.docs.putMany(
					Object.entries(names).map(
						([id, name]) => new Document({ id, name, tags: [name, "tag"] }),
					),
					{ target: "none" },
				)
			).entries;
		await receive(target, await write({ a: "1", b: "1", c: "1" }));
		await receive(target, await write({ d: "1", b: "2", e: "1" }));

		expect(transformed).to.deep.equal(["a", "b", "c", "d", "b", "e"]);
		expect(signed).to.deep.equal(new Array(6).fill(true));
		expect(events).to.deep.equal([
			["a 1", "b 1", "c 1"],
			["d 1", "b 2", "e 1"],
		]);
		expect(
			[putBatch, getMany, put, get].map((spy) => spy.callCount),
		).to.deep.equal([2, 2, 0, 0]);
		expect(await index.getSize()).to.equal(5);
		const replaced = (await index.get(toId("b")))!.value;
		expect([replaced.name, replaced.tags]).to.deep.equal(["2", ["2", "tag"]]);
		expect(replaced.__context.created < replaced.__context.modified).to.be.true;
	});

	for (const [first, second] of [
		["older", "newer"],
		["newer", "older"],
	] as const) {
		it(`keeps the newest version, whether one change has them or two at once: ${first} first`, async () => {
			const { source, target } = await openStores();
			const inOne = await writeVersions(source, "in one");
			await receive(target, [inOne[first], inOne[second]]);
			expect(await getName(target, "in one")).to.equal("newer");

			const atOnce = await writeVersions(source, "at once");
			await Promise.all([
				receive(target, [atOnce[first]]),
				receive(target, [atOnce[second]]),
			]);
			expect(await getName(target, "at once")).to.equal("newer");
		});
	}

	it("deletes what the same change puts before, and not what it puts after", async () => {
		const { source, target } = await openStores();
		const options = { target: "none", unique: true } as const;
		const first = new Document({ id: "1", name: "first" });
		const { entry: put } = await source.docs.put(first, options);
		const { entry: del } = await source.docs.del("1", { target: "none" });
		const second = new Document({ id: "1", name: "second" });
		const { entry: putAgain } = await source.docs.put(second, options);

		await receive(target, [put, del]);
		expect(await getName(target)).to.equal(undefined);
		await receive(target, [put, del, putAgain]);
		expect(await getName(target)).to.equal("second");
	});

	it("keeps the oldest version of an immutable document", async () => {
		const { source, target } = await openStores({ immutable: true });
		const write = async (store: TestStore, name: string) =>
			(
				await store.docs.put(new Document({ id: "1", name }), {
					target: "none",
				})
			).entry;
		const older = await write(source, "older");
		const newer = await write(target, "newer");
		expect(await getName(target)).to.equal("newer");
		await receive(target, [older]);
		expect(await getName(target)).to.equal("older");
		await receive(target, [newer]);
		expect(await getName(target)).to.equal("older");
	});

	it("shows the newest versions to a new device", async () => {
		const args = {
			replicate: { factor: 1 },
			sync: { rawExchangeHeads: true },
		} as const;
		const source = await session.peers[0].open(
			new TestStore({ docs: new Documents<Document>() }),
			{ args },
		);
		const ids = Array.from({ length: 20 }, (_, i) => `document ${i}`);
		for (const id of ids) {
			await writeVersions(source, id);
		}
		const target = await session.peers[1].open(source.clone(), { args });
		const changes = sinon.spy(target.docs, "handleChanges");
		await waitForResolved(async () => {
			expect(target.docs.log.log.length).to.equal(2 * ids.length);
			expect(await target.docs.index.getSize()).to.equal(ids.length);
		});
		expect(
			await Promise.all(ids.map((id) => getName(target, id))),
		).to.deep.equal(ids.map(() => "newer"));
		expect(changes.callCount).to.be.lessThan(ids.length);
	});

	it("keeps a newer version that arrives while an older one is put", async () => {
		const { source, target } = await openStores();
		const newer = await source.docs.put(
			new Document({ id: "1", name: "newer" }),
			{
				target: "none",
				meta: {
					timestamp: new Timestamp({
						wallTime: BigInt(Date.now() + 60_000) * 1_000_000n,
					}),
				},
			},
		);
		const docs = target.docs as any;
		const index = docs.handlePreparedPlainPutCommit.bind(docs);
		const committed = sinon
			.stub(docs, "handlePreparedPlainPutCommit")
			.callsFake(async (commit) => {
				await receive(target, [newer.entry]);
				return index(commit);
			});
		await target.docs.put(new Document({ id: "1", name: "older" }), {
			target: "none",
		});
		expect(committed.callCount).to.equal(1);
		expect(await getName(target)).to.equal("newer");
	});

	it("propagates falsy projection failures even alongside access denials", async () => {
		const { source, target } = await openStores();
		const index = target.docs.index as any;
		index.transformerIsIdentity = false;
		const failures = new Map<string, unknown>();
		index.transformer = async (document: Document) => {
			if (failures.has(document.id)) throw failures.get(document.id);
			return document;
		};
		const { entries } = await source.docs.putMany(
			["denied", "failed", "later"].map((id) => new Document({ id })),
			{ target: "none" },
		);
		failures.set("denied", new AccessError());
		failures.set("later", new Error("later failure"));
		const [denied, failed, later] = entries;
		await receive(target, [denied!]);
		for (const reason of [undefined, null, false, 0, "", NaN]) {
			failures.set("failed", reason);
			for (const batch of [
				[failed!],
				[denied!, failed!, later!],
				[failed!, denied!],
			]) {
				const [result] = await Promise.allSettled([receive(target, batch)]);
				expect(result).to.deep.equal({ status: "rejected", reason });
			}
		}
	});

	for (const [step, failure] of [
		["transform", new Error("transform failed")],
		["storage", new Error("storage failed")],
		["storage", undefined],
	] as const) {
		const reason = failure === undefined ? " without a reason" : "";
		it(`indexes the others when the ${step} of one document fails${reason}`, async () => {
			const { source, target } = await openStores();
			const index = target.docs.index as any;
			if (step === "transform") {
				index.transformerIsIdentity = false;
				index.transformer = async (document: Document) => {
					if (document.id === "failing") throw failure;
					return document;
				};
			} else {
				const putUnlocked = index.index.putUnlocked.bind(index.index);
				index.index.putUnlocked = async (row: Document, options: unknown) => {
					await putUnlocked(row, options);
					if (row.id === "failing") throw failure;
				};
			}
			const { entries } = await source.docs.putMany(
				["before", "failing", "after"].map(
					(id) => new Document({ id, name: id, tags: ["tag"] }),
				),
				{ target: "none" },
			);
			const [result] = await Promise.allSettled([receive(target, entries)]);
			expect(result?.status).to.equal("rejected");
			if (result?.status === "rejected")
				expect(result.reason).to.equal(failure);
			expect(
				await Promise.all(
					["before", "failing", "after"].map((id) => getName(target, id)),
				),
			).to.deep.equal(["before", undefined, "after"]);
		});
	}
});
