import { create as createSimpleIndexer } from "@peerbit/indexer-simple";
import type { TrimOptions } from "@peerbit/log";
import {
	NativeBackboneCoordinatePersistence,
	NativeBackboneMemoryCoordinatePersistenceStore,
} from "@peerbit/native-backbone";
import { TestSession } from "@peerbit/test-utils";
import { delay } from "@peerbit/time";
import { expect } from "chai";
import { createRustPeerbitOptions } from "peerbit/rust";
import { Documents, policy, transform } from "../src/index.js";
import { Document, TestStore } from "./data.js";

const engines = {
	sqlite: { options: () => undefined, args: () => ({}) },
	simple: {
		options: () => ({ indexer: createSimpleIndexer }),
		args: () => ({}),
	},
	rust: { options: createRustPeerbitOptions, args: () => ({}) },
	"rust native": {
		options: createRustPeerbitOptions,
		args: () => ({
			mode: "native" as const,
			nativeGraph: true,
			nativeBackbone: {
				optional: false,
				documentIndex: true,
				coordinatePersistence: new NativeBackboneCoordinatePersistence(
					new NativeBackboneMemoryCoordinatePersistenceStore(),
					{ flushOnAppend: false },
				),
			},
			canPerform: policy.allowAll<Document>(),
			index: { type: Document, transform: transform.identity<Document>() },
		}),
	},
};

describe("removed entries", () => {
	for (const [engine, { options, args }] of Object.entries(engines)) {
		for (const observed of [false, true]) {
			describe(`${engine}${observed ? ", observed" : ""}`, () => {
				let session: TestSession;
				let store: TestStore;
				let changes: string[];

				const open = async (trim?: TrimOptions) => {
					store = await session.peers[0].open(
						new TestStore({ docs: new Documents<Document>() }),
						{
							args: {
								replicate: { factor: 1 },
								...(trim && { log: { trim } }),
								...args(),
							},
						},
					);
					changes = [];
					if (observed) {
						store.docs.events.addEventListener("change", ({ detail }) => {
							changes.push(
								...detail.added.map(({ name }) => `+${name}`),
								...detail.removed.map(({ name }) => `-${name}`),
							);
						});
					}
				};
				const put = async (id: string, name = id, unique = false) =>
					(await store.docs.put(new Document({ id, name }), { unique })).entry;
				const expectNames = async (names: Record<string, string>) => {
					const documents = await store.docs.index
						.iterate({}, { local: true, remote: false })
						.all();
					expect(
						Object.fromEntries(documents.map(({ id, name }) => [id, name])),
					).to.deep.equal(names);
				};
				const expectChanges = (...expected: string[]) =>
					expect(changes).to.deep.equal(observed ? expected : []);

				beforeEach(async () => {
					session = await TestSession.connected(1, options());
				});

				afterEach(() => session.stop());

				it("keeps a document until the version that it shows is removed", async () => {
					await open({ type: "length", to: 3 });
					await put("a", "a1");
					await put("a", "a2");
					await put("b");
					await put("c");
					await expectNames({ a: "a2", b: "b", c: "c" });
					await put("d");
					await expectNames({ b: "b", c: "c", d: "d" });
					expectChanges("+a1", "+a2", "+b", "+c", "+d", "-a2");
				});

				it("keeps a version that was written independently", async () => {
					await open();
					const older = await put("a", "older", true);
					const newer = await put("a", "newer", true);
					await store.docs.log.log.remove(older);
					await expectNames({ a: "newer" });
					await store.docs.log.log.remove(newer);
					await expectNames({});
					expectChanges("+older", "+newer", "-newer");
				});

				it("keeps a document that was put again when its delete is removed", async () => {
					await open({ type: "length", to: 3 });
					await put("a", "a1");
					await store.docs.del("a");
					await put("a", "a2", true);
					await put("b");
					await put("c");
					await expectNames({ a: "a2", b: "b", c: "c" });
					expectChanges("+a1", "-a1", "+a2", "+b", "+c");
				});

				it("removes documents whose entries are not in memory", async () => {
					await open({ type: "length", to: 2 });
					await put("a");
					await put("b");
					(store.docs.log.log.entryIndex as any).cache.clear();
					await put("c");
					await expectNames({ b: "b", c: "c" });
				});

				it("removes documents that got too old when another is deleted", async function () {
					if (engine === "rust native") {
						this.skip(); // trims by length only
					}
					await open({ type: "time", maxAge: 50 });
					await put("a");
					await put("b");
					await delay(100);
					await store.docs.del("b");
					await expectNames({});
				});

				it("leaves no document behind when a delete pushes its entry out", async () => {
					await open({ type: "length", to: 2 });
					await put("a");
					await put("b");
					await store.docs.del("b");
					const rows = await store.docs.index.index.iterate().all();
					for (const { value } of rows) {
						expect(await store.docs.log.log.has(value.__context.head)).to.be
							.true;
					}
				});

				it("removes the documents that a batch replaces", async () => {
					await open({ type: "length", to: 2 });
					const putMany = (...ids: string[]) =>
						store.docs.putMany(
							ids.map((id) => new Document({ id, name: id })),
							{ unique: true },
						);
					await putMany("a", "b");
					await putMany("c", "d");
					await expectNames({ c: "c", d: "d" });
				});
			});
		}
	}
});
