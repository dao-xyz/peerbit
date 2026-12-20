import { field, variant, vec } from "@dao-xyz/borsh";
import { StringMatch, id, toId } from "@peerbit/indexer-interface";
import { expect } from "chai";
import { SQLiteIndex, SQLiteIndices } from "../src/engine.js";
import { create } from "../src/index.js";
import type { Database } from "../src/types.js";
import { setup } from "./utils.js";

@variant("sqlite_put_batch_document")
class BatchDocument {
	@id({ type: "string" })
	id: string;

	@field({ type: Uint8Array })
	bytes: Uint8Array;

	@field({ type: "string" })
	label: string;

	@field({ type: vec("string") })
	tags: string[];

	@field({ type: vec("u32") })
	values: number[];

	constructor(properties: {
		id: string;
		bytes?: Uint8Array;
		label?: string;
		tags?: string[];
		values?: number[];
	}) {
		this.id = properties.id;
		this.bytes = properties.bytes ?? new Uint8Array();
		this.label = properties.label ?? "";
		this.tags = properties.tags ?? [];
		this.values = properties.values ?? [];
	}
}

const expectRejected = async (promise: Promise<unknown>) => {
	try {
		await promise;
	} catch (error) {
		return error;
	}
	throw new Error("Expected promise to reject");
};

const within = async <T>(promise: Promise<T>, label: string): Promise<T> => {
	let timer: ReturnType<typeof setTimeout> | undefined;
	try {
		return await Promise.race([
			promise,
			new Promise<never>((_, reject) => {
				timer = setTimeout(
					() => reject(new Error(`Timed out: ${label}`)),
					5_000,
				);
			}),
		]);
	} finally {
		clearTimeout(timer);
	}
};

const pauseFirstSavepoint = (database: Database) => {
	const originalExec = database.exec.bind(database);
	let release!: () => void;
	const gate = new Promise<void>((resolve) => {
		release = resolve;
	});
	let markStarted!: () => void;
	const started = new Promise<void>((resolve) => {
		markStarted = resolve;
	});
	let paused = false;
	database.exec = async (sql: string) => {
		const result = await originalExec(sql);
		if (!paused && sql.startsWith("SAVEPOINT peerbit_put_batch_")) {
			paused = true;
			markStarted();
			await gate;
		}
		return result;
	};
	return {
		release,
		started,
		restore: () => {
			database.exec = originalExec;
		},
	};
};

describe("SQLite bounded vector inserts", () => {
	const tags = (length: number) =>
		Array.from({ length }, (_, i) => `chunk-${i % 997}`);

	it("preserves order and duplicates across the SQLite variable limit", async () => {
		const { store } = await setup<BatchDocument>({ schema: BatchDocument });
		// Four parameters per child used to exceed 32,766 at 8,192 tags.
		const doc = new BatchDocument({ id: "version", tags: tags(8_191) });
		await store.put(doc);
		expect((await store.get(toId(doc.id)))?.value.tags).to.deep.equal(doc.tags);

		doc.tags = tags(8_192);
		await store.putBatch!([doc]);
		expect((await store.get(toId(doc.id)))?.value.tags).to.deep.equal(doc.tags);

		doc.tags = tags(16_387);
		await store.withOrderedWriteSession!(async (session) => {
			await session.put(doc);
			expect((await session.get(toId(doc.id)))?.value.tags).to.deep.equal(
				doc.tags,
			);
		});
		expect((await store.get(toId(doc.id)))?.value.tags).to.deep.equal(doc.tags);
	});

	it("reuses a bounded set of statements across different vector lengths", async () => {
		const { indices, store } = await setup<BatchDocument>({
			schema: BatchDocument,
		});
		const database = (indices as SQLiteIndices).properties.db;
		const initial = database.statements.size;
		for (let length = 2; length <= 128; length++) {
			await store.put(new BatchDocument({ id: "version", tags: tags(length) }));
		}
		// The browser proxy can cache a statement under both its key and its id.
		expect(database.statements.size - initial).to.be.at.most(24);
		expect((await store.get(toId("version")))?.value.tags).to.deep.equal(
			tags(128),
		);
	});

	for (const mode of ["put", "putBatch", "ordered"] as const) {
		it(`rolls back earlier child chunks on a late ${mode} failure`, async () => {
			const { indices, store } = await setup<BatchDocument>({
				schema: BatchDocument,
			});
			const database = (indices as SQLiteIndices).properties.db;
			const table = [
				...(store as SQLiteIndex<BatchDocument>).tables.values(),
			].find((t) => t.parentPath?.at(-1) === "tags")!;
			const old = new BatchDocument({
				id: "version",
				label: "old",
				tags: ["old-tag"],
			});
			const replacement = new BatchDocument({ id: old.id, tags: tags(8_193) });
			const prefix = new BatchDocument({ id: "prefix" });
			await store.put(old);
			await database.exec(`CREATE TRIGGER fail_last_tag BEFORE INSERT ON ${table.name}
				WHEN NEW.__index = 8192 BEGIN SELECT RAISE(ABORT, 'late tag'); END;`);
			const write = async () => {
				if (mode === "put") return store.put(replacement);
				if (mode === "putBatch") return store.putBatch!([prefix, replacement]);
				return store.withOrderedWriteSession!(async (session) => {
					await session.put(prefix);
					await session.put(replacement);
				});
			};
			expect(String(await expectRejected(write()))).to.include("late tag");
			expect((await store.get(toId(old.id)))?.value).to.deep.equal(old);
			expect((await store.get(toId(prefix.id)))?.value).to.deep.equal(
				mode === "ordered" ? prefix : undefined,
			);
			await database.exec("DROP TRIGGER fail_last_tag");
			await store.put(replacement);
			expect((await store.get(toId(old.id)))?.value.tags).to.deep.equal(
				replacement.tags,
			);
		});
	}
});

describe("SQLite single put", () => {
	it("rolls back a new row when a later nested field fails", async () => {
		const { store } = await setup<BatchDocument>({ schema: BatchDocument });
		const failure = new Error("later nested field failed");
		const value = new BatchDocument({ id: "failed", tags: ["first-child"] });
		Object.defineProperty(value, "values", {
			get: () => {
				throw failure;
			},
		});

		expect(await expectRejected(Promise.resolve(store.put(value)))).to.equal(
			failure,
		);
		expect(await store.get(toId(value.id))).to.equal(undefined);
		expect(await store.getSize()).to.equal(0);

		const valid = new BatchDocument({
			id: value.id,
			tags: ["complete"],
			values: [1, 2],
		});
		await store.put(valid);
		expect((await store.get(toId(value.id)))?.value).to.deep.equal(valid);
	});

	for (const replace of [true, false]) {
		it(`restores the full previous row after a failed replacement (replace=${replace})`, async () => {
			const { store } = await setup<BatchDocument>({ schema: BatchDocument });
			const previous = new BatchDocument({
				id: "existing",
				label: "previous",
				bytes: new Uint8Array([1, 2]),
				tags: ["previous-child"],
				values: [3, 4],
			});
			await store.put(previous);
			const failure = new Error("replacement nested field failed");
			const replacement = new BatchDocument({
				id: previous.id,
				label: "replacement",
				bytes: new Uint8Array([5]),
				tags: ["replacement-child"],
			});
			Object.defineProperty(replacement, "values", {
				get: () => {
					throw failure;
				},
			});

			expect(
				await expectRejected(
					Promise.resolve(store.put(replacement, undefined, { replace })),
				),
			).to.equal(failure);
			expect((await store.get(toId(previous.id)))?.value).to.deep.equal(
				previous,
			);
			expect(await store.getSize()).to.equal(1);
		});
	}
});

describe("SQLite nested write ownership", () => {
	for (const mode of ["put", "putBatch"] as const) {
		it(`${mode} drains a pending child before rollback and releasing another scope`, async () => {
			const { indices, store } = await setup<BatchDocument>({
				schema: BatchDocument,
			});
			const other = await (
				await indices.scope("competitor")
			).init<BatchDocument, never>({ schema: BatchDocument, indexBy: ["id"] });
			const database = (indices as SQLiteIndices).properties.db;
			const tables = [...(store as SQLiteIndex<BatchDocument>).tables.values()];
			const tags = tables.find((table) => table.parentPath?.at(-1) === "tags");
			expect(tags).not.to.equal(undefined);
			const statement = database.statements.get(`${tags!.name}_put`)!;
			expect(statement).not.to.equal(undefined);
			const originalGet = statement.get;
			const originalExec = database.exec;
			let release!: () => void;
			const gate = new Promise<void>((resolve) => (release = resolve));
			let started!: () => void;
			const childStarted = new Promise<void>((resolve) => (started = resolve));
			let finished!: () => void;
			const childFinished = new Promise<void>(
				(resolve) => (finished = resolve),
			);
			let childCalls = 0;
			statement.get = async (...args) => {
				childCalls++;
				started();
				try {
					await gate;
					return await originalGet.apply(statement, args);
				} finally {
					finished();
				}
			};
			let rollbackStarted = false;
			database.exec = (sql) => {
				if (sql.startsWith("ROLLBACK TO SAVEPOINT")) rollbackStarted = true;
				return originalExec.call(database, sql);
			};
			const failure = new Error("sibling failed while child was pending");
			const value = new BatchDocument({
				id: "failed",
				tags: ["pending-child"],
			});
			let failureSeen = false;
			Object.defineProperty(value, "values", {
				get: () => {
					failureSeen = true;
					throw failure;
				},
			});
			let operationSettled = false;
			const operation = Promise.resolve(
				mode === "put" ? store.put(value) : store.putBatch!([value]),
			).then(
				() => {
					operationSettled = true;
					return undefined;
				},
				(error) => {
					operationSettled = true;
					return error;
				},
			);
			let competitor: Promise<unknown> | undefined;
			try {
				await within(childStarted, "nested child statement starting");
				expect(childCalls).to.equal(1);
				expect(failureSeen).to.equal(true);
				let competitorSettled = false;
				const otherValue = new BatchDocument({
					id: "other",
					tags: ["complete"],
					values: [1, 2],
				});
				competitor = Promise.resolve(other.put(otherValue)).then(
					() => {
						competitorSettled = true;
						return undefined;
					},
					(error) => {
						competitorSettled = true;
						return error;
					},
				);
				await new Promise((resolve) => setTimeout(resolve, 20));
				expect({
					operationSettled,
					rollbackStarted,
					competitorSettled,
				}).to.deep.equal({
					operationSettled: false,
					rollbackStarted: false,
					competitorSettled: false,
				});
				release();
				expect(await within(operation, "failed write settling")).to.equal(
					failure,
				);
				expect(await within(competitor, "competing write settling")).to.equal(
					undefined,
				);
				expect(rollbackStarted).to.equal(true);
				expect(await store.get(toId(value.id))).to.equal(undefined);
				for (const table of tables.filter(
					(table) => table.parent && !table.inline,
				)) {
					const count = await database.prepare(
						`select count(*) as count from ${table.name} where __parent_id = ?`,
					);
					try {
						expect(Number((await count.get([value.id]))?.count)).to.equal(0);
					} finally {
						await count.finalize?.();
					}
				}
				expect((await other.get(toId(otherValue.id)))?.value).to.deep.equal(
					otherValue,
				);
			} finally {
				release();
				try {
					await within(
						Promise.allSettled([
							operation,
							competitor,
							childCalls > 0 ? childFinished : undefined,
						]),
						"nested write cleanup",
					);
				} finally {
					statement.get = originalGet;
					database.exec = originalExec;
				}
			}
		});
	}
});

describe("SQLite putBatch", () => {
	it("writes nested rows in order and keeps the last duplicate id", async () => {
		const { store } = await setup<BatchDocument>({ schema: BatchDocument });
		expect(store.putBatch).to.be.a("function");

		await store.putBatch!([
			new BatchDocument({
				id: "a",
				bytes: new Uint8Array([1]),
				tags: ["old"],
				values: [1],
			}),
			new BatchDocument({
				id: "b",
				bytes: new Uint8Array([2]),
				tags: ["second"],
				values: [2, 3],
			}),
			new BatchDocument({
				id: "a",
				bytes: new Uint8Array([3, 4]),
				tags: ["new", "last"],
				values: [4, 5, 6],
			}),
		]);

		expect(await store.getSize()).to.equal(2);
		const replaced = await store.get(toId("a"));
		expect(replaced?.value.bytes).to.deep.equal(new Uint8Array([3, 4]));
		expect(replaced?.value.tags).to.deep.equal(["new", "last"]);
		expect(replaced?.value.values).to.deep.equal([4, 5, 6]);
	});

	it("accepts an empty batch", async () => {
		const { store } = await setup<BatchDocument>({ schema: BatchDocument });
		await store.putBatch!([]);
		expect(await store.getSize()).to.equal(0);
	});

	it("rolls back the current chunk and retains earlier bounded chunks", async () => {
		const { store } = await setup<BatchDocument>({ schema: BatchDocument });
		const firstChunk = Array.from(
			{ length: 64 },
			(_, index) => new BatchDocument({ id: `valid-${index}` }),
		);
		const invalid = { id: "invalid" } as unknown as BatchDocument;

		await expectRejected(
			Promise.resolve(store.putBatch!([firstChunk[0]!, invalid])),
		);
		expect(await store.getSize()).to.equal(0);

		await expectRejected(
			Promise.resolve(store.putBatch!([...firstChunk, invalid])),
		);
		expect(await store.getSize()).to.equal(64);
		await store.put(new BatchDocument({ id: "after-failure" }));
		expect(await store.getSize()).to.equal(65);
	});

	it("keeps reads and lazy planner DDL outside a rollback savepoint", async () => {
		const { indices, store } = await setup<BatchDocument>({
			schema: BatchDocument,
		});
		const database = (indices as SQLiteIndices).properties.db;
		const pause = pauseFirstSavepoint(database);

		try {
			const batch = expectRejected(
				Promise.resolve(
					store.putBatch!([
						new BatchDocument({ id: "rolled-back", label: "query-me" }),
						{ id: "invalid" } as unknown as BatchDocument,
					]),
				),
			);
			await pause.started;

			let readSettled = false;
			const read = Promise.resolve(store.get(toId("rolled-back"))).then(
				(value) => {
					readSettled = true;
					return value;
				},
			);
			let querySettled = false;
			const query = Promise.resolve(
				store
					.iterate({
						query: [new StringMatch({ key: "label", value: "query-me" })],
					})
					.all(),
			).then((results) => {
				querySettled = true;
				return results;
			});

			await new Promise((resolve) => setTimeout(resolve, 20));
			expect(readSettled).to.equal(false);
			expect(querySettled).to.equal(false);

			pause.release();
			await batch;
			expect(await read).to.equal(undefined);
			expect(await query).to.deep.equal([]);
			expect(
				await store
					.iterate({
						query: [new StringMatch({ key: "label", value: "query-me" })],
					})
					.all(),
			).to.deep.equal([]);
		} finally {
			pause.release();
			pause.restore();
		}
	});

	it("keeps another scope's table creation outside a rollback savepoint", async () => {
		const indices = (await create()) as SQLiteIndices;
		await indices.start();
		const first = await indices.init<BatchDocument, never>({
			schema: BatchDocument,
			indexBy: ["id"],
		});
		const otherScope = await indices.scope("other");
		const pause = pauseFirstSavepoint(indices.properties.db);

		try {
			const batch = expectRejected(
				Promise.resolve(
					first.putBatch!([
						new BatchDocument({ id: "rolled-back" }),
						{ id: "invalid" } as unknown as BatchDocument,
					]),
				),
			);
			await pause.started;

			let initSettled = false;
			const secondPromise = Promise.resolve(
				otherScope.init<BatchDocument, never>({
					schema: BatchDocument,
					indexBy: ["id"],
				}),
			).then((index) => {
				initSettled = true;
				return index;
			});
			await new Promise((resolve) => setTimeout(resolve, 20));
			expect(initSettled).to.equal(false);

			pause.release();
			await batch;
			const second = await secondPromise;
			await second.put(new BatchDocument({ id: "other" }));
			expect(await first.getSize()).to.equal(0);
			expect(await second.getSize()).to.equal(1);
		} finally {
			pause.release();
			pause.restore();
			await indices.stop();
			await indices.drop();
		}
	});

	it("serializes batches with writes from another scope on the same database", async () => {
		const indices = (await create()) as SQLiteIndices;
		await indices.start();
		const first = await indices.init<BatchDocument, never>({
			schema: BatchDocument,
			indexBy: ["id"],
		});
		const otherScope = await indices.scope("other");
		const second = await otherScope.init<BatchDocument, never>({
			schema: BatchDocument,
			indexBy: ["id"],
		});

		const database = indices.properties.db;
		const originalExec = database.exec.bind(database);
		let releaseSavepoint!: () => void;
		const savepointGate = new Promise<void>((resolve) => {
			releaseSavepoint = resolve;
		});
		let savepointStarted!: () => void;
		const savepointSeen = new Promise<void>((resolve) => {
			savepointStarted = resolve;
		});
		let blocked = false;
		database.exec = async (sql: string) => {
			if (!blocked && sql.startsWith("SAVEPOINT peerbit_put_batch_")) {
				blocked = true;
				savepointStarted();
				await savepointGate;
			}
			return originalExec(sql);
		};

		try {
			const batch = Promise.resolve(
				first.putBatch!([new BatchDocument({ id: "batch" })]),
			);
			await savepointSeen;

			let otherWriteSettled = false;
			const otherWrite = Promise.resolve(
				second.put(new BatchDocument({ id: "other" })),
			).then(() => {
				otherWriteSettled = true;
			});
			await new Promise((resolve) => setTimeout(resolve, 20));
			expect(otherWriteSettled).to.equal(false);

			releaseSavepoint();
			await Promise.all([batch, otherWrite]);
			expect(await first.getSize()).to.equal(1);
			expect(await second.getSize()).to.equal(1);
		} finally {
			releaseSavepoint();
			database.exec = originalExec;
			await indices.stop();
			await indices.drop();
		}
	});
});
