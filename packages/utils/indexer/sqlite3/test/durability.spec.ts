import { field, variant, vec } from "@dao-xyz/borsh";
import { id, toId } from "@peerbit/indexer-interface";
import { expect, use } from "chai";
import chaiAsPromised from "chai-as-promised";
import pDefer from "p-defer";
import { v4 as uuid } from "uuid";
import type { SQLiteIndex, SQLiteIndices } from "../src/engine.js";
import {
	type SQLitePragmaOptions,
	create,
	createDatabase,
} from "../src/index.js";

use(chaiAsPromised);

const isNode = typeof process !== "undefined" && !!process.versions?.node;
const describeNode = isNode ? describe : describe.skip;

const loadNodeFileHelpers = async () => {
	// Aegir bundles this test file for browsers too. Keep Node built-ins behind
	// non-literal dynamic imports so the browser bundle does not resolve them.
	const fsModule = "node:fs";
	const pathModule = "node:path";
	const urlModule = "node:url";
	const [fs, path, { fileURLToPath }] = await Promise.all([
		import(fsModule) as Promise<typeof import("node:fs")>,
		import(pathModule) as Promise<typeof import("node:path")>,
		import(urlModule) as Promise<typeof import("node:url")>,
	]);
	const testDirectory = path.dirname(fileURLToPath(import.meta.url));

	return {
		createDirectory: () =>
			path.join(testDirectory, "tmp", "durability", uuid()),
		removeDirectory: (directory: string) =>
			fs.rmSync(directory, { recursive: true, force: true }),
		copyDirectory: (from: string, to: string) =>
			fs.cpSync(from, to, { recursive: true }),
		writeInvalidDatabase: (directory: string) => {
			fs.mkdirSync(directory, { recursive: true });
			fs.writeFileSync(path.join(directory, "db.sqlite"), "not a database");
		},
	};
};

@variant("sqlite_crash_safe_durability_test")
class DurableDocument {
	@id({ type: "string" })
	id: string;

	constructor(id: string) {
		this.id = id;
	}
}

@variant("sqlite_crash_safe_durability_nested_test")
class NestedDurableDocument {
	@id({ type: "string" })
	id: string;

	@field({ type: vec("string") })
	tags: string[];

	constructor(id: string) {
		this.id = id;
		this.tags = [`${id}-child`];
	}
}

@variant("sqlite_durability_group")
class DurableGroup {
	@id({ type: "string" })
	id = "group";

	@field({ type: vec(NestedDurableDocument) })
	items = [new NestedDurableDocument("a"), new NestedDurableDocument("b")];
}

describeNode("SQLite crash-safe durability", () => {
	it("keeps the advertised FULL setting on first open and reopen", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const directory = createDirectory();
		const pragmas: SQLitePragmaOptions = { synchronous: "FULL" };
		const db = await createDatabase(directory, { pragmas });
		const modes = [];
		try {
			for (const mode of ["OFF", "NORMAL"] as const) {
				pragmas.synchronous = mode;
				await db.open();
				await db.crashSafeDurability!.barrier();
				const statement = await db.prepare("PRAGMA synchronous");
				modes.push((await statement.get())?.synchronous);
				await db.close();
			}
			expect(modes).to.deep.equal([2n, 2n]);
		} finally {
			await db.close();
			removeDirectory(directory);
		}
	});

	it("keeps a failed initialization closed until a successful retry", async () => {
		const { createDirectory, removeDirectory, writeInvalidDatabase } =
			await loadNodeFileHelpers();
		const directory = createDirectory();
		const indices = await create(directory);
		const db = indices.properties.db;
		try {
			writeInvalidDatabase(directory);
			await expect(indices.start()).to.be.rejectedWith(/not a database/);
			expect(await db.status()).to.equal("closed");
			await expect(
				Promise.resolve().then(() => db.crashSafeDurability!.barrier()),
			).to.be.rejectedWith(/Database not open/);

			removeDirectory(directory);
			await indices.start();
			await db.crashSafeDurability!.barrier();
		} finally {
			await indices.stop();
			removeDirectory(directory);
		}
	});

	it("exposes and propagates an awaitable barrier for directory-backed FULL mode", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const directory = createDirectory();
		const indices = await create(directory, {
			pragmas: { synchronous: "FULL" },
		});

		try {
			await indices.start();
			const index = await indices.init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			const durability = index.crashSafeDurability;
			expect(durability?.crashSafe).to.equal(true);

			await index.put(new DurableDocument("acknowledged"));
			await durability!.barrier();
		} finally {
			await indices.stop();
		}

		const reopened = await create(directory, {
			pragmas: { synchronous: "FULL" },
		});
		try {
			await reopened.start();
			const index = await reopened.init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			expect((await index.get(toId("acknowledged")))?.value.id).to.equal(
				"acknowledged",
			);
		} finally {
			await reopened.stop();
			removeDirectory(directory);
		}
	});

	it("finds every finished write in the files of a process that never closed", async () => {
		const { createDirectory, removeDirectory, copyDirectory } =
			await loadNodeFileHelpers();
		const directory = createDirectory();
		const crashed = createDirectory();
		const open = async (at: string) => {
			const indices = await create(at);
			await indices.start();
			const index = await indices.init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			return { indices, index };
		};

		const { indices, index } = await open(directory);
		try {
			await index.put(new DurableDocument("one"));
			await index.putBatch!([
				new DurableDocument("two"),
				new DurableDocument("three"),
			]);
			await index.del({ query: { id: "two" } });
			await index.crashSafeDurability!.barrier();
			copyDirectory(directory, crashed);

			const recovered = await open(crashed);
			try {
				const rows = await recovered.index.iterate().all();
				expect(rows.map((row) => row.value.id)).to.have.members([
					"one",
					"three",
				]);
			} finally {
				await recovered.indices.stop();
			}
		} finally {
			await indices.stop();
			removeDirectory(directory);
			removeDirectory(crashed);
		}
	});

	it("uses FULL as the crash-safe directory default", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const directory = createDirectory();
		const indices = await create(directory);

		try {
			await indices.start();
			const index = await indices.init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			expect(index.crashSafeDurability?.crashSafe).to.equal(true);
			await index.crashSafeDurability!.barrier();
		} finally {
			await indices.stop();
			removeDirectory(directory);
		}
	});

	it("runs the barrier after another scope's open put transaction", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const directory = createDirectory();
		const indices = (await create(directory)) as SQLiteIndices;

		try {
			await indices.start();
			const documents = await (
				await indices.scope("documents")
			).init<NestedDurableDocument, never>({
				schema: NestedDurableDocument,
				indexBy: ["id"],
			});
			const entries = await (
				await indices.scope("entries")
			).init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			const durability = entries.crashSafeDurability!;
			expect(durability.crashSafe).to.equal(true);
			expect(documents.crashSafeDurability).to.equal(durability);

			// Prepare the one-tag child insert, then hold the next one after its
			// parent row has been written inside the put's transaction.
			await documents.put(new NestedDurableDocument("prepared"));
			const tags = [
				...(
					documents as unknown as SQLiteIndex<NestedDurableDocument>
				).tables.values(),
			].find((table) => table.parentPath?.at(-1) === "tags");
			const statement = indices.properties.db.statements.get(
				`${tags!.name}_put`,
			)!;
			expect(statement).not.to.equal(undefined);
			const originalGet = statement.get;
			let release!: () => void;
			const gate = new Promise<void>((resolve) => (release = resolve));
			let markStarted!: () => void;
			const childStarted = new Promise<void>(
				(resolve) => (markStarted = resolve),
			);
			statement.get = async (...args) => {
				markStarted();
				await gate;
				return originalGet.apply(statement, args);
			};

			try {
				const put = Promise.resolve(
					documents.put(new NestedDurableDocument("pending")),
				);
				await childStarted;
				let barrierSettled = false;
				const barrier = Promise.resolve(durability.barrier()).then(() => {
					barrierSettled = true;
				});
				await new Promise((resolve) => setTimeout(resolve, 20));
				expect(barrierSettled).to.equal(false);

				release();
				await put;
				await barrier;
			} finally {
				release();
				statement.get = originalGet;
			}
			expect(await documents.getSize()).to.equal(2);
		} finally {
			await indices.stop();
			removeDirectory(directory);
		}
	});

	it("keeps a failed read in the database queue until sibling reads settle", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const directory = createDirectory();
		const indices = (await create(directory)) as SQLiteIndices;
		try {
			await indices.start();
			const groups = await indices.init<DurableGroup, never>({
				schema: DurableGroup,
				indexBy: ["id"],
			});
			const entries = await (
				await indices.scope("entries")
			).init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			const key = toId("group");
			await groups.put(new DurableGroup());
			await groups.get(key);
			const tags = [
				...(groups as unknown as SQLiteIndex<DurableGroup>).tables.values(),
			].find((table) => table.parentPath?.at(-1) === "tags")!;
			const statement = indices.properties.db.statements.get(
				`${tags.name}_resolve_children`,
			)!;
			const original = statement.all;
			const first = pDefer<never>();
			const started = pDefer<void>();
			const release = pDefer<void>();
			const events: string[] = [];
			let calls = 0;
			statement.all = async (...args) => {
				if (++calls === 1) return first.promise;
				started.resolve();
				await release.promise;
				const rows = await original.apply(statement, args);
				events.push("sibling");
				return rows;
			};
			try {
				const failure = new Error("first child failed");
				const read = Promise.resolve(groups.get(key)).catch((error) => {
					events.push("failed");
					return error;
				});
				await started.promise;
				const barrier = Promise.resolve(
					entries.crashSafeDurability!.barrier(),
				).then(() => events.push("barrier"));
				first.reject(failure);
				// Let the rejection and any prematurely released queue drain.
				await new Promise<void>((resolve) => setImmediate(resolve));
				release.resolve();
				expect(await read).to.equal(failure);
				await barrier;
				expect(events[0]).to.equal("sibling");
			} finally {
				release.resolve();
				statement.all = original;
			}
			expect((await groups.get(key))?.value).to.deep.equal(new DurableGroup());
		} finally {
			await indices.stop();
			removeDirectory(directory);
		}
	});

	it("does not confirm a sibling write inside a failed put's open savepoint", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const directory = createDirectory();
		const indices = await create(directory);
		try {
			await indices.start();
			const open = async (scope: string) =>
				(await indices.scope(scope)).init<DurableDocument, never>({
					schema: DurableDocument,
					indexBy: ["id"],
				});
			const documents = await open("documents");
			const entries = await open("entries");
			const durability = entries.crashSafeDurability!;
			const db = indices.properties.db;
			const exec = db.exec;
			db.exec = (sql) => {
				if (
					sql.startsWith("RELEASE SAVEPOINT") ||
					sql.startsWith("ROLLBACK TO SAVEPOINT")
				) {
					throw new Error(sql);
				}
				return exec(sql);
			};
			try {
				await expect(
					documents.put(new DurableDocument("failed")),
				).to.be.rejectedWith(AggregateError);
			} finally {
				db.exec = exec;
			}

			// Releasing a nested savepoint makes the row visible, not durable.
			await entries.put(new DurableDocument("nested"));
			expect(await entries.getSize()).to.equal(1);
			await expect(durability.barrier()).to.be.rejectedWith(/transaction/);
			await db.exec("ROLLBACK");
			expect(await entries.getSize()).to.equal(0);

			await entries.put(new DurableDocument("committed"));
			await durability.barrier();
		} finally {
			await indices.stop();
			removeDirectory(directory);
		}
	});

	it("treats an empty directory as memory-only", async () => {
		const indices = await create("", {
			pragmas: { synchronous: "FULL" },
		});

		try {
			await indices.start();
			const index = await indices.init<DurableDocument, never>({
				schema: DurableDocument,
				indexBy: ["id"],
			});
			expect(indices.persisted()).to.equal(false);
			expect(indices.preservesDataOnStop()).to.equal(false);
			expect(index.crashSafeDurability).to.equal(undefined);
		} finally {
			await indices.stop();
		}
	});

	it("fails closed for memory databases and directory-backed NORMAL or OFF mode", async () => {
		const { createDirectory, removeDirectory } = await loadNodeFileHelpers();
		const cases = [
			{ directory: undefined, synchronous: "FULL" as const },
			{ directory: createDirectory(), synchronous: "NORMAL" as const },
			{ directory: createDirectory(), synchronous: "OFF" as const },
		];

		for (const testCase of cases) {
			const indices = await create(testCase.directory, {
				pragmas: { synchronous: testCase.synchronous },
			});
			try {
				await indices.start();
				const index = await indices.init<DurableDocument, never>({
					schema: DurableDocument,
					indexBy: ["id"],
				});
				expect(index.crashSafeDurability).to.equal(undefined);
			} finally {
				await indices.stop();
				if (testCase.directory) {
					removeDirectory(testCase.directory);
				}
			}
		}
	});
});
