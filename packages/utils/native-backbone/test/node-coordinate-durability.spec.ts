import { expect } from "chai";
import * as fs from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	NativeBackboneBufferedCoordinatePersistenceStore,
	NativeBackboneCoordinatePersistence,
	NativeBackboneNodeCoordinatePersistence,
	NativeBackboneNodeCoordinatePersistenceStore,
} from "../src/index.js";

describe("Node coordinate persistence sync access", () => {
	let directory: string;
	let store: NativeBackboneNodeCoordinatePersistenceStore;
	let appendOpenError: Error | undefined;
	let regularFileSyncError: Error | undefined;
	let opened: { path: string; flags: string; syncs: number; closed: boolean }[];
	let directorySyncs: number;

	beforeEach(async () => {
		directory = await fs.mkdtemp(join(tmpdir(), "peerbit-coordinate-sync-"));
		appendOpenError = undefined;
		regularFileSyncError = undefined;
		opened = [];
		directorySyncs = 0;
		store = new NativeBackboneNodeCoordinatePersistenceStore(directory, {
			...fs,
			open: async (path, flags) => {
				if (path === directory) {
					expect(flags).to.equal("r");
					// Keep this fixture about regular-file access. Directory syncing has
					// a separate, unchanged platform policy in the production store.
					return {
						write: async () => {
							throw new Error("unexpected directory write");
						},
						sync: async () => {
							directorySyncs++;
						},
						close: async () => {},
					};
				}
				if (flags === "a" && appendOpenError) throw appendOpenError;
				const handle = await fs.open(path, flags);
				const record = { path, flags, syncs: 0, closed: false };
				opened.push(record);
				return {
					write: (bytes) => handle.write(bytes),
					sync: async () => {
						// Windows FlushFileBuffers refuses read-only regular-file handles.
						if (flags === "r") {
							throw Object.assign(new Error("read-only file fsync"), {
								code: "EPERM",
							});
						}
						if (regularFileSyncError) throw regularFileSyncError;
						await handle.sync();
						record.syncs++;
					},
					close: async () => {
						await handle.close();
						record.closed = true;
					},
				};
			},
		});
	});

	afterEach(async () => {
		await store.close();
		await fs.rm(directory, { recursive: true, force: true });
	});

	it("allows retry and clean shutdown after failed WAL opens", async () => {
		const name = "coordinates.wal";
		const append = (file: string) => store.append(file, new Uint8Array([1]));
		appendOpenError = new Error("failed WAL open");
		expect(await append(name).catch((error) => error)).to.equal(
			appendOpenError,
		);
		appendOpenError = undefined;
		await append(name);
		await append(name);
		expect(Array.from(await fs.readFile(join(directory, name)))).to.deep.equal([
			1, 1,
		]);

		// A second file that never opened must not strand the healthy handle.
		appendOpenError = new Error("failed sibling WAL open");
		expect(await append("documents.wal").catch((error) => error)).to.equal(
			appendOpenError,
		);
		await new NativeBackboneCoordinatePersistence(store).close();
		expect(opened).to.have.length(1);
		expect(opened[0]).to.include({ syncs: 1, closed: true });
	});

	it("syncs a reopened coordinate WAL without truncating its bytes", async () => {
		const bytes = new Uint8Array([1, 2, 3, 4]);
		const path = join(directory, "coordinates.wal");
		await fs.writeFile(path, bytes);
		const buffered = new NativeBackboneBufferedCoordinatePersistenceStore(
			store,
		);

		// A fresh store has no cached append handle. Its hydration read must first
		// flush the named backing file using a handle that can actually sync it.
		expect(await buffered.read("coordinates.wal")).to.deep.equal(bytes);
		expect(new Uint8Array(await fs.readFile(path))).to.deep.equal(bytes);
		expect(opened).to.deep.equal([
			{ path, flags: "r+", syncs: 1, closed: true },
		]);
		expect(directorySyncs).to.equal(1);
	});

	it("drains buffered WALs and syncs each file and directory once per barrier", async () => {
		const buffered = new NativeBackboneBufferedCoordinatePersistenceStore(
			store,
		);
		const name = "coordinates.wal";
		const path = join(directory, name);
		await buffered.append(name, new Uint8Array([1]));
		await buffered.append(name, new Uint8Array([2]));
		await buffered.append("documents.wal", new Uint8Array([3]));
		await buffered.durableBarrier!(name);
		expect(Array.from(await fs.readFile(path))).to.deep.equal([1, 2]);
		expect(opened).to.deep.equal([
			{ path, flags: "a", syncs: 1, closed: false },
		]);
		expect(directorySyncs).to.equal(1);

		await buffered.durableBarrier!();
		const documents = await fs.readFile(join(directory, "documents.wal"));
		expect(Array.from(documents)).to.deep.equal([3]);
		expect(opened.map((file) => file.syncs)).to.deep.equal([2, 1]);
		expect(directorySyncs).to.equal(2);
	});

	it("keeps buffered WAL barriers strict on missing files and sync errors", async () => {
		const buffered = new NativeBackboneBufferedCoordinatePersistenceStore(
			store,
		);
		const name = "coordinates.wal";
		const missing = await buffered.durableBarrier!(name).catch(
			(error) => error,
		);
		expect(missing).to.have.property("code", "ENOENT");
		await buffered.append(name, new Uint8Array([1]));
		regularFileSyncError = new Error("injected WAL sync failure");
		expect(
			await buffered.durableBarrier!(name).catch((error) => error),
		).to.equal(regularFileSyncError);
		expect(directorySyncs).to.equal(0);
	});

	for (const failing of ["file sync", "directory close"]) {
		it(`drains both repeat WAL barriers on ${failing} failure and retries serially`, async () => {
			// Exercise the stock path; an injected fs stays serial by contract.
			store = new NativeBackboneNodeCoordinatePersistenceStore(directory);
			const name = "coordinates.wal";
			const events: string[] = [];
			const failure = new Error(failing);
			const gate = Promise.withResolvers<void>();
			let overlap = false;
			const step = async (operation: string) => {
				events.push(operation);
				if (overlap) {
					if (operation === failing) throw failure;
					await gate.promise;
				} else {
					await Promise.resolve();
				}
				events.push(operation + " done");
			};
			store["nodeFs"] = async () => ({
				...fs,
				open: async (path) => {
					const dir = path === directory;
					if (dir) events.push("directory open");
					return {
						write: async (bytes) => ({ bytesWritten: bytes.byteLength }),
						sync: async () => {
							if (dir) events.push("directory sync");
							else await step("file sync");
						},
						close: async () => {
							if (dir) await step("directory close");
						},
					};
				},
			});
			const append = () => store.append(name, new Uint8Array([1]));
			const serial = async () => {
				events.length = 0;
				await store.durableBarrier!(name);
				expect(events).to.deep.equal([
					"file sync",
					"file sync done",
					"directory open",
					"directory sync",
					"directory close",
					"directory close done",
				]);
			};
			await append();
			await serial();
			await append();
			events.length = 0;
			overlap = true;
			let settled = false;
			const barrier = store.durableBarrier!(name).catch((error) => error);
			void barrier.then(() => {
				settled = true;
			});
			// All FS calls above are promise-only. Drain their microtasks while
			// the sibling of the failed operation is still explicitly blocked.
			await new Promise<void>((resolve) => setImmediate(resolve));
			expect(events).to.include.members(["file sync", "directory close"]);
			expect(settled).to.equal(false);
			gate.resolve();
			expect(await barrier).to.equal(failure);
			overlap = false;
			await serial();
			await store.remove(name);
			await append();
			await serial();
		});
	}

	it("orders a manual buffer drain before close and refuses late drains", async () => {
		const gate = Promise.withResolvers<void>();
		let syncs = 0;
		const persistence = new NativeBackboneNodeCoordinatePersistence(directory, {
			writeBufferMaxBytes: 1024,
			fs: {
				...fs,
				open: async () => ({
					write: async (bytes) => ({ bytesWritten: bytes.byteLength }),
					sync: async () => {
						if (++syncs === 1) await gate.promise;
					},
					close: async () => {},
				}),
			},
		});
		const drain = persistence.flushJournalWriteBuffer();
		const close = persistence.close();
		const late = persistence.flushJournalWriteBuffer().catch((error) => error);
		await new Promise<void>((resolve) => setImmediate(resolve));
		const started = syncs;
		gate.resolve();
		await Promise.all([drain, close]);
		expect(started).to.equal(1);
		expect(String(await late)).to.contain("while closing");
	});

	for (const failing of ["sync", "close"] as const) {
		it(`drains all WAL handles before reporting a ${failing} failure`, async () => {
			const gate = Promise.withResolvers<void>();
			const failure = new Error(failing);
			const started: string[] = [];
			store = new NativeBackboneNodeCoordinatePersistenceStore(directory, {
				...fs,
				open: async (path) => {
					const step = async (operation: string) => {
						if (operation !== failing || path === directory) return;
						started.push(path);
						if (started.length === 1) throw failure;
						await gate.promise;
					};
					return {
						write: async (bytes) => ({ bytesWritten: bytes.byteLength }),
						sync: () => step("sync"),
						close: () => step("close"),
					};
				},
			});
			await store.append("coordinates.wal", new Uint8Array([1]));
			await store.append("documents.wal", new Uint8Array([2]));
			let settled = false;
			const result = (
				failing === "sync" ? store.durableBarrier!() : store.close()
			)
				.catch((error) => error)
				.finally(() => {
					settled = true;
				});
			await new Promise<void>((resolve) => setImmediate(resolve));
			const early = settled;
			gate.resolve();
			expect(await result).to.equal(failure);
			expect(started).to.have.length(2);
			expect(early).to.equal(false);
		});
	}

	it("retains a custom Node flush before the strict buffered barrier", async () => {
		const buffered = new NativeBackboneBufferedCoordinatePersistenceStore(
			store,
		);
		const name = "coordinates.wal";
		const failure = new Error("custom flush failed");
		store.flush = async (file) => {
			expect(file).to.equal(name);
			throw failure;
		};
		await buffered.append(name, new Uint8Array([1]));
		expect(
			await buffered.durableBarrier!(name).catch((error) => error),
		).to.equal(failure);
		expect(opened.map((file) => file.syncs)).to.deep.equal([0]);
		expect(directorySyncs).to.equal(0);
	});

	it("syncs an atomic coordinate replacement before publishing its bytes", async () => {
		const path = join(directory, "coordinates.snapshot");
		await fs.writeFile(path, new Uint8Array([1]));
		const replacement = new Uint8Array([2, 3]);

		await store.atomicReplace!("coordinates.snapshot", replacement);
		expect(new Uint8Array(await fs.readFile(path))).to.deep.equal(replacement);
		expect(opened).to.have.length(1);
		expect(opened[0]).to.include({ flags: "r+", syncs: 1, closed: true });
		expect(opened[0]!.path).not.to.equal(path);
		expect(directorySyncs).to.equal(1);
	});

	it("keeps regular-file sync failures fatal and closes every handle", async () => {
		const path = join(directory, "coordinates.wal");
		const bytes = new Uint8Array([1, 2, 3]);
		await fs.writeFile(path, bytes);
		for (const code of ["EPERM", "EIO"]) {
			regularFileSyncError = Object.assign(new Error(`injected ${code}`), {
				code,
			});
			expect(
				await store.durableBarrier!("coordinates.wal").catch((error) => error),
			).to.equal(regularFileSyncError);
			expect(
				await store.flush("coordinates.wal").catch((error) => error),
			).to.equal(regularFileSyncError);
			expect(
				await store.atomicReplace!(
					"coordinates.wal",
					new Uint8Array([9]),
				).catch((error) => error),
			).to.equal(regularFileSyncError);
			expect(new Uint8Array(await fs.readFile(path))).to.deep.equal(bytes);
		}
		expect(
			opened.every((handle) => handle.closed && handle.syncs === 0),
		).to.equal(true);
		expect(directorySyncs).to.equal(0);
	});

	it("does not create an absent coordinate file while syncing it", async () => {
		const error = await store.durableBarrier!("missing.wal").catch(
			(error) => error,
		);
		expect(error).to.have.property("code", "ENOENT");
		await store.flush("missing.wal");
		expect(await fs.readdir(directory)).to.deep.equal([]);
		expect(opened).to.deep.equal([]);
		expect(directorySyncs).to.equal(0);
	});
});
