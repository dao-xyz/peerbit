import { serialize } from "@dao-xyz/borsh";
import { createStore } from "@peerbit/any-store";
import { AnyBlockStore } from "@peerbit/blocks";
import { calculateRawCid } from "@peerbit/blocks-interface";
import { Ed25519Keypair } from "@peerbit/crypto";
import { toId } from "@peerbit/indexer-interface";
import { type SQLiteIndices, create } from "@peerbit/indexer-sqlite3";
import { expect } from "chai";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import sinon from "sinon";
import { Timestamp } from "../src/clock.js";
import { createEntry } from "../src/entry-create.js";
import { ShallowEntry } from "../src/entry-shallow.js";
import { Entry } from "../src/entry.js";
import { Log, type LogOptions } from "../src/log.js";

const sorted = (hashes: Iterable<string>) => [...hashes].sort();
const rowBytes = (row: ShallowEntry) =>
	Buffer.from(serialize(row)).toString("hex");
const outcome = <T>(operation: Promise<T>) =>
	operation.then(
		(value) => ({ value, error: undefined as unknown }),
		(error: unknown) => ({ value: undefined, error }),
	);
const gate = () => {
	let resolve!: () => void;
	const promise = new Promise<void>((done) => (resolve = done));
	return { promise, resolve };
};
const enteredBeforeCompletion = async (
	entered: Promise<void>,
	operation: Promise<unknown>,
) => {
	await Promise.race([
		entered,
		operation.then(() => {
			throw new Error("operation completed before the controlled boundary");
		}),
	]);
};

describe("appendMany persistent metadata failure", () => {
	let directory: string;
	let store: AnyBlockStore | undefined;
	let indexer: SQLiteIndices | undefined;
	let log: Log<Uint8Array> | undefined;
	let identity: Ed25519Keypair;
	let logId: Uint8Array;

	beforeEach(async () => {
		directory = await mkdtemp(join(tmpdir(), "peerbit-append-batch-"));
		identity = await Ed25519Keypair.create();
		logId = new Uint8Array(32).fill(17);
	});

	const close = async () => {
		try {
			await log?.close();
		} finally {
			log = undefined;
			try {
				await indexer?.stop();
			} finally {
				indexer = undefined;
				await store?.stop();
				store = undefined;
			}
		}
	};
	afterEach(async () => {
		sinon.restore();
		try {
			await close();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});
	const open = async (nativeGraph: boolean, sharedLogOptions = false) => {
		store = new AnyBlockStore(createStore(join(directory, "blocks")));
		await store.start();
		indexer = await create(join(directory, "index"));
		log = new Log<Uint8Array>({ id: logId });
		await log.open(store, identity, {
			indexer,
			nativeGraph,
			// SharedLog opens its log with a log-wide canAppend and a delete-commit
			// hook, and without onGidRemoved.
			...(sharedLogOptions
				? { canAppend: () => true, __peerbitOnDeleteCommitted: async () => {} }
				: {}),
		} as LogOptions<Uint8Array>);
		expect(log.appendDurability).to.equal("strict");
		expect(await log.entryIndex.properties.index.persisted()).to.equal(true);
		expect(Boolean(log.entryIndex.properties.nativeGraph)).to.equal(
			nativeGraph,
		);
		expect(Boolean(log.entryIndex.properties.onDeleteCommitted)).to.equal(
			sharedLogOptions,
		);
		expect(Boolean(log.entryIndex.properties.onGidRemoved)).to.equal(false);
	};

	const snapshot = async (entries: Entry<Uint8Array>[]) => {
		const index = log!.entryIndex.properties.index;
		// Inspect cache before public reads can resolve any entries into it.
		const cache = [...log!.entryIndex["cache"].map.entries()]
			.filter(([, item]) => item.value != null)
			.map(([key, item]) => [String(key), item.value!.hash]);
		const iterator = index.iterate({ query: [] });
		let rows: ShallowEntry[];
		try {
			rows = (await iterator.all()).map((item) => item.value);
		} finally {
			await iterator.close();
		}
		const has: string[] = [];
		const indexed: string[] = [];
		for (const entry of entries) {
			if (await log!.has(entry.hash)) has.push(entry.hash);
			if (await index.get(toId(entry.hash))) indexed.push(entry.hash);
		}
		const heads = log!.getHeads();
		let headHashes: string[];
		try {
			headHashes = (await heads.all()).map((entry) => entry.hash);
		} finally {
			await heads.close();
		}
		return {
			length: log!.length,
			count: await index.getSize(),
			rows: new Map(rows.map((row) => [row.hash, rowBytes(row)])),
			indexedHeads: sorted(
				rows.filter((row) => row.head).map((row) => row.hash),
			),
			heads: sorted(headHashes),
			array: sorted((await log!.toArray()).map((entry) => entry.hash)),
			has: sorted(has),
			indexed: sorted(indexed),
			cache,
			native: log!.entryIndex.properties.nativeGraph
				? sorted(
						entries
							.filter((entry) =>
								log!.entryIndex.properties.nativeGraph!.graph.has(entry.hash),
							)
							.map((entry) => entry.hash),
					)
				: undefined,
		};
	};

	const checkBlocks = async (
		entries: Entry<Uint8Array>[],
		payloads: Uint8Array[],
		predecessor: Entry<Uint8Array>,
	) => {
		const present: string[] = [];
		for (const [i, entry] of entries.entries()) {
			const bytes = await store!.get(entry.hash);
			// Failed metadata admission does not promise physical block rollback.
			if (!bytes) continue;
			expect((await calculateRawCid(bytes)).cid).to.equal(entry.hash);
			const restored = await Entry.fromMultihash<Uint8Array>(
				store!,
				entry.hash,
			);
			restored.init(log!);
			expect(await restored.verifySignatures()).to.equal(true);
			expect(await restored.getPayloadValue()).to.deep.equal(payloads[i]);
			expect(restored.meta.next).to.deep.equal([
				i === 0 ? predecessor.hash : entries[i - 1].hash,
			]);
			present.push(entry.hash);
		}
		return present;
	};

	it("does not mistake an existing signed row for a fresh commit", async () => {
		await open(false);
		const meta = {
			next: [],
			timestamp: new Timestamp({ wallTime: 123n }),
			gidSeed: new Uint8Array([5]),
		};
		const data = new Uint8Array([1]);
		const { entry } = await log!.append(data, { meta });
		const evidence = sinon.spy();
		const options = {
			meta: { ...meta, timestamp: meta.timestamp as Timestamp | undefined },
			__peerbitOnLocalCommit: evidence,
			canAppend: () => {
				options.meta.timestamp = undefined;
				return true;
			},
		};
		const failure = new Error("refused repeated hash");
		const fault = sinon
			.stub(log!.entryIndex.properties.index, "put")
			.rejects(failure);
		expect((await outcome(log!.append(data, options))).error).equal(failure);
		expect(fault.firstCall.args[0].hash).equal(entry.hash);
		expect(evidence.called).equal(false);
		expect(log!.length).equal(1);
	});

	for (const nativeGraph of [false, true]) {
		for (const applied of [false, true]) {
			it(`reconciles a refused index write (applied=${applied}, nativeGraph=${nativeGraph})`, async () => {
				await open(nativeGraph, true);
				const { entry: parent } = await log!.append(new Uint8Array([1]));
				await log!.entryIndex.flushPendingWrites();
				const index = log!.entryIndex.properties.index;
				const put = index.put.bind(index);
				const failure = new Error("index unavailable");
				const fault = sinon.stub(index, "put").callsFake(put);
				fault.onFirstCall().callsFake(async (row) => {
					if (applied) await put(row);
					throw failure;
				});
				const evidence = sinon.spy();
				const options = {
					meta: { next: [parent] },
					__peerbitOnLocalCommit: evidence,
				};
				const { error } = await outcome(
					log!.append(new Uint8Array([2]), options),
				);
				expect(error).equal(failure);
				const hash = fault.firstCall.args[0].hash;
				fault.restore();
				expect(evidence.args.map(([hashes]) => hashes)).deep.equal(
					applied ? [[hash]] : [],
				);
				const verify = async () => {
					expect(log!.length).equal(applied ? 2 : 1);
					expect(await log!.has(hash)).equal(applied);
					expect((await log!.getHeads().all()).map((e) => e.hash)).deep.equal([
						applied ? hash : parent.hash,
					]);
				};
				await verify();
				await close();
				await open(nativeGraph, true);
				await verify();
			});
		}

		for (const mode of [
			"success",
			"second chunk",
			"post-apply head",
		] as const) {
			it(`${mode} preserves coherent metadata with nativeGraph=${nativeGraph}`, async () => {
				await open(nativeGraph);
				const predecessor = (
					await log!.append(new Uint8Array([200]), { meta: { next: [] } })
				).entry;
				const unrelated = (
					await log!.append(new Uint8Array([201]), { meta: { next: [] } })
				).entry;
				const prior = [predecessor, unrelated];
				// Native-created seed entries may still have pending hot-index writes.
				// Establish the authoritative prior state before installing any fault.
				await log!.entryIndex.flushPendingWrites();
				const before = await snapshot(prior);
				const predecessorBefore = (await log!.entryIndex.properties.index.get(
					toId(predecessor.hash),
				))!.value;
				expect(before.length).to.equal(2);
				expect(before.count).to.equal(2);
				expect(before.rows.size).to.equal(2);
				expect(before.heads).to.deep.equal(
					sorted(prior.map((entry) => entry.hash)),
				);

				const failure = new Error(`injected ${mode} rejection`);
				const db = indexer!.properties.db;
				const exec = db.exec.bind(db);
				const index = log!.entryIndex.properties.index;
				const putBatch = index.putBatch!.bind(index);
				let measuredBatches = 0;
				let insideInitialBatch = false;
				let chunks = 0;
				let releases = 0;
				let injected = false;
				let chunksAtFailure: number | undefined;
				let releasesAtFailure: number | undefined;
				sinon.stub(index, "putBatch").callsFake(async (rows) => {
					if (measuredBatches > 0) return putBatch(rows);
					expect(rows).to.have.length(65);
					measuredBatches++;
					insideInitialBatch = true;
					try {
						return await putBatch(rows);
					} finally {
						insideInitialBatch = false;
					}
				});
				sinon.stub(db, "exec").callsFake(async (sql) => {
					if (
						insideInitialBatch &&
						sql.startsWith("SAVEPOINT peerbit_put_batch_")
					) {
						chunks++;
						if (mode === "second chunk" && chunks === 2) {
							injected = true;
							chunksAtFailure = chunks;
							releasesAtFailure = releases;
							throw failure;
						}
					}
					const result = await exec(sql);
					if (
						insideInitialBatch &&
						sql.startsWith("RELEASE SAVEPOINT peerbit_put_batch_")
					)
						releases++;
					return result;
				});
				if (mode === "post-apply head") {
					const put = index.put.bind(index);
					sinon.stub(index, "put").callsFake(async (row) => {
						await put(row);
						if (!injected && row.hash === predecessor.hash && !row.head) {
							injected = true;
							chunksAtFailure = chunks;
							releasesAtFailure = releases;
							expect(
								(await index.get(toId(predecessor.hash)))!.value.head,
							).to.equal(false);
							throw failure;
						}
					});
				}
				const batch = sinon.spy(log!.entryIndex, "putAppendBatch");
				const payloads = Array.from(
					{ length: 65 },
					(_, i) => new Uint8Array([i]),
				);
				const authorized: number[] = [];
				const result = await outcome(
					log!.appendMany(payloads, {
						meta: { next: [predecessor] },
						canAppend: async (entry) => {
							expect(await entry.verifySignatures()).to.equal(true);
							expect(log!.length).to.equal(2);
							authorized.push((await entry.getPayloadValue())[0]);
							return true;
						},
					}),
				);
				expect(batch.callCount).to.equal(1);
				const entries = batch.firstCall.args[0] as Entry<Uint8Array>[];
				sinon.restore();
				expect(measuredBatches).to.equal(1);
				expect(entries.length).to.equal(65);
				expect(authorized).to.deep.equal(
					Array.from({ length: 65 }, (_, i) => i),
				);
				expect(injected).to.equal(mode !== "success");
				expect(result.error).to.equal(mode === "success" ? undefined : failure);
				// Measure only the 65-row batch. The later predecessor scalar put
				// may or may not use its own SQLite savepoint on a given backend.
				if (mode !== "success") {
					expect(chunksAtFailure).to.equal(2);
					expect(releasesAtFailure).to.equal(mode === "second chunk" ? 1 : 2);
				} else {
					expect(chunks).to.equal(2);
					expect(releases).to.equal(2);
				}
				const allEntries = [...prior, ...entries];
				const live = await snapshot(allEntries);
				const liveBlocks = await checkBlocks(entries, payloads, predecessor);
				await close();
				await open(nativeGraph);
				const reopened = await snapshot(allEntries);
				await log!.load();
				const loaded = await snapshot(allEntries);
				expect(await checkBlocks(entries, payloads, predecessor)).to.deep.equal(
					liveBlocks,
				);

				const committed = mode === "success" ? allEntries : prior;
				const hashes = sorted(committed.map((entry) => entry.hash));
				const headHashes = sorted([
					unrelated.hash,
					mode === "success" ? entries.at(-1)!.hash : predecessor.hash,
				]);
				const expectedRows = new Map(before.rows);
				if (mode === "success") {
					// Compare the authoritative prior row, changing only its head bit.
					expectedRows.set(
						predecessor.hash,
						rowBytes(new ShallowEntry({ ...predecessorBefore, head: false })),
					);
					for (const entry of entries) {
						expectedRows.set(
							entry.hash,
							rowBytes(entry.toShallow(headHashes.includes(entry.hash))),
						);
					}
					expect(
						result.value!.entries.map((entry) => entry.hash),
					).to.deep.equal(entries.map((entry) => entry.hash));
					expect(liveBlocks.length).to.equal(65);
				}
				for (const [stage, state] of Object.entries({
					live,
					reopened,
					loaded,
				})) {
					expect(state.length, `${stage} length`).to.equal(committed.length);
					expect(state.count, `${stage} index count`).to.equal(
						committed.length,
					);
					expect(
						sorted(state.rows.keys()),
						`${stage} exact persisted hashes`,
					).to.deep.equal(sorted(expectedRows.keys()));
					for (const [hash, expected] of expectedRows) {
						expect(
							state.rows.get(hash),
							`${stage} exact persisted row ${hash}`,
						).to.equal(expected);
					}
					expect(state.heads, `${stage} public heads`).to.deep.equal(
						headHashes,
					);
					expect(state.indexedHeads, `${stage} persisted heads`).to.deep.equal(
						headHashes,
					);
					expect(state.array, `${stage} array membership`).to.deep.equal(
						hashes,
					);
					expect(state.has, `${stage} public membership`).to.deep.equal(hashes);
					expect(state.indexed, `${stage} exact hash lookups`).to.deep.equal(
						hashes,
					);
					if (nativeGraph)
						expect(state.native, `${stage} native membership`).to.deep.equal(
							hashes,
						);
					for (const [key, cachedHash] of state.cache) {
						expect(key, `${stage} cache key`).to.equal(cachedHash);
						expect(
							hashes,
							`${stage} cache contains only committed entries`,
						).to.include(key);
					}
				}
			});
		}
	}

	const sortedRows = (rows: Map<string, string>) =>
		[...rows].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
	const expectSameState = (
		live: Awaited<ReturnType<typeof snapshot>>,
		reopened: Awaited<ReturnType<typeof snapshot>>,
		stage: string,
	) => {
		expect(live.length, `${stage}: in-memory length`).to.equal(reopened.length);
		expect(live.count, `${stage}: index count`).to.equal(reopened.count);
		expect(sortedRows(live.rows), `${stage}: persisted rows`).to.deep.equal(
			sortedRows(reopened.rows),
		);
		expect(live.heads, `${stage}: public heads`).to.deep.equal(reopened.heads);
		expect(live.indexedHeads, `${stage}: persisted heads`).to.deep.equal(
			reopened.indexedHeads,
		);
		expect(live.array, `${stage}: array membership`).to.deep.equal(
			reopened.array,
		);
		expect(live.has, `${stage}: public membership`).to.deep.equal(reopened.has);
		expect(live.indexed, `${stage}: exact hash lookups`).to.deep.equal(
			reopened.indexed,
		);
		expect(live.native, `${stage}: native membership`).to.deep.equal(
			reopened.native,
		);
		for (const [key, cachedHash] of live.cache) {
			expect(key, `${stage}: cache key`).to.equal(cachedHash);
			expect(
				reopened.indexed,
				`${stage}: cache holds only entries a reopen finds`,
			).to.include(key);
		}
	};

	const failHundredEntryBatch = async (
		nativeGraph: boolean,
		sharedLogOptions: boolean,
	) => {
		await open(nativeGraph, sharedLogOptions);
		const predecessor = (
			await log!.append(new Uint8Array([200]), { meta: { next: [] } })
		).entry;
		await log!.entryIndex.flushPendingWrites();
		const before = await snapshot([predecessor]);
		const predecessorBefore = (await log!.entryIndex.properties.index.get(
			toId(predecessor.hash),
		))!.value;
		expect(before.length).to.equal(1);
		expect(before.count).to.equal(1);

		const failure = new Error("injected second chunk rejection");
		const db = indexer!.properties.db;
		const exec = db.exec.bind(db);
		const index = log!.entryIndex.properties.index;
		const putBatch = index.putBatch!.bind(index);
		const del = index.del.bind(index);
		let batchRows: string[] | undefined;
		let insideBatch = false;
		let savepoints = 0;
		let releases = 0;
		let releasesAtFailure: number | undefined;
		const deleted: string[] = [];
		sinon.stub(index, "putBatch").callsFake(async (rows) => {
			if (batchRows) return putBatch(rows);
			batchRows = rows.map((row) => row.hash);
			insideBatch = true;
			try {
				return await putBatch(rows);
			} finally {
				insideBatch = false;
			}
		});
		sinon.stub(db, "exec").callsFake(async (sql) => {
			if (
				insideBatch &&
				sql.startsWith("SAVEPOINT peerbit_put_batch_") &&
				++savepoints === 2
			) {
				releasesAtFailure = releases;
				throw failure;
			}
			const result = await exec(sql);
			if (insideBatch && sql.startsWith("RELEASE SAVEPOINT peerbit_put_batch_"))
				releases++;
			return result;
		});
		sinon.stub(index, "del").callsFake(async (query) => {
			const ids = await del(query);
			deleted.push(...ids.map((id) => String(id.primitive)));
			return ids;
		});
		const batch = sinon.spy(log!.entryIndex, "putAppendBatch");
		const result = await outcome(
			log!.appendMany(
				Array.from({ length: 100 }, (_, i) => new Uint8Array([i])),
				{
					meta: { next: [predecessor] },
					// A JavaScript authorizer keeps both graph modes on the indexed
					// batch. With SharedLog's options the log-wide canAppend does that.
					...(sharedLogOptions ? {} : { canAppend: () => true }),
				},
			),
		);
		expect(batch.callCount).to.equal(1);
		const entries = batch.firstCall.args[0] as Entry<Uint8Array>[];
		sinon.restore();
		expect(result.error).to.equal(failure);
		expect(entries).to.have.length(100);
		expect(batchRows).to.deep.equal(entries.map((entry) => entry.hash));
		// SQLite commits each 64-row chunk on its own, so the fault arrives after
		// the first 64 rows of this batch are durable.
		expect(savepoints).to.equal(2);
		expect(releasesAtFailure).to.equal(1);
		const all = [predecessor, ...entries];
		return {
			predecessor,
			predecessorBefore,
			before,
			entries,
			all,
			// Compensation removes exactly the rows that were durable at the fault.
			expectCommittedChunkRemoved: () =>
				expect(sorted(deleted), "rows removed by compensation").to.deep.equal(
					sorted(entries.slice(0, 64).map((entry) => entry.hash)),
				),
			failed: await snapshot(all),
		};
	};

	const expectHundredEntryRetry = async (
		{
			predecessor,
			predecessorBefore,
			before,
			entries,
			all,
		}: Awaited<ReturnType<typeof failHundredEntryBatch>>,
		retryEntries: Entry<Uint8Array>[],
		nativeGraph: boolean,
		sharedLogOptions: boolean,
	) => {
		const retryIndex = log!.entryIndex.properties.index;
		const retryPutBatch = retryIndex.putBatch!.bind(retryIndex);
		const retriedRows: string[] = [];
		sinon.stub(retryIndex, "putBatch").callsFake(async (rows) => {
			retriedRows.push(...rows.map((row) => row.hash));
			return retryPutBatch(rows);
		});
		await log!.entryIndex.putAppendBatch(retryEntries, {
			unique: true,
			externalNextHashes: [predecessor.hash],
		});
		sinon.restore();
		expect(sorted(retriedRows)).to.deep.equal(
			sorted(entries.map((entry) => entry.hash)),
		);

		const head = entries.at(-1)!.hash;
		const expectedRows = new Map(before.rows);
		expectedRows.set(
			predecessor.hash,
			rowBytes(new ShallowEntry({ ...predecessorBefore, head: false })),
		);
		for (const entry of entries) {
			expectedRows.set(
				entry.hash,
				rowBytes(entry.toShallow(entry.hash === head)),
			);
		}
		const hashes = sorted(all.map((entry) => entry.hash));
		const retried = await snapshot(all);
		expect(retried.length).to.equal(101);
		expect(retried.count).to.equal(101);
		expect(sortedRows(retried.rows)).to.deep.equal(sortedRows(expectedRows));
		expect(retried.heads).to.deep.equal([head]);
		expect(retried.indexed).to.deep.equal(hashes);
		expect(retried.has).to.deep.equal(hashes);
		if (nativeGraph) expect(retried.native).to.deep.equal(hashes);
		await close();
		await open(nativeGraph, sharedLogOptions);
		expectSameState(retried, await snapshot(all), "after the retry");
	};

	for (const sharedLogOptions of [false, true]) {
		const opened = sharedLogOptions ? " and SharedLog's open options" : "";
		for (const nativeGraph of [false, true]) {
			it(`a 100-entry batch that fails in its second chunk leaves memory equal to a reopen and retries each entry once with nativeGraph=${nativeGraph}${opened}`, async () => {
				const batch = await failHundredEntryBatch(
					nativeGraph,
					sharedLogOptions,
				);
				await close();
				await open(nativeGraph, sharedLogOptions);
				const reopened = await snapshot(batch.all);
				expectSameState(batch.failed, reopened, "after the failed batch");
				// Compensation removes the committed chunk instead of leaving a prefix.
				batch.expectCommittedChunkRemoved();
				expect(sortedRows(reopened.rows)).to.deep.equal(
					sortedRows(batch.before.rows),
				);
				expect(reopened.heads).to.deep.equal([batch.predecessor.hash]);

				// Retry the same signed entries, loaded from their stored blocks.
				const retryEntries = await Promise.all(
					batch.entries.map(async (entry) => {
						const stored = await Entry.fromMultihash<Uint8Array>(
							store!,
							entry.hash,
						);
						stored.init(log!);
						return stored;
					}),
				);
				await expectHundredEntryRetry(
					batch,
					retryEntries,
					nativeGraph,
					sharedLogOptions,
				);
			});

			it(`a 100-entry batch that fails in its second chunk restores the prior state and a retry on the same log commits each entry once with nativeGraph=${nativeGraph}${opened}`, async () => {
				const batch = await failHundredEntryBatch(
					nativeGraph,
					sharedLogOptions,
				);
				// Without a reopen, a stale length, cache or native fact would count
				// the retried entries twice.
				expectSameState(batch.failed, batch.before, "after the failed batch");
				batch.expectCommittedChunkRemoved();
				await expectHundredEntryRetry(
					batch,
					batch.entries,
					nativeGraph,
					sharedLogOptions,
				);
			});
		}
	}

	for (const nativeGraph of [false, true]) {
		it(`a failed batch with a missing external next hash rethrows its own error and keeps the log writable with nativeGraph=${nativeGraph}`, async () => {
			await open(nativeGraph);
			const predecessor = (
				await log!.append(new Uint8Array([200]), { meta: { next: [] } })
			).entry;
			await log!.entryIndex.flushPendingWrites();
			const before = await snapshot([predecessor]);
			const entries: Entry<Uint8Array>[] = [];
			for (let i = 0; i < 65; i++)
				entries.push(
					await createEntry({
						store: store!,
						identity,
						data: new Uint8Array([i]),
						meta: { next: [entries.at(-1) ?? predecessor] },
					}),
				);

			const failure = new Error("injected second chunk rejection");
			const db = indexer!.properties.db;
			const exec = db.exec.bind(db);
			const index = log!.entryIndex.properties.index;
			const putBatch = index.putBatch!.bind(index);
			let insideBatch = false;
			let savepoints = 0;
			sinon.stub(index, "putBatch").callsFake(async (rows) => {
				insideBatch = true;
				try {
					return await putBatch(rows);
				} finally {
					insideBatch = false;
				}
			});
			sinon.stub(db, "exec").callsFake(async (sql) => {
				if (
					insideBatch &&
					sql.startsWith("SAVEPOINT peerbit_put_batch_") &&
					++savepoints === 2
				)
					throw failure;
				return exec(sql);
			});
			// appendMany reads its predecessors' hashes after awaiting, and a
			// concurrent rejoin of the same in-memory entry can clear one meanwhile.
			const result = await outcome(
				log!.entryIndex.putAppendBatch(entries, {
					unique: true,
					externalNextHashes: [
						predecessor.hash,
						undefined as unknown as string,
					],
				}),
			);
			sinon.restore();
			expect(savepoints).to.equal(2);
			expect(result.error).to.equal(failure);
			const all = [predecessor, ...entries];
			expectSameState(await snapshot(all), before, "after the failed batch");

			// Compensation completed, so the index is not poisoned: the log keeps
			// accepting writes and closes normally.
			const later = (
				await log!.append(new Uint8Array([201]), {
					meta: { next: [predecessor] },
				})
			).entry;
			await log!.entryIndex.flushPendingWrites();
			const written = await snapshot([...all, later]);
			expect(written.length).to.equal(2);
			expect(written.heads).to.deep.equal([later.hash]);
			await close();
			await open(nativeGraph);
			expectSameState(
				written,
				await snapshot([...all, later]),
				"after a later append",
			);
		});
	}

	for (const mode of ["get", "getMany"] as const) {
		it(`invalidates completed and in-flight ${mode} cache publication on rollback`, async () => {
			await open(false);
			const chunkEntered = gate();
			const failAppend = gate();
			const readEntered = gate();
			const releaseRead = gate();
			const failure = new Error("second chunk failed during a block read");
			const db = indexer!.properties.db;
			const exec = db.exec.bind(db);
			let chunks = 0;
			sinon.stub(db, "exec").callsFake(async (sql) => {
				if (sql.startsWith("SAVEPOINT peerbit_put_batch_") && ++chunks === 2) {
					chunkEntered.resolve();
					await failAppend.promise;
					throw failure;
				}
				return exec(sql);
			});
			const batch = sinon.spy(log!.entryIndex, "putAppendBatch");
			const appended = outcome(
				log!.appendMany(
					Array.from({ length: 65 }, (_, i) => new Uint8Array([i])),
					{
						meta: { next: [] },
						canAppend: async (entry) => {
							expect(await entry.verifySignatures()).to.equal(true);
							return true;
						},
					},
				),
			);
			let pendingRead:
				| ReturnType<typeof outcome<Entry<Uint8Array> | undefined>>
				| undefined;
			try {
				await enteredBeforeCompletion(chunkEntered.promise, appended);
				const [completedEntry, delayedEntry] = batch.firstCall.args[0];
				const cache = log!.entryIndex["cache"];
				expect(cache.has(completedEntry.hash)).to.equal(false);
				expect(cache.has(delayedEntry.hash)).to.equal(false);
				const completed = await log!.entryIndex.get(completedEntry.hash);
				expect(await completed!.verifySignatures()).to.equal(true);
				expect(await completed!.getPayloadValue()).to.deep.equal(
					new Uint8Array([0]),
				);
				expect(cache.get(completedEntry.hash)?.hash).to.equal(
					completedEntry.hash,
				);

				let bytes: Uint8Array | undefined;
				if (mode === "get") {
					const get = store!.get.bind(store);
					sinon.stub(store!, "get").callsFake(async (hash, options) => {
						const result = await get(hash, options);
						if (hash === delayedEntry.hash) {
							bytes = result;
							readEntered.resolve();
							await releaseRead.promise;
						}
						return result;
					});
					pendingRead = outcome(log!.entryIndex.get(delayedEntry.hash));
				} else {
					const getMany = store!.getMany.bind(store);
					sinon.stub(store!, "getMany").callsFake(async (hashes, options) => {
						const results = await getMany(hashes, options);
						const position = hashes.indexOf(delayedEntry.hash);
						if (position !== -1) {
							bytes = results[position];
							readEntered.resolve();
							await releaseRead.promise;
						}
						return results;
					});
					pendingRead = outcome(
						log!.entryIndex
							.getMany([delayedEntry.hash])
							.then((entries) => entries[0]),
					);
				}
				await enteredBeforeCompletion(readEntered.promise, pendingRead);
				expect(bytes).not.to.equal(undefined);
				expect((await calculateRawCid(bytes!)).cid).to.equal(delayedEntry.hash);
				failAppend.resolve();
				expect((await appended).error).to.equal(failure);
				expect(
					cache.has(completedEntry.hash),
					"completed read cache evicted",
				).to.equal(false);
				expect(
					cache.has(delayedEntry.hash),
					"delayed read has not published",
				).to.equal(false);
				expect(log!.length).to.equal(0);
				expect(await log!.entryIndex.properties.index.getSize()).to.equal(0);

				releaseRead.resolve();
				const resolved = await pendingRead;
				expect(resolved.error).to.equal(undefined);
				expect(resolved.value!.hash).to.equal(delayedEntry.hash);
				expect(await resolved.value!.verifySignatures()).to.equal(true);
				expect(await resolved.value!.getPayloadValue()).to.deep.equal(
					new Uint8Array([1]),
				);
				expect(
					cache.has(delayedEntry.hash),
					"stale read must not republish",
				).to.equal(false);
				expect(cache.has(completedEntry.hash)).to.equal(false);
				expect(await log!.has(delayedEntry.hash)).to.equal(false);
				// Known retained blocks may resolve without being log members.
				expect(await store!.get(delayedEntry.hash)).to.deep.equal(bytes);
			} finally {
				failAppend.resolve();
				releaseRead.resolve();
				await appended;
				await pendingRead;
			}
		});
	}
});
