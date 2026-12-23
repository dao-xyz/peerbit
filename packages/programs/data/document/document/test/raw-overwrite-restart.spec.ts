import { deserialize, serialize } from "@dao-xyz/borsh";
import {
	ExchangeHeadsMessage,
	RawExchangeHeadsMessage,
} from "@peerbit/shared-log";
import { expect } from "chai";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Peerbit } from "peerbit";
import { createRustPeerbitOptions } from "peerbit/rust";
import sinon from "sinon";
import {
	FsDocument,
	FsProjection,
	FsStore,
	projectFsDocument,
} from "../benchmark/shared-fs-fixture.js";

describe("batched exchange of repeated file writes", () => {
	const id = "name:/a";
	const args = {
		replicate: { offset: 0, factor: 1 },
		timeUntilRoleMaturity: 0,
		nativeGraph: true,
		canPerform: async () => true,
		index: { type: FsProjection, transform: projectFsDocument },
	};
	const local = { local: true, remote: false } as const;
	const snapshot = async ({ docs }: FsStore) => {
		const projected = await docs.index.get(id, { ...local, resolve: false });
		return {
			entries: docs.log.log.length,
			heads: (await docs.log.log.getHeads().all()).map((head) => head.hash),
			indexedHead: projected?.__context.head,
			created: projected?.__context.created,
			modified: projected?.__context.modified,
			projection: projected?.chunkRefs,
			resolved: (await docs.get(id, local))?.chunkRefs,
		};
	};

	// Serialize one real multi-hash transfer without a network: no
	// coalescing timer or competing repair can split or mask the frame.
	const transfer = async (
		source: FsStore,
		target: FsStore,
		hashes: string[],
		raw: boolean,
		retry = false,
		groupedRoots = false,
		plainFrame?: "pairs" | "singletons",
	) => {
		const sender = source.docs.log;
		const from = source.node.identity.publicKey;
		const frames: string[][] = [];
		const sandbox = sinon.createSandbox();
		try {
			sandbox.stub(sender as any, "peerSupportsRawExchangeHeads").returns(raw);
			sandbox.stub(sender.rpc, "send").callsFake(async (message) => {
				expect(message).instanceOf(
					raw ? RawExchangeHeadsMessage : ExchangeHeadsMessage,
				);
				if (
					plainFrame === "singletons" &&
					message instanceof ExchangeHeadsMessage
				) {
					// Inject the negotiated marker without depending on sender coalescing.
					message.reserved[0] = 4 | 16;
				}
				const decoded = raw
					? deserialize(serialize(message), RawExchangeHeadsMessage)
					: deserialize(serialize(message), ExchangeHeadsMessage);
				frames.push(
					decoded.heads.map((head) =>
						"hash" in head ? head.hash : head.entry.hash,
					),
				);
				await target.docs.log.onMessage(decoded, { from } as any);
				if (plainFrame === "singletons" && hashes.length === 4) {
					// Replay must not be what admits the suffix after the throw.
					expect(target.docs.log.log.length).to.equal(hashes.length);
				}
				if (retry) await target.docs.log.onMessage(decoded, { from } as any);
			});
			await sender["pushEntryHashChunk"](
				target.node.identity.publicKey.hashcode(),
				hashes,
				{ groupedRoots, pipelineReceipt: groupedRoots || !!plainFrame },
				() => true,
			);
			expect(frames).deep.equal([hashes]);
		} finally {
			sandbox.restore();
		}
	};

	const withPair = async (
		receiver: "JS" | "native" | "persisted",
		raw: boolean,
		options: NonNullable<Parameters<FsStore["open"]>[0]>,
		run: (
			source: FsStore,
			target: FsStore,
			reopen: () => Promise<FsStore>,
		) => Promise<void>,
	) => {
		const sync = { rawExchangeHeads: raw };
		const replica = {
			args: {
				...args,
				sync,
				nativeBackbone:
					receiver !== "JS" ? { optional: false } : (false as const),
				...options,
			},
		};
		const directory = await mkdtemp(join(tmpdir(), "peerbit-fs-overwrite-"));
		const createReader = () =>
			Peerbit.create({
				directory,
				...(receiver === "native" ? createRustPeerbitOptions() : {}),
			});
		let writer: Peerbit | undefined;
		let reader: Peerbit | undefined;
		try {
			writer = await Peerbit.create();
			reader = await createReader();
			const source = await writer.open(new FsStore(), {
				args: { ...args, sync, batchIndependentPuts: receiver === "persisted" },
			});
			const target = await reader.open(source.clone(), replica);
			expect(!!target.docs.log["_nativeBackbone"]).equal(receiver !== "JS");
			const clone = source.clone();
			await run(source, target, async () => {
				await writer!.stop();
				writer = undefined;
				await reader!.stop();
				reader = await createReader();
				return reader.open(clone, replica);
			});
		} finally {
			await Promise.allSettled([writer?.stop(), reader?.stop()]);
			await rm(directory, { recursive: true, force: true });
		}
	};

	for (const receiver of ["JS", "native"] as const) {
		for (const order of ["raw oldest first", "raw newest first", "plain"]) {
			it(`keeps the file tip and projection offline (${receiver}, ${order})`, async () => {
				const raw = order !== "plain";
				const strictHistory = order === "raw newest first";
				await withPair(
					receiver,
					raw,
					{ strictHistory },
					async (source, target, reopen) => {
						const changes: string[] = [];
						target.docs.events.addEventListener("change", ({ detail }) => {
							for (const added of detail.added)
								changes.push(added.__context.head);
						});
						const { entries } = await source.docs.putMany(
							["v1", "v2", "v3"].map(
								(version) =>
									new FsDocument({ id, kind: "name", chunkRefs: [version] }),
							),
							{ target: "none", replicate: false },
						);
						const tip = entries[2]!.hash;
						expect(entries[1]!.meta.next).deep.equal([entries[0]!.hash]);
						expect(entries[2]!.meta.next).deep.equal([entries[1]!.hash]);

						const hashes = entries.map(({ hash }) => hash);
						await transfer(
							source,
							target,
							order === "raw newest first" ? [...hashes].reverse() : hashes,
							raw,
						);
						const received = await snapshot(target);
						const reopened = await snapshot(await reopen());
						const expected = {
							entries: 3,
							heads: [tip],
							indexedHead: tip,
							created: entries[0]!.meta.clock.timestamp.wallTime,
							modified: entries[2]!.meta.clock.timestamp.wallTime,
							projection: ["v3"],
							resolved: ["v3"],
						};
						expect({ received, reopened }).deep.equal({
							received: expected,
							reopened: expected,
						});
						expect(changes).deep.equal(hashes);
					},
				);
			});
		}
	}

	for (const { frame, firstStored, fail } of [
		{ frame: "pairs", firstStored: false, fail: 2 },
		{ frame: "pairs", firstStored: true, fail: 2 },
		{ frame: "singletons", firstStored: false, fail: 2 },
		{ frame: "singletons", firstStored: false, fail: 1 },
		{ frame: "singletons", firstStored: true, fail: 2 },
	] as const) {
		it(`isolates a throwing projection across plain ${frame} (first stored: ${firstStored}, failure: ${fail})`, async () => {
			const projected: string[] = [];
			await withPair(
				"persisted",
				false,
				{
					batchIndependentPuts: true,
					appendDurability: "strict",
					index: {
						type: FsProjection,
						transform: async (doc) => {
							projected.push(doc.id);
							if (doc.bytes[0] === fail) throw new Error("projection failed");
							return projectFsDocument(doc);
						},
					},
				},
				async (source, target, reopen) => {
					const docs = [1, 2, 3, 4].map(
						(n) =>
							new FsDocument({
								id: "chunk:" + n,
								kind: "chunk",
								bytes: new Uint8Array(
									frame === "pairs" ? 64 * 1024 : 1024,
								).fill(n),
							}),
					);
					const { entries } = await source.docs.putMany(docs, {
						meta: { next: [] },
						target: "none",
						replicate: false,
					});
					const hashes = entries.map(({ hash }) => hash);
					const sender = source.docs.log;
					const capabilities =
						target.docs.log["replicationInfoV2ReceiveCapabilities"]();
					sender["_peerSyncCapabilities"].set(
						target.node.identity.publicKey.hashcode(),
						capabilities,
					);
					const changes: string[][] = [];
					if (frame === "singletons") {
						expect(
							capabilities & (1 << 11),
							"plain singleton capability",
						).not.to.equal(0);
						target.docs.events.addEventListener("change", ({ detail }) => {
							changes.push(detail.added.map((doc) => doc.__context.head));
						});
					}
					if (firstStored)
						await transfer(source, target, hashes.slice(0, 1), false);
					await transfer(source, target, hashes, false, true, false, frame);
					expect(projected).deep.equal(docs.map((doc) => doc.id));
					if (frame === "singletons") {
						expect(changes).deep.equal(
							hashes.filter((_, i) => i !== fail - 1).map((hash) => [hash]),
						);
					}
					const verify = async (store: FsStore) => {
						expect(store.docs.log.log.length).to.equal(4);
						for (const [i, doc] of docs.entries()) {
							const actual = await store.docs.get(doc.id, local);
							if (i === fail - 1) expect(actual).to.be.undefined;
							else expect(actual?.bytes).to.deep.equal(doc.bytes);
						}
					};
					await verify(target);
					await verify(await reopen());
				},
			);
		});
	}

	it("keeps the second plain pair reachable after a throwing root policy", async () => {
		await withPair(
			"persisted",
			false,
			{
				batchIndependentPuts: true,
				appendDurability: "strict",
				canPerform: async ({ type, value }) => {
					if (type !== "put") return false;
					if (value.bytes[0] === 2) throw new Error("second PUT failed");
					return true;
				},
			},
			async (source, target, reopen) => {
				const docs = [1, 2, 3, 4].map(
					(n) =>
						new FsDocument({
							id: "chunk:" + n,
							kind: "chunk",
							bytes: new Uint8Array(64 * 1024).fill(n),
						}),
				);
				const { entries } = await source.docs.putMany(docs, {
					meta: { next: [] },
					target: "none",
					replicate: false,
				});
				const hashes = entries.map(({ hash }) => hash);
				const sender = source.docs.log;
				const peer = target.node.identity.publicKey.hashcode();
				const capabilities =
					target.docs.log["replicationInfoV2ReceiveCapabilities"]();
				expect(
					!!sender["_logProperties"]?.canGroupIndependentRoots,
					"sender grouping",
				).to.equal(true);
				expect(
					!!target.docs.log["_persistedReceiptStorage"],
					"receipt storage",
				).to.equal(true);
				expect(
					!!target.docs.log["_logProperties"]?.canGroupIndependentRoots,
					"receiver grouping",
				).to.equal(true);
				expect(
					target.docs.log[
						"_coordinates"
					].canUseBackboneOnlyCoordinatePersistence(),
					"coordinates",
				).to.equal(true);
				sender["_peerSyncCapabilities"].set(peer, capabilities);
				const sent: string[][] = [];
				const stub = sinon
					.stub(sender.rpc, "send")
					.callsFake(async (message) => {
						const decoded = deserialize(
							serialize(message),
							ExchangeHeadsMessage,
						);
						sent.push(decoded.heads.map(({ entry }) => entry.hash));
						await target.docs.log.onMessage(decoded, {
							from: source.node.identity.publicKey,
						} as any);
					});
				try {
					await sender["pushEntryHashChunk"](
						peer,
						hashes,
						{ pipelineReceipt: true },
						() => true,
					);
					expect(sent).to.deep.equal([hashes]);
					expect(target.docs.log.log.length).to.equal(1);
					await sender["pushEntryHashChunk"](
						peer,
						hashes.slice(1),
						{
							repairHint: true,
							repairFirstPair: new Set(hashes.slice(0, 2)),
						},
						() => true,
					);
					expect(sent).to.deep.equal([hashes, [hashes[1]], hashes.slice(2)]);
				} finally {
					stub.restore();
				}
				const offline = await reopen();
				expect(offline.docs.log.log.length).to.equal(3);
				for (const i of [0, 2, 3]) {
					expect(
						(await offline.docs.get(docs[i]!.id, local))?.bytes,
					).to.deep.equal(docs[i]!.bytes);
				}
				expect(await offline.docs.get(docs[1]!.id, local)).to.be.undefined;
			},
		);
	});

	const checkIndependent = (
		scenario: string,
		raw: boolean,
		singletons = false,
	) => {
		const wire = raw ? "grouped raw" : singletons ? "plain singletons" : "plain";
		it(`handles independent ${wire} PUTs on a native receiver (${scenario})`, async () => {
			const scalar = scenario === "opt-out" || scenario === "duplicate";
			const calls: string[] = [];
			const prefixes: number[] = [];
			const projections: string[] = [];
			const changes: string[][] = [];
			let observing: FsStore;
			await withPair(
				singletons ? "persisted" : "native",
				raw,
				{
					...(singletons ? { appendDurability: "strict" as const } : {}),
					batchIndependentPuts: scenario !== "opt-out",
					canPerform: async ({ type, entry, value }) => {
						if (type !== "put") return false;
						calls.push(entry.hash);
						prefixes.push(await observing.docs.index.getSize());
						if (value.bytes[0] === 2) {
							if (
								scenario === "throw" ||
								(scenario === "retry" && calls.length === 2)
							)
								throw new Error("middle PUT failed");
							if (scenario === "deny" || scenario === "retry") return false;
						}
						return true;
					},
					index: {
						type: FsProjection,
						transform: async (document) => {
							projections.push(document.id);
							return projectFsDocument(document);
						},
					},
				},
				async (source, target, reopen) => {
					observing = target;
					target.docs.events.addEventListener("change", ({ detail }) => {
						changes.push(detail.added.map((doc) => doc.__context.head));
					});
					const chunks = [1, 2, 3].map(
						(n) =>
							new FsDocument({
								id: "chunk:" + (scenario === "duplicate" && n === 3 ? 1 : n),
								kind: "chunk",
								bytes: new Uint8Array([n]),
							}),
					);
					// Force three distinct signed roots even when document IDs repeat.
					const { entries } = await source.docs.putMany(chunks, {
						meta: { next: [] },
						target: "none",
						replicate: false,
					});
					expect(entries.map((entry) => entry.meta.next)).deep.equal([
						[],
						[],
						[],
					]);
					const hashes = entries.map(({ hash }) => hash);
					await transfer(
						source,
						target,
						hashes,
						raw,
						scenario === "retry",
						raw,
						singletons ? "singletons" : undefined,
					);
					const admitted =
						scenario === "throw"
							? [0]
							: scenario === "deny" || scenario === "retry"
								? [0, 2]
								: [0, 1, 2];
					const accepted = admitted.map((i) => hashes[i]!);
					expect(calls).deep.equal(
						scenario === "throw"
							? hashes.slice(0, 2)
							: scenario === "retry"
								? [...hashes.slice(0, 2), ...hashes.slice(1)]
								: hashes,
					);
					expect(projections).deep.equal(admitted.map((i) => chunks[i]!.id));
					expect(changes.flat()).deep.equal(accepted);
					if (scalar || scenario === "fresh") {
						expect(prefixes).deep.equal(scalar ? [0, 1, 2] : [0, 0, 0]);
						expect(changes).deep.equal(
							scalar || singletons ? hashes.map((hash) => [hash]) : [hashes],
						);
					}
					const verify = async ({ docs }: FsStore) => {
						expect(docs.log.log.length).equal(accepted.length);
						expect(
							(await docs.log.log.getHeads().all()).map(({ hash }) => hash),
						).to.have.members(accepted);
						const indexes = scenario === "duplicate" ? [1, 2] : admitted;
						expect(await docs.index.getSize()).equal(indexes.length);
						for (const i of indexes) {
							const chunk = chunks[i]!;
							const row = await docs.index.get(chunk.id, {
								...local,
								resolve: false,
							});
							expect(row?.__context.head).equal(hashes[i]);
							expect((await docs.get(chunk.id, local))?.bytes).deep.equal(
								chunk.bytes,
							);
						}
					};
					await verify(target);
					await verify(await reopen());
				},
			);
		});
	};

	for (const scenario of [
		"fresh",
		"deny",
		"throw",
		"retry",
		"opt-out",
		"duplicate",
	]) {
		checkIndependent(scenario, false);
		checkIndependent(scenario, true);
		checkIndependent(scenario, false, true);
	}
});
