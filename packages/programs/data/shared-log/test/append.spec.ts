import { create as createRustIndexer } from "@peerbit/indexer-rust";
import { TestSession } from "@peerbit/test-utils";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import sinon from "sinon";
import { EventStore } from "./utils/stores/index.js";

const writeNativeDocumentSchemaU32 = (out: number[], value: number) => {
	out.push(
		value & 0xff,
		(value >> 8) & 0xff,
		(value >> 16) & 0xff,
		value >>> 24,
	);
};

const writeNativeDocumentSchemaString = (out: number[], value: string) => {
	const bytes = new TextEncoder().encode(value);
	writeNativeDocumentSchemaU32(out, bytes.byteLength);
	out.push(...bytes);
};

const contextOnlyNativeDocumentSchema = (): Uint8Array => {
	const out: number[] = [1, 14];
	writeNativeDocumentSchemaU32(out, 1);
	out.push(0);
	writeNativeDocumentSchemaU32(out, 5);
	for (const [name, index, id, type] of [
		["created", 1, 101, 4],
		["modified", 2, 102, 4],
		["head", 3, 103, 12],
		["gid", 4, 104, 12],
		["size", 5, 105, 3],
	] as const) {
		writeNativeDocumentSchemaString(out, name);
		writeNativeDocumentSchemaU32(out, index);
		writeNativeDocumentSchemaU32(out, id);
		out.push(type);
	}
	return Uint8Array.from(out);
};

const nativeMode = {
	nativeGraph: true,
	nativeBackbone: { optional: false },
};

describe("append", () => {
	let session: TestSession;

	before(async () => {});

	afterEach(async () => {
		await session.stop();
	});

	it("waits for no tracker to open a log, to append to it or to receive", async () => {
		session = await TestSession.connected(2);
		for (const peer of session.peers) {
			sinon
				.stub((peer.services as any).fanout, "queryProviders")
				.returns(new Promise(() => {}));
		}
		const [writer, reader] = session.peers;
		const args = { replicate: { factor: 1 } };
		const source = await writer.open(new EventStore<string, any>(), { args });
		const target = await reader.open(source.clone(), { args });
		await source.log.waitForReplicator(reader.identity.publicKey);

		const { entry } = await source.add("hello");
		await waitForResolved(
			async () => expect(await target.log.log.has(entry.hash)).to.be.true,
		);
	});

	it("canAppend checked once", async () => {
		session = await TestSession.disconnected(1);

		const store = await session.peers[0].open(new EventStore<string, any>());
		const canAppend = sinon.spy(store.log.canAppend);
		store.log.canAppend = canAppend;
		await store.add("a");

		expect(canAppend.callCount).to.be.eq(1);
	});

	it("override option canAppend checked once", async () => {
		session = await TestSession.disconnected(1);

		const store = await session.peers[0].open(new EventStore<string, any>());
		const canAppend = sinon.spy(store.log.canAppend);
		store.log.canAppend = canAppend;

		let canAppendOverride = false;
		await store.add("a", {
			canAppend: () => {
				canAppendOverride = true;
				return true;
			},
		});
		expect(canAppend.callCount).to.be.eq(1);
		expect(canAppendOverride).to.be.true;
	});

	it("appendMany appends a local chain with one shared-log change", async () => {
		session = await TestSession.disconnected(1);
		const changes: any[] = [];
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				onChange: (change) => {
					changes.push(change);
				},
				replicate: false,
			},
		});

		const result = await store.addMany(["a", "b", "c"], {
			replicate: false,
			target: "none",
		});

		expect(result.entries).to.have.length(3);
		expect(result.entries[1].meta.next).to.deep.equal([result.entries[0].hash]);
		expect(result.entries[2].meta.next).to.deep.equal([result.entries[1].hash]);
		expect(
			(await store.log.log.getHeads().all()).map((head) => head.hash),
		).to.deep.equal([result.entries[2].hash]);
		expect(changes).to.have.length(1);
		expect(
			changes[0].added.map((added: any) => added.entry.hash),
		).to.deep.equal(result.entries.map((entry) => entry.hash));
		expect(changes[0].added.map((added: any) => added.head)).to.deep.equal([
			false,
			false,
			true,
		]);
	});

	it("appendMany plans local append assignments in one native batch", async () => {
		session = await TestSession.disconnected(1);
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: false,
				timeUntilRoleMaturity: 0,
			},
		});
		const backbone = (store.log as any)._nativeBackbone;
		expect(backbone).to.exist;
		const batchSpy = sinon.spy(backbone, "planAppendForGidsBatch");
		const singleSpy = sinon.spy(backbone, "planAppendForGid");
		try {
			await store.addMany(["a", "b", "c"], {
				delivery: true,
				replicate: false,
			});

			expect(batchSpy.callCount).equal(1);
			expect(singleSpy.callCount).equal(0);
		} finally {
			batchSpy.restore();
			singleSpy.restore();
		}
	});

	it("appendMany plans target-none local assignments in one native batch", async () => {
		session = await TestSession.disconnected(1);
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: false,
				timeUntilRoleMaturity: 0,
			},
		});
		const backbone = (store.log as any)._nativeBackbone;
		expect(backbone).to.exist;
		const batchSpy = sinon.spy(backbone, "planAppendForGidsBatch");
		const localSingleSpy = sinon.spy(backbone, "planLocalAppendForGidCompact");
		const deliverySingleSpy = sinon.spy(backbone, "planAppendForGid");
		try {
			await store.addMany(["a", "b", "c"], {
				target: "none",
			});

			expect(batchSpy.callCount).equal(1);
			expect(localSingleSpy.callCount).equal(0);
			expect(deliverySingleSpy.callCount).equal(0);
		} finally {
			deliverySingleSpy.restore();
			localSingleSpy.restore();
			batchSpy.restore();
		}
	});

	it("appendMany coalesces a local chain to the final shared-log head", async () => {
		session = await TestSession.disconnected(1);
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: false,
				timeUntilRoleMaturity: 0,
			},
		});
		const backbone = (store.log as any)._nativeBackbone;
		expect(backbone).to.exist;
		const batchSpy = sinon.spy(backbone, "planAppendForGidsBatch");
		const singleSpy = sinon.spy(backbone, "planAppendForGid");
		try {
			const result = await store.addMany(["a", "b", "c"], {
				replicate: false,
			});

			expect(batchSpy.callCount).equal(0);
			expect(singleSpy.callCount).equal(1);
			const coordinateRows = await store.log.entryCoordinatesIndex
				.iterate({}, { shape: { hash: true } })
				.all();
			expect(coordinateRows).to.have.length(1);
			expect(coordinateRows[0]!.value.hash).equal(result.entries[2]!.hash);
		} finally {
			batchSpy.restore();
			singleSpy.restore();
		}
	});

	it("uses append facts hash number for coordinate persistence", async () => {
		session = await TestSession.disconnected(1);
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: { factor: 1 },
				timeUntilRoleMaturity: 0,
			},
		});
		expect((store.log as any)._nativeBackbone).to.exist;
		const entryHashNumberSpy = sinon.spy(
			store.log as any,
			"getEntryHashNumber",
		);
		const factsHashNumberSpy = sinon.spy(
			store.log as any,
			"getAppendFactsHashNumber",
		);
		try {
			await (store.log as any).appendLocallyPrepared(
				{ op: "ADD", value: "a" },
				{
					replicate: false,
					target: "none",
				},
			);

			expect(entryHashNumberSpy.callCount).equal(0);
			expect(factsHashNumberSpy.callCount).equal(1);
		} finally {
			factsHashNumberSpy.restore();
			entryHashNumberSpy.restore();
		}
	});

	it("persists native append coordinate fields from the prepared plan", async () => {
		session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: { factor: 1 },
				timeUntilRoleMaturity: 0,
			},
		});
		const coordinateIndex = store.log.entryCoordinatesIndex as any;
		const putDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateFieldsAndDeleteHashesNoReturn",
		);
		const returningPutDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateFieldsAndDeleteHashes",
		);
		const genericPutDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateFieldsAndDeleteIds",
		);
		const legacyPutDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateAndDeleteIds",
		);
		const createSpy = sinon.spy(
			(store.log as any)._coordinates,
			"createCoordinatePersistenceEntry",
		);
		const createFactsSpy = sinon.spy(
			store.log as any,
			"createCoordinatePersistenceEntryFromNativePlanFacts",
		);
		const materializeCoordinateSpy = sinon.spy(
			(store.log as any)._coordinates,
			"createCoordinateEntryFromNativeFields",
		);
		const planEntrySpy = sinon.spy(
			store.log as any,
			"planNativeLocalAppendEntry",
		);
		const planFactsSpy = sinon.spy(
			store.log as any,
			"planNativeLocalAppendFacts",
		);
		const nativeKernelSpy = sinon.spy(
			store.log as any,
			"processNativePreparedTargetNoneAppend",
		);
		const genericProcessSpy = sinon.spy(store.log as any, "processLocalAppend");
		const persistCoordinateSpy = sinon.spy(
			(store.log as any)._coordinates,
			"persistCoordinate",
		);
		const persistPreparedSpy = sinon.spy(
			(store.log as any)._coordinates,
			"persistPreparedCoordinate",
		);
		try {
			const result = await (store.log as any).appendLocallyPrepared(
				{ op: "ADD", value: "a" },
				{
					replicate: false,
					target: "none",
				},
			);

			expect(createSpy.callCount).equal(0);
			expect(createFactsSpy.callCount).equal(1);
			expect(materializeCoordinateSpy.callCount).equal(0);
			expect(planEntrySpy.callCount).equal(0);
			expect(planFactsSpy.callCount).equal(1);
			expect(nativeKernelSpy.callCount).equal(1);
			expect(genericProcessSpy.callCount).equal(0);
			expect(persistCoordinateSpy.callCount).equal(0);
			expect(persistPreparedSpy.callCount).equal(1);
			expect(putDeleteSpy.callCount).equal(1);
			expect(returningPutDeleteSpy.callCount).equal(0);
			expect(genericPutDeleteSpy.callCount).equal(0);
			expect(legacyPutDeleteSpy.callCount).equal(0);
			const fields = putDeleteSpy.firstCall.args[0];
			expect(fields.hash).equal(result.entry.hash);
			expect(fields.gid).equal(result.entry.meta.gid);
			expect(fields.hashNumber).equal(
				(store.log as any).getEntryHashNumber(result.entry),
			);
			expect(fields.coordinates).to.deep.equal(
				(store.log as any)._nativeBackbone.getEntryCoordinates(
					result.entry.hash,
				),
			);
			expect(fields.metaBytes).to.deep.equal(
				(result.entry as any).getMetaBytes(),
			);
			expect(result.appendCommit.hash).equal(result.entry.hash);
			expect(result.appendCommit.gid).equal(result.entry.meta.gid);
			expect(result.appendCommit.wallTime).equal(
				result.entry.meta.clock.timestamp.wallTime,
			);
			expect(result.appendCommit.payloadSize).equal(
				result.entry.payload.byteLength,
			);
			expect(result.appendCommit.coordinateFields).to.deep.equal(fields);
		} finally {
			persistPreparedSpy.restore();
			persistCoordinateSpy.restore();
			genericProcessSpy.restore();
			nativeKernelSpy.restore();
			planFactsSpy.restore();
			planEntrySpy.restore();
			materializeCoordinateSpy.restore();
			createFactsSpy.restore();
			createSpy.restore();
			legacyPutDeleteSpy.restore();
			genericPutDeleteSpy.restore();
			returningPutDeleteSpy.restore();
			putDeleteSpy.restore();
		}
	});

	it("coalesces prepared append trim coordinate deletes into the coordinate put", async () => {
		session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: { factor: 1 },
				timeUntilRoleMaturity: 0,
				trim: { type: "length", to: 1 },
			},
		});
		const coordinateIndex = store.log.entryCoordinatesIndex as any;
		const backbone = (store.log as any)._nativeBackbone;
		const putDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateFieldsAndDeleteHashesNoReturn",
		);
		const returningPutDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateFieldsAndDeleteHashes",
		);
		const genericPutDeleteSpy = sinon.spy(
			coordinateIndex,
			"putSharedLogCoordinateFieldsAndDeleteIds",
		);
		const delIdsSpy = sinon.spy(coordinateIndex, "delIds");
		const nativeDeleteSpy = sinon.spy(backbone, "deleteEntryCoordinatesBatch");
		try {
			const first = await (store.log as any).appendLocallyPrepared(
				{ op: "ADD", value: "a" },
				{
					replicate: false,
					target: "none",
				},
			);
			putDeleteSpy.resetHistory();
			delIdsSpy.resetHistory();
			nativeDeleteSpy.resetHistory();

			await (store.log as any).appendLocallyPrepared(
				{ op: "ADD", value: "b" },
				{
					replicate: false,
					target: "none",
				},
			);

			expect(delIdsSpy.callCount).equal(0);
			expect(putDeleteSpy.callCount).equal(1);
			expect(putDeleteSpy.firstCall.args[1]).to.deep.equal([first.entry.hash]);
			expect(returningPutDeleteSpy.callCount).equal(0);
			expect(genericPutDeleteSpy.callCount).equal(0);
			expect(nativeDeleteSpy.callCount).equal(0);
			expect(backbone.getEntryCoordinates(first.entry.hash)).equal(undefined);
		} finally {
			nativeDeleteSpy.restore();
			delIdsSpy.restore();
			genericPutDeleteSpy.restore();
			returningPutDeleteSpy.restore();
			putDeleteSpy.restore();
		}
	});

	it("returns the hash of a trimmed entry without reading the entry", async () => {
		session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				replicate: false,
				timeUntilRoleMaturity: 0,
				trim: { type: "length", to: 1 },
				nativeGraph: true,
				nativeBackbone: { optional: false },
			},
		});
		const first = await store.add("first", {
			replicate: false,
			target: "none",
		});
		const internals = store.log as any;
		const nativePrepare = sinon.spy(
			internals._nativeBackbone.graph,
			"prepareEntryV0PlainEntryCommit",
		);
		const compactConsume = sinon.spy(
			internals.log.entryIndex,
			"consumeNativeTrimmedEntryHashesNoReturnMaybe",
		);
		try {
			const trimmed = await internals.appendLocallyPreparedPayloadCommitOnly(
				new Uint8Array([1, 2, 3]),
				{
					replicate: false,
					target: "none",
					meta: { next: [] },
				},
				{ resolveTrimmedEntries: false },
			);

			expect(trimmed).to.not.equal(undefined);
			expect(nativePrepare.callCount).to.equal(1);
			expect(compactConsume.callCount).to.equal(1);
			expect(trimmed.removed).to.have.length(0);
			expect(trimmed.removedHashes).to.deep.equal([first.entry.hash]);
		} finally {
			compactConsume.restore();
			nativePrepare.restore();
		}
	});

	it("trims while writing a document without reading the trimmed entry", async () => {
		session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				replicate: false,
				timeUntilRoleMaturity: 0,
				trim: { type: "length", to: 1 },
				nativeGraph: true,
				nativeBackbone: { optional: false, documentIndex: true },
			},
		});
		const internals = store.log as any;
		const backbone = internals._nativeBackbone;
		const coordinates = internals._coordinates;
		const entryIndex = internals.log.entryIndex;
		backbone.configureDocumentSchemaIr(contextOnlyNativeDocumentSchema());
		backbone.setDocumentContextFields({
			created: 1,
			modified: 2,
			head: 3,
			gid: 4,
			size: 5,
		});
		backbone.setDocumentContextHeadField(3);

		const residentCoordinates = sinon
			.stub(coordinates, "canUseNativeBackboneResidentCoordinateState")
			.returns(false);
		const backboneOnlyCoordinates = sinon
			.stub(coordinates, "canUseBackboneOnlyCoordinatePersistence")
			.returns(false);
		const prepareFacts = sinon.spy(
			backbone.graph,
			"prepareEntryV0PlainEntryCommit",
		);
		const compactConsume = sinon.spy(
			entryIndex,
			"consumeNativeTrimmedEntryHashesNoReturnMaybe",
		);
		const resolvingHashConsume = sinon.spy(
			entryIndex,
			"consumeNativeTrimmedEntryHashesMaybe",
		);
		const materializeNativeTrims = sinon.spy(
			entryIndex,
			"nativeLogEntriesToShallowEntries",
		);
		try {
			const appendDocumentFacts = (label: string) =>
				internals.appendLocallyPreparedPayloadCommitOnly(
					new TextEncoder().encode(JSON.stringify({ op: "PUT", value: label })),
					{
						replicate: false,
						target: "none",
						meta: { next: [] },
					},
					{
						resolveTrimmedEntries: false,
						nativeBackboneDocumentIndex: {
							key: `compact-document-${label}`,
							valuePrefixBytes: new Uint8Array(0),
							byteElementIndexLimit: 0,
							deleteTrimmedHeads: true,
						},
					},
				);

			const first = await appendDocumentFacts("first");
			expect(first, "first document facts append").to.exist;
			const victimHash = first.appendCommit.hash;
			prepareFacts.resetHistory();
			compactConsume.resetHistory();
			resolvingHashConsume.resetHistory();
			materializeNativeTrims.resetHistory();

			const second = await appendDocumentFacts("second");
			expect(second, "second document facts append").to.exist;

			expect(prepareFacts.callCount, "document facts branch").to.equal(1);
			const prepared = prepareFacts.firstCall.returnValue as {
				trimmedEntryHashes?: string[];
			};
			expect(prepared.trimmedEntryHashes).to.deep.equal([victimHash]);
			expect(second.removed, "resolved trim materialization").to.have.length(0);
			expect(second.removedHashes).to.deep.equal([victimHash]);
			expect(compactConsume.callCount, "compact trim consumption").to.equal(1);
			expect(
				resolvingHashConsume.callCount,
				"hash trim materialization",
			).to.equal(0);
			expect(
				materializeNativeTrims.callCount,
				"entry trim materialization",
			).to.equal(0);
		} finally {
			materializeNativeTrims.restore();
			resolvingHashConsume.restore();
			compactConsume.restore();
			prepareFacts.restore();
			backboneOnlyCoordinates.restore();
			residentCoordinates.restore();
		}
	});

	it("uses cached self replicator state for native prepared append planning", async () => {
		session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				replicate: { factor: 1 },
				timeUntilRoleMaturity: 0,
			},
		});
		const countReplicationSegmentsSpy = sinon.spy(
			store.log as any,
			"countReplicationSegments",
		);
		try {
			await (store.log as any).appendLocallyPrepared(
				{ op: "ADD", value: "a" },
				{
					replicate: false,
					target: "none",
				},
			);

			expect(countReplicationSegmentsSpy.callCount).equal(0);
		} finally {
			countReplicationSegmentsSpy.restore();
		}
	});

	it("skips append delivery materialization when native delivery has no remote recipients", async () => {
		session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const store = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...nativeMode,
				replicate: { factor: 1 },
				timeUntilRoleMaturity: 0,
			},
		});
		const backbone = (store.log as any)._nativeBackbone;
		expect(backbone).to.exist;
		const nativePlanSpy = sinon.spy(backbone, "planAppendForGid");
		const subscribersStub = sinon
			.stub(store.log as any, "getReachablePeers")
			.resolves(new Set());
		try {
			await (store.log as any).appendLocallyPrepared(
				{ op: "ADD", value: "a" },
				{ replicate: false },
			);

			expect(nativePlanSpy.callCount).equal(1);
			expect(subscribersStub.callCount).equal(1);
		} finally {
			subscribersStub.restore();
			nativePlanSpy.restore();
		}
	});
});
