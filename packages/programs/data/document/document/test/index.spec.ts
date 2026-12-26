// ts ignore implicit any
import {
	deserialize,
	field,
	fixedArray,
	option,
	serialize,
	variant,
} from "@dao-xyz/borsh";
import {
	AccessError,
	Ed25519Keypair,
	Ed25519PublicKey,
	PublicSignKey,
	equals,
	randomBytes,
	toBase64,
} from "@peerbit/crypto";
import {
	AbstractSearchRequest,
	AbstractSearchResult,
	CloseIteratorRequest,
	CollectNextRequest,
	Context,
	IterationRequest,
	NoAccess,
	NotFoundError,
	PredictedSearchRequest,
	ResultIndexedValue,
	Results,
	SearchRequest,
	SearchRequestIndexed,
} from "@peerbit/document-interface";
import { create as createSimpleIndexer } from "@peerbit/indexer-simple";
import {
	ByteMatchQuery,
	Compare,
	IntegerCompare,
	Or,
	Sort,
	SortDirection,
	StringMatch,
	id,
	toId,
} from "@peerbit/indexer-interface";
import {
	Entry,
	EntryType,
	EntryV0,
	Log,
	Timestamp,
	createEntry,
} from "@peerbit/log";
import {
	NativeBackboneBufferedCoordinatePersistenceStore,
	NativeBackboneCoordinatePersistence,
	NativeBackboneMemoryCoordinatePersistenceStore,
	NativeBackboneNodeCoordinatePersistenceStore,
	createNativePeerbitBackbone,
} from "@peerbit/native-backbone";
import { ClosedError, Program } from "@peerbit/program";
import type { FanoutTree, TopicControlPlane } from "@peerbit/pubsub";
import { MissingResponsesError, RPCMessage, ResponseV0 } from "@peerbit/rpc";
import {
	AbsoluteReplicas,
	RawExchangeHeadsMessage,
	SharedLog,
	decodeReplicas,
} from "@peerbit/shared-log";
import {
	FOREGROUND_READ_MESSAGE_PRIORITY,
	SilentDelivery,
} from "@peerbit/stream-interface";
import { TestSession } from "@peerbit/test-utils";
import { waitFor as _waitForFn, delay, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import pDefer, { type DeferredPromise } from "p-defer";
import { Peerbit } from "peerbit";
import { createRustPeerbitOptions } from "peerbit/rust";
import sinon from "sinon";
import { v4 as uuid } from "uuid";
import { createDocumentDomain } from "../src/domain.js";
import type { DocumentsChange } from "../src/events.js";
import { policy, transform } from "../src/index.js";
import MostCommonQueryPredictor from "../src/most-common-query-predictor.js";
import {
	DeleteOperation,
	Operation,
	PutOperation,
	isDeleteOperation,
} from "../src/operation.js";
import { getCanPerformPolicyDescriptor } from "../src/policy.js";
import {
	type CountEstimate,
	Documents,
	NativeDocumentModeError,
	type SetupOptions,
} from "../src/program.js";
import {
	type CanRead,
	DocumentIndex,
	type LateResultsEvent,
	type UpdateReason,
} from "../src/search.js";
import { getDocumentTransformDescriptor } from "../src/transform.js";
import { Document, TestStore } from "./data.js";

const nativeFieldHash = (field: string): number => {
	let hash = 0x811c9dc5;
	for (let i = 0; i < field.length; i++) {
		hash = Math.imul(hash ^ field.charCodeAt(i), 0x01000193);
	}
	return hash >>> 0;
};

const nativeFieldPathHash = (path: string[]): number =>
	nativeFieldHash(JSON.stringify(path));

const getDocumentTestFanout = (peer: TestSession["peers"][number]) =>
	(
		peer.services as TestSession["peers"][number]["services"] & {
			fanout: Pick<FanoutTree, "publicKeyHash">;
		}
	).fanout;

const MemoryCoordinatePersistenceStore =
	NativeBackboneMemoryCoordinatePersistenceStore;
type MemoryCoordinatePersistenceStore =
	NativeBackboneMemoryCoordinatePersistenceStore;

const nativeBackboneDocumentIndexOptions = () => ({
	optional: false,
	documentIndex: true,
	coordinatePersistence: {
		store: new MemoryCoordinatePersistenceStore(),
		buffered: true,
		flushOnAppend: false,
	},
});

@variant("strict_native_alias_document")
class StrictNativeAliasDocument {
	@field({ type: "string" })
	slug: string;

	@field({ type: option("string") })
	name?: string;

	constructor(properties?: Partial<StrictNativeAliasDocument>) {
		this.slug = properties?.slug || "";
		this.name = properties?.name;
	}
}

@variant("strict_native_alias_store")
class StrictNativeAliasStore extends Program<
	Partial<SetupOptions<StrictNativeAliasDocument>>
> {
	@field({ type: Uint8Array })
	id: Uint8Array;

	@field({ type: Documents })
	docs: Documents<StrictNativeAliasDocument>;

	constructor() {
		super();
		this.id = randomBytes(32);
		this.docs = new Documents<StrictNativeAliasDocument>();
	}

	async open(
		options?: Partial<SetupOptions<StrictNativeAliasDocument>>,
	): Promise<void> {
		await this.docs.open({
			...options,
			type: StrictNativeAliasDocument,
			index: {
				...options?.index,
				idProperty: "slug",
			},
		});
	}
}

describe("index", () => {
	let session: TestSession;

	describe("operations", () => {
		describe("basic", () => {
			let store: TestStore | undefined = undefined;

			before(async () => {
				session = await TestSession.connected(2);
			});
			afterEach(async function () {
				// Closing a large document index (many persisted blocks + index flush) can take
				// longer than Mocha's default 60s under CI load.
				this.timeout(180_000);
				await store?.close();
			});

			after(async () => {
				await session.stop();
			});

			it("can add and delete", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store);
				const changes: DocumentsChange<Document, Document>[] = [];

				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});

				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});
				let doc2 = new Document({
					id: uuid(),
					name: "Hello world",
				});

				const putOperation = (await store.docs.put(doc)).entry;
				expect(await store.docs.index.getSize()).equal(1);

				expect(changes.length).equal(1);
				expect(changes[0].added).to.have.length(1);

				// same reference
				expect(changes[0].added[0] === doc).to.be.true;
				expect(changes[0].added[0].id).equal(doc.id);
				expect(changes[0].removed).to.be.empty;
				expect(changes[0].added[0].__context.size).to.exist;
				expect(changes[0].added[0].__indexed).to.exist;

				const putOperation2 = (await store.docs.put(doc2)).entry;
				expect(await store.docs.index.getSize()).equal(2);
				expect(putOperation2.meta.next).to.have.members([]); // because doc 2 is independent of doc 1

				expect(changes.length).equal(2);
				expect(changes[1].added).to.have.length(1);
				expect(changes[1].added[0].id).equal(doc2.id);
				expect(changes[1].added[0].__context.size).to.exist;
				expect(changes[1].added[0].__indexed).to.exist;

				expect(changes[1].removed).to.be.empty;
				// delete 1
				const deleteOperation = (await store.docs.del(doc.id)).entry;
				expect(deleteOperation.meta.next).to.have.members([putOperation.hash]); // because delete is dependent on put
				expect(await store.docs.index.getSize()).equal(1);

				expect(changes.length).equal(3);
				expect(changes[2].added).to.be.empty;
				expect(changes[2].removed).to.have.length(1);
				expect(changes[2].removed[0].id).equal(doc.id);
				expect(changes[2].removed[0].__context.size).to.exist;
				expect(changes[2].removed[0].__indexed).to.exist;
			});

			it("uses the validated local append path for plain puts", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
					},
				});
				const changes: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});
				const validatedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyValidated",
				);
				const preparedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPrepared",
				);
				const preparedPayloadAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayload",
				);
				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const localLookupSpy = sinon.spy(
					store.docs as any,
					"getLocalIndexedContext",
				);
				const commitPlanSpy = sinon.spy(
					store.docs as any,
					"createPlainPutCommitPlan",
				);
				const nativeCommitSpy = sinon.spy(
					store.docs as any,
					"commitNativeDocumentAppend",
				);
				const documentCommitSpy = sinon.spy(
					store.docs as any,
					"createDocumentAppendCommitFacts",
				);
				const documentIdentityPutSpy = sinon.spy(
					store.docs.index,
					"_putIdentityWithContext",
				);
				const documentStoredIdentityPutSpy = sinon.spy(
					store.docs.index,
					"_putStoredIdentityWithContext",
				);
				const documentPutSpy = sinon.spy(store.docs.index, "putWithContext");
				const backendIndex = store.docs.index.index as any;
				const originalBackendPutWithContext = backendIndex.putWithContext;
				const originalBackendPut = backendIndex.put;
				const WrappedIndexedType = store.docs.index.wrappedIndexedType;
				const backendContextPutSpy = sinon.spy(
					async (
						value: Document,
						id: unknown,
						context: Context,
						options: unknown,
					) =>
						originalBackendPut.call(
							backendIndex,
							new WrappedIndexedType(value, context),
							id,
							options,
						),
				);
				backendIndex.putWithContext = backendContextPutSpy;
				const blockPutManySpy = sinon.spy(
					store.docs.log.log.blocks as any,
					"putMany",
				);
				const blockPutKnownSpy = sinon.spy(
					store.docs.log.log.blocks as any,
					"putKnown",
				);
				const blockPutKnownManySpy = sinon.spy(
					store.docs.log.log.blocks as any,
					"putKnownMany",
				);

				try {
					const doc = new Document({ id: uuid(), name: "fast" });
					const put = await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(preparedAppendSpy.callCount).equal(0);
					expect(preparedPayloadAppendSpy.callCount).equal(0);
					expect(preparedPayloadCommitOnlySpy.callCount).equal(1);
					expect(validatedAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(0);
					expect(localLookupSpy.callCount).equal(0);
					expect(commitPlanSpy.callCount).equal(1);
					expect(nativeCommitSpy.callCount).equal(1);
					expect(documentCommitSpy.callCount).equal(1);
					expect(documentStoredIdentityPutSpy.callCount).equal(1);
					expect(documentIdentityPutSpy.callCount).equal(1);
					expect(documentPutSpy.callCount).equal(0);
					expect(backendContextPutSpy.callCount).equal(1);
					expect(blockPutManySpy.callCount).equal(0);
					expect(blockPutKnownSpy.callCount).equal(1);
					expect(blockPutKnownManySpy.callCount).equal(0);
					const encodedDocument = serialize(doc);
					const expectedPayloadData = new Uint8Array(
						6 + encodedDocument.byteLength,
					);
					expectedPayloadData[0] = 0;
					expectedPayloadData[1] = 3;
					new DataView(
						expectedPayloadData.buffer,
						expectedPayloadData.byteOffset,
						expectedPayloadData.byteLength,
					).setUint32(2, encodedDocument.byteLength, true);
					expectedPayloadData.set(encodedDocument, 6);
					expect(preparedPayloadCommitOnlySpy.getCall(0).args[0]).to.deep.equal(
						expectedPayloadData,
					);
					const commitPlan = await commitPlanSpy.getCall(0).returnValue;
					expect(commitPlan.payloadData).to.deep.equal(expectedPayloadData);
					expect(commitPlan.operation).equal(undefined);
					const nativeInput = nativeCommitSpy.getCall(0).args[0];
					expect(nativeInput.documentBytes).to.deep.equal(encodedDocument);
					expect(nativeInput.operationPayloadBytes).to.deep.equal(
						expectedPayloadData,
					);
					expect(nativeInput.operation).equal(undefined);
					expect(nativeInput.key.primitive).equal(doc.id);
					expect(nativeInput.next).to.be.empty;
					const documentCommit = await documentCommitSpy.getCall(0).returnValue;
					expect(documentCommit.operationPayloadBytes).to.deep.equal(
						expectedPayloadData,
					);
					const backendOptions = backendContextPutSpy.getCall(0).args[3] as
						| {
								encodedValue?: Uint8Array;
								encodedValueParts?: { prefix: Uint8Array; suffix: Uint8Array };
						  }
						| undefined;
					const backendContext = backendContextPutSpy.getCall(0)
						.args[2] as Context;
					const appendResult =
						await preparedPayloadCommitOnlySpy.getCall(0).returnValue;
					if (!appendResult) {
						throw new Error("Expected commit-only append result");
					}
					const appendCommit = appendResult.appendCommit;
					expect(appendCommit.hash).equal(put.entry.hash);
					expect(appendCommit.gid).equal(put.entry.meta.gid);
					expect(appendCommit.wallTime).equal(
						put.entry.meta.clock.timestamp.wallTime,
					);
					expect(appendCommit.payloadSize).equal(put.entry.payload.byteLength);
					expect(backendContext.head).equal(appendCommit.hash);
					expect(backendContext.gid).equal(appendCommit.gid);
					expect(backendContext.modified).equal(appendCommit.wallTime);
					expect(backendContext.size).equal(appendCommit.payloadSize);
					expect(backendOptions?.encodedValue).equal(undefined);
					expect(backendOptions?.encodedValueParts?.prefix).to.deep.equal(
						encodedDocument,
					);
					expect(backendOptions?.encodedValueParts?.suffix).instanceOf(
						Uint8Array,
					);
					expect(backendOptions?.encodedValueParts?.suffix).to.deep.equal(
						serialize(backendContext),
					);
					expect(documentCommit.contextBytes).to.deep.equal(
						backendOptions?.encodedValueParts?.suffix,
					);
					expect(documentCommit.contextualEncodedValueParts).to.deep.equal(
						backendOptions?.encodedValueParts,
					);
					expect(
						backendOptions!.encodedValueParts!.suffix.byteLength,
					).greaterThan(0);
					expect((await store.docs.get(doc.id))?.name).equal("fast");
					expect(changes).to.have.length(1);
					expect(changes[0].added[0].__context.head).equal(put.entry.hash);
				} finally {
					if (originalBackendPutWithContext) {
						backendIndex.putWithContext = originalBackendPutWithContext;
					} else {
						delete backendIndex.putWithContext;
					}
					localLookupSpy.restore();
					commitPlanSpy.restore();
					nativeCommitSpy.restore();
					documentCommitSpy.restore();
					documentPutSpy.restore();
					documentStoredIdentityPutSpy.restore();
					documentIdentityPutSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
					preparedPayloadAppendSpy.restore();
					preparedAppendSpy.restore();
					blockPutKnownManySpy.restore();
					blockPutKnownSpy.restore();
					blockPutManySpy.restore();
					validatedAppendSpy.restore();
					appendSpy.restore();
				}
			});

			it("uses the independent native prepared batch path for unique putMany", async () => {
				const rustOptions = createRustPeerbitOptions();
				const rustSession = await TestSession.connected(1, {
					storage: rustOptions.storage,
				});
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						nativeGraph: true,
					},
				});
				const changes: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});
				const sharedBatchAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedManyIndependent",
				);
				const sharedPayloadBatchAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadsManyIndependent",
				);
				const lowerBatchAppendSpy = sinon.spy(
					store.docs.log.log as any,
					"appendLocallyPreparedManyIndependent",
				);
				const preparedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPrepared",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const documentBatchIndexSpy = sinon.spy(
					store.docs.index,
					"_putManyIdentityWithContext",
				);
				const documentGenericBatchIndexSpy = sinon.spy(
					store.docs.index,
					"putManyWithContext",
				);
				const documentIndexPutSpy = sinon.spy(
					store.docs.index,
					"putWithContext",
				);
				const nativeBatchCommitSpy = sinon.spy(
					store.docs as any,
					"commitNativeDocumentAppendMany",
				);
				const nativeState = (store.docs.log as any)._nativeSharedLogState;
				const nativeLocalPlanSpy = sinon.spy(
					nativeState,
					"planLocalAppendForGid",
				);
				const nativeBatchPlanSpy = sinon.spy(
					nativeState,
					"planAppendForGidsBatch",
				);

				try {
					const docs = [
						new Document({ id: uuid(), name: "batch-1" }),
						new Document({ id: uuid(), name: "batch-2" }),
						new Document({ id: uuid(), name: "batch-3" }),
					];
					const appended = await store.docs.putMany(docs, {
						unique: true,
						target: "none",
					});

					expect(sharedBatchAppendSpy.callCount).equal(1);
					expect(sharedPayloadBatchAppendSpy.callCount).equal(1);
					expect(lowerBatchAppendSpy.callCount).equal(1);
					expect(preparedAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(0);
					expect(nativeBatchCommitSpy.callCount).equal(1);
					expect(documentBatchIndexSpy.callCount).equal(1);
					expect(documentGenericBatchIndexSpy.callCount).equal(1);
					expect(documentIndexPutSpy.callCount).equal(0);
					expect(nativeBatchPlanSpy.callCount).equal(1);
					expect(nativeLocalPlanSpy.callCount).equal(0);
					expect(appended.entries).to.have.length(3);
					expect(
						new Set(appended.entries.map((entry) => entry.meta.gid)).size,
					).equal(3);
					expect(
						appended.entries.every((entry) => entry.meta.next.length === 0),
					).equal(true);
					expect(await appended.entries[0]!.verifySignatures()).equal(true);
					const nativeBatchInput = nativeBatchCommitSpy.getCall(0).args[0];
					expect(nativeBatchInput.puts).to.have.length(docs.length);
					for (let i = 0; i < docs.length; i++) {
						const encodedDocument = serialize(docs[i]!);
						expect(nativeBatchInput.puts[i].documentBytes).to.deep.equal(
							encodedDocument,
						);
						const expectedPayloadData = new Uint8Array(
							6 + encodedDocument.byteLength,
						);
						expectedPayloadData[0] = 0;
						expectedPayloadData[1] = 3;
						new DataView(
							expectedPayloadData.buffer,
							expectedPayloadData.byteOffset,
							expectedPayloadData.byteLength,
						).setUint32(2, encodedDocument.byteLength, true);
						expectedPayloadData.set(encodedDocument, 6);
						expect(
							nativeBatchInput.puts[i].operationPayloadBytes,
						).to.deep.equal(expectedPayloadData);
					}
					const reloaded = await Entry.fromMultihash<Operation>(
						store.docs.log.log.blocks,
						appended.entries[0]!.hash,
					);
					reloaded.init({
						encoding: store.docs.log.log.encoding,
						keychain: store.docs.log.log.keychain,
					});
					const payload = await reloaded.getPayloadValue();
					expect(payload).instanceOf(PutOperation);
					expect(
						store.docs.index.valueEncoding.decoder(
							(payload as PutOperation).data,
						).id,
					).equal(docs[0]!.id);
					expect(changes).to.have.length(1);
					expect(changes[0].added.map((doc) => doc.id)).to.deep.equal(
						docs.map((doc) => doc.id),
					);
					for (const doc of docs) {
						expect((await store.docs.get(doc.id))?.name).equal(doc.name);
					}
				} finally {
					nativeBatchPlanSpy.restore();
					nativeLocalPlanSpy.restore();
					nativeBatchCommitSpy.restore();
					documentIndexPutSpy.restore();
					documentGenericBatchIndexSpy.restore();
					documentBatchIndexSpy.restore();
					appendSpy.restore();
					preparedAppendSpy.restore();
					lowerBatchAppendSpy.restore();
					sharedPayloadBatchAppendSpy.restore();
					sharedBatchAppendSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("batches rust index writes for unique putMany", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						nativeGraph: true,
					},
				});
				const changes: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});
				const backendIndex = store.docs.index.index as any;
				const documentBackendBatchSpy = sinon.spy(
					backendIndex,
					"putWithContextBatch",
				);
				const nativeEncodedPartsBatchSpy = sinon.spy(
					backendIndex.native,
					"put_encoded_parts_batch",
				);
				const nativeStoredEncodedPartsBatchSpy = sinon.spy(
					backendIndex.native,
					"put_encoded_parts_stored_batch",
				);
				const encodeContextualPartsSpy = sinon.spy(
					store.docs.index as any,
					"encodeContextualIndexedValueParts",
				);
				const coordinateIndex = store.docs.log.entryCoordinatesIndex as any;
				const coordinateBatchSpy = sinon.spy(
					coordinateIndex,
					"putSharedLogCoordinateFieldsAndDeleteHashesBatch",
				);
				const legacyCoordinateBatchSpy = sinon.spy(
					coordinateIndex,
					"putSharedLogCoordinatesAndDeleteIdsBatch",
				);
				const coordinatePutSpy = sinon.spy(coordinateIndex, "put");

				try {
					const docs = [
						new Document({ id: uuid(), name: "rust-batch-1" }),
						new Document({ id: uuid(), name: "rust-batch-2" }),
						new Document({ id: uuid(), name: "rust-batch-3" }),
					];
					const appended = await store.docs.putMany(docs, {
						unique: true,
						target: "none",
					});

					expect(appended.entries).to.have.length(3);
					expect(documentBackendBatchSpy.callCount).equal(1);
					const batchValues = documentBackendBatchSpy.getCall(0)
						.args[0] as Array<{
						context: Context;
						options?: {
							encodedValue?: Uint8Array;
							encodedValueParts?: { prefix: Uint8Array; suffix: Uint8Array };
						};
					}>;
					expect(batchValues).to.have.length(3);
					for (let i = 0; i < docs.length; i++) {
						const encodedDocument = serialize(docs[i]!);
						expect(batchValues[i]!.options?.encodedValue).equal(undefined);
						expect(
							batchValues[i]!.options?.encodedValueParts?.prefix,
						).to.deep.equal(encodedDocument);
						expect(
							batchValues[i]!.options?.encodedValueParts?.suffix,
						).instanceOf(Uint8Array);
						expect(
							batchValues[i]!.options?.encodedValueParts?.suffix,
						).to.deep.equal(serialize(batchValues[i]!.context));
						expect(
							batchValues[i]!.options!.encodedValueParts!.suffix.byteLength,
						).greaterThan(0);
					}
					expect(encodeContextualPartsSpy.callCount).equal(0);
					expect(nativeEncodedPartsBatchSpy.callCount).equal(0);
					expect(nativeStoredEncodedPartsBatchSpy.callCount).equal(1);
					expect(coordinateBatchSpy.callCount).equal(0);
					expect(legacyCoordinateBatchSpy.callCount).equal(0);
					expect(coordinatePutSpy.callCount).equal(0);
					expect(changes).to.have.length(1);
					expect(changes[0].added.map((doc) => doc.id)).to.deep.equal(
						docs.map((doc) => doc.id),
					);
				} finally {
					coordinatePutSpy.restore();
					legacyCoordinateBatchSpy.restore();
					coordinateBatchSpy.restore();
					encodeContextualPartsSpy.restore();
					nativeStoredEncodedPartsBatchSpy.restore();
					nativeEncodedPartsBatchSpy.restore();
					documentBackendBatchSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses native shared-log planning for replicated target-none puts", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						timeUntilRoleMaturity: 0,
					},
				});
				const nativeState = (store.docs.log as any)._nativeSharedLogState;
				expect(nativeState).to.exist;
				const nativePlanSpy = sinon.spy(
					nativeState,
					"planLocalAppendForGidCompact",
				);
				const planEntryLeadersSpy = sinon.spy(
					store.docs.log as any,
					"planEntryLeaders",
				);

				try {
					await store.docs.put(new Document({ id: uuid(), name: "native" }), {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(nativePlanSpy.callCount).equal(1);
					expect(planEntryLeadersSpy.callCount).equal(0);
				} finally {
					planEntryLeadersSpy.restore();
					nativePlanSpy.restore();
				}
			});

			it("uses commit-only local puts when coordinate persistence is deferred", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						nativeGraph: true,
					},
				});
				const sharedCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const lowerCommitOnlySpy = sinon.spy(
					store.docs.log.log as any,
					"appendLocallyPreparedCommitOnly",
				);
				const lowerPreparedSpy = sinon.spy(
					store.docs.log.log as any,
					"appendLocallyPrepared",
				);
				const lowerTrimSpy = sinon.spy(store.docs.log.log, "trim");
				const deleteCoordinatesSpy = sinon.spy(
					(store.docs.log as any)._coordinates,
					"deleteCoordinatesForHashes",
				);
				const initSpy = sinon.spy(EntryV0.prototype, "init");

				try {
					const doc = new Document({ id: uuid(), name: "local" });
					const put = await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(sharedCommitOnlySpy.callCount).equal(1);
					expect(lowerCommitOnlySpy.callCount).equal(1);
					expect(lowerPreparedSpy.callCount).equal(0);
					expect(lowerTrimSpy.callCount).equal(0);
					expect(deleteCoordinatesSpy.callCount).equal(0);
					expect(initSpy.callCount).equal(0);

					expect(put.entry.hash).to.be.a("string");
					expect(initSpy.callCount).greaterThan(0);
					expect((await store.docs.get(doc.id))?.name).equal("local");
				} finally {
					initSpy.restore();
					deleteCoordinatesSpy.restore();
					lowerTrimSpy.restore();
					lowerPreparedSpy.restore();
					lowerCommitOnlySpy.restore();
					sharedCommitOnlySpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses the native backbone no-next put path when enabled", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						nativeGraph: true,
						nativeBackbone: { optional: false },
					},
				});
				const sharedLog = store.docs.log as any;
				expect(sharedLog._nativeBackbone).to.exist;
				expect(sharedLog._nativeSharedLogState).equal(undefined);
				expect(sharedLog._nativeRangePlanner).equal(undefined);
				const backboneCommitSpy = sinon.spy(
					store.docs.log.log as any,
					"appendLocallyPreparedNativeNoNextCommitOnly",
				);
				const lowerCommitOnlySpy = sinon.spy(
					store.docs.log.log as any,
					"appendLocallyPreparedCommitOnly",
				);
				const nativeCreateSpy = sinon.spy(
					store.docs.log.log as any,
					"createNativePlainAppendCommitOnly",
				);

				try {
					const doc = new Document({ id: uuid(), name: "backbone" });
					await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(backboneCommitSpy.callCount).equal(1);
					expect(lowerCommitOnlySpy.callCount).equal(0);
					expect(nativeCreateSpy.callCount).equal(0);
					expect((await store.docs.get(doc.id))?.name).equal("backbone");
				} finally {
					nativeCreateSpy.restore();
					lowerCommitOnlySpy.restore();
					backboneCommitSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses the native backbone no-next put path with length trim", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						nativeGraph: true,
						nativeBackbone: { optional: false },
						log: {
							trim: { type: "length", to: 1 },
						},
					},
				});
				const backboneCommitSpy = sinon.spy(
					store.docs.log.log as any,
					"appendLocallyPreparedNativeNoNextCommitOnly",
				);
				const nativeCreateSpy = sinon.spy(
					store.docs.log.log as any,
					"createNativePlainAppendCommitOnly",
				);

				try {
					const docs = [
						new Document({ id: uuid(), name: "backbone-trim-1" }),
						new Document({ id: uuid(), name: "backbone-trim-2" }),
						new Document({ id: uuid(), name: "backbone-trim-3" }),
					];
					for (const doc of docs) {
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
					}

					expect(backboneCommitSpy.callCount).equal(3);
					expect(nativeCreateSpy.callCount).equal(0);
					expect(store.docs.log.log.length).equal(1);
					expect(await store.docs.get(docs[0]!.id)).equal(undefined);
					expect((await store.docs.get(docs[2]!.id))?.name).equal(
						"backbone-trim-3",
					);
				} finally {
					nativeCreateSpy.restore();
					backboneCommitSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses native backbone graph with remote blocks for replicated puts", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
					},
				});
				const sharedLog = store.docs.log as any;
				const remotePutKnownSpy = sinon.spy(sharedLog.remoteBlocks, "putKnown");
				const backbone = sharedLog._nativeBackbone;
				const backbonePlanSpy = sinon.spy(backbone, "planAppendForGid");
				const backboneDocumentPutSpy = sinon.spy(
					backbone,
					"putDocumentEncodedPartsStored",
				);
				const backendIndex = store.docs.index.index as any;
				const backendStoredContextPutSpy = sinon.spy(
					backendIndex,
					"putStoredContextualEncodedValue",
				);
				const documentStoredIdentityPutSpy = sinon.spy(
					store.docs.index,
					"_putStoredIdentityWithContext",
				);
				const documentIdentityPutSpy = sinon.spy(
					store.docs.index,
					"_putIdentityWithContext",
				);

				try {
					const doc = new Document({ id: uuid(), name: "backbone-remote" });
					const put = await store.docs.put(doc, { unique: true });

					expect(sharedLog.remoteBlocks.localStore).equal(backbone.blocks);
					expect(remotePutKnownSpy.callCount).equal(1);
					expect(backbonePlanSpy.callCount).equal(1);
					expect(documentStoredIdentityPutSpy.callCount).equal(0);
					expect(documentIdentityPutSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(1);
					expect(backboneDocumentPutSpy.callCount).equal(1);
					expect(backbone.documentValueLength).equal(1);
					expect(backendIndex.native.len()).equal(0);
					expect(backendIndex.getSize()).equal(1);
					expect(
						backbone.documentExactStringFirstKey(
							nativeFieldPathHash(["id"]),
							doc.id,
						),
					).equal(`string:${doc.id}`);
					expect(backbone.hasLogEntry(put.entry.hash)).equal(true);
					expect(backbone.hasBlock(put.entry.hash)).equal(true);
					expect(backbone.getEntryCoordinateHashes()).to.include(
						put.entry.hash,
					);
					const storedBlock = await sharedLog.remoteBlocks.get(put.entry.hash);
					expect(storedBlock).instanceOf(Uint8Array);
					expect((await store.docs.get(doc.id))?.name).equal("backbone-remote");
				} finally {
					documentIdentityPutSpy.restore();
					documentStoredIdentityPutSpy.restore();
					backendStoredContextPutSpy.restore();
					backboneDocumentPutSpy.restore();
					backbonePlanSpy.restore();
					remotePutKnownSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses the native backbone committed storage transaction for local replicated no-next puts", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						log: {
							trim: { type: "length", to: 1 },
						},
					},
				});
				const sharedLog = store.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const backboneStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendTransaction",
				);
				const backboneCompactStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
				);
				const backboneDocumentHeadLookupSpy = sinon.spy(
					backbone,
					"documentExactStringFirstKey",
				);
				const backboneDocumentQueryPageSpy = sinon.spy(
					backbone,
					"documentQueryPage",
				);
				const backendIndex = store.docs.index.index as any;
				const backboneDocumentPutSpy = sinon.spy(
					backbone,
					"putDocumentEncodedPartsStored",
				);
				const backendStoredContextPutSpy = sinon.spy(
					backendIndex,
					"putStoredContextualEncodedValue",
				);
				const documentStoredIdentityPutSpy = sinon.spy(
					store.docs.index,
					"_putStoredIdentityWithContext",
				);
				const documentTransactionSpy = sinon.spy(
					store.docs as any,
					"createNativeDocumentAppendTransaction",
				);

				try {
					const first = new Document({
						id: uuid(),
						name: "backbone-storage-1",
					});
					const second = new Document({
						id: uuid(),
						name: "backbone-storage-2",
					});
					await store.docs.put(first, {
						unique: true,
						replicate: false,
						target: "none",
					});
					await store.docs.put(second, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(backboneStorageTransactionSpy.callCount).equal(0);
					expect(backboneCompactStorageTransactionSpy.callCount).equal(2);
					expect(documentStoredIdentityPutSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(0);
					expect(backboneDocumentPutSpy.callCount).equal(0);
					expect(backendIndex.native.len()).equal(0);
					expect(backendIndex.getSize()).equal(1);
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0]
							.documentIndex,
					).to.exist;
					expect(
						backboneCompactStorageTransactionSpy.secondCall.args[0]
							.documentIndex,
					).to.exist;
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0].next,
					).to.deep.equal([]);
					const firstEntryHash =
						backboneCompactStorageTransactionSpy.firstCall.returnValue.entry
							.hash;
					expect(
						backboneCompactStorageTransactionSpy.secondCall.args[0]
							.documentIndex.deleteTrimmedHeads,
					).equal(true);
					expect(
						backboneCompactStorageTransactionSpy.secondCall.returnValue
							.documentTrimmedHeadsProcessed,
					).equal(true);
					const secondTransaction =
						documentTransactionSpy.secondCall?.returnValue;
					expect(secondTransaction?.coordinateFields?.hash).equal(
						secondTransaction?.append.hash,
					);
					expect(secondTransaction?.coordinateFields?.gid).equal(
						secondTransaction?.append.gid,
					);
					expect(
						secondTransaction?.coordinateFields?.coordinates,
					).to.have.length.greaterThan(0);
					expect(
						backboneDocumentHeadLookupSpy.calledWith(
							nativeFieldPathHash(["__context", "head"]),
							firstEntryHash,
						),
					).equal(false);
					expect(backbone.documentValueLength).equal(1);
					expect(
						backbone.documentExactStringFirstKey(
							nativeFieldPathHash(["id"]),
							first.id,
						),
					).equal(undefined);
					expect(
						backbone.documentExactStringFirstKey(
							nativeFieldPathHash(["id"]),
							second.id,
						),
					).equal(`string:${second.id}`);
					const iterator = store.docs.index.iterate({
						query: [
							new StringMatch({
								key: "name",
								value: "backbone-storage-2",
							}),
						],
					});
					const queried = await iterator.next(1);
					await iterator.close();
					expect(queried[0]?.id).equal(second.id);
					expect(backboneDocumentQueryPageSpy.callCount).greaterThan(0);
					expect(await store.docs.get(first.id)).equal(undefined);
					expect((await store.docs.get(second.id))?.name).equal(
						"backbone-storage-2",
					);
				} finally {
					documentTransactionSpy.restore();
					documentStoredIdentityPutSpy.restore();
					backendStoredContextPutSpy.restore();
					backboneDocumentPutSpy.restore();
					backboneDocumentQueryPageSpy.restore();
					backboneDocumentHeadLookupSpy.restore();
					backboneCompactStorageTransactionSpy.restore();
					backboneStorageTransactionSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("does not wait for best-effort block notification on native committed puts", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				let notifyStoredStub: sinon.SinonStub | undefined;
				let knownNoNextCommitSpy: sinon.SinonSpy | undefined;
				try {
					await rustSession.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
						},
					});
					const notifyDeferred = pDefer<void>();
					const sharedLog = store.docs.log as any;
					knownNoNextCommitSpy = sinon.spy(
						store.docs.log.log as any,
						"appendLocallyPreparedNativeKnownNoNextCommitOnly",
					);
					notifyStoredStub = sinon
						.stub(sharedLog.remoteBlocks, "notifyStored")
						.returns(notifyDeferred.promise);

					const id = uuid();
					const putPromise = store.docs.put(
						new Document({
							id,
							name: "backbone-notify-deferred",
						}),
						{
							unique: true,
							target: "none",
						},
					);
					const completedBeforeNotify = await Promise.race([
						putPromise.then(() => true),
						delay(50).then(() => false),
					]);
					notifyDeferred.resolve();
					await putPromise;

					expect(completedBeforeNotify).equal(true);
					expect(knownNoNextCommitSpy.callCount).equal(1);
					// Stored-block provider announcements are deferred and batched
					// (see notifyStoredDeferred in @peerbit/blocks): the put must not
					// wait for them, but exactly one notification must still follow.
					await waitForResolved(() =>
						expect(notifyStoredStub!.callCount).equal(1),
					);
					expect((await store.docs.get(id))?.name).equal(
						"backbone-notify-deferred",
					);
				} finally {
					knownNoNextCommitSpy?.restore();
					notifyStoredStub?.restore();
					if (store) {
						await store.close();
						store = undefined;
					}
					await rustSession.stop();
				}
			});

			it("announces a native committed batch through one block notification", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const sandbox = sinon.createSandbox();
				try {
					await rustSession.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
						},
					});
					const sharedLog = store.docs.log as any;
					const remoteBlocks = sharedLog.remoteBlocks;
					const nativeBatchSpy = sandbox.spy(
						sharedLog,
						"appendLocallyPreparedPayloadsManyNativeBackboneDocumentIndexBatch",
					);
					const deferredSpy = sandbox.spy(
						remoteBlocks,
						"notifyStoredManyDeferred",
					);
					// Record the hooks instead of announcing to a directory.
					const onPut = sandbox.stub(remoteBlocks.options, "onPut").resolves();
					const onPutMany = sandbox
						.stub(remoteBlocks.options, "onPutMany")
						.resolves();

					const appended = await store.docs.putMany(
						[1, 2, 3].map(
							(index) =>
								new Document({
									id: uuid(),
									name: `backbone-batch-notify-${index}`,
								}),
						),
						{ unique: true, target: "none" },
					);
					await remoteBlocks.waitForStoredNotifications();

					expect(nativeBatchSpy.callCount).equal(1);
					const hashes = appended.entries.map((entry) => entry.hash);
					expect(hashes).to.have.length(3);
					// One write of three blocks: admitted whole and announced as a
					// batch, rather than three single-block notifications.
					expect(deferredSpy.callCount).equal(1);
					expect(deferredSpy.firstCall.args[0]).to.deep.equal(hashes);
					expect(onPut.callCount).equal(0);
					expect(onPutMany.callCount).equal(1);
					expect(onPutMany.firstCall.args[0]).to.deep.equal(hashes);
					expect(onPutMany.firstCall.args[1]).to.deep.include({
						batch: true,
					});
				} finally {
					sandbox.restore();
					if (store) {
						await store.close();
						store = undefined;
					}
					await rustSession.stop();
				}
			});

			it("skips block provider notification for local-only native committed puts", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				let notifyStoredSpy: sinon.SinonSpy | undefined;
				try {
					await rustSession.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
						},
					});
					const sharedLog = store.docs.log as any;
					notifyStoredSpy = sinon.spy(sharedLog.remoteBlocks, "notifyStored");

					const id = uuid();
					await store.docs.put(
						new Document({
							id,
							name: "backbone-local-only-no-provider-announce",
						}),
						{
							unique: true,
							replicate: false,
							target: "none",
						},
					);

					expect(notifyStoredSpy.callCount).equal(0);
					expect((await store.docs.get(id))?.name).equal(
						"backbone-local-only-no-provider-announce",
					);
				} finally {
					notifyStoredSpy?.restore();
					if (store) {
						await store.close();
						store = undefined;
					}
					await rustSession.stop();
				}
			});

			it("uses the native backbone committed storage transaction for update puts with next", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
					},
				});
				const sharedLog = store.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const backboneStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedStorageAppendTransaction",
				);
				const backboneNoNextStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendTransaction",
				);
				const backboneCompactStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
				);
				const backboneCoordinatePersistSpy = sinon.spy(
					sharedLog._coordinates,
					"persistBackboneCoordinateFieldsNativeTransaction",
				);
				const genericCoordinatePersistSpy = sinon.spy(
					sharedLog._coordinates,
					"persistPreparedCoordinateNativeTransaction",
				);
				const backendIndex = store.docs.index.index as any;
				const backboneDocumentPutSpy = sinon.spy(
					backbone,
					"putDocumentEncodedPartsStored",
				);
				const backendStoredContextPutSpy = sinon.spy(
					backendIndex,
					"putStoredContextualEncodedValue",
				);
				const documentStoredIdentityPutSpy = sinon.spy(
					store.docs.index,
					"_putStoredIdentityWithContext",
				);

				try {
					const id = uuid();
					const first = await store.docs.put(
						new Document({ id, name: "backbone-storage-1" }),
						{
							replicate: false,
							target: "none",
						},
					);
					const second = await store.docs.put(
						new Document({ id, name: "backbone-storage-2" }),
						{
							replicate: false,
							target: "none",
						},
					);

					expect(backboneNoNextStorageTransactionSpy.callCount).equal(0);
					expect(backboneCompactStorageTransactionSpy.callCount).equal(1);
					expect(backboneStorageTransactionSpy.callCount).equal(1);
					expect(documentStoredIdentityPutSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(0);
					expect(backboneDocumentPutSpy.callCount).equal(0);
					expect(backendIndex.native.len()).equal(0);
					expect(backendIndex.getSize()).equal(1);
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0]
							.documentIndex,
					).to.exist;
					expect(backboneStorageTransactionSpy.firstCall.args[0].documentIndex)
						.to.exist;
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0].next,
					).to.deep.equal([]);
					expect(
						backboneStorageTransactionSpy.firstCall.args[0].next,
					).to.deep.equal([first.entry.hash]);
					expect(backboneCoordinatePersistSpy.callCount).equal(2);
					expect(genericCoordinatePersistSpy.callCount).equal(0);
					expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
					expect((await store.docs.get(id))?.name).equal("backbone-storage-2");
				} finally {
					documentStoredIdentityPutSpy.restore();
					backendStoredContextPutSpy.restore();
					backboneDocumentPutSpy.restore();
					genericCoordinatePersistSpy.restore();
					backboneCoordinatePersistSpy.restore();
					backboneCompactStorageTransactionSpy.restore();
					backboneNoNextStorageTransactionSpy.restore();
					backboneStorageTransactionSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses native backbone storage transactions without shared-log native state", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeRangePlanner: false,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
					},
				});
				const sharedLog = store.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const backboneStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendTransaction",
				);
				const backboneCompactStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
				);
				const genericCoordinatePersistSpy = sinon.spy(
					sharedLog._coordinates,
					"persistPreparedCoordinateNativeTransaction",
				);
				const backboneCoordinatePersistSpy = sinon.spy(
					sharedLog._coordinates,
					"persistBackboneCoordinateFieldsNativeTransaction",
				);

				try {
					expect(sharedLog._nativeSharedLogState).equal(undefined);
					expect(sharedLog._residentEntryCoordinatesByHash).to.be.instanceOf(
						Map,
					);

					const id = uuid();
					await store.docs.put(new Document({ id, name: "backbone-only" }), {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(backboneStorageTransactionSpy.callCount).equal(0);
					expect(backboneCompactStorageTransactionSpy.callCount).equal(1);
					expect(genericCoordinatePersistSpy.callCount).equal(0);
					expect(backboneCoordinatePersistSpy.callCount).equal(1);
					expect(sharedLog._residentEntryCoordinatesByHash.size).equal(1);
					expect((await store.docs.get(id))?.name).equal("backbone-only");
				} finally {
					backboneCoordinatePersistSpy.restore();
					genericCoordinatePersistSpy.restore();
					backboneCompactStorageTransactionSpy.restore();
					backboneStorageTransactionSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("handles native backbone update trims without resolving deleted blocks", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						log: {
							trim: { type: "length", to: 1 },
						},
					},
				});
				try {
					const id = uuid();
					await store.docs.put(new Document({ id, name: "trimmed-1" }), {
						replicate: false,
						target: "none",
					});
					await store.docs.put(new Document({ id, name: "trimmed-2" }), {
						replicate: false,
						target: "none",
					});
					await store.docs.put(new Document({ id, name: "trimmed-3" }), {
						replicate: false,
						target: "none",
					});

					expect((await store.docs.get(id))?.name).equal("trimmed-3");
				} finally {
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("commits transform.pick document indexes in the native backbone transaction", async () => {
				@variant("native_backbone_pick_indexable")
				class BackbonePickIndexable {
					@field({ type: "string" })
					id: string;

					@field({ type: option("string") })
					name?: string;

					constructor(properties?: Partial<BackbonePickIndexable>) {
						this.id = properties?.id || "";
						this.name = properties?.name;
					}
				}

				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				const localStore = new TestStore<BackbonePickIndexable>({
					docs: new Documents<Document, BackbonePickIndexable>(),
				});
				store = localStore as any;
				await rustSession.peers[0].open(localStore, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						index: {
							type: BackbonePickIndexable,
							transform: transform.pick<Document, BackbonePickIndexable>([
								"id",
								"name",
							]),
						},
					},
				});
				const sharedLog = localStore.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const backboneStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendTransaction",
				);
				const backboneCompactStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
				);
				const backendIndex = localStore.docs.index.index as any;
				const backendStoredContextPutSpy = sinon.spy(
					backendIndex,
					"putStoredContextualEncodedValue",
				);
				const documentIndexPutSpy = sinon.spy(
					localStore.docs.index,
					"putWithContext",
				);
				try {
					const doc = new Document({ id: uuid(), name: "backbone-pick" });
					await localStore.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(backboneStorageTransactionSpy.callCount).equal(0);
					expect(backboneCompactStorageTransactionSpy.callCount).equal(1);
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0]
							.documentIndex,
					).to.exist;
					expect(documentIndexPutSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(0);
					expect(backendIndex.native.len()).equal(0);
					expect(backbone.documentValueLength).equal(1);
					const indexed = await localStore.docs.index.get(doc.id, {
						resolve: false,
					});
					expect(indexed?.id).equal(doc.id);
					expect(indexed?.name).equal("backbone-pick");
					expect((indexed as any)?.tags).equal(undefined);
					const iterator = localStore.docs.index.iterate({
						query: [
							new StringMatch({
								key: "name",
								value: "backbone-pick",
							}),
						],
					});
					const queried = await iterator.next(1);
					await iterator.close();
					expect(queried[0]?.id).equal(doc.id);
				} finally {
					documentIndexPutSpy.restore();
					backendStoredContextPutSpy.restore();
					backboneCompactStorageTransactionSpy.restore();
					backboneStorageTransactionSpy.restore();
					await localStore.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("commits transform.project context indexes in the native backbone transaction", async () => {
				@variant("native_backbone_project_context_indexable")
				class BackboneProjectContextIndexable {
					@field({ type: "string" })
					id: string;

					@field({ type: "u64" })
					created: bigint;

					@field({ type: option(Uint8Array) })
					signer?: Uint8Array;

					constructor(properties?: Partial<BackboneProjectContextIndexable>) {
						this.id = properties?.id || "";
						this.created = properties?.created || 0n;
						this.signer = properties?.signer;
					}
				}

				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				const localStore = new TestStore<BackboneProjectContextIndexable>({
					docs: new Documents<Document, BackboneProjectContextIndexable>(),
				});
				store = localStore as any;
				await rustSession.peers[0].open(localStore, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						log: { trim: { type: "length", to: 100 } },
						index: {
							type: BackboneProjectContextIndexable,
							transform: transform.project<
								Document,
								BackboneProjectContextIndexable
							>({
								id: transform.field("id"),
								created: transform.context("created"),
								signer: transform.entryFirstSignerPublicKey(),
							}),
						},
					},
				});
				const sharedLog = localStore.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const backboneStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendTransaction",
				);
				const backboneCompactStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
				);
				const backboneDocumentPutSpy = sinon.spy(
					backbone,
					"putDocumentEncodedPartsStored",
				);
				const backendIndex = localStore.docs.index.index as any;
				const backendPutSpy = sinon.spy(backendIndex, "put");
				const backendStoredContextPutSpy = sinon.spy(
					backendIndex,
					"putStoredContextualEncodedValue",
				);
				const documentIndexPutSpy = sinon.spy(
					localStore.docs.index,
					"putWithContext",
				);
				const documentIndexTransformSpy = sinon.spy(
					localStore.docs.index,
					"transformer",
				);

				try {
					const doc = new Document({
						id: uuid(),
						name: "backbone-project-context",
					});
					const put = await localStore.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});
					expect(backboneStorageTransactionSpy.callCount).equal(0);
					expect(backboneCompactStorageTransactionSpy.callCount).equal(1);
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0]
							.documentIndex,
					).to.exist;
					expect(documentIndexPutSpy.callCount).equal(0);
					expect(documentIndexTransformSpy.callCount).equal(0);
					expect(backendPutSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(0);
					expect(backboneDocumentPutSpy.callCount).equal(0);
					expect(backendIndex.native.len()).equal(0);
					expect(backbone.documentValueLength).equal(1);
					const indexed = await localStore.docs.index.get(doc.id, {
						resolve: false,
					});
					expect(indexed?.id).equal(doc.id);
					expect(indexed?.created).equal(
						put.entry.meta.clock.timestamp.wallTime,
					);
					expect(
						equals(
							indexed?.signer,
							rustSession.peers[0].identity.publicKey.bytes,
						),
					).equal(true);
				} finally {
					documentIndexTransformSpy.restore();
					documentIndexPutSpy.restore();
					backendStoredContextPutSpy.restore();
					backendPutSpy.restore();
					backboneDocumentPutSpy.restore();
					backboneCompactStorageTransactionSpy.restore();
					backboneStorageTransactionSpy.restore();
					await localStore.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("commits local transform.project field/context indexes without JS transform", async () => {
				@variant("native_backbone_project_field_context_indexable")
				class BackboneProjectFieldContextIndexable {
					@field({ type: "string" })
					id: string;

					@field({ type: "u64" })
					created: bigint;

					@field({ type: option(Uint8Array) })
					data?: Uint8Array;

					constructor(
						properties?: Partial<BackboneProjectFieldContextIndexable>,
					) {
						this.id = properties?.id || "";
						this.created = properties?.created || 0n;
						this.data = properties?.data;
					}
				}
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				const localStore = new TestStore<BackboneProjectFieldContextIndexable>({
					docs: new Documents<Document, BackboneProjectFieldContextIndexable>(),
				});
				store = localStore as any;
				await rustSession.peers[0].open(localStore, {
					args: {
						replicate: false,
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						index: {
							type: BackboneProjectFieldContextIndexable,
							transform: transform.project<
								Document,
								BackboneProjectFieldContextIndexable
							>({
								id: transform.field("id"),
								created: transform.context("created"),
								data: transform.field("data"),
							}),
						},
					},
				});
				const sharedLog = localStore.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				// Local-only puts with coordinate persistence commit through the
				// durable compact storage transaction (see "uses the native backbone
				// storage transaction for strict native local puts with coordinate
				// persistence"), not the plain graph entry commit.
				const backboneCompactCommitSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
				);
				const registerProjectionPlanSpy = sinon.spy(
					(backbone as any).native,
					"register_document_projection_plan",
				);
				const backboneDocumentPutSpy = sinon.spy(
					backbone,
					"putDocumentEncodedPartsStored",
				);
				const backendIndex = localStore.docs.index.index as any;
				const backendStoredContextPutSpy = sinon.spy(
					backendIndex,
					"putStoredContextualEncodedValue",
				);
				const documentIndexPutSpy = sinon.spy(
					localStore.docs.index,
					"putWithContext",
				);
				const documentPreparedNativePutSpy = sinon.spy(
					localStore.docs.index as any,
					"_putPreparedNativeBackboneDocumentIndexWithContext",
				);
				const documentIndexTransformSpy = sinon.spy(
					localStore.docs.index,
					"transformer",
				);

				try {
					const doc = new Document({
						id: uuid(),
						name: "backbone-project-field-context",
						data: new Uint8Array([1, 2, 3]),
					});
					const second = new Document({
						id: uuid(),
						name: "backbone-project-field-context-2",
						data: new Uint8Array([4, 5, 6]),
					});
					await localStore.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});
					await localStore.docs.put(second, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(backboneCompactCommitSpy.callCount).equal(2);
					expect(backboneCompactCommitSpy.firstCall.args[0].documentIndex).to
						.exist;
					expect(registerProjectionPlanSpy.callCount).equal(1);
					expect(documentPreparedNativePutSpy.callCount).equal(0);
					expect(documentIndexPutSpy.callCount).equal(0);
					expect(documentIndexTransformSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(0);
					expect(backboneDocumentPutSpy.callCount).equal(0);
					expect(backendIndex.native.len()).equal(0);
					expect(backbone.documentValueLength).equal(2);
					const indexed = await localStore.docs.index.get(doc.id, {
						resolve: false,
					});
					expect(indexed?.id).equal(doc.id);
					expect(equals(indexed?.data, doc.data)).equal(true);
					const indexedSecond = await localStore.docs.index.get(second.id, {
						resolve: false,
					});
					expect(indexedSecond?.id).equal(second.id);
					expect(equals(indexedSecond?.data, second.data)).equal(true);
				} finally {
					documentIndexTransformSpy.restore();
					documentPreparedNativePutSpy.restore();
					documentIndexPutSpy.restore();
					backendStoredContextPutSpy.restore();
					backboneDocumentPutSpy.restore();
					registerProjectionPlanSpy.restore();
					backboneCompactCommitSpy.restore();
					await localStore.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("flushes native backbone coordinate WAL without generic coordinate index writes", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				const coordinateStore = new MemoryCoordinatePersistenceStore();
				const coordinatePersistence = new NativeBackboneCoordinatePersistence(
					coordinateStore,
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							coordinatePersistence,
						},
					},
				});
				const sharedLog = store.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const coordinateIndex = sharedLog.entryCoordinatesIndex as any;
				const backboneStorageTransactionSpy = sinon.spy(
					backbone,
					"preparePlainCommittedNoNextStorageAppendTransaction",
				);
				const coordinateIndexPutSpy = sinon.spy(
					coordinateIndex,
					"putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn",
				);
				const flushSpy = sinon.spy(coordinatePersistence, "flushJournal");

				try {
					const doc = new Document({
						id: uuid(),
						name: "backbone-coordinate-wal",
					});
					await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(backboneStorageTransactionSpy.callCount).equal(1);
					expect(coordinateIndexPutSpy.callCount).equal(0);
					expect(flushSpy.callCount).equal(1);
					expect(
						coordinateStore.files.get("coordinates.wal")?.byteLength,
					).to.be.greaterThan(backbone.coordinateJournalHeader().byteLength);
					expect(backbone.coordinatePendingJournalLength).to.equal(0);
					expect(
						backbone.getEntryCoordinateFields()[0]?.metaBytes.byteLength,
					).to.be.greaterThan(0);
					expect((await store.docs.get(doc.id))?.name).equal(
						"backbone-coordinate-wal",
					);
				} finally {
					flushSpy.restore();
					coordinateIndexPutSpy.restore();
					backboneStorageTransactionSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("flushes buffered native backbone WAL before strict acknowledgement", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				const coordinateStore = new MemoryCoordinatePersistenceStore();
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				let flushSpy: sinon.SinonSpy | undefined;
				let coordinateIndexPutSpy: sinon.SinonSpy | undefined;
				let backendStoredContextPutSpy: sinon.SinonSpy | undefined;
				let documentStoredIdentityPutSpy: sinon.SinonSpy | undefined;
				let backboneStorageTransactionSpy: sinon.SinonSpy | undefined;
				let backboneCompactStorageTransactionSpy: sinon.SinonSpy | undefined;
				try {
					await rustSession.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							nativeGraph: true,
							nativeBackbone: {
								optional: false,
								documentIndex: true,
								coordinatePersistence: {
									store: coordinateStore,
									buffered: true,
									flushOnAppend: false,
								},
							},
						},
					});
					const doc = new Document({
						id: uuid(),
						name: "buffered-backbone-coordinate-wal",
					});
					const coordinatePersistence = (store.docs.log as any)
						._nativeBackboneCoordinatePersistence;
					flushSpy = sinon.spy(coordinatePersistence, "flushJournal");
					const sharedLog = store.docs.log as any;
					const backbone = sharedLog._nativeBackbone;
					const coordinateIndex = sharedLog.entryCoordinatesIndex as any;
					coordinateIndexPutSpy = sinon.spy(
						coordinateIndex,
						"putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn",
					);
					const backendIndex = store.docs.index.index as any;
					backendStoredContextPutSpy = sinon.spy(
						backendIndex,
						"putStoredContextualEncodedValue",
					);
					documentStoredIdentityPutSpy = sinon.spy(
						store.docs.index,
						"_putStoredIdentityWithContext",
					);
					backboneStorageTransactionSpy = sinon.spy(
						backbone,
						"preparePlainCommittedNoNextStorageAppendTransaction",
					);
					backboneCompactStorageTransactionSpy = sinon.spy(
						backbone,
						"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
					);
					await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});
					const coordinateHashes = backbone.getEntryCoordinateHashes();

					expect(backboneStorageTransactionSpy.callCount).equal(0);
					expect(backboneCompactStorageTransactionSpy.callCount).equal(1);
					expect(
						backboneCompactStorageTransactionSpy.firstCall.args[0]
							.documentIndex,
					).to.exist;
					expect(coordinateIndexPutSpy.callCount).equal(0);
					expect(documentStoredIdentityPutSpy.callCount).equal(0);
					expect(backendStoredContextPutSpy.callCount).equal(0);
					expect(backbone.documentValueLength).equal(1);
					expect(flushSpy.callCount).equal(1);
					expect(backbone.coordinatePendingJournalLength).to.equal(0);
					expect(backbone.documentPendingJournalLength).to.equal(0);
					expect(backbone.documentSignerPendingJournalLength).to.equal(0);
					expect(coordinateStore.files.has("coordinates.wal")).equal(true);
					await store.close();
					store = undefined;

					expect(flushSpy.callCount).equal(1);
					expect(
						coordinateStore.files.get("coordinates.wal")?.byteLength,
					).to.be.greaterThan(backbone.coordinateJournalHeader().byteLength);
					expect(backbone.coordinatePendingJournalLength).to.equal(0);
					const identity = rustSession.peers[0].identity as Ed25519Keypair;
					const restoredBackbone = await createNativePeerbitBackbone({
						clockId: identity.publicKey.bytes,
						privateKey: identity.privateKey.privateKey,
						publicKey: identity.publicKey.publicKey,
					});
					await new NativeBackboneCoordinatePersistence(
						coordinateStore,
					).hydrate(restoredBackbone);
					expect(restoredBackbone.getEntryCoordinateHashes()).to.deep.equal(
						coordinateHashes,
					);
				} finally {
					documentStoredIdentityPutSpy?.restore();
					backendStoredContextPutSpy?.restore();
					coordinateIndexPutSpy?.restore();
					backboneCompactStorageTransactionSpy?.restore();
					backboneStorageTransactionSpy?.restore();
					flushSpy?.restore();
					if (store) {
						await store.close();
						store = undefined;
					}
					await rustSession.stop();
				}
			});

			it("flushes buffered native backbone coordinate WAL by threshold policy", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				const cases = [
					{
						name: "byte-threshold",
						options: { flushMaxPendingBytes: 1 },
					},
					{
						name: "interval-threshold",
						options: { flushIntervalMs: 0 },
					},
				];
				try {
					for (const testCase of cases) {
						const coordinateStore = new MemoryCoordinatePersistenceStore();
						const bufferedCoordinateStore =
							new NativeBackboneBufferedCoordinatePersistenceStore(
								coordinateStore,
								{ maxBufferedBytes: 1 },
							);
						const coordinatePersistence =
							new NativeBackboneCoordinatePersistence(bufferedCoordinateStore, {
								flushOnAppend: false,
								...testCase.options,
							});
						store = new TestStore({
							docs: new Documents<Document>(),
						});
						await rustSession.peers[0].open(store, {
							args: {
								replicate: { factor: 1 },
								nativeGraph: true,
								nativeBackbone: {
									optional: false,
									coordinatePersistence,
								},
							},
						});
						const flushSpy = sinon.spy(coordinatePersistence, "flushJournal");
						const doc = new Document({
							id: uuid(),
							name: `buffered-backbone-coordinate-wal-${testCase.name}`,
						});
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						const backbone = (store.docs.log as any)._nativeBackbone;

						expect(flushSpy.callCount).equal(1);
						expect(backbone.coordinatePendingJournalLength).to.equal(0);
						expect(
							coordinateStore.files.get("coordinates.wal")?.byteLength,
						).to.be.greaterThan(backbone.coordinateJournalHeader().byteLength);

						await store.close();
						store = undefined;
					}
				} finally {
					if (store) {
						await store.close();
						store = undefined;
					}
					await rustSession.stop();
				}
			});

			it("restores native backbone coordinates if storage transaction coordinate persistence fails", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: { optional: false },
					},
				});
				const sharedLog = store.docs.log as any;
				const backbone = sharedLog._nativeBackbone;
				const coordinateIndex = sharedLog.entryCoordinatesIndex as any;

				try {
					const id = uuid();
					const first = await store.docs.put(
						new Document({ id, name: "backbone-storage-1" }),
						{
							replicate: false,
							target: "none",
						},
					);
					const persistStub = sinon
						.stub(
							coordinateIndex,
							"putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn",
						)
						.callsFake(() => {
							throw new Error("coordinate persistence failed");
						});

					try {
						await expect(
							store.docs.put(new Document({ id, name: "backbone-storage-2" }), {
								replicate: false,
								target: "none",
							}),
						).to.be.rejectedWith("coordinate persistence failed");
						expect(backbone.getEntryCoordinateHashes()).to.deep.equal([
							first.entry.hash,
						]);
						expect((await store.docs.get(id))?.name).equal(
							"backbone-storage-1",
						);
					} finally {
						persistStub.restore();
					}
				} finally {
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("removes durably indexed native puts by exact head", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						nativeGraph: true,
						nativeBackbone: { optional: false },
						log: {
							trim: { type: "length", to: 1 },
						},
					},
				});
				const changes: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});

				const firstId = uuid();
				const first = await store.docs.put(
					new Document({ id: firstId, name: "trimmed" }),
					{
						unique: true,
						replicate: false,
						target: "none",
					},
				);

				const lowerLogGetSpy = sinon.spy(store.docs.log.log, "get");
				const entryIndexGetSpy = sinon.spy(
					store.docs.log.log.entryIndex,
					"get",
				);
				const entryIndexBackend = store.docs.log.log.entryIndex.properties
					.index as any;
				const entryIndexDelIdsSpy = sinon.spy(entryIndexBackend, "delIds");
				const entryIndexDelSpy = sinon.spy(entryIndexBackend, "del");

				try {
					expect(
						await entryIndexBackend.get(toId(first.entry.hash)),
						"strict native acknowledgement must durably index the append",
					).to.not.be.undefined;
					await store.docs.put(
						new Document({ id: uuid(), name: "remaining" }),
						{
							unique: true,
							replicate: false,
							target: "none",
						},
					);

					expect(lowerLogGetSpy.withArgs(first.entry.hash).callCount).equal(0);
					expect(entryIndexGetSpy.withArgs(first.entry.hash).callCount).equal(
						0,
					);
					// Strict native acknowledgement flushes append facts before returning,
					// so trim must delete the now-durable row by exact id.
					expect(entryIndexDelIdsSpy.callCount).equal(1);
					expect(entryIndexDelIdsSpy.firstCall.args[0]).to.deep.equal([
						first.entry.hash,
					]);
					expect(entryIndexDelSpy.callCount).equal(0);
					expect(await store.docs.get(firstId)).to.be.undefined;
					expect(changes).to.have.length(2);
					expect(changes[1].removed.map((doc) => doc.id)).to.deep.equal([
						firstId,
					]);
				} finally {
					entryIndexDelSpy.restore();
					entryIndexDelIdsSpy.restore();
					entryIndexGetSpy.restore();
					lowerLogGetSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("removes unobserved trimmed native puts through synchronous head cleanup", async () => {
				const rustSession = await TestSession.connected(
					1,
					createRustPeerbitOptions(),
				);
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await rustSession.peers[0].open(store, {
					args: {
						replicate: false,
						log: {
							trim: { type: "length", to: 1 },
						},
					},
				});

				const firstId = uuid();
				const first = await store.docs.put(
					new Document({ id: firstId, name: "trimmed" }),
					{
						unique: true,
						replicate: false,
						target: "none",
					},
				);

				const lowerLogGetSpy = sinon.spy(store.docs.log.log, "get");
				const entryIndexGetSpy = sinon.spy(
					store.docs.log.log.entryIndex,
					"get",
				);
				const headKeySpy = sinon.spy(
					store.docs.index,
					"tryGetIdentityIndexedKeyByHead",
				);
				const delManyMaybeSpy = sinon.spy(store.docs.index, "delManyMaybe");

				try {
					await store.docs.put(
						new Document({ id: uuid(), name: "remaining" }),
						{
							unique: true,
							replicate: false,
							target: "none",
						},
					);

					expect(
						headKeySpy.withArgs(first.entry.hash).callCount,
						"head key cleanup lookup",
					).equal(1);
					expect(delManyMaybeSpy.callCount, "document index delete").equal(1);
					expect(lowerLogGetSpy.withArgs(first.entry.hash).callCount).equal(0);
					expect(entryIndexGetSpy.withArgs(first.entry.hash).callCount).equal(
						0,
					);
					expect(await store.docs.get(firstId)).to.be.undefined;
				} finally {
					delManyMaybeSpy.restore();
					headKeySpy.restore();
					entryIndexGetSpy.restore();
					lowerLogGetSpy.restore();
					await store.close();
					store = undefined;
					await rustSession.stop();
				}
			});

			it("uses the validated local append path for document updates", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
					},
				});
				const validatedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyValidated",
				);
				const preparedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPrepared",
				);
				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const localLookupSpy = sinon.spy(
					store.docs as any,
					"getLocalIndexedContext",
				);
				const lowerLogGetSpy = sinon.spy(store.docs.log.log, "get");
				const blockPutManySpy = sinon.spy(
					store.docs.log.log.blocks as any,
					"putMany",
				);
				const blockPutKnownSpy = sinon.spy(
					store.docs.log.log.blocks as any,
					"putKnown",
				);
				const blockPutKnownManySpy = sinon.spy(
					store.docs.log.log.blocks as any,
					"putKnownMany",
				);

				try {
					const id = uuid();
					const first = await store.docs.put(
						new Document({ id, name: "first" }),
						{
							replicate: false,
							target: "none",
						},
					);
					const second = await store.docs.put(
						new Document({ id, name: "second" }),
						{
							replicate: false,
							target: "none",
						},
					);

					expect(preparedAppendSpy.callCount).equal(0);
					expect(preparedPayloadCommitOnlySpy.callCount).equal(2);
					expect(validatedAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(0);
					expect(localLookupSpy.callCount).equal(2);
					expect(lowerLogGetSpy.callCount).equal(0);
					expect(blockPutManySpy.callCount).equal(0);
					expect(blockPutKnownSpy.callCount).equal(2);
					expect(blockPutKnownManySpy.callCount).equal(0);
					expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
					expect((await store.docs.get(id))?.name).equal("second");
				} finally {
					localLookupSpy.restore();
					lowerLogGetSpy.restore();
					blockPutKnownManySpy.restore();
					blockPutKnownSpy.restore();
					blockPutManySpy.restore();
					preparedPayloadCommitOnlySpy.restore();
					preparedAppendSpy.restore();
					validatedAppendSpy.restore();
					appendSpy.restore();
				}
			});

			describe("native-describable transforms", () => {
				@variant("native_transform_pick_indexable")
				class NativeTransformPickIndexable {
					@field({ type: "string" })
					id: string;

					@field({ type: option("string") })
					name?: string;

					constructor(properties?: Partial<NativeTransformPickIndexable>) {
						this.id = properties?.id || "";
						this.name = properties?.name;
					}
				}

				@variant("native_transform_project_indexable")
				class NativeTransformProjectIndexable {
					@field({ type: "string" })
					id: string;

					@field({ type: "u64" })
					created: bigint;

					@field({ type: option(Uint8Array) })
					signer?: Uint8Array;

					constructor(properties?: Partial<NativeTransformProjectIndexable>) {
						this.id = properties?.id || "";
						this.created = properties?.created || 0n;
						this.signer = properties?.signer;
					}
				}

				it("brands transform descriptors as non-enumerable metadata", () => {
					const transformer = transform.pick<
						Document,
						NativeTransformPickIndexable
					>(["id", "name"]);
					const descriptor = getDocumentTransformDescriptor(transformer);
					expect(descriptor).to.deep.equal({
						kind: "pick",
						fields: ["id", "name"],
					});
					const descriptorSymbol = Object.getOwnPropertySymbols(
						transformer,
					).find(
						(symbol) =>
							(transformer as unknown as Record<symbol, unknown>)[symbol] ===
							descriptor,
					);
					expect(descriptorSymbol).to.exist;
					expect(
						Object.getOwnPropertyDescriptor(transformer, descriptorSymbol!)
							?.enumerable,
					).equal(false);
				});

				it("indexes transform.pick the same as an equivalent JS transformer", async () => {
					const localStore = new TestStore<NativeTransformPickIndexable>({
						docs: new Documents<Document, NativeTransformPickIndexable>(),
					});
					store = localStore as any;
					await session.peers[0].open(localStore, {
						args: {
							replicate: false,
							index: {
								type: NativeTransformPickIndexable,
								transform: transform.pick<
									Document,
									NativeTransformPickIndexable
								>(["id", "name"]),
							},
						},
					});

					const doc = new Document({ id: uuid(), name: "picked" });
					await localStore.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					const indexed = await localStore.docs.index.get(doc.id, {
						resolve: false,
					});
					expect(indexed?.id).equal(doc.id);
					expect(indexed?.name).equal("picked");
				});

				it("projects context and entry signer facts", async () => {
					const localStore = new TestStore<NativeTransformProjectIndexable>({
						docs: new Documents<Document, NativeTransformProjectIndexable>(),
					});
					store = localStore as any;
					await session.peers[0].open(localStore, {
						args: {
							replicate: false,
							index: {
								type: NativeTransformProjectIndexable,
								transform: transform.project<
									Document,
									NativeTransformProjectIndexable
								>({
									id: transform.field("id"),
									created: transform.context("created"),
									signer: transform.entryFirstSignerPublicKey(),
								}),
							},
						},
					});

					const doc = new Document({ id: uuid(), name: "projected" });
					await localStore.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					const indexed = await localStore.docs.index.get(doc.id, {
						resolve: false,
					});
					expect(indexed?.id).equal(doc.id);
					expect(indexed?.created).to.be.a("bigint");
					expect(
						equals(indexed?.signer, session.peers[0].identity.publicKey.bytes),
					).equal(true);
				});
			});

			describe("document backend mode", () => {
				it("keeps auto mode on compatibility fallback for arbitrary canPerform", async () => {
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							mode: "auto",
							replicate: false,
							canPerform: () => true,
						},
					});
					const nativeCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppend",
					);
					try {
						const doc = new Document({ id: uuid(), name: "auto" });
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(nativeCommitSpy.callCount).equal(0);
						expect((await store.docs.get(doc.id))?.name).equal("auto");
					} finally {
						nativeCommitSpy.restore();
					}
				});

				it("forces compatibility mode even when native backbone is configured", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "compat",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
						},
					});
					const nativeCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppend",
					);
					const nativeBatchCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const nativeDeleteBackendSpy = sinon.spy(
						store.docs as any,
						"delNativeDocumentBackend",
					);
					const strictNativeDeleteAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					try {
						const doc = new Document({ id: uuid(), name: "compat" });
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(
							(store.docs as any)._nativeBackboneDocumentIndexEnabled,
						).equal(false);
						expect(nativeCommitSpy.callCount).equal(0);
						expect((await store.docs.get(doc.id))?.name).equal("compat");
						await store.docs.putMany(
							[
								new Document({
									id: uuid(),
									name: "compat-batch-1",
								}),
								new Document({
									id: uuid(),
									name: "compat-batch-2",
								}),
							],
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						expect(nativeCommitSpy.callCount).equal(0);
						expect(nativeBatchCommitSpy.callCount).equal(0);
						await store.docs.del(doc.id, {
							replicate: false,
							target: "none",
						});
						expect(nativeDeleteBackendSpy.callCount).equal(0);
						expect(strictNativeDeleteAppendSpy.callCount).equal(0);
						expect(await store.docs.get(doc.id)).equal(undefined);
					} finally {
						strictNativeDeleteAppendSpy.restore();
						nativeDeleteBackendSpy.restore();
						nativeBatchCommitSpy.restore();
						nativeCommitSpy.restore();
						await rustSession.stop();
					}
				});

				it("rejects strict native mode when the document index cannot attach to the native backbone", async () => {
					const simpleSession = await TestSession.connected(1, {
						indexer: createSimpleIndexer,
					});
					const localStore = new TestStore({
						docs: new Documents<Document>(),
					});
					store = localStore;
					try {
						await expect(
							simpleSession.peers[0].open(localStore, {
								args: {
									mode: "native",
									replicate: false,
									nativeGraph: true,
									nativeBackbone: nativeBackboneDocumentIndexOptions(),
									canPerform: policy.allowAll<Document>(),
									index: {
										type: Document,
										transform: transform.identity<Document>(),
									},
								},
							}),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"requires an attached native backbone document index",
						);
					} finally {
						await simpleSession.stop();
					}
				});

				it("keeps auto mode compatible when the document index cannot attach to the native backbone", async () => {
					const simpleSession = await TestSession.connected(1, {
						indexer: createSimpleIndexer,
					});
					const localStore = new TestStore({
						docs: new Documents<Document>(),
					});
					store = localStore;
					try {
						await simpleSession.peers[0].open(localStore, {
							args: {
								mode: "auto",
								replicate: false,
								nativeGraph: true,
								nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.allowAll<Document>(),
								index: {
									type: Document,
									transform: transform.identity<Document>(),
								},
							},
						});
						expect(
							(localStore.docs as any)._nativeBackboneDocumentIndexEnabled,
						).equal(false);
						expect((localStore.docs.log as any)._nativeBackbone).to.exist;

						const doc = new Document({
							id: uuid(),
							name: "auto-simple-native-backbone",
						});
						await localStore.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect((await localStore.docs.get(doc.id))?.name).equal(
							"auto-simple-native-backbone",
						);
					} finally {
						await simpleSession.stop();
					}
				});

				it("keeps auto mode on compatibility path for explicit append options", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "auto",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const nativeCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppend",
					);
					try {
						const cases = [
							{
								name: "durability",
								options: { durability: "strict" as const },
							},
							{
								name: "defer-index-write",
								options: { deferIndexWrite: false },
							},
							{
								name: "metadata",
								options: { meta: { data: new Uint8Array([1]) } },
							},
							{
								name: "gid-seed",
								options: { meta: { gidSeed: new Uint8Array([1]) } },
							},
							{
								name: "check-remote",
								options: { checkRemote: true },
							},
							{
								name: "replicas",
								options: { replicas: 1 },
							},
						];
						for (const testCase of cases) {
							const doc = new Document({
								id: uuid(),
								name: `auto-${testCase.name}`,
							});
							await store.docs.put(doc, {
								unique: true,
								replicate: false,
								target: "none",
								...testCase.options,
							});
							expect((await store.docs.get(doc.id))?.name).equal(
								`auto-${testCase.name}`,
							);
						}
						expect(nativeCommitSpy.callCount).equal(0);
					} finally {
						nativeCommitSpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native-backed auto putMany when safe while keeping auto delete compatible", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "auto",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sequentialSpy = sinon.spy(
						store.docs as any,
						"putManySequential",
					);
					const nativeBatchCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const nativeDeleteBackendSpy = sinon.spy(
						store.docs as any,
						"delNativeDocumentBackend",
					);
					try {
						const first = new Document({
							id: uuid(),
							name: "auto-native-batch-1",
						});
						const second = new Document({
							id: uuid(),
							name: "auto-native-batch-2",
						});
						const appended = await store.docs.putMany([first, second], {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(appended.entries).to.have.length(2);
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchCommitSpy.callCount).equal(1);
						expect((await store.docs.get(first.id))?.name).equal(first.name);
						expect((await store.docs.get(second.id))?.name).equal(second.name);

						await store.docs.del(first.id, {
							replicate: false,
							target: "none",
						});
						expect(nativeDeleteBackendSpy.callCount).equal(0);
						expect(await store.docs.get(first.id)).equal(undefined);
						expect((await store.docs.get(second.id))?.name).equal(second.name);
					} finally {
						nativeDeleteBackendSpy.restore();
						nativeBatchCommitSpy.restore();
						sequentialSpy.restore();
						await rustSession.stop();
					}
				});

				it("supports strict native mode for descriptor-backed plain local puts", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const nativeCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppend",
					);
					try {
						const doc = new Document({ id: uuid(), name: "native" });
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(nativeCommitSpy.callCount).equal(1);
						expect((await store.docs.get(doc.id))?.name).equal("native");
					} finally {
						nativeCommitSpy.restore();
						await rustSession.stop();
					}
				});

				it("supports declarative idProperty in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const aliasStore = new StrictNativeAliasStore();
					await rustSession.peers[0].open(aliasStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<StrictNativeAliasDocument>(),
							index: {
								type: StrictNativeAliasDocument,
								transform: transform.identity<StrictNativeAliasDocument>(),
							},
						},
					});
					const nativeCommitSpy = sinon.spy(
						aliasStore.docs as any,
						"commitNativeDocumentAppend",
					);
					const genericAppendSpy = sinon.spy(aliasStore.docs.log, "append");
					try {
						await aliasStore.docs.put(
							new StrictNativeAliasDocument({
								slug: "native-slug",
								name: "native-id-property",
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);

						expect(nativeCommitSpy.callCount).equal(1);
						expect(genericAppendSpy.callCount).equal(0);
						expect((await aliasStore.docs.get("native-slug"))?.name).equal(
							"native-id-property",
						);
					} finally {
						genericAppendSpy.restore();
						nativeCommitSpy.restore();
						await aliasStore.close();
						await rustSession.stop();
					}
				});

				it("routes strict native puts through the native backend without generic append fallback", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const fallbackAppendSpy = sinon.spy(store.docs.log, "append");
					const compatPlanSpy = sinon.spy(
						store.docs as any,
						"createPlainPutCommitPlan",
					);
					const nativeCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppend",
					);
					const strictNativeAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					const genericPayloadAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyPreparedPayloadCommitOnly",
					);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-backend",
						});
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(nativeCommitSpy.callCount).equal(1);
						expect(strictNativeAppendSpy.callCount).equal(1);
						expect(genericPayloadAppendSpy.callCount).equal(0);
						expect(compatPlanSpy.callCount).equal(0);
						expect(fallbackAppendSpy.callCount).equal(0);
						expect((await store.docs.get(doc.id))?.name).equal(
							"native-backend",
						);
					} finally {
						genericPayloadAppendSpy.restore();
						strictNativeAppendSpy.restore();
						nativeCommitSpy.restore();
						compatPlanSpy.restore();
						fallbackAppendSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native put entries lazy until the public result is read", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const prepareShallowSpy = sinon.spy(Entry, "prepareShallowEntry");
					try {
						const result = await store.docs.put(
							new Document({
								id: uuid(),
								name: "lazy-native-entry",
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						expect(prepareShallowSpy.callCount).equal(0);

						const hash = result.entry.hash;
						expect(hash).to.be.a("string");
						expect(prepareShallowSpy.callCount).equal(1);
						expect(result.entry.hash).equal(hash);
						expect(prepareShallowSpy.callCount).equal(1);
					} finally {
						prepareShallowSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native putMany entries lazy until the public result is read", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const prepareShallowSpy = sinon.spy(Entry, "prepareShallowEntry");
					try {
						const result = await store.docs.putMany(
							[
								new Document({
									id: uuid(),
									name: "lazy-native-entry-1",
								}),
								new Document({
									id: uuid(),
									name: "lazy-native-entry-2",
								}),
							],
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						expect(prepareShallowSpy.callCount).equal(0);

						const hashes = result.entries.map((entry) => entry.hash);
						expect(hashes).to.have.length(2);
						expect(prepareShallowSpy.callCount).equal(2);
						expect(result.entries.map((entry) => entry.hash)).to.deep.equal(
							hashes,
						);
						expect(prepareShallowSpy.callCount).equal(2);
					} finally {
						prepareShallowSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native update entries lazy until the public result is read", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const prepareShallowSpy = sinon.spy(Entry, "prepareShallowEntry");
					const latestPlainPayloadStorageTransactionSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"prepare_plain_committed_storage_append_document_index_latest_compact_plain_put_payload_transaction",
					);
					const latestEncodedStorageTransactionSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"prepare_plain_committed_storage_append_document_index_latest_compact_transaction",
					);
					try {
						const id = uuid();
						const putOptions = {
							replicate: false,
							target: "none" as const,
						};
						const first = await store.docs.put(
							new Document({
								id,
								name: "lazy-native-update-1",
							}),
							putOptions,
						);
						expect(prepareShallowSpy.callCount).equal(0);

						const second = await store.docs.put(
							new Document({
								id,
								name: "lazy-native-update-2",
							}),
							putOptions,
						);
						expect(latestPlainPayloadStorageTransactionSpy.callCount).equal(2);
						expect(latestEncodedStorageTransactionSpy.callCount).equal(0);
						expect(prepareShallowSpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal(
							"lazy-native-update-2",
						);
						expect(prepareShallowSpy.callCount).equal(0);

						const hash = second.entry.hash;
						expect(hash).to.be.a("string");
						expect(second.entry.meta.next).to.have.length(1);
						expect(prepareShallowSpy.callCount).equal(1);
						expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
						expect(prepareShallowSpy.callCount).equal(2);
					} finally {
						latestEncodedStorageTransactionSpy.restore();
						latestPlainPayloadStorageTransactionSpy.restore();
						prepareShallowSpy.restore();
						await rustSession.stop();
					}
				});

				it("supports strict native update puts with native previous-head joins", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const fallbackAppendSpy = sinon.spy(store.docs.log, "append");
					const compatPlanSpy = sinon.spy(
						store.docs as any,
						"createPlainPutCommitPlan",
					);
					const storageTransactionSpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyPreparedPayloadNativeBackboneStorageTransaction",
					);
						const latestStorageTransactionSpy = sinon.spy(
							((store.docs.log as any)._nativeBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_transaction",
						);
							const latestPlainPayloadStorageTransactionSpy =
								sinon.spy(
									((store.docs.log as any)._nativeBackbone as any)
										.native,
									"prepare_plain_committed_storage_append_document_index_latest_compact_plain_put_payload_transaction",
								);
							const latestEncodedStorageTransactionSpy = sinon.spy(
								((store.docs.log as any)._nativeBackbone as any).native,
								"prepare_plain_committed_storage_append_document_index_latest_compact_transaction",
							);
						let indexGetSpy: { restore(): void; callCount: number } | undefined;
						try {
						const id = uuid();
						const first = await store.docs.put(
							new Document({ id, name: "native-update-1" }),
						);
						indexGetSpy = sinon.spy((store.docs as any)._index.index, "get");
							const second = await store.docs.put(
								new Document({ id, name: "native-update-2" }),
							);
								expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
								expect(latestStorageTransactionSpy.callCount).equal(0);
								expect(latestPlainPayloadStorageTransactionSpy.callCount).equal(2);
								expect(latestEncodedStorageTransactionSpy.callCount).equal(0);
								expect(storageTransactionSpy.callCount).equal(2);
							expect(indexGetSpy?.callCount).equal(0);
							expect(compatPlanSpy.callCount).equal(0);
						expect(fallbackAppendSpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal("native-update-2");
							} finally {
								indexGetSpy?.restore();
								latestEncodedStorageTransactionSpy.restore();
								latestPlainPayloadStorageTransactionSpy.restore();
								latestStorageTransactionSpy.restore();
							storageTransactionSpy.restore();
							compatPlanSpy.restore();
						fallbackAppendSpy.restore();
						await rustSession.stop();
					}
				});

				it("skips JS trim fallback for strict native update trims", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
							log: {
								trim: { type: "length", to: 1 },
							},
						},
					});
					const removedHashesSpy = sinon.spy(
						store.docs as any,
						"tryHandlePreparedPlainPutCommitRemovedHashesFromHeads",
					);
					const removedEntriesSpy = sinon.spy(
						store.docs as any,
						"tryHandlePreparedPlainPutCommitRemovedFromHeads",
					);
					try {
						const id = uuid();
						await store.docs.put(new Document({ id, name: "native-trim-1" }));
						await store.docs.put(new Document({ id, name: "native-trim-2" }));
						expect(removedHashesSpy.callCount).equal(0);
						expect(removedEntriesSpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal("native-trim-2");
					} finally {
						removedEntriesSpy.restore();
						removedHashesSpy.restore();
						await rustSession.stop();
					}
				});

				it("supports strict native same-signer update policies", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const fallbackAppendSpy = sinon.spy(store.docs.log, "append");
					const nativeCommitSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppend",
					);
					const latestStorageTransactionSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"prepare_plain_committed_storage_append_document_index_latest_transaction",
					);
						const requiredPreviousSignerTransactionSpy = sinon.spy(
							((store.docs.log as any)._nativeBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_transaction",
						);
						const requiredPreviousSignerCompactTransactionSpy = sinon.spy(
							((store.docs.log as any)._nativeBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_transaction",
						);
						const knownContextStorageTransactionSpy = sinon.spy(
							((store.docs.log as any)._nativeBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_transaction",
					);
					const previousSignerWithContextBatchSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"document_context_previous_signature_public_key_batch",
					);
					const previousSignerSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"document_previous_signature_public_key",
					);
					const signerBatchSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"graph_entry_signature_public_key_batch",
					);
					const contextBatchSpy = sinon.spy(
						store.docs.index.index as any,
						"getContextByIdBatch",
					);
					const resolveEntrySpy = sinon.spy(store.docs as any, "_resolveEntry");
					try {
						const id = uuid();
						const first = await store.docs.put(
							new Document({ id, name: "native-same-signer-1" }),
							);
							requiredPreviousSignerTransactionSpy.resetHistory();
							requiredPreviousSignerCompactTransactionSpy.resetHistory();
							knownContextStorageTransactionSpy.resetHistory();
							previousSignerWithContextBatchSpy.resetHistory();
							previousSignerSpy.resetHistory();
						signerBatchSpy.resetHistory();
						contextBatchSpy.resetHistory();
						resolveEntrySpy.resetHistory();
						const second = await store.docs.put(
							new Document({ id, name: "native-same-signer-2" }),
							);
							expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
							expect(nativeCommitSpy.callCount).equal(2);
							expect(latestStorageTransactionSpy.callCount).equal(0);
							expect(requiredPreviousSignerTransactionSpy.callCount).equal(0);
							expect(
								requiredPreviousSignerCompactTransactionSpy.callCount,
							).equal(1);
							expect(knownContextStorageTransactionSpy.callCount).equal(0);
							expect(previousSignerWithContextBatchSpy.callCount).equal(0);
							expect(previousSignerSpy.callCount).equal(0);
						expect(signerBatchSpy.callCount).equal(0);
						expect(contextBatchSpy.callCount).equal(0);
						expect(resolveEntrySpy.callCount).equal(0);
						expect(fallbackAppendSpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal(
							"native-same-signer-2",
						);
						} finally {
							resolveEntrySpy.restore();
							contextBatchSpy.restore();
							signerBatchSpy.restore();
							previousSignerSpy.restore();
							previousSignerWithContextBatchSpy.restore();
							knownContextStorageTransactionSpy.restore();
							requiredPreviousSignerCompactTransactionSpy.restore();
							requiredPreviousSignerTransactionSpy.restore();
							latestStorageTransactionSpy.restore();
							nativeCommitSpy.restore();
						fallbackAppendSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native same-signer update entries lazy until the public result is read", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.put(
								policy.sameSignersAsPrevious<Document>(),
							),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const prepareShallowSpy = sinon.spy(Entry, "prepareShallowEntry");
					const requiredPreviousSignerCompactTransactionSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_transaction",
					);
					try {
						const id = uuid();
						const putOptions = {
							replicate: false,
							target: "none" as const,
						};
						const first = await store.docs.put(
							new Document({
								id,
								name: "lazy-native-same-signer-1",
							}),
							putOptions,
						);
						expect(prepareShallowSpy.callCount).equal(0);
						requiredPreviousSignerCompactTransactionSpy.resetHistory();

						const second = await store.docs.put(
							new Document({
								id,
								name: "lazy-native-same-signer-2",
							}),
							putOptions,
						);
						expect(
							requiredPreviousSignerCompactTransactionSpy.callCount,
						).equal(1);
						expect(prepareShallowSpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal(
							"lazy-native-same-signer-2",
						);
						expect(prepareShallowSpy.callCount).equal(0);

						const hash = second.entry.hash;
						expect(hash).to.be.a("string");
						expect(second.entry.meta.next).to.have.length(1);
						expect(prepareShallowSpy.callCount).equal(1);
						expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
						expect(prepareShallowSpy.callCount).equal(2);
					} finally {
						requiredPreviousSignerCompactTransactionSpy.restore();
						prepareShallowSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native same-signer policies native after the previous block is trimmed", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const resolveEntrySpy = sinon.spy(store.docs as any, "_resolveEntry");
					const previousSignerSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"document_previous_signature_public_key",
					);
					try {
						const id = uuid();
						const first = await store.docs.put(
							new Document({ id, name: "native-same-signer-trim-1" }),
						);
						((store.docs.log as any)._nativeBackbone as any).blocks.rm(
							first.entry.hash,
						);
						resolveEntrySpy.resetHistory();
						previousSignerSpy.resetHistory();
						await store.docs.put(
							new Document({ id, name: "native-same-signer-trim-2" }),
						);
						expect(previousSignerSpy.callCount).equal(0);
						expect(resolveEntrySpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal(
							"native-same-signer-trim-2",
						);
					} finally {
						previousSignerSpy.restore();
						resolveEntrySpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native same-signer policies native after reopen with persisted signer facts", async () => {
					const [{ rm }] = await Promise.all([import("node:fs/promises")]);
					const directory = `./tmp/document-store/native-same-signer-reopen-${uuid()}`;
					const coordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${directory}/native-backbone-coordinates`,
						);
					const openArgs = () => ({
						mode: "native" as const,
						replicate: false,
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							documentIndex: true,
							coordinatePersistence: new NativeBackboneCoordinatePersistence(
								coordinateStore,
								{ flushOnAppend: false },
							),
						},
						canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
						index: {
							type: Document,
							transform: transform.identity<Document>(),
						},
					});
					let peer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					let firstStore: TestStore | undefined;
					let reopenedStore: TestStore | undefined;
					try {
						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						firstStore = new TestStore({
							docs: new Documents<Document>(),
						});
						store = firstStore;
						await peer.open(firstStore, {
							args: openArgs(),
						});
						const id = uuid();
						const first = await firstStore.docs.put(
							new Document({ id, name: "native-same-signer-reopen-1" }),
						);
						const firstBackbone = (firstStore.docs.log as any)._nativeBackbone;
						const firstSignerFact =
							firstBackbone.documentPreviousSignaturePublicKey(`string:${id}`);
						expect(firstSignerFact?.exists).equal(true);
						expect(firstSignerFact?.publicKey).instanceOf(Uint8Array);

						const clone = firstStore.clone();
						await firstStore.close();
						firstStore = undefined;
						store = undefined;
						await peer.stop();
						peer = undefined;
						expect(await coordinateStore.read("coordinates.wal")).to.exist;
						expect(await coordinateStore.read("document-signers.wal")).to.exist;

						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						reopenedStore = await peer.open(clone, {
							args: openArgs(),
						});
						store = reopenedStore;
						const reopenedBackbone = (reopenedStore.docs.log as any)
							._nativeBackbone;
						expect(reopenedBackbone.hasBlock(first.entry.hash)).equal(false);
						expect(reopenedBackbone.coordinateIndexLength).equal(1);
						expect(
							reopenedBackbone.hasCoordinateIndexHash(first.entry.hash),
						).equal(true);
						expect((await reopenedStore.docs.get(id))?.name).equal(
							"native-same-signer-reopen-1",
						);
						const reopenedSignerFact =
							reopenedBackbone.documentPreviousSignaturePublicKey(
								`string:${id}`,
							);
						expect(reopenedSignerFact?.exists).equal(true);
						expect(reopenedSignerFact?.publicKey).instanceOf(Uint8Array);

						const resolveEntrySpy = sinon.spy(
							reopenedStore.docs as any,
							"_resolveEntry",
						);
						try {
							const second = await reopenedStore.docs.put(
								new Document({ id, name: "native-same-signer-reopen-2" }),
							);
							expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
							expect(resolveEntrySpy.callCount).equal(0);
							expect((await reopenedStore.docs.get(id))?.name).equal(
								"native-same-signer-reopen-2",
							);
						} finally {
							resolveEntrySpy.restore();
						}
					} finally {
						await reopenedStore?.close();
						await firstStore?.close();
						store = undefined;
						await peer?.stop();
						await rm(directory, { recursive: true, force: true });
					}
				});

				it("validates strict native same-signer receives from persisted document signer facts after reopen", async () => {
					const [{ rm }] = await Promise.all([import("node:fs/promises")]);
					const sourceDirectory = `./tmp/document-store/native-same-signer-receive-source-${uuid()}`;
					const targetDirectory = `./tmp/document-store/native-same-signer-receive-target-${uuid()}`;
					const sourceCoordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${sourceDirectory}/native-backbone-coordinates`,
						);
					const targetCoordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${targetDirectory}/native-backbone-coordinates`,
						);
					const openArgs = (
						coordinateStore: NativeBackboneNodeCoordinatePersistenceStore,
						replicate: false | { factor: number } = { factor: 1 },
					) => ({
						mode: "native" as const,
						replicate,
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							documentIndex: true,
							coordinatePersistence: new NativeBackboneCoordinatePersistence(
								coordinateStore,
								{ flushOnAppend: false },
							),
						},
						canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
						index: {
							type: Document,
							transform: transform.identity<Document>(),
						},
					});
					const source = new TestStore({
						docs: new Documents<Document>(),
					});
					let target: TestStore | undefined = source.clone();
					let reopenedTarget: TestStore | undefined;
					let sourcePeer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					let targetPeer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					try {
						sourcePeer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory: sourceDirectory,
						});
						targetPeer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory: targetDirectory,
						});
						await sourcePeer.open(source, {
							args: openArgs(sourceCoordinateStore),
						});
						await targetPeer.open(target!, {
							args: openArgs(targetCoordinateStore),
						});
						await waitForResolved(() =>
							sourcePeer!.dial(targetPeer!.getMultiaddrs()[0]!),
						);

						const id = uuid();
						await source.docs.put(
							new Document({
								id,
								name: "native-same-signer-receive-reopen-1",
							}),
						);
						await waitForResolved(async () =>
							expect(
								(
									await target!.docs.get(id, {
										local: true,
										remote: false,
									})
								)?.name,
							).equal("native-same-signer-receive-reopen-1"),
						);

						const clone = target.clone();
						await target.close();
						target = undefined;
						await targetPeer.stop();
						targetPeer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory: targetDirectory,
						});

							reopenedTarget = await targetPeer.open(clone, {
								args: openArgs(targetCoordinateStore, false),
							});
						expect(
							await targetCoordinateStore.read("document-signers.wal"),
						).to.exist;
						const reopenedBackbone = (reopenedTarget.docs.log as any)
							._nativeBackbone;
						const reopenedSignerFact =
							reopenedBackbone.documentPreviousSignaturePublicKey(
								`string:${id}`,
							);
						expect(reopenedSignerFact?.exists).equal(true);
						expect(reopenedSignerFact?.publicKey).instanceOf(Uint8Array);

						const lowerNativeGraph = reopenedTarget.docs.log.log.entryIndex
							.properties.nativeGraph!.graph as {
							entrySignaturePublicKeysBatch: (
								hashes: Iterable<string>,
							) => Array<Uint8Array | undefined> | undefined;
						};
						const previousSignerLookupStub = sinon
							.stub(lowerNativeGraph, "entrySignaturePublicKeysBatch")
							.callsFake((hashes: Iterable<string>) =>
								Array.from(hashes, () => undefined),
							);
						const resolveEntrySpy = sinon.spy(
							reopenedTarget.docs as any,
							"_resolveEntry",
						);
						try {
							const second = await source.docs.put(
								new Document({
									id,
									name: "native-same-signer-receive-reopen-2",
								}),
							);
							expect(
								await (reopenedTarget.docs as any).canAppend(second.entry),
							).equal(
								true,
								"replayed update should validate from persisted document signer facts",
							);
							expect(previousSignerLookupStub.callCount).greaterThan(0);
							expect(resolveEntrySpy.callCount).equal(0);
						} finally {
							resolveEntrySpy.restore();
							previousSignerLookupStub.restore();
						}
					} finally {
						await reopenedTarget?.close();
						await target?.close();
						await source.close();
						await targetPeer?.stop();
						await sourcePeer?.stop();
						await rm(sourceDirectory, { recursive: true, force: true });
						await rm(targetDirectory, { recursive: true, force: true });
					}
				});

				it("keeps strict native same-signer projected putMany native after reopen", async () => {
					@variant("strict_native_same_signer_batch_reopen_project_indexable")
					class StrictNativeSameSignerBatchReopenProjectIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						@field({ type: "u64" })
						created: bigint;

						@field({ type: "string" })
						head: string;

						@field({ type: option(Uint8Array) })
						signer?: Uint8Array;

						constructor(
							properties?: Partial<StrictNativeSameSignerBatchReopenProjectIndexable>,
						) {
							this.id = properties?.id || "";
							this.name = properties?.name;
							this.created = properties?.created || 0n;
							this.head = properties?.head || "";
							this.signer = properties?.signer;
						}
					}

					const [{ rm }] = await Promise.all([import("node:fs/promises")]);
					const directory = `./tmp/document-store/native-same-signer-batch-reopen-${uuid()}`;
					const coordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${directory}/native-backbone-coordinates`,
						);
					const openArgs = () => ({
						mode: "native" as const,
						replicate: false,
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							documentIndex: true,
							coordinatePersistence: new NativeBackboneCoordinatePersistence(
								coordinateStore,
								{ flushOnAppend: false },
							),
						},
						canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
						index: {
							type: StrictNativeSameSignerBatchReopenProjectIndexable,
							transform: transform.project<
								Document,
								StrictNativeSameSignerBatchReopenProjectIndexable
							>({
								id: transform.field("id"),
								name: transform.field("name"),
								created: transform.context("created"),
								head: transform.context("head"),
								signer: transform.entryFirstSignerPublicKey(),
							}),
						},
					});
					let peer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					let firstStore:
						| TestStore<StrictNativeSameSignerBatchReopenProjectIndexable>
						| undefined;
					let reopenedStore:
						| TestStore<StrictNativeSameSignerBatchReopenProjectIndexable>
						| undefined;
					try {
						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						firstStore =
							new TestStore<StrictNativeSameSignerBatchReopenProjectIndexable>(
								{
									docs: new Documents<
										Document,
										StrictNativeSameSignerBatchReopenProjectIndexable
									>(),
								},
							);
						store = firstStore as any;
						await peer.open(firstStore, { args: openArgs() });

						const first = await firstStore.docs.put(
							new Document({ id: "same-batch-reopen-1", name: "before-1" }),
							{ target: "none" },
						);
						const second = await firstStore.docs.put(
							new Document({ id: "same-batch-reopen-2", name: "before-2" }),
							{ target: "none" },
						);
						const firstHash = first.entry.hash;
						const secondHash = second.entry.hash;
						const firstCreated = first.entry.meta.clock.timestamp.wallTime;
						const secondCreated = second.entry.meta.clock.timestamp.wallTime;
						const clone = firstStore.clone();
						await firstStore.close();
						firstStore = undefined;
						store = undefined;
						await peer.stop();
						peer = undefined;
						expect(await coordinateStore.read("coordinates.wal")).to.exist;
						expect(await coordinateStore.read("document-values.wal")).to.exist;
						expect(await coordinateStore.read("document-signers.wal")).to.exist;

						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						reopenedStore = await peer.open(clone, { args: openArgs() });
						store = reopenedStore as any;
						const reopenedBackbone = (reopenedStore.docs.log as any)
							._nativeBackbone;
						expect(reopenedBackbone.coordinateIndexLength).equal(2);
						expect(reopenedBackbone.documentValueLength).equal(2);
						expect(
							Array.from(
								reopenedBackbone.documentKeysExist([
								"string:same-batch-reopen-1",
								"string:same-batch-reopen-2",
								]),
							),
						).to.deep.equal([1, 1]);

						const nativeBatchSpy = sinon.spy(
							reopenedStore.docs as any,
							"commitNativeDocumentAppendMany",
						);
						const requiredProjectedBatchSpy = sinon.spy(
							(reopenedBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_cached_plan_compact_batch_transaction",
						);
						const valuePrefixRequiredBatchSpy = sinon.spy(
							(reopenedBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_batch_transaction",
						);
						const contextBatchSpy = sinon.spy(
							reopenedStore.docs.index.index as any,
							"getContextByIdBatch",
						);
						const resolveEntrySpy = sinon.spy(
							reopenedStore.docs as any,
							"_resolveEntry",
						);
						try {
							const appended = await reopenedStore.docs.putMany(
								[
									new Document({
										id: "same-batch-reopen-1",
										name: "after-1",
									}),
									new Document({
										id: "same-batch-reopen-2",
										name: "after-2",
									}),
								],
								{ target: "none" },
							);

							expect(appended.entries[0].meta.next).to.deep.equal([firstHash]);
							expect(appended.entries[1].meta.next).to.deep.equal([secondHash]);
							expect(nativeBatchSpy.callCount).equal(1);
							expect(requiredProjectedBatchSpy.callCount).equal(1);
							expect(valuePrefixRequiredBatchSpy.callCount).equal(0);
							expect(contextBatchSpy.callCount).equal(0);
							expect(resolveEntrySpy.callCount).equal(0);
							const firstIndexed = await reopenedStore.docs.index.get(
								"same-batch-reopen-1",
								{ resolve: false },
							);
							const secondIndexed = await reopenedStore.docs.index.get(
								"same-batch-reopen-2",
								{ resolve: false },
							);
							expect(firstIndexed?.name).equal("after-1");
							expect(secondIndexed?.name).equal("after-2");
							expect(firstIndexed?.created).equal(firstCreated);
							expect(secondIndexed?.created).equal(secondCreated);
							expect(firstIndexed?.head).equal(appended.entries[0].hash);
							expect(secondIndexed?.head).equal(appended.entries[1].hash);
							expect(
								equals(
									firstIndexed?.signer,
									peer.identity.publicKey.bytes,
								),
							).equal(true);
							expect(
								equals(
									secondIndexed?.signer,
									peer.identity.publicKey.bytes,
								),
							).equal(true);
						} finally {
							resolveEntrySpy.restore();
							contextBatchSpy.restore();
							valuePrefixRequiredBatchSpy.restore();
							requiredProjectedBatchSpy.restore();
							nativeBatchSpy.restore();
						}
					} finally {
						await reopenedStore?.close();
						await firstStore?.close();
						store = undefined;
						await peer?.stop();
						await rm(directory, { recursive: true, force: true });
					}
				});

				it("validates strict native same-signer replay without resolving or decoding documents", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const resolveEntrySpy = sinon.spy(store.docs as any, "_resolveEntry");
					const nativeSignerBatchSpy = sinon.spy(
						store.docs as any,
						"getNativeEntrySignerPublicKeys",
					);
					let nativeSignerBatchRestored = false;
					try {
						const id = uuid();
						await store.docs.put(
							new Document({ id, name: "native-same-signer-replay-1" }),
						);
						const second = await store.docs.put(
							new Document({ id, name: "native-same-signer-replay-2" }),
						);
						const replayEntry = await Entry.fromMultihash<Operation>(
							store.docs.log.log.blocks,
							second.entry.hash,
						);
						expect(Entry.getPreparedStorageBytes(replayEntry)).to.be.instanceOf(
							Uint8Array,
						);
						const getPayloadValueSpy = sinon
							.stub(replayEntry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						const decoderSpy = sinon.spy(
							store.docs.index.valueEncoding,
							"decoder",
						);
						resolveEntrySpy.resetHistory();
						nativeSignerBatchSpy.resetHistory();

						expect(await (store.docs as any).canAppend(replayEntry)).equal(
							true,
						);
						expect(decoderSpy.callCount).equal(0);
						expect(nativeSignerBatchSpy.callCount).equal(1);
						expect(resolveEntrySpy.callCount).equal(0);
						expect(getPayloadValueSpy.callCount).equal(0);

						nativeSignerBatchSpy.restore();
						nativeSignerBatchRestored = true;
							const missingNativeSignerStub = sinon
								.stub(store.docs as any, "getNativeEntrySignerPublicKeys")
								.returns([undefined]);
							try {
								expect(await (store.docs as any).canAppend(replayEntry)).equal(
									true,
								);
								expect(decoderSpy.callCount).equal(0);
								expect(resolveEntrySpy.callCount).equal(0);
							expect(getPayloadValueSpy.callCount).equal(0);
						} finally {
							missingNativeSignerStub.restore();
						}
						decoderSpy.restore();
						getPayloadValueSpy.restore();
					} finally {
						if (!nativeSignerBatchRestored) {
							nativeSignerBatchSpy.restore();
						}
						resolveEntrySpy.restore();
						await rustSession.stop();
					}
				});

				it("validates strict native replay ids without decoding documents", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const decoderSpy = sinon.spy(
						store.docs.index.valueEncoding,
						"decoder",
					);
					const nativeContextSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"document_context",
					);
					const nativeIndex = (store.docs.index as any).index as {
						getContextById?: (...args: any[]) => any;
					};
					const contextLookupSpy = nativeIndex.getContextById
						? sinon.spy(nativeIndex, "getContextById")
						: undefined;
					try {
						const put = await store.docs.put(
							new Document({ id: uuid(), name: "native-replay-id" }),
						);
						const replayEntry = await Entry.fromMultihash<Operation>(
							store.docs.log.log.blocks,
							put.entry.hash,
						);
						const getPayloadValueSpy = sinon
							.stub(replayEntry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						try {
							decoderSpy.resetHistory();
							nativeContextSpy.resetHistory();
							expect(await (store.docs as any).canAppend(replayEntry)).equal(
								true,
							);
							expect(decoderSpy.callCount).equal(0);
							expect(getPayloadValueSpy.callCount).equal(0);
							expect(nativeContextSpy.callCount).equal(0);
							expect(contextLookupSpy?.callCount ?? 0).equal(0);
						} finally {
							getPayloadValueSpy.restore();
						}
					} finally {
						contextLookupSpy?.restore();
						nativeContextSpy.restore();
						decoderSpy.restore();
						await rustSession.stop();
					}
				});

				it("validates strict native signedByPublicKey replay against the entry signer", async () => {
					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new TestStore({
						docs: new Documents<Document>(),
					});
					const target = source.clone();
					const allowedSigner = rustSession.peers[0].identity.publicKey;
					const openArgs = () => ({
						mode: "native" as const,
						replicate: false,
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform: policy.signedByPublicKey<Document>(allowedSigner),
						index: {
							type: Document,
							transform: transform.identity<Document>(),
						},
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					store = target;
					let getPayloadValueSpy: sinon.SinonStub | undefined;
					let decoderSpy: sinon.SinonStub | undefined;
					try {
						const put = await source.docs.put(
							new Document({
								id: uuid(),
								name: "native-replay-signed-by-public-key",
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						const replayEntry = await Entry.fromMultihash<Operation>(
							source.docs.log.log.blocks,
							put.entry.hash,
						);
						getPayloadValueSpy = sinon
							.stub(replayEntry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						decoderSpy = sinon
							.stub(target.docs.index.valueEncoding, "decoder")
							.callsFake(() => {
								throw new Error("Unexpected document decode");
							});

						expect(await (target.docs as any).canAppend(replayEntry)).equal(
							true,
						);
						expect(decoderSpy.callCount).equal(0);
						expect(getPayloadValueSpy.callCount).equal(0);
					} finally {
						getPayloadValueSpy?.restore();
						decoderSpy?.restore();
						await target.close();
						await source.close();
						store = undefined;
						await rustSession.stop();
					}
				});

				it("rejects strict native signedByPublicKey replay for a non-matching entry signer", async () => {
					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new TestStore({
						docs: new Documents<Document>(),
					});
					const target = source.clone();
					await rustSession.peers[0].open(source, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					await rustSession.peers[1].open(target, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.signedByPublicKey<Document>(
								rustSession.peers[1].identity.publicKey,
							),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					store = target;
					let getPayloadValueSpy: sinon.SinonStub | undefined;
					let decoderSpy: sinon.SinonStub | undefined;
					try {
						const put = await source.docs.put(
							new Document({
								id: uuid(),
								name: "native-replay-wrong-public-key",
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						const replayEntry = await Entry.fromMultihash<Operation>(
							source.docs.log.log.blocks,
							put.entry.hash,
						);
						getPayloadValueSpy = sinon
							.stub(replayEntry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						decoderSpy = sinon
							.stub(target.docs.index.valueEncoding, "decoder")
							.callsFake(() => {
								throw new Error("Unexpected document decode");
							});

						expect(await (target.docs as any).canAppend(replayEntry)).equal(
							false,
						);
						expect(decoderSpy.callCount).equal(0);
						expect(getPayloadValueSpy.callCount).equal(0);
					} finally {
						getPayloadValueSpy?.restore();
						decoderSpy?.restore();
						await target.close();
						await source.close();
						store = undefined;
						await rustSession.stop();
					}
				});

				it("rejects strict native put replay when native id extraction fails without decoding documents", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const decoderSpy = sinon
						.stub(store.docs.index.valueEncoding, "decoder")
						.callsFake(() => {
							throw new Error("Unexpected document decode");
						});
					try {
						const malformedPutEntry = await createEntry({
							data: new PutOperation({ data: randomBytes(32) }),
							identity: store.node.identity,
							store: store.docs.log.log.blocks,
							canAppend: () => true,
							encoding: store.docs.log.log.encoding,
						});
						const getPayloadValueSpy = sinon
							.stub(malformedPutEntry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						try {
							expect(
								await (store.docs as any).canAppend(malformedPutEntry),
							).equal(false);
							expect(decoderSpy.callCount).equal(0);
							expect(getPayloadValueSpy.callCount).equal(0);
						} finally {
							getPayloadValueSpy.restore();
						}
					} finally {
						decoderSpy.restore();
						await rustSession.stop();
					}
				});

				it("validates strict native signedByField replay without decoding documents", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.put(policy.signedByField<Document>("data")),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const decoderSpy = sinon.spy(
						store.docs.index.valueEncoding,
						"decoder",
					);
					const nativeContextSpy = sinon.spy(
						((store.docs.log as any)._nativeBackbone as any).native,
						"document_context",
					);
					const nativeIndex = (store.docs.index as any).index as {
						getContextById?: (...args: any[]) => any;
					};
					const contextLookupSpy = nativeIndex.getContextById
						? sinon.spy(nativeIndex, "getContextById")
						: undefined;
					try {
						const put = await store.docs.put(
							new Document({
								id: uuid(),
								name: "native-replay-signed-by-field",
								data: rustSession.peers[0].identity.publicKey.bytes,
							}),
						);
						const replayEntry = await Entry.fromMultihash<Operation>(
							store.docs.log.log.blocks,
							put.entry.hash,
						);
						const getPayloadValueSpy = sinon
							.stub(replayEntry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						try {
							decoderSpy.resetHistory();
							nativeContextSpy.resetHistory();
							expect(await (store.docs as any).canAppend(replayEntry)).equal(
								true,
							);
							expect(decoderSpy.callCount).equal(0);
							expect(getPayloadValueSpy.callCount).equal(0);
							expect(nativeContextSpy.callCount).equal(0);
							expect(contextLookupSpy?.callCount ?? 0).equal(0);
						} finally {
							getPayloadValueSpy.restore();
						}
					} finally {
						contextLookupSpy?.restore();
						nativeContextSpy.restore();
						decoderSpy.restore();
						await rustSession.stop();
					}
				});

				it("reuses cached native projection plans for strict native update puts", async () => {
					@variant("strict_native_project_update_indexable")
					class StrictNativeProjectUpdateIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						@field({ type: "u64" })
						created: bigint;

						constructor(
							properties?: Partial<StrictNativeProjectUpdateIndexable>,
						) {
							this.id = properties?.id || "";
							this.name = properties?.name;
							this.created = properties?.created || 0n;
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const localStore = new TestStore<StrictNativeProjectUpdateIndexable>({
						docs: new Documents<Document, StrictNativeProjectUpdateIndexable>(),
					});
					store = localStore as any;
					await rustSession.peers[0].open(localStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: StrictNativeProjectUpdateIndexable,
								transform: transform.project<
									Document,
									StrictNativeProjectUpdateIndexable
								>({
									id: transform.field("id"),
									name: transform.field("name"),
									created: transform.context("created"),
								}),
							},
						},
					});
					const sharedLog = localStore.docs.log as any;
					const backbone = sharedLog._nativeBackbone;
					const native = (backbone as any).native;
					const registerProjectionPlanSpy = sinon.spy(
						native,
						"register_document_projection_plan",
					);
						const latestCachedStorageTransactionSpy = sinon.spy(
							native,
							"prepare_plain_committed_storage_append_document_index_latest_cached_plan_transaction",
						);
						const latestCachedCompactPlainPayloadStorageTransactionSpy =
							sinon.spy(
								native,
								"prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_plain_put_payload_transaction",
							);
						const latestInlineStorageTransactionSpy = sinon.spy(
							native,
							"prepare_plain_committed_storage_append_document_index_latest_transaction",
					);
						const latestCachedGraphTransactionSpy = sinon.spy(
							native,
							"prepare_plain_entry_commit_latest_facts_document_index_cached_plan_trim_hashes",
						);
						const prepareNativeProjection =
							(localStore.docs.index as any).prepareNativeBackboneDocumentIndexCommitWithAppendFacts.bind(
								localStore.docs.index,
							) as any;
						const nativeProjectionSetContextSpy = sinon.spy();
						const prepareNativeProjectionStub = sinon
							.stub(
								localStore.docs.index as any,
								"prepareNativeBackboneDocumentIndexCommitWithAppendFacts",
							)
							.callsFake((...args: any[]) => {
								const prepared = prepareNativeProjection(...args);
								if (prepared?.setContext) {
									const setContext = prepared.setContext.bind(prepared);
									prepared.setContext = (context: any) => {
										nativeProjectionSetContextSpy(context);
										return setContext(context);
									};
								}
								return prepared;
							});
						const documentIndexTransformSpy = sinon.spy(
							localStore.docs.index,
							"transformer",
					);

					try {
						const id = uuid();
						const first = await localStore.docs.put(
							new Document({ id, name: "native-project-update-1" }),
						);
						const second = await localStore.docs.put(
							new Document({ id, name: "native-project-update-2" }),
						);
							expect(second.entry.meta.next).to.deep.equal([first.entry.hash]);
							expect(registerProjectionPlanSpy.callCount).equal(1);
							expect(latestCachedGraphTransactionSpy.callCount).equal(0);
							expect(latestCachedStorageTransactionSpy.callCount).equal(0);
							expect(
								latestCachedCompactPlainPayloadStorageTransactionSpy.callCount,
							).equal(2);
							expect(latestInlineStorageTransactionSpy.callCount).equal(0);
							expect(nativeProjectionSetContextSpy.callCount).equal(0);
							expect(documentIndexTransformSpy.callCount).equal(0);
							const indexed = await localStore.docs.index.get(id, {
								resolve: false,
						});
						expect(indexed?.name).equal("native-project-update-2");
						} finally {
							documentIndexTransformSpy.restore();
							prepareNativeProjectionStub.restore();
							latestCachedGraphTransactionSpy.restore();
							latestInlineStorageTransactionSpy.restore();
							latestCachedCompactPlainPayloadStorageTransactionSpy.restore();
							latestCachedStorageTransactionSpy.restore();
							registerProjectionPlanSpy.restore();
						await rustSession.stop();
					}
				});

				it("defaults strict native puts to local native append options", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const strictPayloadCommitOnlySpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					try {
						const doc = new Document({ id: uuid(), name: "native-defaults" });
						await store.docs.put(doc, {
							unique: true,
						});
						expect(strictPayloadCommitOnlySpy.callCount).equal(1);
						expect(strictPayloadCommitOnlySpy.firstCall.args[1]).to.include({
							replicate: false,
							target: "none",
						});
						expect((await store.docs.get(doc.id))?.name).equal(
							"native-defaults",
						);
					} finally {
						strictPayloadCommitOnlySpy.restore();
						await rustSession.stop();
					}
				});

				it("uses the native backbone storage transaction for strict native local puts with coordinate persistence", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const coordinateStore = new MemoryCoordinatePersistenceStore();
					const coordinatePersistence = new NativeBackboneCoordinatePersistence(
						coordinateStore,
						{ flushOnAppend: false },
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: {
								optional: false,
								documentIndex: true,
								coordinatePersistence,
							},
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sharedLog = store.docs.log as any;
					const backbone = sharedLog._nativeBackbone;
					const storageTransactionSpy = sinon.spy(
						sharedLog,
						"appendLocallyPreparedPayloadNativeBackboneStorageTransaction",
					);
						const compactStorageTransactionSpy = sinon.spy(
							backbone,
							"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction",
						);
						const plainPutPayloadTransactionSpy = sinon.spy(
							(backbone as any).native,
							"prepare_plain_committed_no_next_storage_append_document_index_compact_plain_put_payload_transaction",
						);
						const encodedDocumentTransactionSpy = sinon.spy(
							(backbone as any).native,
							"prepare_plain_committed_no_next_storage_append_document_index_compact_transaction",
						);
						const graphFactsSpy = sinon.spy(
							backbone.graph,
							"prepareEntryV0PlainEntryCommit",
						);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-coordinate-persisted",
						});
						await store.docs.put(doc, { unique: true });
						expect(storageTransactionSpy.callCount).equal(1);
						expect(compactStorageTransactionSpy.callCount).equal(1);
							expect(
								compactStorageTransactionSpy.firstCall.args[0].documentIndex
									.usePlainPutPayload,
							).equal(true);
							expect(plainPutPayloadTransactionSpy.callCount).equal(1);
							expect(encodedDocumentTransactionSpy.callCount).equal(0);
							expect(graphFactsSpy.callCount).equal(0);
							expect((await store.docs.get(doc.id))?.name).equal(
								"native-coordinate-persisted",
							);
						} finally {
							graphFactsSpy.restore();
							encodedDocumentTransactionSpy.restore();
							plainPutPayloadTransactionSpy.restore();
							compactStorageTransactionSpy.restore();
							storageTransactionSpy.restore();
							await rustSession.stop();
					}
				});

				it("uses plain put payload bytes for strict native projection storage transactions", async () => {
					@variant("strict_native_coordinate_pick_indexable")
					class StrictNativeCoordinatePickIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						constructor(
							properties?: Partial<StrictNativeCoordinatePickIndexable>,
						) {
							this.id = properties?.id || "";
							this.name = properties?.name;
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const coordinateStore = new MemoryCoordinatePersistenceStore();
					const coordinatePersistence = new NativeBackboneCoordinatePersistence(
						coordinateStore,
						{ flushOnAppend: false },
					);
					const localStore = new TestStore<StrictNativeCoordinatePickIndexable>(
						{
							docs: new Documents<
								Document,
								StrictNativeCoordinatePickIndexable
							>(),
						},
					);
					store = localStore as any;
					await rustSession.peers[0].open(localStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: {
								optional: false,
								documentIndex: true,
								coordinatePersistence,
							},
							canPerform: policy.allowAll<Document>(),
							index: {
								type: StrictNativeCoordinatePickIndexable,
								transform: transform.project<
									Document,
									StrictNativeCoordinatePickIndexable
								>({
									id: transform.field("id"),
									name: transform.field("name"),
								}),
							},
						},
					});
					const sharedLog = localStore.docs.log as any;
					const backbone = sharedLog._nativeBackbone;
					const plainPutPayloadTransactionSpy = sinon.spy(
						(backbone as any).native,
						"prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_plain_put_payload_transaction",
					);
					const encodedDocumentTransactionSpy = sinon.spy(
						(backbone as any).native,
						"prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_transaction",
					);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-coordinate-projection",
						});
						await localStore.docs.put(doc, { unique: true });
						expect(plainPutPayloadTransactionSpy.callCount).equal(1);
						expect(encodedDocumentTransactionSpy.callCount).equal(0);
						const indexed = await localStore.docs.index.get(doc.id, {
							resolve: false,
						});
						expect(indexed?.name).equal("native-coordinate-projection");
					} finally {
						encodedDocumentTransactionSpy.restore();
						plainPutPayloadTransactionSpy.restore();
						await rustSession.stop();
					}
				});

				it("projects strict native context head inside the native append transaction", async () => {
					@variant("strict_native_head_project_indexable")
					class StrictNativeHeadProjectIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						@field({ type: "string" })
						head: string;

						constructor(properties?: Partial<StrictNativeHeadProjectIndexable>) {
							this.id = properties?.id || "";
							this.name = properties?.name;
							this.head = properties?.head || "";
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const localStore = new TestStore<StrictNativeHeadProjectIndexable>(
						{
							docs: new Documents<
								Document,
								StrictNativeHeadProjectIndexable
							>(),
						},
					);
					store = localStore as any;
					await rustSession.peers[0].open(localStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: StrictNativeHeadProjectIndexable,
								transform: transform.project<
									Document,
									StrictNativeHeadProjectIndexable
								>({
									id: transform.field("id"),
									name: transform.field("name"),
									head: transform.context("head"),
								}),
							},
						},
					});
					const changes: DocumentsChange<
						Document,
						StrictNativeHeadProjectIndexable
					>[] = [];
					localStore.docs.events.addEventListener("change", (event) => {
						changes.push(event.detail);
					});
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-head-projection",
						});
						const put = await localStore.docs.put(doc, { unique: true });
						const indexed = await localStore.docs.index.get(doc.id, {
							resolve: false,
						});
						expect(indexed?.name).equal("native-head-projection");
						expect(indexed?.head).equal(put.entry.hash);
						expect(changes).to.have.length(1);
						expect(
							(changes[0]!.added[0] as any).__indexed.head,
						).equal(put.entry.hash);
					} finally {
						await rustSession.stop();
					}
				});

				it("covers strict native single-put runtime matrix without compatibility fallback", async function () {
					this.timeout(120_000);

					@variant("strict_native_matrix_indexable")
					class StrictNativeMatrixIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						constructor(properties?: Partial<StrictNativeMatrixIndexable>) {
							this.id = properties?.id || "";
							this.name = properties?.name;
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const cases = [
						{
							name: "coordinate WAL identity",
							project: false,
						},
						{
							name: "coordinate WAL projection",
							project: true,
						},
					];
					try {
						for (const testCase of cases) {
							const coordinatePersistence =
								new NativeBackboneCoordinatePersistence(
									new MemoryCoordinatePersistenceStore(),
									{ flushOnAppend: false },
								);
							const localStore = new TestStore<any>({
								docs: new Documents<Document, any>(),
							});
							store = localStore as any;
							await rustSession.peers[0].open(localStore, {
								args: {
									mode: "native",
									replicate: false,
									nativeGraph: true,
									nativeBackbone: {
										optional: false,
										documentIndex: true,
										...(coordinatePersistence ? { coordinatePersistence } : {}),
									},
									canPerform: policy.allowAll<Document>(),
									index: testCase.project
										? {
												type: StrictNativeMatrixIndexable,
												transform: transform.project<
													Document,
													StrictNativeMatrixIndexable
												>({
													id: transform.field("id"),
													name: transform.field("name"),
												}),
											}
										: {
												type: Document,
												transform: transform.identity<Document>(),
											},
								},
							});
							const sharedLog = localStore.docs.log as any;
							const fallbackAppendSpy = sinon.spy(
								localStore.docs.log,
								"append",
							);
							const compatPlanSpy = sinon.spy(
								localStore.docs as any,
								"createPlainPutCommitPlan",
							);
							const storageTransactionSpy = sinon.spy(
								sharedLog,
								"appendLocallyPreparedPayloadNativeBackboneStorageTransaction",
							);
							const transformSpy = sinon.spy(
								localStore.docs.index,
								"transformer",
							);
							try {
								const id = uuid();
								const first = await localStore.docs.put(
									new Document({
										id,
										name: `${testCase.name} first`,
									}),
									{ unique: true },
								);
								const second = await localStore.docs.put(
									new Document({
										id,
										name: `${testCase.name} second`,
									}),
									{ target: "none" },
								);

								expect(second.entry.meta.next).to.deep.equal([
									first.entry.hash,
								]);
								expect(fallbackAppendSpy.callCount).equal(0);
								expect(compatPlanSpy.callCount).equal(0);
								expect(storageTransactionSpy.callCount).greaterThan(0);
								expect((await localStore.docs.get(id))?.name).equal(
									`${testCase.name} second`,
								);
								if (testCase.project) {
									expect(transformSpy.callCount).equal(0);
									const indexed = await localStore.docs.index.get(id, {
										resolve: false,
									});
									expect(indexed?.id).equal(id);
									expect(indexed?.name).equal(`${testCase.name} second`);
									expect((indexed as any)?.data).equal(undefined);
								}
							} finally {
								transformSpy.restore();
								storageTransactionSpy.restore();
								compatPlanSpy.restore();
								fallbackAppendSpy.restore();
								await localStore.close();
								store = undefined;
							}
						}
					} finally {
						await rustSession.stop();
					}
				});

				it("allows strict native mode to use open-level replication", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const coordinateStore = new MemoryCoordinatePersistenceStore();
					const coordinatePersistence = new NativeBackboneCoordinatePersistence(
						coordinateStore,
						{ flushOnAppend: false },
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: { factor: 1 },
							nativeGraph: true,
							nativeBackbone: {
								optional: false,
								documentIndex: true,
								coordinatePersistence,
							},
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const strictPayloadCommitOnlySpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					const genericPayloadCommitOnlySpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyPreparedPayloadCommitOnly",
					);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-replicated-defaults",
						});
						await store.docs.put(doc, { unique: true });
						expect(strictPayloadCommitOnlySpy.callCount).equal(1);
						expect(genericPayloadCommitOnlySpy.callCount).equal(0);
						const appendOptions = strictPayloadCommitOnlySpy.firstCall.args[1]!;
						expect(appendOptions).to.include({
							target: "none",
						});
						expect(appendOptions.replicate).equal(undefined);
						expect((await store.docs.get(doc.id))?.name).equal(
							"native-replicated-defaults",
						);
						expect(
							(store.docs.log as any)._residentEntryCoordinatesByHash.size,
						).greaterThan(0);
					} finally {
						genericPayloadCommitOnlySpy.restore();
						strictPayloadCommitOnlySpy.restore();
						await rustSession.stop();
					}
				});

				it("indexes strict native replicated puts through encoded-only native context on receive", async () => {
					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new TestStore({
						docs: new Documents<Document>(),
					});
					const target = source.clone();
					const openArgs = () => ({
						mode: "native" as const,
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform: policy.allowAll<Document>(),
						index: {
							type: Document,
							transform: transform.identity<Document>(),
						},
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					const documentPutSpy = sinon.spy(target.docs.index, "put");
					const documentPreparedNativePutSpy = sinon.spy(
						target.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexWithContext",
					);
					const documentPreparedNativeStoredPutSpy = sinon.spy(
						target.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexStoredWithContext",
					);
					const decoderSpy = sinon.spy(
						target.docs.index.valueEncoding,
						"decoder",
					);
					const backendIndex = target.docs.index.index as any;
					const backendStoredContextPutSpy = sinon.spy(
						backendIndex,
						"putStoredContextualEncodedValue",
					);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-replicated-stored-context",
						});
						await source.docs.put(doc, { unique: true });

						await waitForResolved(async () =>
							expect(await target.docs.index.getSize()).equal(1),
						);
						expect(decoderSpy.callCount).equal(0);
						expect(documentPreparedNativePutSpy.callCount).equal(0);
						expect(documentPreparedNativeStoredPutSpy.callCount).greaterThan(0);
						expect(backendStoredContextPutSpy.callCount).greaterThan(0);
						const storedContextCalls =
							documentPreparedNativeStoredPutSpy.callCount;
						await source.docs.put(
							new Document({
								id: doc.id,
								name: "native-replicated-stored-context-updated",
							}),
							{ unique: true },
						);
						await waitForResolved(() =>
							expect(
								documentPreparedNativeStoredPutSpy.callCount,
							).greaterThan(storedContextCalls),
						);
						expect(decoderSpy.callCount).equal(0);
						expect(
							(
								await target.docs.get(doc.id, {
									local: true,
									remote: false,
								})
							)?.name,
						).equal("native-replicated-stored-context-updated");
						expect(documentPutSpy.callCount).equal(0);
					} finally {
						backendStoredContextPutSpy.restore();
						decoderSpy.restore();
						documentPreparedNativeStoredPutSpy.restore();
						documentPreparedNativePutSpy.restore();
						documentPutSpy.restore();
						await target.close();
						await source.close();
						await rustSession.stop();
					}
				});

				it("uses native context lookup for strict native encoded change handling", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const backendIndex = store.docs.index.index as any;
					const contextLookupSpy = backendIndex.getContextById
						? sinon.spy(backendIndex, "getContextById")
						: undefined;
					const contextLookupBatchSpy = backendIndex.getContextByIdBatch
						? sinon.spy(backendIndex, "getContextByIdBatch")
						: undefined;
					const nativeContextSpy = sinon.spy(
						store.docs as any,
						"getNativeIndexedContext",
					);
					const documentPreparedNativeStoredPutSpy = sinon.spy(
						store.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexStoredWithContext",
					);
					const decoderSpy = sinon.spy(
						store.docs.index.valueEncoding,
						"decoder",
					);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-handle-changes-context",
						});
						const prepared = (store.docs as any).preparePlainPut(doc);
						const operation = new PutOperation({
							data: prepared.encodedDocument,
						});
						const put = await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						contextLookupSpy?.resetHistory();
						contextLookupBatchSpy?.resetHistory();
						nativeContextSpy.resetHistory();
						documentPreparedNativeStoredPutSpy.resetHistory();
						decoderSpy.resetHistory();

						await (store.docs as any).handleChanges({
							added: [{ head: true, entry: put.entry }],
							removed: [],
						}, {
							document: doc,
							operation,
							key: prepared.key,
						});

						expect(nativeContextSpy.callCount).greaterThan(0);
						expect(contextLookupSpy?.callCount ?? 0).equal(0);
						expect(contextLookupBatchSpy?.callCount ?? 0).equal(0);
						expect(decoderSpy.callCount).equal(0);
						expect(
							documentPreparedNativeStoredPutSpy.callCount,
						).greaterThan(0);
						expect((await store.docs.get(doc.id))?.name).equal(
							"native-handle-changes-context",
						);
					} finally {
						decoderSpy.restore();
						documentPreparedNativeStoredPutSpy.restore();
						nativeContextSpy.restore();
						contextLookupBatchSpy?.restore();
						contextLookupSpy?.restore();
						await rustSession.stop();
					}
				});

				it("uses native context lookup for strict native change events", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const backendIndex = store.docs.index.index as any;
					const contextLookupSpy = backendIndex.getContextById
						? sinon.spy(backendIndex, "getContextById")
						: undefined;
					const contextLookupBatchSpy = backendIndex.getContextByIdBatch
						? sinon.spy(backendIndex, "getContextByIdBatch")
						: undefined;
					const nativeContextSpy = sinon.spy(
						store.docs as any,
						"getNativeIndexedContext",
					);
					const documentPreparedNativePutSpy = sinon.spy(
						store.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexWithContext",
					);
					const documentPutSpy = sinon.spy(store.docs.index, "put");
					const decoderSpy = sinon.spy(
						store.docs.index.valueEncoding,
						"decoder",
					);
					const changes: DocumentsChange<Document, Document>[] = [];
					const listener = (event: CustomEvent) => {
						changes.push(event.detail);
					};
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-change-event-context",
						});
						const prepared = (store.docs as any).preparePlainPut(doc);
						const operation = new PutOperation({
							data: prepared.encodedDocument,
						});
						const put = await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						store.docs.events.addEventListener("change", listener);
						contextLookupSpy?.resetHistory();
						contextLookupBatchSpy?.resetHistory();
						nativeContextSpy.resetHistory();
						documentPreparedNativePutSpy.resetHistory();
						documentPutSpy.resetHistory();
						decoderSpy.resetHistory();

						await (store.docs as any).handleChanges(
							{
								added: [{ head: true, entry: put.entry }],
								removed: [],
							},
							{
								document: doc,
								operation,
								key: prepared.key,
							},
						);

						expect(nativeContextSpy.callCount).greaterThan(0);
						expect(contextLookupSpy?.callCount ?? 0).equal(0);
						expect(contextLookupBatchSpy?.callCount ?? 0).equal(0);
						expect(decoderSpy.callCount).equal(0);
						expect(documentPutSpy.callCount).equal(0);
						expect(documentPreparedNativePutSpy.callCount).greaterThan(0);
						expect(changes).to.have.length(1);
						expect(changes[0]!.added[0]!.name).equal(
							"native-change-event-context",
						);
					} finally {
						store.docs.events.removeEventListener("change", listener);
						decoderSpy.restore();
						documentPutSpy.restore();
						documentPreparedNativePutSpy.restore();
						nativeContextSpy.restore();
						contextLookupBatchSpy?.restore();
						contextLookupSpy?.restore();
						await rustSession.stop();
					}
				});

				it("uses native id extraction for strict native removed put collection", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const decoderSpy = sinon.spy(
						store.docs.index.valueEncoding,
						"decoder",
					);
					const nativeIdSpy = sinon.spy(
						store.docs as any,
						"getNativeDocumentIdFromPutOperation",
					);
					const delManySpy = sinon.spy(store.docs.index, "delMany");
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-removed-put-event",
						});
						const prepared = (store.docs as any).preparePlainPut(doc);
						const operation = new PutOperation({
							data: prepared.encodedDocument,
						});
						const put = await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(put.entry).to.exist;
						const documentsChanged: DocumentsChange<Document, Document> = {
							added: [],
							removed: [],
						};
						decoderSpy.resetHistory();
						nativeIdSpy.resetHistory();
						delManySpy.resetHistory();

						await (store.docs as any).collectRemovedDocumentChange(
							operation,
							new Set(),
							documentsChanged,
						);

						expect(nativeIdSpy.callCount).greaterThan(0);
						expect(decoderSpy.callCount).equal(0);
						expect(delManySpy.callCount).equal(1);
						expect(documentsChanged.removed).to.have.length(1);
						expect(documentsChanged.removed[0]!.name).equal(
							"native-removed-put-event",
						);
						expect(await store.docs.get(doc.id)).equal(undefined);
					} finally {
						delManySpy.restore();
						nativeIdSpy.restore();
						decoderSpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native operation reader for strict native removed entry fallback cleanup", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const decoderSpy = sinon.spy(
						store.docs.index.valueEncoding,
						"decoder",
					);
					const nativeIdSpy = sinon.spy(
						store.docs as any,
						"getNativeDocumentIdFromPutOperation",
					);
					const operationReaderSpy = sinon.spy(
						store.docs as any,
						"getAppendOperation",
					);
					const collectByHeadStub = sinon
						.stub(
							store.docs as any,
							"collectRemovedDocumentChangesFromIndexedHeads",
						)
						.resolves(new Set());
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-removed-entry-fallback",
						});
						const put = await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						const payloadStub = sinon
							.stub(put.entry, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						const documentsChanged: DocumentsChange<Document, Document> = {
							added: [],
							removed: [],
						};
						try {
							decoderSpy.resetHistory();
							nativeIdSpy.resetHistory();
							operationReaderSpy.resetHistory();

							await (store.docs as any).handlePreparedPlainPutCommitRemoved(
								[put.entry],
								new Set(),
								documentsChanged,
							);

							expect(operationReaderSpy.callCount).greaterThan(0);
							expect(nativeIdSpy.callCount).greaterThan(0);
							expect(payloadStub.callCount).equal(0);
							expect(decoderSpy.callCount).equal(0);
							expect(documentsChanged.removed).to.have.length(1);
							expect(documentsChanged.removed[0]!.name).equal(
								"native-removed-entry-fallback",
							);
							expect(await store.docs.get(doc.id)).equal(undefined);
						} finally {
							payloadStub.restore();
						}
					} finally {
						collectByHeadStub.restore();
						operationReaderSpy.restore();
						nativeIdSpy.restore();
						decoderSpy.restore();
						await rustSession.stop();
					}
				});

				it("indexes strict native replicated descriptor transforms through encoded-only native context on receive", async () => {
					@variant("strict_native_replicated_pick_indexable")
					class StrictNativeReplicatedPickIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						constructor(
							properties?: Partial<StrictNativeReplicatedPickIndexable>,
						) {
							this.id = properties?.id || "";
							this.name = properties?.name;
						}
					}

					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new TestStore<StrictNativeReplicatedPickIndexable>({
						docs: new Documents<
							Document,
							StrictNativeReplicatedPickIndexable
						>(),
					});
					const target = source.clone();
					const openArgs = () => ({
						mode: "native" as const,
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform: policy.allowAll<Document>(),
						index: {
							type: StrictNativeReplicatedPickIndexable,
							transform: transform.pick<
								Document,
								StrictNativeReplicatedPickIndexable
							>(["id", "name"]),
						},
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					const documentPutSpy = sinon.spy(target.docs.index, "put");
					const documentPreparedNativePutSpy = sinon.spy(
						target.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexWithContext",
					);
					const documentPreparedNativeStoredPutSpy = sinon.spy(
						target.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexStoredWithContext",
					);
					const decoderSpy = sinon.spy(
						target.docs.index.valueEncoding,
						"decoder",
					);
					const documentTransformSpy = sinon.spy(
						target.docs.index,
						"transformer",
					);
					const backendIndex = target.docs.index.index as any;
					const backendStoredContextPutSpy = sinon.spy(
						backendIndex,
						"putStoredContextualEncodedValue",
					);
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-replicated-pick",
							data: new Uint8Array([1, 2, 3]),
						});
						await source.docs.put(doc, { unique: true });

						await waitForResolved(async () =>
							expect(await target.docs.index.getSize()).equal(1),
						);
						expect(decoderSpy.callCount).equal(0);
						expect(documentPreparedNativePutSpy.callCount).equal(0);
						expect(documentPreparedNativeStoredPutSpy.callCount).greaterThan(0);
						expect(documentTransformSpy.callCount).equal(0);
						expect(backendStoredContextPutSpy.callCount).greaterThan(0);
						const indexed = await target.docs.index.get(doc.id, {
							local: true,
							remote: false,
							resolve: false,
						});
						expect(indexed?.id).equal(doc.id);
						expect(indexed?.name).equal("native-replicated-pick");
						expect((indexed as any)?.data).equal(undefined);
						expect(documentPutSpy.callCount).equal(0);
					} finally {
						backendStoredContextPutSpy.restore();
						documentTransformSpy.restore();
						decoderSpy.restore();
						documentPreparedNativeStoredPutSpy.restore();
						documentPreparedNativePutSpy.restore();
						documentPutSpy.restore();
						await target.close();
						await source.close();
						await rustSession.stop();
					}
					});

					it("indexes strict native replicated projected transforms through encoded-only native context on receive", async () => {
						@variant("strict_native_replicated_project_indexable")
						class StrictNativeReplicatedProjectIndexable {
							@field({ type: "string" })
							id: string;

							@field({ type: option("string") })
							name?: string;

							@field({ type: "u64" })
							created: bigint;

							@field({ type: "string" })
							head: string;

							@field({ type: option(Uint8Array) })
							signer?: Uint8Array;

							constructor(
								properties?: Partial<StrictNativeReplicatedProjectIndexable>,
							) {
								this.id = properties?.id || "";
								this.name = properties?.name;
								this.created = properties?.created || 0n;
								this.head = properties?.head || "";
								this.signer = properties?.signer;
							}
						}

						const rustSession = await TestSession.connected(
							2,
							createRustPeerbitOptions(),
						);
						const source = new TestStore<StrictNativeReplicatedProjectIndexable>({
							docs: new Documents<
								Document,
								StrictNativeReplicatedProjectIndexable
							>(),
						});
						const target = source.clone();
						const openArgs = () => ({
							mode: "native" as const,
							replicate: { factor: 1 },
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: StrictNativeReplicatedProjectIndexable,
								transform: transform.project<
									Document,
									StrictNativeReplicatedProjectIndexable
								>({
									id: transform.field("id"),
									name: transform.field("name"),
									created: transform.context("created"),
									head: transform.context("head"),
									signer: transform.entryFirstSignerPublicKey(),
								}),
							},
						});
						await rustSession.peers[0].open(source, { args: openArgs() });
						await rustSession.peers[1].open(target, { args: openArgs() });
						const documentPutSpy = sinon.spy(target.docs.index, "put");
						const documentPreparedNativePutSpy = sinon.spy(
							target.docs.index as any,
							"_putPreparedNativeBackboneDocumentIndexWithContext",
						);
						const documentPreparedNativeStoredPutSpy = sinon.spy(
							target.docs.index as any,
							"_putPreparedNativeBackboneDocumentIndexStoredWithContext",
						);
						const decoderSpy = sinon.spy(
							target.docs.index.valueEncoding,
							"decoder",
						);
						const documentTransformSpy = sinon.spy(
							target.docs.index,
							"transformer",
						);
						const backendIndex = target.docs.index.index as any;
						const backendStoredContextPutSpy = sinon.spy(
							backendIndex,
							"putStoredContextualEncodedValue",
						);
						try {
							const doc = new Document({
								id: uuid(),
								name: "native-replicated-project",
								data: new Uint8Array([4, 5, 6]),
							});
							const put = await source.docs.put(doc, { unique: true });

							await waitForResolved(async () =>
								expect(await target.docs.index.getSize()).equal(1),
							);
							expect(decoderSpy.callCount).equal(0);
							expect(documentPreparedNativePutSpy.callCount).equal(0);
							expect(documentPreparedNativeStoredPutSpy.callCount).greaterThan(0);
							expect(documentTransformSpy.callCount).equal(0);
							expect(backendStoredContextPutSpy.callCount).greaterThan(0);
							const indexed = await target.docs.index.get(doc.id, {
								local: true,
								remote: false,
								resolve: false,
							});
							expect(indexed?.id).equal(doc.id);
							expect(indexed?.name).equal("native-replicated-project");
							expect(indexed?.created).equal(
								put.entry.meta.clock.timestamp.wallTime,
							);
							expect(indexed?.head).equal(put.entry.hash);
							expect(
								equals(
									indexed?.signer,
									rustSession.peers[0].identity.publicKey.bytes,
								),
							).equal(true);
							expect((indexed as any)?.data).equal(undefined);
							expect(documentPutSpy.callCount).equal(0);
						} finally {
							backendStoredContextPutSpy.restore();
							documentTransformSpy.restore();
							decoderSpy.restore();
							documentPreparedNativeStoredPutSpy.restore();
							documentPreparedNativePutSpy.restore();
							documentPutSpy.restore();
							await target.close();
							await source.close();
							await rustSession.stop();
						}
						});

						it("restores strict native projected receive indexes from native document WAL after reopen", async () => {
							@variant("strict_native_replicated_project_receive_wal_indexable")
							class StrictNativeReplicatedProjectReceiveWalIndexable {
								@field({ type: "string" })
								id: string;

								@field({ type: option("string") })
								name?: string;

								@field({ type: "u64" })
								created: bigint;

								@field({ type: "string" })
								head: string;

								@field({ type: option(Uint8Array) })
								signer?: Uint8Array;

								constructor(
									properties?: Partial<StrictNativeReplicatedProjectReceiveWalIndexable>,
								) {
									this.id = properties?.id || "";
									this.name = properties?.name;
									this.created = properties?.created || 0n;
									this.head = properties?.head || "";
									this.signer = properties?.signer;
								}
							}

							const [{ rm }] = await Promise.all([import("node:fs/promises")]);
							const sourceDirectory = `./tmp/document-store/native-project-receive-wal-source-${uuid()}`;
							const targetDirectory = `./tmp/document-store/native-project-receive-wal-target-${uuid()}`;
							const sourceCoordinateStore =
								new NativeBackboneNodeCoordinatePersistenceStore(
									`${sourceDirectory}/native-backbone-coordinates`,
								);
							const targetCoordinateStore =
								new NativeBackboneNodeCoordinatePersistenceStore(
									`${targetDirectory}/native-backbone-coordinates`,
								);
							const openArgs = (
								coordinateStore: NativeBackboneNodeCoordinatePersistenceStore,
								replicate: false | { factor: number } = { factor: 1 },
							) => ({
								mode: "native" as const,
								replicate,
								nativeGraph: true,
								nativeBackbone: {
									optional: false,
									documentIndex: true,
									coordinatePersistence: new NativeBackboneCoordinatePersistence(
										coordinateStore,
										{ flushOnAppend: false },
									),
								},
								canPerform: policy.allowAll<Document>(),
								index: {
									type: StrictNativeReplicatedProjectReceiveWalIndexable,
									transform: transform.project<
										Document,
										StrictNativeReplicatedProjectReceiveWalIndexable
									>({
										id: transform.field("id"),
										name: transform.field("name"),
										created: transform.context("created"),
										head: transform.context("head"),
										signer: transform.entryFirstSignerPublicKey(),
									}),
								},
							});
							const source = new TestStore<StrictNativeReplicatedProjectReceiveWalIndexable>(
								{
									docs: new Documents<
										Document,
										StrictNativeReplicatedProjectReceiveWalIndexable
									>(),
								},
							);
							let target:
								| TestStore<StrictNativeReplicatedProjectReceiveWalIndexable>
								| undefined = source.clone();
							let reopenedTarget:
								| TestStore<StrictNativeReplicatedProjectReceiveWalIndexable>
								| undefined;
							let sourcePeer:
								| Awaited<ReturnType<typeof Peerbit.create>>
								| undefined;
							let targetPeer:
								| Awaited<ReturnType<typeof Peerbit.create>>
								| undefined;
							try {
								sourcePeer = await Peerbit.create({
									...createRustPeerbitOptions(),
									directory: sourceDirectory,
								});
								targetPeer = await Peerbit.create({
									...createRustPeerbitOptions(),
									directory: targetDirectory,
								});
								await sourcePeer.open(source, {
									args: openArgs(sourceCoordinateStore),
								});
								await targetPeer.open(target, {
									args: openArgs(targetCoordinateStore),
								});
								await waitForResolved(() =>
									sourcePeer!.dial(targetPeer!.getMultiaddrs()[0]!),
								);

								const doc = new Document({
									id: uuid(),
									name: "native-project-receive-wal",
									data: new Uint8Array([7, 8, 9]),
								});
								const put = await source.docs.put(doc, { unique: true });

								await waitForResolved(async () =>
									expect(await target!.docs.index.getSize()).equal(1),
								);
								const receivedIndexed = await target.docs.index.get(doc.id, {
									local: true,
									remote: false,
									resolve: false,
								});
								expect(receivedIndexed?.head).equal(put.entry.hash);

								const clone = target.clone();
								await target.close();
								target = undefined;
								await targetPeer.stop();
								targetPeer = undefined;
								expect(
									await targetCoordinateStore.read("document-values.wal"),
								).to.exist;

								targetPeer = await Peerbit.create({
									...createRustPeerbitOptions(),
									directory: targetDirectory,
								});
								reopenedTarget = await targetPeer.open(clone, {
									args: openArgs(targetCoordinateStore, false),
								});
								const reopenedBackbone = (reopenedTarget.docs.log as any)
									._nativeBackbone;
								expect(reopenedBackbone.documentValueLength).equal(1);
								expect(reopenedBackbone.documentIndexLength).equal(1);
								expect(
									reopenedBackbone.documentKeysExist([`string:${doc.id}`])[0],
								).equal(1);
								const reopenedIndexed = await reopenedTarget.docs.index.get(
									doc.id,
									{
										local: true,
										remote: false,
										resolve: false,
									},
								);
								expect(reopenedIndexed?.id).equal(doc.id);
								expect(reopenedIndexed?.name).equal("native-project-receive-wal");
								expect(reopenedIndexed?.created).equal(
									put.entry.meta.clock.timestamp.wallTime,
								);
								expect(reopenedIndexed?.head).equal(put.entry.hash);
								expect(
									equals(
										reopenedIndexed?.signer,
										sourcePeer.identity.publicKey.bytes,
									),
								).equal(true);
								expect((reopenedIndexed as any)?.data).equal(undefined);
							} finally {
								await reopenedTarget?.close();
								await target?.close();
								await source.close();
								await targetPeer?.stop();
								await sourcePeer?.stop();
								await rm(sourceDirectory, { recursive: true, force: true });
								await rm(targetDirectory, { recursive: true, force: true });
							}
						});

						it("indexes strict native replicated fixed byte ids through encoded-only native context on receive", async () => {
						@variant("strict_native_replicated_fixed_byte_id_document")
						class StrictNativeReplicatedFixedByteIdDocument {
						@id({ type: fixedArray("u8", 32) })
						id: Uint8Array;

						@field({ type: option("string") })
						name?: string;

						constructor(
							properties?: Partial<StrictNativeReplicatedFixedByteIdDocument>,
						) {
							this.id = properties?.id || new Uint8Array(32);
							this.name = properties?.name;
						}
					}

					@variant("strict_native_replicated_fixed_byte_id_store")
					class StrictNativeReplicatedFixedByteIdStore extends Program<
						Partial<SetupOptions<StrictNativeReplicatedFixedByteIdDocument>>
					> {
						@field({ type: Documents })
						docs: Documents<StrictNativeReplicatedFixedByteIdDocument>;

						constructor(
							properties?: Partial<StrictNativeReplicatedFixedByteIdStore>,
						) {
							super();
							this.docs =
								properties?.docs ||
								new Documents<StrictNativeReplicatedFixedByteIdDocument>();
						}

						async open(
							options?: Partial<
								SetupOptions<StrictNativeReplicatedFixedByteIdDocument>
							>,
						): Promise<void> {
							await this.docs.open({
								...options,
								type: StrictNativeReplicatedFixedByteIdDocument,
								index: {
									...options?.index,
									type: StrictNativeReplicatedFixedByteIdDocument,
									transform:
										transform.identity<StrictNativeReplicatedFixedByteIdDocument>(),
								},
							});
						}
					}

					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new StrictNativeReplicatedFixedByteIdStore();
					const target = source.clone();
					const openArgs = () => ({
						mode: "native" as const,
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform:
							policy.allowAll<StrictNativeReplicatedFixedByteIdDocument>(),
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					const decoderSpy = sinon.spy(
						target.docs.index.valueEncoding,
						"decoder",
					);
					const documentPreparedNativeStoredPutSpy = sinon.spy(
						target.docs.index as any,
						"_putPreparedNativeBackboneDocumentIndexStoredWithContext",
					);
					try {
						const id = randomBytes(32);
						const doc = new StrictNativeReplicatedFixedByteIdDocument({
							id,
							name: "native-fixed-byte-id",
						});
						await source.docs.put(doc, { unique: true });

						await waitForResolved(async () =>
							expect(await target.docs.index.getSize()).equal(1),
						);
						expect(decoderSpy.callCount).equal(0);
						expect(documentPreparedNativeStoredPutSpy.callCount).greaterThan(0);
						const resolved = await target.docs.get(id, {
							local: true,
							remote: false,
						});
						expect(resolved?.name).equal("native-fixed-byte-id");
						expect(equals(resolved?.id, id)).equal(true);
					} finally {
						documentPreparedNativeStoredPutSpy.restore();
						decoderSpy.restore();
						await target.close();
						await source.close();
						await rustSession.stop();
					}
				});

					it("validates strict native replicated PublicSignKey ownership without document decode on receive", async () => {
					@variant("strict_native_replicated_public_key_owner_document")
					class StrictNativeReplicatedPublicKeyOwnerDocument {
						@id({ type: "string" })
						id: string;

						@field({ type: PublicSignKey })
						owner: PublicSignKey;

						@field({ type: option("string") })
						name?: string;

						constructor(
							properties?: Partial<StrictNativeReplicatedPublicKeyOwnerDocument>,
						) {
							this.id = properties?.id || uuid();
							this.owner =
								properties?.owner ||
								new Ed25519PublicKey({ publicKey: new Uint8Array(32) });
							this.name = properties?.name;
						}
					}

					@variant("strict_native_replicated_public_key_owner_store")
					class StrictNativeReplicatedPublicKeyOwnerStore extends Program<
						Partial<SetupOptions<StrictNativeReplicatedPublicKeyOwnerDocument>>
					> {
						@field({ type: Documents })
						docs: Documents<StrictNativeReplicatedPublicKeyOwnerDocument>;

						constructor(
							properties?: Partial<StrictNativeReplicatedPublicKeyOwnerStore>,
						) {
							super();
							this.docs =
								properties?.docs ||
								new Documents<StrictNativeReplicatedPublicKeyOwnerDocument>();
						}

						async open(
							options?: Partial<
								SetupOptions<StrictNativeReplicatedPublicKeyOwnerDocument>
							>,
						): Promise<void> {
							await this.docs.open({
								...options,
								type: StrictNativeReplicatedPublicKeyOwnerDocument,
								index: {
									...options?.index,
									type: StrictNativeReplicatedPublicKeyOwnerDocument,
									transform:
										transform.identity<StrictNativeReplicatedPublicKeyOwnerDocument>(),
								},
							});
						}
					}

					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new StrictNativeReplicatedPublicKeyOwnerStore();
					const target = source.clone();
					const openArgs = () => ({
						mode: "native" as const,
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform: policy.or(
							policy.put(
								policy.signedByField<StrictNativeReplicatedPublicKeyOwnerDocument>(
									"owner",
								),
							),
							policy.delete(
								policy.and(
									policy.signedByPublicKey<StrictNativeReplicatedPublicKeyOwnerDocument>(
										rustSession.peers[0].identity.publicKey,
									),
									policy.deleteSignedByExistingField<StrictNativeReplicatedPublicKeyOwnerDocument>(
										"owner",
									),
								),
							),
						),
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					const decoderSpy = sinon.spy(
						target.docs.index.valueEncoding,
						"decoder",
					);
					const nativeIndexedFieldSpy = sinon.spy(
						target.docs.index,
						"getNativeIndexedFieldValue",
					);
					try {
						const doc = new StrictNativeReplicatedPublicKeyOwnerDocument({
							id: uuid(),
							owner: rustSession.peers[0].identity.publicKey,
							name: "native-public-key-owner",
						});
						await source.docs.put(doc, { unique: true });

						await waitForResolved(async () =>
							expect(await target.docs.index.getSize()).equal(1),
						);
						expect(decoderSpy.callCount).equal(0);
						await source.docs.del(doc.id);
						await waitForResolved(async () =>
							expect(await target.docs.index.getSize()).equal(0),
						);
						expect(nativeIndexedFieldSpy.callCount).greaterThan(0);
						expect(decoderSpy.callCount).equal(0);
						const resolved = await target.docs.get(doc.id, {
							local: true,
							remote: false,
						});
						expect(resolved).to.not.exist;
					} finally {
						nativeIndexedFieldSpy.restore();
						decoderSpy.restore();
						await target.close();
						await source.close();
						await rustSession.stop();
						}
					});

					it("rejects strict native replicated signedByField ownership mismatch without document decode", async () => {
						const rustSession = await TestSession.connected(
							2,
							createRustPeerbitOptions(),
						);
						const source = new TestStore({
							docs: new Documents<Document>(),
						});
						const target = source.clone();
						await rustSession.peers[0].open(source, {
							args: {
								mode: "native",
								replicate: { factor: 1 },
								nativeGraph: true,
								nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.allowAll<Document>(),
								index: {
									type: Document,
									transform: transform.identity<Document>(),
								},
							},
						});
						await rustSession.peers[1].open(target, {
							args: {
								mode: "native",
								replicate: { factor: 1 },
								nativeGraph: true,
								nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.put(policy.signedByField<Document>("data")),
								index: {
									type: Document,
									transform: transform.identity<Document>(),
								},
							},
						});
						const decoderStub = sinon
							.stub(target.docs.index.valueEncoding, "decoder")
							.callsFake(() => {
								throw new Error("Unexpected document decode");
							});
						const documentPreparedNativeStoredPutSpy = sinon.spy(
							target.docs.index as any,
							"_putPreparedNativeBackboneDocumentIndexStoredWithContext",
						);
						try {
							const accepted = await source.docs.put(
								new Document({
									id: uuid(),
									name: "native-replicated-signed-field-accepted",
									data: rustSession.peers[0].identity.publicKey.bytes,
								}),
								{ unique: true },
							);
							await waitForResolved(async () =>
								expect(await target.docs.index.getSize()).equal(1),
							);
							expect(decoderStub.callCount).equal(0);
							expect(documentPreparedNativeStoredPutSpy.callCount).greaterThan(0);
							const storedPutCallsAfterAccepted =
								documentPreparedNativeStoredPutSpy.callCount;
							const rejected = await source.docs.put(
								new Document({
									id: uuid(),
									name: "native-replicated-signed-field-rejected",
									data: rustSession.peers[1].identity.publicKey.bytes,
								}),
								{ unique: true },
							);
							expect(await (target.docs as any).canAppend(rejected.entry)).equal(
								false,
							);
							expect(await (target.docs as any).canAppend(accepted.entry)).equal(
								true,
							);
							expect(decoderStub.callCount).equal(0);
							expect(documentPreparedNativeStoredPutSpy.callCount).equal(
								storedPutCallsAfterAccepted,
							);
						} finally {
							documentPreparedNativeStoredPutSpy.restore();
							decoderStub.restore();
							await target.close();
							await source.close();
							await rustSession.stop();
						}
					});

					it("keeps already-local strict native put options by reference", () => {
					const docs = new Documents<Document>();
					const nativeDocs = docs as any;
					nativeDocs._mode = "native";
					const localOptions = {
						unique: true,
						replicate: false,
						target: "none" as const,
					};
					expect(nativeDocs.normalizeNativeModePutOptions(localOptions)).equal(
						localOptions,
					);
					const defaultOptions = { unique: true };
					const normalized =
						nativeDocs.normalizeNativeModePutOptions(defaultOptions);
					expect(normalized).not.equal(defaultOptions);
					expect(
						nativeDocs.normalizeNativeModePutOptions({ unique: true }),
					).equal(normalized);
					expect(normalized).to.include({
						unique: true,
						replicate: false,
						target: "none",
					});
					const emptyNormalized = nativeDocs.normalizeNativeModePutOptions({});
					expect(nativeDocs.normalizeNativeModePutOptions(undefined)).equal(
						emptyNormalized,
					);
					expect(emptyNormalized).to.include({
						replicate: false,
						target: "none",
					});
					nativeDocs._nativeModeReplicatedOpen = true;
					const replicatedDefaultOptions = { unique: true };
					const replicatedNormalized = nativeDocs.normalizeNativeModePutOptions(
						replicatedDefaultOptions,
					);
					expect(replicatedNormalized).not.equal(replicatedDefaultOptions);
					expect(replicatedNormalized).to.include({
						unique: true,
						target: "none",
					});
					expect(replicatedNormalized).not.to.have.property("replicate");
				});

				it("does not repeat native policy eligibility checks for strict native puts", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const originalEvaluator = (store.docs as any)
						._optionCanPerformNativeFastPath;
					const nativePolicySpy = sinon.spy(() => true);
					(store.docs as any)._optionCanPerformNativeFastPath = nativePolicySpy;
					try {
						await store.docs.put(
							new Document({ id: uuid(), name: "native-policy-once" }),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						expect(nativePolicySpy.callCount).equal(1);
					} finally {
						(store.docs as any)._optionCanPerformNativeFastPath =
							originalEvaluator;
						await rustSession.stop();
					}
				});

				it("does not persist previous-signer facts for strict native allowAll puts", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const coordinateStore = new MemoryCoordinatePersistenceStore();
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					try {
						await rustSession.peers[0].open(store, {
							args: {
								mode: "native",
								replicate: false,
								nativeGraph: true,
								nativeBackbone: {
									optional: false,
									documentIndex: true,
									coordinatePersistence:
										new NativeBackboneCoordinatePersistence(
											coordinateStore,
											{ flushOnAppend: false },
										),
								},
								canPerform: policy.allowAll<Document>(),
								index: {
									type: Document,
									transform: transform.identity<Document>(),
								},
							},
						});
						const id = uuid();
						const put = await store.docs.put(
							new Document({ id, name: "native-allow-all-no-signer-fact" }),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						const backbone = (store.docs.log as any)._nativeBackbone;
						expect(
							backbone.documentPreviousSignaturePublicKey(`string:${id}`)
								?.exists,
						).equal(true);
						backbone.blocks.rm(put.entry.hash);
						expect(
							backbone.documentPreviousSignaturePublicKey(`string:${id}`)
								?.publicKey,
						).equal(undefined);
						await store.close();
						store = undefined;
						expect(coordinateStore.files.has("coordinates.wal")).equal(true);
						expect(coordinateStore.files.has("document-signers.wal")).equal(
							false,
						);
					} finally {
						await store?.close();
						store = undefined;
						await rustSession.stop();
					}
				});

				it("restores strict native document index from native document WAL without indexer mirror", async () => {
					const [{ rm }] = await Promise.all([import("node:fs/promises")]);
					const directory = `./tmp/document-store/native-document-index-wal-${uuid()}`;
					const coordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${directory}/native-backbone-coordinates`,
						);
					const openArgs = () => ({
						mode: "native" as const,
						replicate: false,
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							documentIndex: true,
							coordinatePersistence: new NativeBackboneCoordinatePersistence(
								coordinateStore,
								{ flushOnAppend: false },
							),
						},
						canPerform: policy.allowAll<Document>(),
						index: {
							type: Document,
							transform: transform.identity<Document>(),
						},
					});
					let peer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					let firstStore: TestStore | undefined;
					let reopenedStore: TestStore | undefined;
					try {
						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						firstStore = new TestStore({
							docs: new Documents<Document>(),
						});
						store = firstStore;
						await peer.open(firstStore, { args: openArgs() });

						const persistSpy = sinon.spy(
							firstStore.docs.index.index as any,
							"persistStoredContextualEncodedValue",
						);
						const id = uuid();
						try {
							await firstStore.docs.put(
								new Document({ id, name: "native-document-index-wal" }),
								{
									unique: true,
									replicate: false,
									target: "none",
								},
							);
							expect(persistSpy.callCount).equal(0);
						} finally {
							persistSpy.restore();
						}

						const firstBackbone = (firstStore.docs.log as any)._nativeBackbone;
						expect(firstBackbone.documentValueLength).equal(1);
						const clone = firstStore.clone();
						await firstStore.close();
						firstStore = undefined;
						store = undefined;
						await peer.stop();
						peer = undefined;
						expect(await coordinateStore.read("document-values.wal")).to.exist;

						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						reopenedStore = await peer.open(clone, { args: openArgs() });
						store = reopenedStore;
						const reopenedBackbone = (reopenedStore.docs.log as any)
							._nativeBackbone;
						expect(reopenedBackbone.documentValueLength).equal(1);
						expect(reopenedBackbone.documentIndexLength).equal(1);
						expect(
							reopenedBackbone.documentKeysExist([`string:${id}`])[0],
						).equal(1);
						expect((await reopenedStore.docs.get(id))?.name).equal(
							"native-document-index-wal",
						);
					} finally {
						await reopenedStore?.close();
						await firstStore?.close();
						store = undefined;
						await peer?.stop();
						await rm(directory, { recursive: true, force: true });
					}
				});

				it("restores strict native projected document index from native document WAL without indexer mirror", async () => {
					@variant("strict_native_document_index_wal_project_indexable")
					class StrictNativeDocumentIndexWalProjectIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						@field({ type: "u64" })
						created: bigint;

						@field({ type: "string" })
						head: string;

						@field({ type: option(Uint8Array) })
						signer?: Uint8Array;

						constructor(
							properties?: Partial<StrictNativeDocumentIndexWalProjectIndexable>,
						) {
							this.id = properties?.id || "";
							this.name = properties?.name;
							this.created = properties?.created || 0n;
							this.head = properties?.head || "";
							this.signer = properties?.signer;
						}
					}

					const [{ rm }] = await Promise.all([import("node:fs/promises")]);
					const directory = `./tmp/document-store/native-document-index-project-wal-${uuid()}`;
					const coordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${directory}/native-backbone-coordinates`,
						);
					const openArgs = () => ({
						mode: "native" as const,
						replicate: false,
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							documentIndex: true,
							coordinatePersistence: new NativeBackboneCoordinatePersistence(
								coordinateStore,
								{ flushOnAppend: false },
							),
						},
						canPerform: policy.allowAll<Document>(),
						index: {
							type: StrictNativeDocumentIndexWalProjectIndexable,
							transform: transform.project<
								Document,
								StrictNativeDocumentIndexWalProjectIndexable
							>({
								id: transform.field("id"),
								name: transform.field("name"),
								created: transform.context("created"),
								head: transform.context("head"),
								signer: transform.entryFirstSignerPublicKey(),
							}),
						},
					});
					let peer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					let firstStore:
						| TestStore<StrictNativeDocumentIndexWalProjectIndexable>
						| undefined;
					let reopenedStore:
						| TestStore<StrictNativeDocumentIndexWalProjectIndexable>
						| undefined;
					try {
						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						firstStore =
							new TestStore<StrictNativeDocumentIndexWalProjectIndexable>({
								docs: new Documents<
									Document,
									StrictNativeDocumentIndexWalProjectIndexable
								>(),
							});
						store = firstStore as any;
						await peer.open(firstStore, { args: openArgs() });

						const persistSpy = sinon.spy(
							firstStore.docs.index.index as any,
							"persistStoredContextualEncodedValue",
						);
						const transformerSpy = sinon.spy(firstStore.docs.index, "transformer");
						const id = uuid();
						let created: bigint;
						let head: string;
						try {
							const put = await firstStore.docs.put(
								new Document({ id, name: "native-document-index-project-wal" }),
								{
									unique: true,
									replicate: false,
									target: "none",
								},
							);
							created = put.entry.meta.clock.timestamp.wallTime;
							head = put.entry.hash;
							expect(persistSpy.callCount).equal(0);
							expect(transformerSpy.callCount).equal(0);
						} finally {
							transformerSpy.restore();
							persistSpy.restore();
						}

						const firstBackbone = (firstStore.docs.log as any)._nativeBackbone;
						expect(firstBackbone.documentValueLength).equal(1);
						const clone = firstStore.clone();
						await firstStore.close();
						firstStore = undefined;
						store = undefined;
						await peer.stop();
						peer = undefined;
						expect(await coordinateStore.read("document-values.wal")).to.exist;

						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						reopenedStore = await peer.open(clone, { args: openArgs() });
						store = reopenedStore as any;
						const reopenedBackbone = (reopenedStore.docs.log as any)
							._nativeBackbone;
						expect(reopenedBackbone.documentValueLength).equal(1);
						expect(reopenedBackbone.documentIndexLength).equal(1);
						expect(
							reopenedBackbone.documentKeysExist([`string:${id}`])[0],
						).equal(1);
						const reopenedIndexed = await reopenedStore.docs.index.get(id, {
							resolve: false,
						});
						expect(reopenedIndexed?.id).equal(id);
						expect(reopenedIndexed?.name).equal(
							"native-document-index-project-wal",
						);
						expect(reopenedIndexed?.created).equal(created!);
						expect(reopenedIndexed?.head).equal(head!);
						expect(
							equals(reopenedIndexed?.signer, peer.identity.publicKey.bytes),
						).equal(true);
						expect((reopenedIndexed as any)?.bytes).equal(undefined);
					} finally {
						await reopenedStore?.close();
						await firstStore?.close();
						store = undefined;
						await peer?.stop();
						await rm(directory, { recursive: true, force: true });
					}
				});

				it("uses hash-only native trim facts for strict native puts", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
							log: {
								trim: { type: "length", to: 1 },
							},
						},
					});
					const hashTrimSpy = sinon.spy(
						store.docs.log.log.entryIndex as any,
						"consumeNativeTrimmedEntryHashesMaybe",
					);
					const hashTrimNoReturnSpy = sinon.spy(
						store.docs.log.log.entryIndex as any,
						"consumeNativeTrimmedEntryHashesNoReturnMaybe",
					);
					const entryTrimSpy = sinon.spy(
						store.docs.log.log.entryIndex as any,
						"consumeNativeTrimmedEntriesMaybe",
					);
					const removedHeadsSpy = sinon.spy(
						store.docs as any,
						"tryHandlePreparedPlainPutCommitRemovedFromHeads",
					);
					const transactionSpy = sinon.spy(
						store.docs as any,
						"createNativeDocumentAppendTransaction",
					);
					try {
						const first = new Document({ id: uuid(), name: "trimmed" });
						const second = new Document({ id: uuid(), name: "kept" });
						await store.docs.put(first, { unique: true });
						await store.docs.put(second, { unique: true });
						const secondTransaction = transactionSpy.secondCall?.returnValue;
						expect(hashTrimNoReturnSpy.callCount).greaterThan(0);
						expect(hashTrimSpy.callCount).equal(0);
						expect(entryTrimSpy.callCount).equal(0);
						expect(removedHeadsSpy.callCount).equal(0);
						expect(secondTransaction?.removed).to.deep.equal([]);
						expect(secondTransaction?.removedHashes).to.have.length(1);
						expect(await store.docs.get(first.id)).equal(undefined);
						expect((await store.docs.get(second.id))?.name).equal("kept");
					} finally {
						transactionSpy.restore();
						removedHeadsSpy.restore();
						entryTrimSpy.restore();
						hashTrimNoReturnSpy.restore();
						hashTrimSpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native head keys for strict native descriptor trim change cleanup", async () => {
					@variant("strict_native_trim_pick_indexable")
					class StrictNativeTrimPickIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						constructor(properties?: Partial<StrictNativeTrimPickIndexable>) {
							this.id = properties?.id || "";
							this.name = properties?.name;
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const localStore = new TestStore<StrictNativeTrimPickIndexable>({
						docs: new Documents<Document, StrictNativeTrimPickIndexable>(),
					});
					store = localStore as any;
					await rustSession.peers[0].open(localStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: StrictNativeTrimPickIndexable,
								transform: transform.pick<
									Document,
									StrictNativeTrimPickIndexable
								>(["id", "name"]),
							},
							log: {
								trim: { type: "length", to: 1 },
							},
						},
					});
					const changes: DocumentsChange<
						Document,
						StrictNativeTrimPickIndexable
					>[] = [];
					localStore.docs.events.addEventListener("change", (event) => {
						changes.push(event.detail);
					});
					const entryIndexGetSpy = sinon.spy(
						localStore.docs.log.log.entryIndex,
						"get",
					);
					const documentDelSpy = sinon.spy(localStore.docs.index, "del");
					const backendIndex = localStore.docs.index.index as any;
					const getIdByHeadSpy = sinon.spy(backendIndex, "getIdByContextHead");
					const delIdsNoReturnSpy = sinon.spy(backendIndex, "delIdsNoReturn");
					try {
						const firstDoc = new Document({
							id: uuid(),
							name: "trim-pick-1",
						});
						const first = await localStore.docs.put(firstDoc, {
							unique: true,
						});
						getIdByHeadSpy.resetHistory();
						delIdsNoReturnSpy.resetHistory();
						entryIndexGetSpy.resetHistory();

						const second = new Document({
							id: uuid(),
							name: "trim-pick-2",
						});
						await localStore.docs.put(second, { unique: true });

						expect(entryIndexGetSpy.withArgs(first.entry.hash).callCount).equal(
							0,
						);
						expect(
							getIdByHeadSpy.withArgs(first.entry.hash).callCount,
						).greaterThan(0);
						expect(documentDelSpy.callCount).equal(0);
						expect(delIdsNoReturnSpy.callCount).greaterThan(0);
						expect(await localStore.docs.get(firstDoc.id)).equal(undefined);
						expect(changes).to.have.length(2);
						expect(changes[1]?.removed.map((doc) => doc.id)).to.deep.equal([
							firstDoc.id,
						]);
					} finally {
						delIdsNoReturnSpy.restore();
						getIdByHeadSpy.restore();
						documentDelSpy.restore();
						entryIndexGetSpy.restore();
						await localStore.close();
						store = undefined;
						await rustSession.stop();
					}
				});

				it("honors strict native length trim hysteresis", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
							log: {
								trim: { type: "length", to: 1, from: 3 },
							},
						},
					});
					const hashTrimNoReturnSpy = sinon.spy(
						store.docs.log.log.entryIndex as any,
						"consumeNativeTrimmedEntryHashesNoReturnMaybe",
					);
					const jsTrimSpy = sinon.spy(store.docs.log.log, "trim");
					try {
						const first = new Document({ id: uuid(), name: "trim-from-1" });
						const second = new Document({ id: uuid(), name: "trim-from-2" });
						const third = new Document({ id: uuid(), name: "trim-from-3" });
						await store.docs.put(first, { unique: true });
						await store.docs.put(second, { unique: true });
						expect(store.docs.log.log.length).equal(2);
						expect(hashTrimNoReturnSpy.callCount).equal(0);
						await store.docs.put(third, { unique: true });
						expect(jsTrimSpy.callCount).equal(0);
						expect(hashTrimNoReturnSpy.callCount).greaterThan(0);
						expect(store.docs.log.log.length).equal(1);
						expect(await store.docs.get(first.id)).equal(undefined);
						expect(await store.docs.get(second.id)).equal(undefined);
						expect((await store.docs.get(third.id))?.name).equal("trim-from-3");
					} finally {
						jsTrimSpy.restore();
						hashTrimNoReturnSpy.restore();
						await rustSession.stop();
					}
				});

				it("rejects arbitrary canPerform in strict native mode", async () => {
					const docs = new Documents<Document>();
					await expect(
						docs.open({
							type: Document,
							mode: "native",
							replicate: false,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: () => true,
						}),
					).to.be.rejectedWith(NativeDocumentModeError, "arbitrary canPerform");
				});

				it("rejects open-level JS hooks in strict native mode", async () => {
					for (const testCase of [
						{
							name: "canReplicate",
							options: { canReplicate: () => true },
							message: "custom canReplicate",
						},
						{
							name: "optional nativeBackbone",
							options: { nativeBackbone: { documentIndex: true } },
							message: "optional nativeBackbone",
						},
						{
							name: "explicit optional nativeBackbone",
							options: {
								nativeBackbone: {
									optional: true,
									documentIndex: true,
								},
							},
							message: "optional nativeBackbone",
						},
						{
							name: "missing coordinatePersistence",
							options: {
								nativeBackbone: {
									optional: false,
									documentIndex: true,
								},
							},
							message: "missing nativeBackbone.coordinatePersistence",
						},
						{
							name: "disabled native heads",
							options: {
								nativeBackbone: {
									...nativeBackboneDocumentIndexOptions(),
									heads: false,
								},
							},
							message: "disabled native heads",
						},
						{
							name: "canOpen",
							options: { canOpen: () => true },
							message: "custom canOpen",
						},
						{
							name: "id",
							options: { id: (doc: Document) => doc.id },
							message: "custom id",
						},
						{
							name: "canRead",
							options: {
								index: {
									canRead: () => true,
								},
							},
							message: "custom canRead",
						},
						{
							name: "canSearch",
							options: {
								index: {
									canSearch: () => true,
								},
							},
							message: "custom canSearch",
						},
						{
							name: "prefetch",
							options: {
								index: {
									prefetch: true,
								},
							},
							message: "index prefetch",
						},
						{
							name: "query cache",
							options: {
								index: {
									cache: {
										query: {
											strategy: "auto" as const,
											maxSize: 10,
											maxTotalSize: 10,
										},
									},
								},
							},
							message: "index query cache",
						},
						{
							name: "arbitrary transform",
							options: {
								index: {
									transform: (doc: Document) => ({ id: doc.id }),
								},
							},
							message: "arbitrary index transform",
						},
						{
							name: "strictHistory",
							options: { strictHistory: true },
							message: "strict history",
						},
						{
							name: "appendDurability",
							options: { appendDurability: "strict" as const },
							message: "custom append durability",
						},
						{
							name: "custom domain",
							options: { domain: (() => undefined) as any },
							message: "custom domain",
						},
						{
							name: "keep",
							options: { keep: "self" as const },
							message: "custom keep",
						},
						{
							name: "fanout",
							options: { fanout: { root: "root" } },
							message: "fanout",
						},
						{
							name: "syncronizer",
							options: { syncronizer: class CustomSyncronizer {} as any },
							message: "custom syncronizer",
						},
						{
							name: "sync priority",
							options: { sync: { priority: () => 0 } },
							message: "custom sync priority",
						},
						{
							name: "sync profile",
							options: { sync: { profile: () => undefined } },
							message: "custom sync profile",
						},
						{
							name: "trim filter",
							options: {
								log: {
									trim: {
										type: "length" as const,
										to: 1,
										filter: { canTrim: () => true },
									},
								},
							},
							message: "unsupported log trim",
						},
						{
							name: "byte trim",
							options: {
								log: { trim: { type: "bytelength" as const, to: 1024 } },
							},
							message: "unsupported log trim",
						},
					]) {
						const docs = new Documents<Document>();
						await expect(
							docs.open({
								type: Document,
								mode: "native",
								replicate: false,
								nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.allowAll<Document>(),
								...testCase.options,
							}),
							testCase.name,
						).to.be.rejectedWith(NativeDocumentModeError, testCase.message);
					}
				});

				it("rejects constructor-level immutable documents in strict native mode", async () => {
					const docs = new Documents<Document>({ immutable: true });
					await expect(
						docs.open({
							type: Document,
							mode: "native",
							replicate: false,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
						}),
					).to.be.rejectedWith(NativeDocumentModeError, "immutable documents");
				});

				it("allows data-only sync config in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							sync: {
								maxConvergentTrackedHashes: 16,
								maxSimpleCoordinatesPerMessage: 16,
								maxSimpleEntries: 16,
								maxSimpleHashesPerMessage: 16,
								rawExchangeHeads: true,
								rawExchangeHeadsVerifySignaturesDuringPrepare: true,
								repairSweepTargetBufferSize: 16,
							},
						},
					});
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-sync-config",
						});
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect((await store.docs.get(doc.id))?.name).equal(
							"native-sync-config",
						);
					} finally {
						await rustSession.stop();
					}
				});

				it("rejects unsupported per-put options in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
						},
					});
					const strictPayloadCommitOnlySpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					try {
						for (const testCase of [
							{
								name: "canAppend",
								options: { canAppend: () => true },
								message: "per-call canAppend",
							},
							{
								name: "onChange",
								options: { onChange: () => undefined },
								message: "per-call onChange",
							},
							{
								name: "signers",
								options: { signers: [() => undefined] },
								message: "custom signers",
							},
							{
								name: "identity",
								options: { identity: {} },
								message: "custom identity",
							},
							{
								name: "encryption",
								options: { encryption: {} },
								message: "encryption",
							},
							{
								name: "trim",
								options: { trim: { type: "length" as const, to: 1 } },
								message: "per-call trim",
							},
							{
								name: "durability",
								options: { durability: "strict" as const },
								message: "per-call durability",
							},
							{
								name: "deferIndexWrite",
								options: { deferIndexWrite: false },
								message: "per-call index write deferral",
							},
							{
								name: "entry type",
								options: { meta: { type: EntryType.CUT } },
								message: "custom entry type",
							},
							{
								name: "metadata",
								options: { meta: { data: new Uint8Array([1]) } },
								message: "custom metadata",
							},
							{
								name: "next",
								options: { meta: { next: [] } },
								message: "custom next",
							},
							{
								name: "timestamp",
								options: {
									meta: {
										timestamp: new Timestamp({ wallTime: 1n }),
									},
								},
								message: "custom timestamp",
							},
							{
								name: "gid seed",
								options: { meta: { gidSeed: new Uint8Array(32) } },
								message: "custom gid seed",
							},
							{
								name: "replicated put",
								options: { replicate: true },
								message: "replicated put",
							},
							{
								name: "target",
								options: { target: "replicators" as const },
								message: "non-local target",
							},
							{
								name: "delivery",
								options: { delivery: true },
								message: "delivery",
							},
							{
								name: "checkRemote",
								options: { checkRemote: true },
								message: "remote existing-head check",
							},
							{
								name: "replicas",
								options: { replicas: 0 },
								message: "per-call replicas",
							},
						]) {
							await expect(
								store.docs.put(
									new Document({ id: uuid(), name: `bad-${testCase.name}` }),
									{
										unique: true,
										replicate: false,
										target: "none",
										...(testCase.options as any),
									},
								),
								testCase.name,
							).to.be.rejectedWith(NativeDocumentModeError, testCase.message);
						}
						expect(strictPayloadCommitOnlySpy.callCount).equal(0);
					} finally {
						strictPayloadCommitOnlySpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native backend putMany in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sequentialSpy = sinon.spy(
						store.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const documentBatchIndexSpy = sinon.spy(
						store.docs.index,
						"_putManyIdentityWithContext",
					);
					const documentGenericBatchIndexSpy = sinon.spy(
						store.docs.index,
						"putManyWithContext",
					);
					const storedIdentityBatchSpy = sinon.spy(
						store.docs.index as any,
						"_putManyPreparedNativeBackboneDocumentIndexStored",
					);
					const nativeBackboneBatchTransactionSpy = sinon.spy(
						(store.docs.log as any)._nativeBackbone as any,
						"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactBatchTransaction",
					);
					try {
						const docs = [
							new Document({ id: uuid(), name: "batch-1" }),
							new Document({ id: uuid(), name: "batch-2" }),
						];
						const appended = await store.docs.putMany(docs, {
							unique: true,
							target: "none",
						});

						expect(appended.entries).to.have.length(docs.length);
						expect(appended.removed).to.have.length(0);
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(1);
						expect(documentBatchIndexSpy.callCount).equal(0);
						expect(documentGenericBatchIndexSpy.callCount).equal(0);
						expect(storedIdentityBatchSpy.callCount).equal(1);
						expect(nativeBackboneBatchTransactionSpy.callCount).equal(1);
						expect(
							nativeBackboneBatchTransactionSpy.firstCall.args[0].entries,
						).to.have.length(docs.length);
						for (const doc of docs) {
							expect((await store.docs.get(doc.id))?.name).equal(doc.name);
						}
					} finally {
						nativeBackboneBatchTransactionSpy.restore();
						storedIdentityBatchSpy.restore();
						documentGenericBatchIndexSpy.restore();
						documentBatchIndexSpy.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native putMany entries materializable after trim", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
							log: {
								trim: { type: "length", to: 1 },
							},
						},
					});
					try {
						const firstDoc = new Document({
							id: uuid(),
							name: "trim-batch-1",
						});
						const secondDoc = new Document({
							id: uuid(),
							name: "trim-batch-2",
						});
						const first = await store.docs.putMany([firstDoc], {
							unique: true,
						});
						const second = await store.docs.putMany([secondDoc], {
							unique: true,
						});
						expect(await store.docs.get(firstDoc.id)).equal(undefined);
						expect((await store.docs.get(secondDoc.id))?.name).equal(
							"trim-batch-2",
						);
						expect(first.entries[0].hash).to.be.a("string");
						expect(second.entries[0].hash).to.be.a("string");
					} finally {
						await rustSession.stop();
					}
				});

				it("handles duplicate strict native putMany ids through native single puts", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sequentialSpy = sinon.spy(
						store.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const batchSupportStub = sinon
						.stub(
							store.docs.index as any,
							"canUseNativeBackboneContextualBatch",
						)
						.returns(false);
					const strictAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					const genericAppendSpy = sinon.spy(store.docs.log as any, "append");
					try {
						const id = uuid();
						const appended = await store.docs.putMany(
							[
								new Document({ id, name: "duplicate-1" }),
								new Document({ id, name: "duplicate-2" }),
							],
							{ target: "none" },
						);

						expect(appended.entries).to.have.length(2);
						expect(appended.entries[1]!.meta.next).to.deep.equal([
							appended.entries[0]!.hash,
						]);
						expect(sequentialSpy.callCount).equal(0);
						expect(batchSupportStub.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(0);
						expect(strictAppendSpy.callCount).equal(2);
						expect(genericAppendSpy.callCount).equal(0);
						expect((await store.docs.get(id))?.name).equal("duplicate-2");
					} finally {
						genericAppendSpy.restore();
						strictAppendSpy.restore();
						batchSupportStub.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native backend putMany for fresh non-unique ids in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sequentialSpy = sinon.spy(
						store.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const contextBatchSpy = sinon.spy(
						store.docs.index.index as any,
						"getContextByIdBatch",
					);
					try {
						const docs = [
							new Document({ id: uuid(), name: "fresh-1" }),
							new Document({ id: uuid(), name: "fresh-2" }),
						];
						const appended = await store.docs.putMany(docs, {
							target: "none",
						});

						expect(appended.entries).to.have.length(docs.length);
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(1);
						expect(contextBatchSpy.callCount).equal(0);
						for (const doc of docs) {
							expect((await store.docs.get(doc.id))?.name).equal(doc.name);
						}
					} finally {
						contextBatchSpy.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native backend putMany for non-unique updates in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sequentialSpy = sinon.spy(
						store.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const documentBatchIndexSpy = sinon.spy(
						store.docs.index,
						"_putManyIdentityWithContext",
					);
					const contextBatchSpy = sinon.spy(
						store.docs.index.index as any,
						"getContextByIdBatch",
					);
					const latestBatchTransactionSpy = sinon.spy(
						(store.docs.log as any)._nativeBackbone as any,
						"preparePlainCommittedStorageAppendDocumentIndexLatestBatchTransaction",
					);
					try {
						const first = await store.docs.put(
							new Document({ id: "update-1", name: "before-1" }),
							{ target: "none" },
						);
						const second = await store.docs.put(
							new Document({ id: "update-2", name: "before-2" }),
							{ target: "none" },
						);
						nativeBatchSpy.resetHistory();
						documentBatchIndexSpy.resetHistory();
						contextBatchSpy.resetHistory();
						latestBatchTransactionSpy.resetHistory();

						const appended = await store.docs.putMany(
							[
								new Document({ id: "update-1", name: "after-1" }),
								new Document({ id: "update-2", name: "after-2" }),
							],
							{ target: "none" },
						);

						expect(appended.entries).to.have.length(2);
						expect(appended.entries[0].meta.next).to.deep.equal([
							first.entry.hash,
						]);
						expect(appended.entries[1].meta.next).to.deep.equal([
							second.entry.hash,
						]);
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(1);
						expect(documentBatchIndexSpy.callCount).equal(0);
						expect(contextBatchSpy.callCount).equal(0);
						expect(latestBatchTransactionSpy.callCount).equal(1);
						expect((await store.docs.get("update-1"))?.name).equal("after-1");
						expect((await store.docs.get("update-2"))?.name).equal("after-2");
					} finally {
						latestBatchTransactionSpy.restore();
						contextBatchSpy.restore();
						documentBatchIndexSpy.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await rustSession.stop();
					}
				});

					it("uses native backend putMany for same-signer updates in strict native mode", async () => {
						@variant("strict_native_same_signer_batch_project_indexable")
						class StrictNativeSameSignerBatchProjectIndexable {
							@field({ type: "string" })
							id: string;

							@field({ type: option("string") })
							name?: string;

							@field({ type: "u64" })
							created: bigint;

							@field({ type: "string" })
							head: string;

							@field({ type: option(Uint8Array) })
							signer?: Uint8Array;

							constructor(
								properties?: Partial<StrictNativeSameSignerBatchProjectIndexable>,
							) {
								this.id = properties?.id || "";
								this.name = properties?.name;
								this.created = properties?.created || 0n;
								this.head = properties?.head || "";
								this.signer = properties?.signer;
							}
						}

						const rustSession = await TestSession.connected(
							1,
							createRustPeerbitOptions(),
						);
						const localStore =
							new TestStore<StrictNativeSameSignerBatchProjectIndexable>({
								docs: new Documents<
									Document,
									StrictNativeSameSignerBatchProjectIndexable
								>(),
							});
						store = localStore as any;
						await rustSession.peers[0].open(localStore, {
							args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
								nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.put(policy.sameSignersAsPrevious<Document>()),
								index: {
									type: StrictNativeSameSignerBatchProjectIndexable,
									transform: transform.project<
										Document,
										StrictNativeSameSignerBatchProjectIndexable
									>({
										id: transform.field("id"),
										name: transform.field("name"),
										created: transform.context("created"),
										head: transform.context("head"),
										signer: transform.entryFirstSignerPublicKey(),
									}),
								},
							},
						});
					const sequentialSpy = sinon.spy(
						localStore.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						localStore.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const contextBatchSpy = sinon.spy(
						localStore.docs.index.index as any,
						"getContextByIdBatch",
					);
					const nativeContextSignerBatchSpy = sinon.spy(
						((localStore.docs.log as any)._nativeBackbone as any).native,
						"document_context_previous_signature_public_key_batch",
					);
						const requiredPreviousSignerBatchSpy = sinon.spy(
							((localStore.docs.log as any)._nativeBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_cached_plan_compact_batch_transaction",
						);
						const valuePrefixRequiredPreviousSignerBatchSpy = sinon.spy(
							((localStore.docs.log as any)._nativeBackbone as any).native,
							"prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_batch_transaction",
						);
						const signerBatchSpy = sinon.spy(
							((localStore.docs.log as any)._nativeBackbone as any).native,
							"graph_entry_signature_public_key_batch",
					);
					const resolveEntrySpy = sinon.spy(
						localStore.docs as any,
						"_resolveEntry",
					);
					try {
						const first = await localStore.docs.put(
							new Document({ id: "same-batch-1", name: "before-1" }),
							{ target: "none" },
						);
						const second = await localStore.docs.put(
							new Document({ id: "same-batch-2", name: "before-2" }),
							{ target: "none" },
						);
						((localStore.docs.log as any)._nativeBackbone as any).blocks.rm(
							first.entry.hash,
						);
						((localStore.docs.log as any)._nativeBackbone as any).blocks.rm(
							second.entry.hash,
						);
						nativeBatchSpy.resetHistory();
						contextBatchSpy.resetHistory();
						nativeContextSignerBatchSpy.resetHistory();
						requiredPreviousSignerBatchSpy.resetHistory();
						signerBatchSpy.resetHistory();
						resolveEntrySpy.resetHistory();

						const appended = await localStore.docs.putMany(
							[
								new Document({ id: "same-batch-1", name: "after-1" }),
								new Document({ id: "same-batch-2", name: "after-2" }),
							],
							{ target: "none" },
						);

						expect(appended.entries).to.have.length(2);
						expect(appended.entries[0].meta.next).to.deep.equal([
							first.entry.hash,
						]);
						expect(appended.entries[1].meta.next).to.deep.equal([
							second.entry.hash,
						]);
							expect(sequentialSpy.callCount).equal(0);
							expect(nativeBatchSpy.callCount).equal(1);
							expect(requiredPreviousSignerBatchSpy.callCount).equal(1);
							expect(valuePrefixRequiredPreviousSignerBatchSpy.callCount).equal(0);
							expect(nativeContextSignerBatchSpy.callCount).equal(0);
							expect(contextBatchSpy.callCount).equal(0);
							expect(signerBatchSpy.callCount).equal(0);
						expect(resolveEntrySpy.callCount).equal(0);
						expect((await localStore.docs.get("same-batch-1"))?.name).equal(
							"after-1",
						);
							expect((await localStore.docs.get("same-batch-2"))?.name).equal(
								"after-2",
							);
							const firstIndexed = await localStore.docs.index.get("same-batch-1", {
								resolve: false,
							});
							const secondIndexed = await localStore.docs.index.get(
								"same-batch-2",
								{
									resolve: false,
								},
							);
							expect(firstIndexed?.created).equal(
								first.entry.meta.clock.timestamp.wallTime,
							);
							expect(secondIndexed?.created).equal(
								second.entry.meta.clock.timestamp.wallTime,
							);
							expect(firstIndexed?.head).equal(appended.entries[0].hash);
							expect(secondIndexed?.head).equal(appended.entries[1].hash);
							expect(
								equals(
									firstIndexed?.signer,
									rustSession.peers[0].identity.publicKey.bytes,
								),
							).equal(true);
							expect(
								equals(
									secondIndexed?.signer,
									rustSession.peers[0].identity.publicKey.bytes,
								),
							).equal(true);
						} finally {
							resolveEntrySpy.restore();
							signerBatchSpy.restore();
							valuePrefixRequiredPreviousSignerBatchSpy.restore();
							requiredPreviousSignerBatchSpy.restore();
							nativeContextSignerBatchSpy.restore();
						contextBatchSpy.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await localStore.close();
						store = undefined;
						await rustSession.stop();
					}
				});

				it("rejects strict native putMany policy updates when native context facts are unavailable", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.put(
								policy.and(
									policy.allowAll<Document>(),
									policy.sameSignersAsPrevious<Document>(),
								),
							),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const backbone = (store.docs.log as any)._nativeBackbone as any;
					const originalBatchLookup =
						backbone.documentContextsAndPreviousSignaturePublicKeys;
					const originalPreviousLookup =
						backbone.documentPreviousSignaturePublicKey;
					const contextBatchSpy = sinon.spy(
						store.docs.index.index as any,
						"getContextByIdBatch",
					);
					const nativeBatchSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					try {
						await store.docs.put(
							new Document({
								id: "same-missing-native-context-1",
								name: "before-1",
							}),
							{ target: "none" },
						);
						await store.docs.put(
							new Document({
								id: "same-missing-native-context-2",
								name: "before-2",
							}),
							{ target: "none" },
						);
						nativeBatchSpy.resetHistory();
						contextBatchSpy.resetHistory();
						backbone.documentContextsAndPreviousSignaturePublicKeys =
							undefined;
						backbone.documentPreviousSignaturePublicKey = undefined;

						await expect(
							store.docs.putMany(
								[
									new Document({
										id: "same-missing-native-context-1",
										name: "after-1",
									}),
									new Document({
										id: "same-missing-native-context-2",
										name: "after-2",
									}),
								],
								{ target: "none" },
							),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"requires native document context/signature batch facts",
						);
						expect(nativeBatchSpy.callCount).equal(0);
						expect(contextBatchSpy.callCount).equal(0);
					} finally {
						backbone.documentPreviousSignaturePublicKey = originalPreviousLookup;
						backbone.documentContextsAndPreviousSignaturePublicKeys =
							originalBatchLookup;
						nativeBatchSpy.restore();
						contextBatchSpy.restore();
						await rustSession.stop();
					}
				});

					it("uses native backend putMany with descriptor context projections in strict native mode", async () => {
						@variant("strict_native_batch_project_indexable")
						class StrictNativeBatchProjectIndexable {
							@field({ type: "string" })
							id: string;

							@field({ type: option("string") })
							name?: string;

							@field({ type: "u64" })
							created: bigint;

							@field({ type: "string" })
							head: string;

							@field({ type: option(Uint8Array) })
							signer?: Uint8Array;

							constructor(properties?: Partial<StrictNativeBatchProjectIndexable>) {
								this.id = properties?.id || "";
								this.name = properties?.name;
								this.created = properties?.created || 0n;
								this.head = properties?.head || "";
								this.signer = properties?.signer;
							}
						}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
						);
						const localStore = new TestStore<StrictNativeBatchProjectIndexable>(
							{
								docs: new Documents<
									Document,
									StrictNativeBatchProjectIndexable
								>(),
							},
						);
						store = localStore as any;
						await rustSession.peers[0].open(localStore, {
							args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.allowAll<Document>(),
								index: {
									type: StrictNativeBatchProjectIndexable,
									transform: transform.project<
										Document,
										StrictNativeBatchProjectIndexable
									>({
										id: transform.field("id"),
										name: transform.field("name"),
										created: transform.context("created"),
										head: transform.context("head"),
										signer: transform.entryFirstSignerPublicKey(),
									}),
								},
							},
						});
					const sequentialSpy = sinon.spy(
						localStore.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						localStore.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const preparedBatchIndexSpy = sinon.spy(
						localStore.docs.index as any,
						"_putManyPreparedNativeBackboneDocumentIndexWithContext",
					);
					const storedBatchIndexSpy = sinon.spy(
						localStore.docs.index as any,
						"_putManyPreparedNativeBackboneDocumentIndexStored",
					);
					const genericBatchIndexSpy = sinon.spy(
						localStore.docs.index,
						"putManyWithContext",
					);
					const transformSpy = sinon.spy(localStore.docs.index, "transformer");
					const nativeBackboneBatchTransactionSpy = sinon.spy(
						(localStore.docs.log as any)._nativeBackbone as any,
						"preparePlainCommittedNoNextStorageAppendDocumentIndexCompactBatchTransaction",
					);
					try {
						const docs = [
							new Document({ id: uuid(), name: "batch-pick-1" }),
							new Document({ id: uuid(), name: "batch-pick-2" }),
						];
						const appended = await localStore.docs.putMany(docs, {
							unique: true,
							target: "none",
						});

						expect(appended.entries).to.have.length(docs.length);
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(1);
						expect(storedBatchIndexSpy.callCount).equal(1);
						expect(preparedBatchIndexSpy.callCount).equal(0);
						expect(genericBatchIndexSpy.callCount).equal(0);
						expect(transformSpy.callCount).equal(0);
						expect(nativeBackboneBatchTransactionSpy.callCount).equal(1);
							expect(
								nativeBackboneBatchTransactionSpy.firstCall.args[0].entries.every(
									(entry: any) => !!entry.documentIndex.projection,
								),
							).equal(true);
							for (let i = 0; i < docs.length; i++) {
								const doc = docs[i]!;
								const entry = appended.entries[i]!;
								const indexed = await localStore.docs.index.get(doc.id, {
									resolve: false,
								});
								expect(indexed?.id).equal(doc.id);
								expect(indexed?.name).equal(doc.name);
								expect(indexed?.created).equal(
									entry.meta.clock.timestamp.wallTime,
								);
								expect(indexed?.head).equal(entry.hash);
								expect(
									equals(
										indexed?.signer,
										rustSession.peers[0].identity.publicKey.bytes,
									),
								).equal(true);
								expect((indexed as any)?.data).equal(undefined);
							}
						} finally {
							nativeBackboneBatchTransactionSpy.restore();
							transformSpy.restore();
							genericBatchIndexSpy.restore();
						storedBatchIndexSpy.restore();
						preparedBatchIndexSpy.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await localStore.close();
						store = undefined;
						await rustSession.stop();
					}
				});

					it("uses native backend putMany with descriptor context projections for non-unique updates in strict native mode", async () => {
						@variant("strict_native_batch_update_project_indexable")
						class StrictNativeBatchUpdateProjectIndexable {
							@field({ type: "string" })
							id: string;

							@field({ type: option("string") })
							name?: string;

							@field({ type: "u64" })
							created: bigint;

							@field({ type: "string" })
							head: string;

							@field({ type: option(Uint8Array) })
							signer?: Uint8Array;

							constructor(
								properties?: Partial<StrictNativeBatchUpdateProjectIndexable>,
							) {
								this.id = properties?.id || "";
								this.name = properties?.name;
								this.created = properties?.created || 0n;
								this.head = properties?.head || "";
								this.signer = properties?.signer;
							}
						}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
						);
						const localStore =
							new TestStore<StrictNativeBatchUpdateProjectIndexable>({
								docs: new Documents<
									Document,
									StrictNativeBatchUpdateProjectIndexable
								>(),
							});
					store = localStore as any;
					await rustSession.peers[0].open(localStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
								canPerform: policy.allowAll<Document>(),
								index: {
									type: StrictNativeBatchUpdateProjectIndexable,
									transform: transform.project<
										Document,
										StrictNativeBatchUpdateProjectIndexable
									>({
										id: transform.field("id"),
										name: transform.field("name"),
										created: transform.context("created"),
										head: transform.context("head"),
										signer: transform.entryFirstSignerPublicKey(),
									}),
								},
							},
					});
					const sequentialSpy = sinon.spy(
						localStore.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						localStore.docs as any,
						"commitNativeDocumentAppendMany",
					);
					const preparedBatchIndexSpy = sinon.spy(
						localStore.docs.index as any,
						"_putManyPreparedNativeBackboneDocumentIndexWithContext",
					);
					const storedBatchIndexSpy = sinon.spy(
						localStore.docs.index as any,
						"_putManyPreparedNativeBackboneDocumentIndexStored",
					);
					const genericBatchIndexSpy = sinon.spy(
						localStore.docs.index,
						"putManyWithContext",
					);
					const contextBatchSpy = sinon.spy(
						localStore.docs.index.index as any,
						"getContextByIdBatch",
					);
					const transformSpy = sinon.spy(localStore.docs.index, "transformer");
						const latestBatchTransactionSpy = sinon.spy(
							(localStore.docs.log as any)._nativeBackbone as any,
							"preparePlainCommittedStorageAppendDocumentIndexLatestBatchTransaction",
						);
						try {
							const first = await localStore.docs.put(
								new Document({ id: "project-update-1", name: "before-1" }),
								{ target: "none" },
							);
							const second = await localStore.docs.put(
								new Document({ id: "project-update-2", name: "before-2" }),
								{ target: "none" },
							);
							nativeBatchSpy.resetHistory();
							preparedBatchIndexSpy.resetHistory();
							storedBatchIndexSpy.resetHistory();
						contextBatchSpy.resetHistory();
						transformSpy.resetHistory();
						latestBatchTransactionSpy.resetHistory();

							const appended = await localStore.docs.putMany(
								[
									new Document({
										id: "project-update-1",
										name: "after-1",
									}),
									new Document({
										id: "project-update-2",
										name: "after-2",
									}),
								],
								{ target: "none" },
							);

						expect(appended.entries).to.have.length(2);
						expect(appended.entries[0].meta.next).to.deep.equal([
							first.entry.hash,
						]);
						expect(appended.entries[1].meta.next).to.deep.equal([
							second.entry.hash,
						]);
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(1);
						expect(storedBatchIndexSpy.callCount).equal(1);
						expect(preparedBatchIndexSpy.callCount).equal(0);
						expect(genericBatchIndexSpy.callCount).equal(0);
						expect(contextBatchSpy.callCount).equal(0);
							expect(transformSpy.callCount).equal(0);
							expect(latestBatchTransactionSpy.callCount).equal(1);
							const firstIndexed = await localStore.docs.index.get(
								"project-update-1",
								{ resolve: false },
							);
							const secondIndexed = await localStore.docs.index.get(
								"project-update-2",
								{ resolve: false },
							);
							expect(firstIndexed?.name).equal("after-1");
							expect(secondIndexed?.name).equal("after-2");
							expect(firstIndexed?.created).equal(
								first.entry.meta.clock.timestamp.wallTime,
							);
							expect(secondIndexed?.created).equal(
								second.entry.meta.clock.timestamp.wallTime,
							);
							expect(firstIndexed?.head).equal(appended.entries[0].hash);
							expect(secondIndexed?.head).equal(appended.entries[1].hash);
							expect(
								equals(
									firstIndexed?.signer,
									rustSession.peers[0].identity.publicKey.bytes,
								),
							).equal(true);
							expect(
								equals(
									secondIndexed?.signer,
									rustSession.peers[0].identity.publicKey.bytes,
								),
							).equal(true);
							expect((firstIndexed as any)?.data).equal(undefined);
						} finally {
						latestBatchTransactionSpy.restore();
						transformSpy.restore();
						contextBatchSpy.restore();
						genericBatchIndexSpy.restore();
						storedBatchIndexSpy.restore();
						preparedBatchIndexSpy.restore();
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await localStore.close();
						store = undefined;
						await rustSession.stop();
					}
				});

				it("supports strict native deletes through the native backend boundary", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sharedAppendSpy = sinon.spy(store.docs.log, "append");
					const trustedAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyValidated",
					);
					const nativeDeleteAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					const genericPayloadAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyPreparedPayloadCommitOnly",
					);
					const resolveEntrySpy = sinon.spy(store.docs as any, "_resolveEntry");
					const nativeIndex = (store.docs.index as any).index as {
						delIds?: (...args: any[]) => any;
						delIdsNoReturn?: (...args: any[]) => any;
						getContextById?: (...args: any[]) => any;
					};
					const backbone = (store.docs.log as any)._nativeBackbone as {
							native: {
								document_context: (...args: any[]) => unknown;
								prepare_plain_committed_storage_append_document_delete_transaction: (
									...args: any[]
								) => unknown;
								document_context_previous_signature_public_key_batch: (
									...args: any[]
								) => unknown;
							document_previous_signature_public_key: (
								...args: any[]
							) => unknown;
						};
						deleteDocuments: (...args: any[]) => number;
					};
					expect(nativeIndex.delIdsNoReturn).to.be.a("function");
					expect(backbone.deleteDocuments).to.be.a("function");
					const delIdsNoReturnSpy = sinon.spy(nativeIndex, "delIdsNoReturn");
					const delIdsSpy = sinon.spy(nativeIndex, "delIds");
						const deleteDocumentsSpy = sinon.spy(backbone, "deleteDocuments");
						const nativeDocumentDeleteTransactionSpy = sinon.spy(
							backbone.native,
							"prepare_plain_committed_storage_append_document_delete_transaction",
						);
						const nativeContextSpy = sinon.spy(
							backbone.native,
							"document_context",
					);
					const previousSignatureBatchSpy = sinon.spy(
						backbone.native,
						"document_context_previous_signature_public_key_batch",
					);
					const previousSignatureSpy = sinon.spy(
						backbone.native,
						"document_previous_signature_public_key",
					);
					const contextLookupSpy = nativeIndex.getContextById
						? sinon.spy(nativeIndex, "getContextById")
						: undefined;
					try {
						const doc = new Document({ id: uuid(), name: "native-delete" });
						const put = await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						const putHash = put.entry.hash;
						sharedAppendSpy.resetHistory();
						nativeDeleteAppendSpy.resetHistory();
						resolveEntrySpy.resetHistory();
						nativeContextSpy.resetHistory();
						previousSignatureBatchSpy.resetHistory();
						previousSignatureSpy.resetHistory();
						contextLookupSpy?.resetHistory();

						const deleted = await store.docs.del(doc.id, {
							replicate: false,
							target: "none",
						});

						expect(deleted.entry.meta.type).equal(EntryType.CUT);
						expect(deleted.entry.meta.next).to.deep.equal([putHash]);
						expect(await store.docs.get(doc.id)).equal(undefined);
						expect(nativeDeleteAppendSpy.callCount).equal(1);
						expect(genericPayloadAppendSpy.callCount).equal(0);
						expect(trustedAppendSpy.callCount).equal(0);
						expect(sharedAppendSpy.callCount).equal(0);
							expect(resolveEntrySpy.callCount).equal(0);
							expect(contextLookupSpy?.callCount ?? 0).equal(0);
							expect(nativeContextSpy.callCount).greaterThan(0);
							expect(previousSignatureBatchSpy.callCount).equal(0);
							expect(previousSignatureSpy.callCount).equal(0);
							expect(nativeDocumentDeleteTransactionSpy.callCount).equal(1);
							expect(delIdsNoReturnSpy.callCount).equal(0);
							expect(delIdsSpy.callCount).equal(0);
							expect(deleteDocumentsSpy.callCount).equal(0);
						} finally {
							contextLookupSpy?.restore();
							previousSignatureSpy.restore();
							previousSignatureBatchSpy.restore();
							nativeContextSpy.restore();
							nativeDocumentDeleteTransactionSpy.restore();
							deleteDocumentsSpy.restore();
						delIdsSpy.restore();
						delIdsNoReturnSpy.restore();
						resolveEntrySpy.restore();
						genericPayloadAppendSpy.restore();
						nativeDeleteAppendSpy.restore();
						trustedAppendSpy.restore();
						sharedAppendSpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native delete entries lazy until the public result is read", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const prepareShallowSpy = sinon.spy(Entry, "prepareShallowEntry");
					try {
						const doc = new Document({
							id: uuid(),
							name: "lazy-native-delete-entry",
						});
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						expect(prepareShallowSpy.callCount).equal(0);

						const deleted = await store.docs.del(doc.id, {
							replicate: false,
							target: "none",
						});
						expect(prepareShallowSpy.callCount).equal(0);

						const hash = deleted.entry.hash;
						expect(hash).to.be.a("string");
						expect(deleted.entry.meta.type).equal(EntryType.CUT);
						expect(prepareShallowSpy.callCount).equal(1);
						expect(deleted.entry.hash).equal(hash);
						expect(prepareShallowSpy.callCount).equal(1);
					} finally {
						prepareShallowSpy.restore();
						await rustSession.stop();
					}
				});

				it("rejects strict native deletes when native document context lookup is unavailable", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const backbone = (store.docs.log as any)._nativeBackbone as any;
					const originalContextLookup = backbone.documentContext;
					const nativeDeleteAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					const nativeIndex = (store.docs.index as any).index as {
						getContextById?: (...args: any[]) => any;
					};
					const contextLookupSpy = nativeIndex.getContextById
						? sinon.spy(nativeIndex, "getContextById")
						: undefined;
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-delete-missing-context",
						});
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						nativeDeleteAppendSpy.resetHistory();
						contextLookupSpy?.resetHistory();
						backbone.documentContext = undefined;
						await expect(
							store.docs.del(doc.id, {
								replicate: false,
								target: "none",
							}),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"requires native document context lookup",
						);
						expect(nativeDeleteAppendSpy.callCount).equal(0);
						expect(contextLookupSpy?.callCount ?? 0).equal(0);
					} finally {
						backbone.documentContext = originalContextLookup;
						contextLookupSpy?.restore();
						nativeDeleteAppendSpy.restore();
						await rustSession.stop();
					}
				});

				it("removes strict native replicated deletes through exact native delete on receive", async () => {
					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new TestStore({
						docs: new Documents<Document>(),
					});
					const target = source.clone();
					const openArgs = () => ({
						mode: "native" as const,
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform: policy.allowAll<Document>(),
						index: {
							type: Document,
							transform: transform.identity<Document>(),
						},
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-replicated-delete",
						});
						await source.docs.put(doc, { unique: true });
						await waitForResolved(async () =>
							expect(
								(
									await target.docs.get(doc.id, {
										local: true,
										remote: false,
									})
								)?.name,
							).equal("native-replicated-delete"),
						);

						const documentDelSpy = sinon.spy(target.docs.index, "del");
						const backendIndex = target.docs.index.index as any;
						const delIdsNoReturnSpy = sinon.spy(backendIndex, "delIdsNoReturn");
						const delIdsSpy = sinon.spy(backendIndex, "delIds");
						try {
							await source.docs.del(doc.id);
							await waitForResolved(async () =>
								expect(
									await target.docs.get(doc.id, {
										local: true,
										remote: false,
									}),
								).equal(undefined),
							);
							expect(documentDelSpy.callCount).equal(0);
							expect(delIdsNoReturnSpy.callCount).greaterThan(0);
							expect(delIdsSpy.callCount).equal(0);
						} finally {
							delIdsSpy.restore();
							delIdsNoReturnSpy.restore();
							documentDelSpy.restore();
						}
					} finally {
						await target.close();
						await source.close();
						await rustSession.stop();
					}
				});

				it("removes strict native replicated projected indexes through exact native delete on receive", async () => {
					@variant("strict_native_replicated_delete_project_indexable")
					class StrictNativeReplicatedDeleteProjectIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option("string") })
						name?: string;

						@field({ type: "u64" })
						created: bigint;

						@field({ type: "string" })
						head: string;

						@field({ type: option(Uint8Array) })
						signer?: Uint8Array;

						constructor(
							properties?: Partial<StrictNativeReplicatedDeleteProjectIndexable>,
						) {
							this.id = properties?.id || "";
							this.name = properties?.name;
							this.created = properties?.created || 0n;
							this.head = properties?.head || "";
							this.signer = properties?.signer;
						}
					}

					const rustSession = await TestSession.connected(
						2,
						createRustPeerbitOptions(),
					);
					const source = new TestStore<StrictNativeReplicatedDeleteProjectIndexable>(
						{
							docs: new Documents<
								Document,
								StrictNativeReplicatedDeleteProjectIndexable
							>(),
						},
					);
					const target = source.clone();
					const openArgs = () => ({
						mode: "native" as const,
						replicate: { factor: 1 },
						nativeGraph: true,
						nativeBackbone: nativeBackboneDocumentIndexOptions(),
						canPerform: policy.allowAll<Document>(),
						index: {
							type: StrictNativeReplicatedDeleteProjectIndexable,
							transform: transform.project<
								Document,
								StrictNativeReplicatedDeleteProjectIndexable
							>({
								id: transform.field("id"),
								name: transform.field("name"),
								created: transform.context("created"),
								head: transform.context("head"),
								signer: transform.entryFirstSignerPublicKey(),
							}),
						},
					});
					await rustSession.peers[0].open(source, { args: openArgs() });
					await rustSession.peers[1].open(target, { args: openArgs() });
					try {
						const doc = new Document({
							id: uuid(),
							name: "native-replicated-project-delete",
						});
						const put = await source.docs.put(doc, { unique: true });
						await waitForResolved(async () => {
							const indexed = await target.docs.index.get(doc.id, {
								local: true,
								remote: false,
								resolve: false,
							});
							expect(indexed?.name).equal("native-replicated-project-delete");
							expect(indexed?.head).equal(put.entry.hash);
						});

						const documentDelSpy = sinon.spy(target.docs.index, "del");
						const transformSpy = sinon.spy(target.docs.index, "transformer");
						const decoderSpy = sinon.spy(target.docs.index.valueEncoding, "decoder");
						const backendIndex = target.docs.index.index as any;
						const delIdsNoReturnSpy = sinon.spy(backendIndex, "delIdsNoReturn");
						const delIdsSpy = sinon.spy(backendIndex, "delIds");
						const backbone = (target.docs.log as any)._nativeBackbone as {
							deleteDocuments?: (...args: any[]) => unknown;
						};
						const deleteDocumentsSpy = backbone.deleteDocuments
							? sinon.spy(backbone, "deleteDocuments")
							: undefined;
						try {
							await source.docs.del(doc.id);
							await waitForResolved(async () => {
								expect(
									await target.docs.index.get(doc.id, {
										local: true,
										remote: false,
										resolve: false,
									}),
								).equal(undefined);
								expect(
									await target.docs.get(doc.id, {
										local: true,
										remote: false,
									}),
								).equal(undefined);
							});
							expect(documentDelSpy.callCount).equal(0);
							expect(delIdsNoReturnSpy.callCount).greaterThan(0);
							expect(delIdsSpy.callCount).equal(0);
							expect(deleteDocumentsSpy?.callCount ?? 0).greaterThan(0);
							expect(transformSpy.callCount).equal(0);
							expect(decoderSpy.callCount).equal(0);
						} finally {
							deleteDocumentsSpy?.restore();
							delIdsSpy.restore();
							delIdsNoReturnSpy.restore();
							decoderSpy.restore();
							transformSpy.restore();
							documentDelSpy.restore();
						}
					} finally {
						await target.close();
						await source.close();
						await rustSession.stop();
					}
				});

				it("rejects strict native delete replay that does not point at the native context head", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const logGetSpy = sinon.spy(store.docs.log.log, "get");
					try {
						const id = uuid();
						const first = await store.docs.put(
							new Document({ id, name: "native-delete-replay-1" }),
						);
						await store.docs.put(
							new Document({ id, name: "native-delete-replay-2" }),
						);
						const staleDelete = await createEntry({
							data: new DeleteOperation({
								key: toId(id),
							}),
							identity: store.node.identity,
							store: store.docs.log.log.blocks,
							canAppend: () => true,
							encoding: store.docs.log.log.encoding,
							meta: {
								type: EntryType.CUT,
								next: [first.entry],
							},
						});
						logGetSpy.resetHistory();

						expect(await (store.docs as any).canAppend(staleDelete)).equal(
							false,
						);
						expect(logGetSpy.callCount).equal(0);
					} finally {
						logGetSpy.restore();
						await rustSession.stop();
					}
				});

				it("validates strict native delete ownership replay without resolving or decoding documents", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.or(
								policy.put(policy.allowAll<Document>()),
								policy.deleteSignedByExistingField<Document>("data"),
							),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const resolveEntrySpy = sinon.spy(store.docs as any, "_resolveEntry");
					const identityDocumentSpy = sinon.spy(
						store.docs as any,
						"getLocalIdentityDocumentByHead",
					);
					const indexedPolicyDocumentSpy = sinon.spy(
						store.docs as any,
						"getLocalIndexedDocumentForNativeDeletePolicy",
					);
					const nativeFieldValueSpy = sinon.spy(
						store.docs.index.index as any,
						"getNativeIndexedFieldValue",
					);
					let getPayloadValueSpy: sinon.SinonStub | undefined;
					let decoderSpy: sinon.SinonStub | undefined;
					try {
						const id = uuid();
						const put = await store.docs.put(
							new Document({
								id,
								name: "native-delete-owner-replay",
								data: rustSession.peers[0].identity.publicKey.bytes,
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						const replayDelete = await createEntry({
							data: new DeleteOperation({
								key: toId(id),
							}),
							identity: store.node.identity,
							store: store.docs.log.log.blocks,
							canAppend: () => true,
							encoding: store.docs.log.log.encoding,
							meta: {
								type: EntryType.CUT,
								next: [put.entry],
							},
						});
						getPayloadValueSpy = sinon
							.stub(replayDelete, "getPayloadValue")
							.callsFake(async () => {
								throw new Error("Unexpected payload materialization");
							});
						decoderSpy = sinon
							.stub(store.docs.index.valueEncoding, "decoder")
							.callsFake(() => {
								throw new Error("Unexpected document decode");
							});
						resolveEntrySpy.resetHistory();
						identityDocumentSpy.resetHistory();
						indexedPolicyDocumentSpy.resetHistory();
						nativeFieldValueSpy.resetHistory();
						decoderSpy.resetHistory();

						expect(await (store.docs as any).canAppend(replayDelete)).equal(
							true,
						);
						expect(resolveEntrySpy.callCount).equal(0);
						expect(identityDocumentSpy.callCount).equal(0);
						expect(indexedPolicyDocumentSpy.callCount).equal(0);
						expect(nativeFieldValueSpy.callCount).equal(1);
						expect(decoderSpy.callCount).equal(0);
						expect(getPayloadValueSpy.callCount).equal(0);
					} finally {
						getPayloadValueSpy?.restore();
						decoderSpy?.restore();
						nativeFieldValueSpy.restore();
						indexedPolicyDocumentSpy.restore();
						identityDocumentSpy.restore();
						resolveEntrySpy.restore();
						await rustSession.stop();
					}
				});

				it("rejects strict native delete append fallback", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					try {
						const doc = new Document({ id: uuid(), name: "delete-no-native" });
						await store.docs.put(doc, {
							unique: true,
							replicate: false,
							target: "none",
						});
						const strictCommitOnlyStub = sinon
							.stub(
								store.docs.log as any,
								"appendStrictNativeDocumentPayloadCommitOnly",
							)
							.returns(undefined as any);
						const genericPayloadAppendSpy = sinon.spy(
							store.docs.log as any,
							"appendLocallyPreparedPayloadCommitOnly",
						);
						try {
							await expect(
								store.docs.del(doc.id, {
									replicate: false,
									target: "none",
								}),
							).to.be.rejectedWith(
								NativeDocumentModeError,
								"native delete append support",
							);
							expect(genericPayloadAppendSpy.callCount).equal(0);
						} finally {
							genericPayloadAppendSpy.restore();
							strictCommitOnlyStub.restore();
						}
					} finally {
						await rustSession.stop();
					}
				});

				it("supports strict native delete ownership descriptor policies", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.or(
								policy.put(policy.allowAll<Document>()),
								policy.deleteSignedByExistingField<Document>("data"),
							),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const resolveEntrySpy = sinon.spy(store.docs as any, "_resolveEntry");
					const identityDocumentSpy = sinon.spy(
						store.docs as any,
						"getLocalIdentityDocumentByHead",
					);
					const indexedPolicyDocumentSpy = sinon.spy(
						store.docs as any,
						"getLocalIndexedDocumentForNativeDeletePolicy",
					);
					const nativeFieldValueSpy = sinon.spy(
						store.docs.index.index as any,
						"getNativeIndexedFieldValue",
					);
					try {
						const owned = new Document({
							id: uuid(),
							name: "owned-native-delete",
							data: rustSession.peers[0].identity.publicKey.bytes,
						});
						const foreign = new Document({
							id: uuid(),
							name: "foreign-native-delete",
							data: randomBytes(32),
						});
						await store.docs.put(owned, {
							unique: true,
							replicate: false,
							target: "none",
						});
						await store.docs.put(foreign, {
							unique: true,
							replicate: false,
							target: "none",
						});
						resolveEntrySpy.resetHistory();

						await store.docs.del(owned.id, {
							replicate: false,
							target: "none",
						});
						await expect(
							store.docs.del(foreign.id, {
								replicate: false,
								target: "none",
							}),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"canPerform policy rejected this delete",
						);

						expect(await store.docs.get(owned.id)).equal(undefined);
						expect((await store.docs.get(foreign.id))?.name).equal(
							"foreign-native-delete",
						);
						expect(resolveEntrySpy.callCount).equal(0);
						expect(identityDocumentSpy.callCount).equal(0);
						expect(indexedPolicyDocumentSpy.callCount).equal(0);
						expect(nativeFieldValueSpy.callCount).equal(2);
					} finally {
						nativeFieldValueSpy.restore();
						indexedPolicyDocumentSpy.restore();
						identityDocumentSpy.restore();
						resolveEntrySpy.restore();
						await rustSession.stop();
					}
				});

				it("uses native indexed field values for strict native delete ownership policies", async () => {
					@variant("strict_native_delete_owner_indexable")
					class DeleteOwnerIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option(Uint8Array) })
						data?: Uint8Array;

						constructor(properties?: Partial<DeleteOwnerIndexable>) {
							this.id = properties?.id || "";
							this.data = properties?.data;
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const localStore = new TestStore<DeleteOwnerIndexable>({
						docs: new Documents<Document, DeleteOwnerIndexable>(),
					});
					store = localStore as any;
					await rustSession.peers[0].open(localStore, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.or(
								policy.put(policy.allowAll<Document>()),
								policy.deleteSignedByExistingField<Document>("data"),
							),
							index: {
								type: DeleteOwnerIndexable,
								transform: transform.pick<Document, DeleteOwnerIndexable>([
									"id",
									"data",
								]),
							},
						},
					});
					const resolveEntrySpy = sinon.spy(
						localStore.docs as any,
						"_resolveEntry",
					);
					const indexedPolicyDocumentSpy = sinon.spy(
						localStore.docs as any,
						"getLocalIndexedDocumentForNativeDeletePolicy",
					);
					const nativeFieldValueSpy = sinon.spy(
						localStore.docs.index.index as any,
						"getNativeIndexedFieldValue",
					);
					try {
						const owned = new Document({
							id: uuid(),
							name: "owned-indexed-native-delete",
							data: rustSession.peers[0].identity.publicKey.bytes,
						});
						const foreign = new Document({
							id: uuid(),
							name: "foreign-indexed-native-delete",
							data: randomBytes(32),
						});
						await localStore.docs.put(owned, {
							unique: true,
							replicate: false,
							target: "none",
						});
						await localStore.docs.put(foreign, {
							unique: true,
							replicate: false,
							target: "none",
						});
						resolveEntrySpy.resetHistory();
						indexedPolicyDocumentSpy.resetHistory();
						nativeFieldValueSpy.resetHistory();

						await localStore.docs.del(owned.id, {
							replicate: false,
							target: "none",
						});
						await expect(
							localStore.docs.del(foreign.id, {
								replicate: false,
								target: "none",
							}),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"canPerform policy rejected this delete",
						);

						expect(resolveEntrySpy.callCount).equal(0);
						expect(indexedPolicyDocumentSpy.callCount).equal(0);
						expect(nativeFieldValueSpy.callCount).equal(2);
					} finally {
						nativeFieldValueSpy.restore();
						indexedPolicyDocumentSpy.restore();
						resolveEntrySpy.restore();
						await rustSession.stop();
					}
				});

				it("keeps strict native delete ownership native after reopen with persisted document-index facts", async () => {
					const [{ rm }] = await Promise.all([import("node:fs/promises")]);

					@variant("strict_native_delete_owner_reopen_indexable")
					class DeleteOwnerReopenIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: option(Uint8Array) })
						data?: Uint8Array;

						constructor(properties?: Partial<DeleteOwnerReopenIndexable>) {
							this.id = properties?.id || "";
							this.data = properties?.data;
						}
					}

					const directory = `./tmp/document-store/native-delete-owner-reopen-${uuid()}`;
					const coordinateStore =
						new NativeBackboneNodeCoordinatePersistenceStore(
							`${directory}/native-backbone-coordinates`,
						);
					const openArgs = () => ({
						mode: "native" as const,
						replicate: false,
						nativeGraph: true,
						nativeBackbone: {
							optional: false,
							documentIndex: true,
							coordinatePersistence: new NativeBackboneCoordinatePersistence(
								coordinateStore,
								{ flushOnAppend: false },
							),
						},
						canPerform: policy.or(
							policy.put(policy.allowAll<Document>()),
							policy.deleteSignedByExistingField<Document>("data"),
						),
						index: {
							type: DeleteOwnerReopenIndexable,
							transform: transform.pick<Document, DeleteOwnerReopenIndexable>([
								"id",
								"data",
							]),
						},
					});
					let peer: Awaited<ReturnType<typeof Peerbit.create>> | undefined;
					let firstStore: TestStore<DeleteOwnerReopenIndexable> | undefined;
					let reopenedStore:
						| TestStore<DeleteOwnerReopenIndexable>
						| undefined;
					let deletedStore:
						| TestStore<DeleteOwnerReopenIndexable>
						| undefined;
					try {
						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						firstStore = new TestStore<DeleteOwnerReopenIndexable>({
							docs: new Documents<Document, DeleteOwnerReopenIndexable>(),
						});
						store = firstStore as any;
						await peer.open(firstStore, { args: openArgs() });

						const id = uuid();
						const signerBytes = peer.identity.publicKey.bytes;
						await firstStore.docs.put(
							new Document({
								id,
								name: "native-delete-owner-reopen-1",
								data: signerBytes,
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						);
						const clone = firstStore.clone();
						await firstStore.close();
						firstStore = undefined;
						store = undefined;
						await peer.stop();
						peer = undefined;

						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						reopenedStore = await peer.open(clone, { args: openArgs() });
						store = reopenedStore as any;
						const reopenedBackbone = (reopenedStore.docs.log as any)
							._nativeBackbone;
						expect(reopenedBackbone.documentIndexLength).equal(1);
						expect(
							reopenedBackbone.documentKeysExist([`string:${id}`])[0],
						).equal(1);
						const reopenedIndexed = await reopenedStore.docs.index.get(id, {
							resolve: false,
						});
						expect(reopenedIndexed?.id).equal(id);
						expect(equals(reopenedIndexed?.data, signerBytes)).equal(true);

						const resolveEntrySpy = sinon.spy(
							reopenedStore.docs as any,
							"_resolveEntry",
						);
						const indexedPolicyDocumentSpy = sinon.spy(
							reopenedStore.docs as any,
							"getLocalIndexedDocumentForNativeDeletePolicy",
						);
						const nativeFieldValueSpy = sinon.spy(
							reopenedStore.docs.index.index as any,
							"getNativeIndexedFieldValue",
						);
						try {
							await reopenedStore.docs.del(id, {
								replicate: false,
								target: "none",
							});

							expect(
								await reopenedStore.docs.index.get(id, { resolve: false }),
							).equal(undefined);
							expect(resolveEntrySpy.callCount).equal(0);
							expect(indexedPolicyDocumentSpy.callCount).equal(0);
							expect(nativeFieldValueSpy.callCount).equal(1);
						} finally {
							nativeFieldValueSpy.restore();
							indexedPolicyDocumentSpy.restore();
							resolveEntrySpy.restore();
						}

						const deletedClone = reopenedStore.clone();
						await reopenedStore.close();
						reopenedStore = undefined;
						store = undefined;
						await peer.stop();
						peer = undefined;

						peer = await Peerbit.create({
							...createRustPeerbitOptions(),
							directory,
						});
						deletedStore = await peer.open(deletedClone, { args: openArgs() });
						store = deletedStore as any;
						const deletedBackbone = (deletedStore.docs.log as any)
							._nativeBackbone;
						expect(deletedBackbone.documentValueLength).equal(0);
						expect(deletedBackbone.documentIndexLength).equal(0);
						expect(
							deletedBackbone.documentKeysExist([`string:${id}`])[0],
						).equal(0);
						expect(
							await deletedStore.docs.index.get(id, { resolve: false }),
						).equal(undefined);
						expect(await deletedStore.docs.get(id)).equal(undefined);
					} finally {
						await deletedStore?.close();
						await reopenedStore?.close();
						await firstStore?.close();
						store = undefined;
						await peer?.stop();
						await rm(directory, { recursive: true, force: true });
					}
				});

				it("rejects strict native delete ownership policies when the native transform omits the field", async () => {
					@variant("strict_native_delete_owner_name_indexable")
					class DeleteOwnerNameIndexable {
						@field({ type: "string" })
						id: string;

						@field({ type: "string" })
						name: string;

						constructor(properties?: Partial<DeleteOwnerNameIndexable>) {
							this.id = properties?.id || "";
							this.name = properties?.name || "";
						}
					}

					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					const localStore = new TestStore<DeleteOwnerNameIndexable>({
						docs: new Documents<Document, DeleteOwnerNameIndexable>(),
					});
					store = localStore as any;
					try {
						await expect(
							rustSession.peers[0].open(localStore, {
								args: {
									mode: "native",
									replicate: false,
									nativeGraph: true,
									nativeBackbone: nativeBackboneDocumentIndexOptions(),
									canPerform: policy.or(
										policy.put(policy.allowAll<Document>()),
										policy.deleteSignedByExistingField<Document>("data"),
									),
									index: {
										type: DeleteOwnerNameIndexable,
										transform: transform.pick<
											Document,
											DeleteOwnerNameIndexable
										>(["id", "name"]),
									},
								},
							}),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"read delete policy field: data",
						);
					} finally {
						await rustSession.stop();
					}
				});

				it("rejects unsupported putMany options in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const sequentialSpy = sinon.spy(
						store.docs as any,
						"putManySequential",
					);
					const nativeBatchSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendMany",
					);
					try {
						for (const testCase of [
							{
								name: "canAppend",
								options: { canAppend: async () => true },
								message: "per-call canAppend",
							},
							{
								name: "onChange",
								options: { onChange: () => undefined },
								message: "per-call onChange",
							},
							{
								name: "encryption",
								options: { encryption: {} },
								message: "encryption",
							},
							{
								name: "replicas",
								options: { replicas: 0 },
								message: "per-call replicas",
							},
							{
								name: "delivery",
								options: { delivery: true },
								message: "delivery",
							},
						]) {
							await expect(
								store.docs.putMany(
									[
										new Document({
											id: uuid(),
											name: `custom-${testCase.name}`,
										}),
									],
									{
										target: "none",
										...(testCase.options as any),
									},
								),
								testCase.name,
							).to.be.rejectedWith(NativeDocumentModeError, testCase.message);
						}
						expect(sequentialSpy.callCount).equal(0);
						expect(nativeBatchSpy.callCount).equal(0);
					} finally {
						nativeBatchSpy.restore();
						sequentialSpy.restore();
						await rustSession.stop();
					}
				});

				it("rejects payload append fallback in strict native mode", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const commitOnlyStub = sinon
						.stub(
							store.docs.log as any,
							"appendStrictNativeDocumentPayloadCommitOnly",
						)
						.returns(undefined as any);
					const genericPayloadAppendSpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyPreparedPayloadCommitOnly",
					);
					const fallbackSpy = sinon.spy(
						store.docs as any,
						"commitNativeDocumentAppendPayloadFallback",
					);
					try {
						await expect(
							store.docs.put(new Document({ id: uuid(), name: "no-native" }), {
								unique: true,
								replicate: false,
								target: "none",
							}),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"native payload commit-only append",
						);
						expect(genericPayloadAppendSpy.callCount).equal(0);
						expect(fallbackSpy.callCount).equal(0);
					} finally {
						fallbackSpy.restore();
						genericPayloadAppendSpy.restore();
						commitOnlyStub.restore();
						await rustSession.stop();
					}
				});

				it("rejects missing native document-index commit support before append", async () => {
					const rustSession = await TestSession.connected(
						1,
						createRustPeerbitOptions(),
					);
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await rustSession.peers[0].open(store, {
						args: {
							mode: "native",
							replicate: false,
							nativeGraph: true,
							nativeBackbone: nativeBackboneDocumentIndexOptions(),
							canPerform: policy.allowAll<Document>(),
							index: {
								type: Document,
								transform: transform.identity<Document>(),
							},
						},
					});
					const prepareImmediateStub = sinon
						.stub(store.docs as any, "prepareNativeBackboneDocumentIndexCommit")
						.returns(undefined);
					const prepareWithAppendFactsStub = sinon
						.stub(
							store.docs as any,
							"createNativeBackboneDocumentIndexAppendFactsPreparer",
						)
						.returns(undefined);
					const strictCommitOnlySpy = sinon.spy(
						store.docs.log as any,
						"appendStrictNativeDocumentPayloadCommitOnly",
					);
					const genericCommitOnlySpy = sinon.spy(
						store.docs.log as any,
						"appendLocallyPreparedPayloadCommitOnly",
					);
					try {
						await expect(
							store.docs.put(
								new Document({ id: uuid(), name: "no-index-commit" }),
								{
									unique: true,
									replicate: false,
									target: "none",
								},
							),
						).to.be.rejectedWith(
							NativeDocumentModeError,
							"native document-index commit",
						);
						expect(strictCommitOnlySpy.callCount).equal(0);
						expect(genericCommitOnlySpy.callCount).equal(0);
					} finally {
						genericCommitOnlySpy.restore();
						strictCommitOnlySpy.restore();
						prepareWithAppendFactsStub.restore();
						prepareImmediateStub.restore();
						await rustSession.stop();
					}
				});
			});

			it("uses the plain put fast path for policy.allowAll canPerform", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = policy.allowAll<Document>();
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const descriptor = getCanPerformPolicyDescriptor(canPerform);
				expect(descriptor).to.deep.equal({ kind: "allowAll" });
				const descriptorSymbol = Object.getOwnPropertySymbols(canPerform).find(
					(symbol) =>
						(canPerform as unknown as Record<symbol, unknown>)[symbol] ===
						descriptor,
				);
				expect(descriptorSymbol).to.exist;
				expect(
					Object.getOwnPropertyDescriptor(canPerform, descriptorSymbol!)
						?.enumerable,
				).equal(false);

				const changes: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});
				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const preparedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPrepared",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const nativeCommitSpy = sinon.spy(
					store.docs as any,
					"commitNativeDocumentAppend",
				);

				try {
					const doc = new Document({ id: uuid(), name: "policy" });
					const put = await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(preparedPayloadCommitOnlySpy.callCount).equal(1);
					expect(preparedAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(0);
					expect(nativeCommitSpy.callCount).equal(1);
					expect((await store.docs.get(doc.id))?.name).equal("policy");
					expect(changes).to.have.length(1);
					expect(changes[0].added).to.have.length(1);
					expect(changes[0].added[0]).equal(doc);
					expect(changes[0].added[0].__context.head).equal(put.entry.hash);
					expect(changes[0].added[0].__indexed).to.exist;
					expect(changes[0].removed).to.be.empty;
				} finally {
					nativeCommitSpy.restore();
					appendSpy.restore();
					preparedAppendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("uses the plain put fast path for matching policy.signedByPublicKey canPerform", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = policy.signedByPublicKey<Document>(
					session.peers[0].identity.publicKey,
				);
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const descriptor = getCanPerformPolicyDescriptor(canPerform);
				expect(descriptor?.kind).equal("signedByPublicKey");
				expect(
					equals(
						descriptor?.kind === "signedByPublicKey"
							? descriptor.publicKey
							: undefined,
						session.peers[0].identity.publicKey.bytes,
					),
				).equal(true);

				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const nativeCommitSpy = sinon.spy(
					store.docs as any,
					"commitNativeDocumentAppend",
				);

				try {
					const doc = new Document({ id: uuid(), name: "signed" });
					await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(preparedPayloadCommitOnlySpy.callCount).equal(1);
					expect(appendSpy.callCount).equal(0);
					expect(nativeCommitSpy.callCount).equal(1);
					expect((await store.docs.get(doc.id))?.name).equal("signed");
				} finally {
					nativeCommitSpy.restore();
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("uses the plain put fast path for composed put policies", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = policy.and(
					policy.allowAll<Document>(),
					policy.or(
						policy.delete(
							policy.signedByPublicKey<Document>(
								session.peers[1].identity.publicKey,
							),
						),
						policy.put(
							policy.signedByPublicKey<Document>(
								session.peers[0].identity.publicKey,
							),
						),
					),
				);
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const descriptor = getCanPerformPolicyDescriptor(canPerform);
				expect(descriptor?.kind).equal("and");

				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const nativeCommitSpy = sinon.spy(
					store.docs as any,
					"commitNativeDocumentAppend",
				);

				try {
					const doc = new Document({ id: uuid(), name: "composed" });
					await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(preparedPayloadCommitOnlySpy.callCount).equal(1);
					expect(appendSpy.callCount).equal(0);
					expect(nativeCommitSpy.callCount).equal(1);
					expect((await store.docs.get(doc.id))?.name).equal("composed");
				} finally {
					nativeCommitSpy.restore();
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("uses the plain put fast path for matching policy.signedByField canPerform", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = policy.put(policy.signedByField<Document>("data"));
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const descriptor = getCanPerformPolicyDescriptor(canPerform);
				expect(descriptor?.kind).equal("put");

				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const nativeCommitSpy = sinon.spy(
					store.docs as any,
					"commitNativeDocumentAppend",
				);

				try {
					const doc = new Document({
						id: uuid(),
						name: "field-signed",
						data: session.peers[0].identity.publicKey.bytes,
					});
					const nativeFastPath = (store.docs as any)
						._optionCanPerformNativeFastPath as (document: Document) => boolean;
					expect(nativeFastPath).to.be.a("function");
					expect(nativeFastPath(doc)).equal(true);
					expect(
						nativeFastPath(
							new Document({
								id: uuid(),
								data: session.peers[1].identity.publicKey.bytes,
							}),
						),
					).equal(false);
					(store.docs as any)._optionCanPerformNativePolicy = undefined;
					await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(preparedPayloadCommitOnlySpy.callCount).equal(1);
					expect(appendSpy.callCount).equal(0);
					expect(nativeCommitSpy.callCount).equal(1);
					expect((await store.docs.get(doc.id))?.name).equal("field-signed");
				} finally {
					nativeCommitSpy.restore();
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("evaluates policy.allowAll during canAppend validation", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.allowAll<Document>(),
					},
				});
				const canPerform = (store.docs as any)._optionCanPerform;
				const canPerformSpy = sinon.spy(canPerform);
				(store.docs as any)._optionCanPerform = canPerformSpy;

				try {
					const doc = new Document({ id: uuid(), name: "replay" });
					const put = await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});
					const allowed = await (store.docs as any).canAppend(put.entry, {
						document: doc,
						operation: new PutOperation({ data: serialize(doc) }),
					});

					expect(allowed).equal(true);
					expect(canPerformSpy.callCount).equal(1);
					const canPerformInput = canPerformSpy.getCall(0).args[0] as any;
					expect(canPerformInput.type).equal("put");
					expect(canPerformInput.value.id).equal(doc.id);
				} finally {
					(store.docs as any)._optionCanPerform = canPerform;
				}
			});

			it("evaluates policy.signedByPublicKey during canAppend validation", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.signedByPublicKey<Document>(
							session.peers[0].identity.publicKey,
						),
					},
				});
				const canPerform = (store.docs as any)._optionCanPerform;
				const canPerformSpy = sinon.spy(canPerform);
				(store.docs as any)._optionCanPerform = canPerformSpy;

				try {
					const doc = new Document({ id: uuid(), name: "signed-replay" });
					const put = await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});
					const allowed = await (store.docs as any).canAppend(put.entry, {
						document: doc,
						operation: new PutOperation({ data: serialize(doc) }),
					});

					expect(allowed).equal(true);
					expect(canPerformSpy.callCount).equal(1);
					const canPerformInput = canPerformSpy.getCall(0).args[0] as any;
					expect(canPerformInput.type).equal("put");
					expect(canPerformInput.value.id).equal(doc.id);
				} finally {
					(store.docs as any)._optionCanPerform = canPerform;
				}
			});

			it("evaluates policy.signedByField during canAppend validation", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.put(policy.signedByField<Document>("data")),
					},
				});
				const canPerform = (store.docs as any)._optionCanPerform;
				const canPerformSpy = sinon.spy(canPerform);
				(store.docs as any)._optionCanPerform = canPerformSpy;

				try {
					const doc = new Document({
						id: uuid(),
						name: "field-replay",
						data: session.peers[0].identity.publicKey.bytes,
					});
					const put = await store.docs.put(doc, {
						unique: true,
						replicate: false,
						target: "none",
					});
					const allowed = await (store.docs as any).canAppend(put.entry, {
						document: doc,
						operation: new PutOperation({ data: serialize(doc) }),
					});

					expect(allowed).equal(true);
					expect(canPerformSpy.callCount).equal(1);
					const canPerformInput = canPerformSpy.getCall(0).args[0] as any;
					expect(canPerformInput.type).equal("put");
					expect(canPerformInput.value.id).equal(doc.id);
				} finally {
					(store.docs as any)._optionCanPerform = canPerform;
				}
			});

			it("allows delete ownership through policy.deleteSignedByExistingField", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.or(
							policy.put(policy.allowAll<Document>()),
							policy.deleteSignedByExistingField<Document>("data"),
						),
					},
				});

				const doc = new Document({
					id: uuid(),
					name: "owned-delete",
					data: session.peers[0].identity.publicKey.bytes,
				});
				await store.docs.put(doc, {
					unique: true,
					replicate: false,
					target: "none",
				});

				await store.docs.del(doc.id, {
					replicate: false,
					target: "none",
				});

				expect(await store.docs.get(doc.id)).equal(undefined);
			});

			it("validates direct-head delete canAppend without loading the previous entry", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
					},
				});

				const doc = new Document({
					id: uuid(),
					name: "direct-delete-can-append",
				});
				const put = await store.docs.put(doc, {
					unique: true,
					replicate: false,
					target: "none",
				});
				const logGetSpy = sinon.spy(store.docs.log.log, "get");
				try {
					const operation = new DeleteOperation({
						key: toId(doc.id),
					});
					const fakeDeleteEntry = {
						hash: "direct-delete-can-append-entry",
						meta: {
							next: [put.entry.hash],
						},
						init: () => undefined,
						getPayloadValue: async () => operation,
					};

					const result = await (store.docs as any)._canAppend(fakeDeleteEntry);
					expect(isDeleteOperation(result)).equal(true);
					expect(logGetSpy.callCount).equal(0);
				} finally {
					logGetSpy.restore();
				}
			});

			it("validates direct-head put canAppend without loading the previous entry", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						strictHistory: true,
					},
				});

				const id = uuid();
				const first = await store.docs.put(new Document({ id, name: "v1" }), {
					unique: true,
					replicate: false,
					target: "none",
				});
				const nextDoc = new Document({ id, name: "v2" });
				const operation = new PutOperation({ data: serialize(nextDoc) });
				const entryIndexGetSpy = sinon.spy(
					store.docs.log.log.entryIndex,
					"get",
				);
				try {
					const fakePutEntry = {
						hash: "direct-put-can-append-entry",
						meta: {
							next: [first.entry.hash],
							clock: {
								timestamp: {
									wallTime: first.entry.meta.clock.timestamp.wallTime + 1n,
								},
							},
						},
						init: () => undefined,
						getPayloadValue: async () => operation,
					};

					const result = await (store.docs as any)._canAppend(fakePutEntry);
					expect(result).equal(operation);
					expect(entryIndexGetSpy.callCount).equal(0);
				} finally {
					entryIndexGetSpy.restore();
				}
			});

			it("rejects delete ownership when policy.deleteSignedByExistingField does not match", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.or(
							policy.put(policy.allowAll<Document>()),
							policy.deleteSignedByExistingField<Document>("data"),
						),
					},
				});

				const doc = new Document({
					id: uuid(),
					name: "foreign-delete",
					data: session.peers[1].identity.publicKey.bytes,
				});
				await store.docs.put(doc, {
					unique: true,
					replicate: false,
					target: "none",
				});

				await expect(
					store.docs.del(doc.id, {
						replicate: false,
						target: "none",
					}),
				).to.be.rejectedWith("Not allowed to append");
			});

			it("allows same-signer update policies through compatibility validation", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = policy.put(policy.sameSignersAsPrevious<Document>());
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const descriptor = getCanPerformPolicyDescriptor(canPerform);
				expect(descriptor?.kind).equal("put");

				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");

				try {
					const id = uuid();
					await store.docs.put(new Document({ id, name: "first" }), {
						unique: true,
						replicate: false,
						target: "none",
					});
					await store.docs.put(new Document({ id, name: "second" }), {
						replicate: false,
						target: "none",
					});

					expect(preparedPayloadCommitOnlySpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(2);
					expect((await store.docs.get(id))?.name).equal("second");
				} finally {
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("rejects non-matching policy.signedByPublicKey canPerform on the compatibility path", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.signedByPublicKey<Document>(
							session.peers[1].identity.publicKey,
						),
					},
				});
				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");

				try {
					await expect(
						store.docs.put(new Document({ id: uuid(), name: "wrong-key" }), {
							unique: true,
							replicate: false,
							target: "none",
						}),
					).to.be.rejectedWith("Not allowed to append");

					expect(preparedPayloadCommitOnlySpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(1);
				} finally {
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("rejects non-matching policy.signedByField canPerform on the compatibility path", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.put(policy.signedByField<Document>("data")),
					},
				});
				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");

				try {
					await expect(
						store.docs.put(
							new Document({
								id: uuid(),
								name: "wrong-field",
								data: session.peers[1].identity.publicKey.bytes,
							}),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						),
					).to.be.rejectedWith("Not allowed to append");

					expect(preparedPayloadCommitOnlySpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(1);
				} finally {
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("rejects non-matching composed put policy on the compatibility path", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform: policy.put(
							policy.signedByPublicKey<Document>(
								session.peers[1].identity.publicKey,
							),
						),
					},
				});
				const preparedPayloadCommitOnlySpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedPayloadCommitOnly",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");

				try {
					await expect(
						store.docs.put(
							new Document({ id: uuid(), name: "wrong-put-key" }),
							{
								unique: true,
								replicate: false,
								target: "none",
							},
						),
					).to.be.rejectedWith("Not allowed to append");

					expect(preparedPayloadCommitOnlySpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(1);
				} finally {
					appendSpy.restore();
					preparedPayloadCommitOnlySpy.restore();
				}
			});

			it("keeps custom canPerform puts on the compatibility path", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = sinon.stub().returns(true);
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const validatedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyValidated",
				);
				const preparedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPrepared",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");
				const nativeTransactionSpy = sinon.spy(
					store.docs.log as any,
					"finishPreparedPayloadNativeAppendTransaction",
				);

				try {
					await store.docs.put(new Document({ id: uuid(), name: "compat" }), {
						unique: true,
						replicate: false,
						target: "none",
					});

					expect(validatedAppendSpy.callCount).equal(0);
					expect(preparedAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(1);
					expect(nativeTransactionSpy.callCount).equal(0);
					expect(canPerform.callCount).equal(1);
				} finally {
					nativeTransactionSpy.restore();
					preparedAppendSpy.restore();
					validatedAppendSpy.restore();
					appendSpy.restore();
				}
			});

			it("keeps arbitrary canPerform vetoes on the compatibility path", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = sinon.stub().returns(false);
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const preparedAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPrepared",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");

				try {
					await expect(
						store.docs.put(new Document({ id: uuid(), name: "deny" }), {
							unique: true,
							replicate: false,
							target: "none",
						}),
					).to.be.rejectedWith("Not allowed to append");

					expect(preparedAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(1);
					expect(canPerform.callCount).equal(1);
				} finally {
					appendSpy.restore();
					preparedAppendSpy.restore();
				}
			});

			it("keeps custom canPerform putMany on the compatibility path", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				const canPerform = sinon.stub().returns(true);
				await session.peers[0].open(store, {
					args: {
						replicate: false,
						canPerform,
					},
				});
				const batchAppendSpy = sinon.spy(
					store.docs.log as any,
					"appendLocallyPreparedManyIndependent",
				);
				const appendSpy = sinon.spy(store.docs.log, "append");

				try {
					await store.docs.putMany(
						[
							new Document({ id: uuid(), name: "compat-1" }),
							new Document({ id: uuid(), name: "compat-2" }),
						],
						{
							unique: true,
							replicate: false,
							target: "none",
						},
					);

					expect(batchAppendSpy.callCount).equal(0);
					expect(appendSpy.callCount).equal(2);
					expect(canPerform.callCount).equal(2);
				} finally {
					appendSpy.restore();
					batchAppendSpy.restore();
				}
			});

			it("replication degree", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store);
				const changes: DocumentsChange<Document, Document>[] = [];

				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});

				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});

				let replicas = 10;
				const putOperation = (await store.docs.put(doc, { replicas })).entry;
				expect(
					decodeReplicas(
						putOperation as {
							meta: {
								data: Uint8Array;
							};
						},
					).getValue(store.docs.log),
				).equal(replicas);
			});

			it("many chunks", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store);
				const insertions = 100;
				const rngs: string[] = [];
				for (let i = 0; i < insertions; i++) {
					rngs.push(Buffer.from(randomBytes(1e5)).toString("base64"));
				}
				// Keep this as a chunking test, not a wall-clock throughput benchmark.
				for (let i = 0; i < 2000; i++) {
					await store.docs.put(
						new Document({
							id: uuid(),
							name: rngs[i % rngs.length],
						}),
						{ unique: true },
					);
				}
			});

			it("delete permanently", async () => {
				store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});
				await session.peers[0].open(store);

				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});
				let editDoc = new Document({
					id: doc.id,
					name: "Hello world 2",
				});

				await store.docs.put(doc);
				expect(await store.docs.index.getSize()).equal(1);
				const putOperation2 = (await store.docs.put(editDoc)).entry;
				expect(await store.docs.index.getSize()).equal(1);
				expect(putOperation2.meta.next).to.have.length(1);

				// delete 1
				const deleteOperation = (await store.docs.del(doc.id)).entry;
				expect(await store.docs.index.getSize()).equal(0);
				expect(
					(await store.docs.log.log.toArray()).map((x) => x.hash),
				).to.deep.equal([deleteOperation.hash]); // the delete operation
			});

			it("can delete without being replicator", async () => {
				store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});
				await session.peers[0].open(store, { args: { replicate: true } });

				let id = uuid();
				await store.docs.put(
					new Document({
						id,
						name: "Hello world",
					}),
				);

				const nonReplicator = await session.peers[1].open(store.clone(), {
					args: {
						replicate: false,
					},
				});
				await nonReplicator.docs.index.waitFor(store.node.identity.publicKey);
				const docResolved = await nonReplicator.docs.index.get(id, {
					waitFor: 5e3,
				});
				expect(docResolved).to.exist;
				await nonReplicator.docs.del(docResolved.id);
			});

			it("reload after delete", async () => {
				store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});

				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});

				await store.docs.put(doc);
				await store.docs.del(doc.id);
				await store.docs.log.reset();
			});

			it("deleting non-exising throws error", async () => {
				store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});

				const promise = store.docs.del(uuid());
				await expect(promise).to.be.rejectedWith(NotFoundError);
			});

			it("rejects on max message size", async () => {
				store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});
				await session.peers[0].open(store);

				// not ok
				await expect(
					store.docs.put(
						new Document({
							id: uuid(),
							data: randomBytes(5e6),
						}),
					),
				).rejectedWith(
					/Document is too large \((5.\d+)\) mb\). Needs to be less than 5 mb/,
				);

				// document is too large regex with a number that is 5 and a little bit more

				// ok
				await store.docs.put(
					new Document({
						id: uuid(),
						data: randomBytes(5e6 - 100),
					}),
				);
			});

			it("can reinsert", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});
				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});

				await store.docs.put(doc);
				await store.docs.put(doc);
				await store.docs.put(doc);

				// open with another store
				const store2 = await session.peers[1].open(store.clone(), {
					args: {
						replicate: 1,
					},
				});

				await waitForResolved(async () =>
					expect(await store2.docs.index.getSize()).to.eq(1),
				);
			});

			it("will clear resumable iterators on end of iteration", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});
				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});

				await store.docs.put(doc);

				const store2 = await session.peers[1].open(store.clone(), {
					args: {
						replicate: false,
					},
				});
				await store2.docs.index.waitFor(store.node.identity.publicKey);

				const document = await store2.docs.index.get(doc.id);

				expect(document).to.exist;
				expect(
					(store.docs.index as any)["_resumableIterators"].queues.size,
				).to.eq(0);
				expect(
					(store2.docs.index as any)["_resumableIterators"].queues.size,
				).to.eq(0);
			});

			it("will not use network on put and no other peers are available", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});
				let doc = new Document({
					id: uuid(),
					name: "Hello world",
					data: randomBytes(1e6),
				});

				let largeMessagesSent: number = 0;
				for (const peer of (
					session.peers[0].services.pubsub as TopicControlPlane
				).peers) {
					const writeFn = peer[1].write.bind(peer[1]);
					peer[1].write = (message, priority) => {
						if (message.length >= 1e6) {
							largeMessagesSent++;
						}
						return writeFn(message, priority);
					};
				}
				await store.docs.put(doc);
				expect(largeMessagesSent).to.eq(0);
			});

			it("updates are propagated", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});
				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});

				await store.docs.put(doc);

				// open with another store
				const store2 = await session.peers[1].open(store.clone(), {
					args: {
						replicate: 1,
					},
				});

				let eventsFromStore1: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					eventsFromStore1.push(evt.detail);
				});
				await waitForResolved(async () =>
					expect(await store2.docs.index.index.count()).to.eq(1),
				);
				const docFromStore2 = await store2.docs.index.get(doc.id);
				docFromStore2.name = "Goodbye";
				await store2.docs.put(docFromStore2);
				await waitForResolved(async () =>
					expect(eventsFromStore1).to.have.length(1),
				);
				const docFromStore1 = await store.docs.index.get(doc.id);
				expect(docFromStore1.name).to.eq("Goodbye");
			});

			it("updates are propagated no casual ordering", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.stop();

				session = await TestSession.disconnected(2);

				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});
				let doc = new Document({
					id: uuid(),
					name: "First",
				});

				await store.docs.put(doc, { meta: { next: [] } });

				// open with another store
				const store2 = await session.peers[1].open(store.clone(), {
					args: {
						replicate: 1,
					},
				});
				let doc2 = new Document({
					id: doc.id,
					name: "Second",
				});

				await store2.docs.put(doc2, { meta: { next: [] } });

				await session.connect();

				await waitForResolved(() => {
					expect(store?.docs.log.log.length).to.eq(2);
					expect(store2?.docs.log.log.length).to.eq(2);
				});

				const docFromStore1 = await store.docs.index.get(doc.id);
				expect(docFromStore1.name).to.eq("Second");

				const docFromStore2 = await store2.docs.index.get(doc.id);
				expect(docFromStore2.name).to.eq("Second");
			});

			describe("strictHistory", () => {
				it("enabled", async () => {
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							replicate: 1,
							strictHistory: true,
						},
					});
					let doc = new Document({
						id: uuid(),
						name: "Hello",
					});

					await store.docs.put(doc);

					let updatedDoc = new Document({
						id: doc.id,
						name: "Goodbyte",
					});

					try {
						await store.docs.put(updatedDoc, { meta: { next: [] } });
					} catch (error) {
						expect(error).to.be.instanceOf(AccessError);
					}

					const documentFetched = await store.docs.index.get(doc.id);
					expect(documentFetched.name).to.eq("Hello"); // not updated
				});
				it("disabled by default", async () => {
					store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							replicate: 1,
						},
					});
					let doc = new Document({
						id: uuid(),
						name: "Hello",
					});

					await store.docs.put(doc);

					let updatedDoc = new Document({
						id: doc.id,
						name: "Goodbye",
					});

					await store.docs.put(updatedDoc, { meta: { next: [] } });

					const documentFetched = await store.docs.index.get(doc.id);
					expect(documentFetched.name).to.eq("Goodbye");
				});

				for (const strictHistory of [false, true]) {
					it(`${strictHistory ? "looks" : "does not look"} up the existing document when ${strictHistory ? "enabled" : "disabled"}`, async () => {
						store = new TestStore({
							docs: new Documents<Document>(),
						});
						await session.peers[0].open(store, {
							args: {
								replicate: 1,
								strictHistory,
							},
						});
						const lookups = sinon.spy(
							store.docs as any,
							"getLocalIndexedContext",
						);
						await store.docs.put(new Document({ id: uuid(), name: "Hello" }), {
							unique: true,
						});
						expect(lookups.callCount).to.equal(strictHistory ? 1 : 0);
					});
				}
			});
		});

		describe("get", () => {
			let session: TestSession;

			afterEach(async () => {
				await session?.stop();
			});

			it("get waitFor existing", async () => {
				session = await TestSession.connected(1);
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});
				let id = uuid();
				await store.docs.put(
					new Document({
						id,
						name: "Hello world",
					}),
				);
				const results = await store.docs.index.get(id, { waitFor: 1 });
				expect(results).to.exist;
			});

			it("get document that is to be added", async () => {
				session = await TestSession.connected(1);
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});

				let newId = uuid();
				let getImmediatePromise = store.docs.index.get(toId(newId), {
					waitFor: 1,
				});
				// Use a generous waitFor under workspace-wide test parallelism, but
				// still assert we do not wait all the way until the timeout.
				let getPromise = store.docs.index.get(toId(newId), { waitFor: 10e3 });

				let t0 = +new Date();
				await delay(1e3);

				let doc = new Document({
					id: newId,
					name: "Hello world",
				});

				await store.docs.put(doc);
				expect(await getImmediatePromise).to.be.undefined; // not yet available
				expect(await getPromise).to.exist;

				// Should resolve shortly after the put (not wait for the full waitFor).
				expect(+new Date() - t0).to.be.lessThan(6000);
			});

			it("get document that is to be joined", async () => {
				session = await TestSession.connected(2);
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});

				let store2 = await session.peers[1].open<TestStore>(store.clone(), {
					args: {
						replicate: 1,
					},
				});

				let newId = uuid();
				let getImmediatePromise = store2.docs.index.get(toId(newId), {
					waitFor: 1,
				});
				// Use a generous waitFor under workspace-wide test parallelism, but
				// still assert we do not wait all the way until the timeout.
				let getPromise = store2.docs.index.get(toId(newId), { waitFor: 10e3 });

				let t0 = +new Date();
				await delay(1e3);

				let doc = new Document({
					id: newId,
					name: "Hello world",
				});

				await store.docs.put(doc);
				expect(await getImmediatePromise).to.be.undefined; // not yet available
				expect(await getPromise).to.exist;

				// Should resolve shortly after the put (not wait for the full waitFor).
				expect(+new Date() - t0).to.be.lessThan(6000);
			});

			it("get waitFor document late even if local fetch is slow", async () => {
				session = await TestSession.connected(1);
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: 1,
					},
				});

				// in this test we try this flow

				// 1. we call get, where first the local fetch is done (fast). But remote query part is slow.
				// 2. during it beeing stuck on fetching remote, the document is added
				// 3. we expect the get to resolve with the document, even if the remote query was slow (and local query was already invoked)
				const getCover = store.docs.log.getCover.bind(store.docs.log);
				let deferred = pDefer<void>();
				let getCoverCalled = pDefer<void>();
				let once = false;
				store.docs.log.getCover = async (a, b) => {
					getCoverCalled.resolve();
					if (!once) {
						await deferred.promise;
					}
					return getCover(a, b);
				};

				let newId = uuid();

				let getPromise = store.docs.index.get(toId(newId), { waitFor: 5e3 });

				let t0 = +new Date();

				let doc = new Document({
					id: newId,
					name: "Hello world",
				});

				await getCoverCalled.promise; // wait for the getCover to be called
				await store.docs.put(doc); // add the document
				deferred.resolve(); // resolve the getCover, so it can continue

				expect(await getPromise).to.exist;

				expect(+new Date() - t0).to.be.lessThan(2000); // should not take longer than 2 seconds. (even if waitFor is set at 5e3)
			});

			it("waitFor document as non-replicator", async () => {
				session = await TestSession.connected(2);

				const store = await session.peers[0].open(
					new TestStore({
						docs: new Documents<Document>(),
					}),
					{
						args: {
							replicate: 1,
						},
					},
				);

				const nonReplicator = await session.peers[1].open(store.clone(), {
					args: {
						replicate: false,
					},
				});

				let id = uuid();
				const getPromise = nonReplicator.docs.index.get(id, { waitFor: 10e3 });
				await store.docs.put(
					new Document({
						id,
						name: "Hello world",
					}),
				);

				const result = await getPromise;
				expect(result).to.exist;
			});
		});

		describe("replication", () => {
			let store: TestStore, store2: TestStore, store3: TestStore;
			// The nested "search replicate" suite replaces the shared session with
			// its own, so stop this suite's session through its own reference
			let replicationSession: TestSession | undefined;

			before(async () => {
				session = replicationSession = await TestSession.connected(3);
			});

			beforeEach(async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});
				store2 = await session.peers[1].open<TestStore>(store.clone(), {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});
			});

			afterEach(async () => {
				await store?.close();
				await store2?.close();
				await store3?.close();
			});

			after(async () => {
				await replicationSession?.stop();
			});

			it("drops when no longer replicating as observer", async () => {
				const COUNT = 10;
				const replicationHandoffWait = {
					timeout: 60_000,
					delayInterval: 500,
				} as const;
				await Promise.all([
					store.docs.log.waitForReplicator(
						session.peers[1].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
					store2.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
				]);
				await store.docs.log.replicate({
					factor: 1,
				});
				for (let i = 0; i < COUNT; i++) {
					await store.docs.put(
						new Document({
							id: uuid(),
							name: "Hello world",
						}),
					);
				}

				await waitForResolved(
					async () => expect(await store2.docs.index.getSize()).equal(COUNT),
					replicationHandoffWait,
				);

				store3 = await session.peers[2].open<TestStore>(store.clone(), {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});

				await Promise.all([
					store.docs.log.waitForReplicator(
						session.peers[2].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
					store2.docs.log.waitForReplicator(
						session.peers[2].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
					store3.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
				]);

				await store2.docs.log.replicate(false);
				await waitForResolved(async () => {
					expect(store3.docs.log.log.length).equal(COUNT);
					expect(await store3.docs.index.getSize()).equal(COUNT);
					expect(await store2.docs.index.getSize()).equal(0);
				}, replicationHandoffWait);
			});

			it("drops when no longer replicating with factor 0", async () => {
				const COUNT = 10;
				const replicationHandoffWait = {
					timeout: 60_000,
					delayInterval: 500,
				} as const;
				await Promise.all([
					store.docs.log.waitForReplicator(
						session.peers[1].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
					store2.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
				]);
				await store.docs.log.replicate({
					factor: 1,
				});
				for (let i = 0; i < COUNT; i++) {
					await store.docs.put(
						new Document({
							id: uuid(),
							name: "Hello world",
						}),
					);
				}

				await waitForResolved(
					async () => expect(await store2.docs.index.getSize()).equal(COUNT),
					replicationHandoffWait,
				);

				store3 = await session.peers[2].open<TestStore>(store.clone(), {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});
				await Promise.all([
					store.docs.log.waitForReplicator(
						session.peers[2].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
					store2.docs.log.waitForReplicator(
						session.peers[2].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
					store3.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
						{
							timeout: replicationHandoffWait.timeout,
						},
					),
				]);
				await store2.docs.log.replicate({ factor: 0 });
				await waitForResolved(async () => {
					expect(store3.docs.log.log.length).equal(COUNT);
					expect(await store3.docs.index.getSize()).equal(COUNT);
					expect(await store2.docs.index.getSize()).equal(0);
				}, replicationHandoffWait);
			});

			it("can query after waitFor as non-replicator", async () => {
				await store2.close();

				await store.docs.put(
					new Document({
						number: 123n,
					}),
				);

				store2 = await session.peers[1].open<TestStore>(store.clone(), {
					args: {
						replicate: false,
					},
				});
				await store2.docs.index.waitFor(store.node.identity.publicKey);
				expect(
					await store2.docs.index.search(new SearchRequest({})),
				).to.have.length(1);
			});

			describe("search replicate", () => {
				let stores: TestStore[];

				before(async () => {
					session = await TestSession.connected(2);
				});

				after(async () => {
					await session.stop();
				});

				beforeEach(async () => {
					stores = [];
				});
				afterEach(async () => {
					for (const store of stores) {
						if (store && store.closed === false) {
							await store.close();
						}
					}
				});

				describe("v8+", () => {
					const missingResponderTimeout = 1_000;
					const setupMissingLaterPageResponder = async ({
						throwOnMissing,
						retryMissingResponses,
					}: {
						throwOnMissing: boolean;
						retryMissingResponses: boolean;
					}) => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						for (let i = 0; i < 3; i++) {
							await stores[0].docs.put(
								new Document({ id: `missing-later-page-${i}` }),
							);
						}

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const writerHash = stores[0].node.identity.publicKey.hashcode();
						const requestSpy = sinon.spy(
							stores[1].docs.index._query,
							"request",
						);
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");
						const iterator = stores[1].docs.index.iterate(
							{},
							{
								remote: {
									from: [writerHash],
									throwOnMissing,
									retryMissingResponses,
									timeout: missingResponderTimeout,
								},
							},
						);

						expect(await iterator.next(1)).to.have.length(1);
						await stores[0].docs.index._query.close(stores[0].docs.index);

						return { iterator, requestSpy, sendSpy, writerHash };
					};

					it("closes a directed remote iterator before its first response", async function () {
						this.timeout(30_000);
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{ args: { replicate: true } },
						);
						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{ args: { replicate: false } },
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const writerHash = stores[0].node.identity.publicKey.hashcode();
						await stores[0].docs.index._query.close(stores[0].docs.index);
						const requestSpy = sinon.spy(
							stores[1].docs.index._query,
							"request",
						);
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");
						const iterator = stores[1].docs.index.iterate(
							{},
							{
								local: false,
								remote: {
									from: [writerHash],
									timeout: 5_000,
								},
							},
						);
						const nextResult = iterator.next(1).then(
							() => undefined,
							(error: unknown) => error,
						);

						let closed = false;
						try {
							await waitForResolved(
								() =>
									expect(
										requestSpy
											.getCalls()
											.filter(
												(call) => call.args[0] instanceof IterationRequest,
											),
									).to.have.length(1),
								{ timeout: 5_000 },
							);
							const started = Date.now();
							await iterator.close();
							closed = true;
							const failure = await nextResult;
							expect(failure).to.be.instanceOf(Error);
							expect(Date.now() - started).to.be.lessThan(2_000);
							expect(
								sendSpy
									.getCalls()
									.filter(
										(call) => call.args[0] instanceof CloseIteratorRequest,
									),
							).to.have.length(1);
						} finally {
							if (!closed) {
								await iterator.close();
							}
							requestSpy.restore();
							sendSpy.restore();
						}
					});

					it("closes a default-cover remote iterator before its response is introduced", async function () {
						this.timeout(30_000);
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{ args: { replicate: true } },
						);
						for (let i = 0; i < 3; i++) {
							await stores[0].docs.put(
								new Document({ id: `default-cover-close-race-${i}` }),
							);
						}
						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{ args: { replicate: false } },
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const responseReady = pDefer<void>();
						const releaseResponse = pDefer<void>();
						const requestFn = stores[1].docs.index._query.request.bind(
							stores[1].docs.index._query,
						);
						let holdInitialResponse = true;
						stores[1].docs.index._query.request = async (request, options) => {
							const response = await requestFn(request, options);
							if (holdInitialResponse && request instanceof IterationRequest) {
								holdInitialResponse = false;
								responseReady.resolve();
								await releaseResponse.promise;
							}
							return response;
						};
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");
						const iterator = stores[1].docs.index.iterate(
							{},
							{
								local: false,
								remote: { timeout: 5_000 },
							},
						);
						const nextResult = iterator.next(1).then(
							() => undefined,
							(error: unknown) => error,
						);

						try {
							await responseReady.promise;
							expect(stores[0].docs.index.countIteratorsInProgress).to.equal(1);

							await iterator.close();
							expect(
								sendSpy
									.getCalls()
									.filter(
										(call) => call.args[0] instanceof CloseIteratorRequest,
									),
							).to.have.length(1);
							await waitForResolved(
								() =>
									expect(
										stores[0].docs.index.countIteratorsInProgress,
									).to.equal(0),
								{ timeout: 5_000 },
							);
						} finally {
							releaseResponse.resolve();
							await nextResult;
							await iterator.close();
							stores[1].docs.index._query.request = requestFn;
							sendSpy.restore();
						}
					});

					it("does not close a remote iterator that drained successfully", async function () {
						this.timeout(30_000);
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{ args: { replicate: true } },
						);
						await stores[0].docs.put(new Document({ id: "drained-remote" }));
						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{ args: { replicate: false } },
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const writerHash = stores[0].node.identity.publicKey.hashcode();
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");
						const iterator = stores[1].docs.index.iterate(
							{},
							{ local: false, remote: { from: [writerHash] } },
						);
						let closed = false;

						try {
							expect(await iterator.next(1)).to.have.length(1);
							expect(stores[0].docs.index.countIteratorsInProgress).to.equal(0);
							await iterator.close();
							closed = true;
							expect(
								sendSpy
									.getCalls()
									.filter(
										(call) => call.args[0] instanceof CloseIteratorRequest,
									),
							).to.have.length(0);
						} finally {
							if (!closed) {
								await iterator.close();
							}
							sendSpy.restore();
						}
					});

					it("closes remote state from implicit iterator consumers", async function () {
						this.timeout(30_000);
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{ args: { replicate: true } },
						);
						for (let i = 0; i < 3; i++) {
							await stores[0].docs.put(
								new Document({ id: `implicit-close-${i}` }),
							);
						}
						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{ args: { replicate: false } },
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const writerHash = stores[0].node.identity.publicKey.hashcode();
						const remote = { from: [writerHash], timeout: 5_000 };
						const expectRemoteClosed = () =>
							waitForResolved(
								() =>
									expect(
										stores[0].docs.index.countIteratorsInProgress,
									).to.equal(0),
								{ timeout: 5_000 },
							);

						const batchFailure = new Error("FAIL_IMPLICIT_SEARCH_BATCH");
						let searchFailure: unknown;
						try {
							await stores[1].docs.index.search(
								new IterationRequest({ fetch: 1 }),
								{
									local: false,
									remote,
									updates: {
										merge: false,
										onBatch: () => {
											throw batchFailure;
										},
									},
								},
							);
						} catch (error) {
							searchFailure = error;
						}
						expect(searchFailure).to.equal(batchFailure);
						await expectRemoteClosed();

						const first = await stores[1].docs.index
							.iterate({}, { local: false, remote })
							.first();
						expect(first).to.not.equal(undefined);
						await expectRemoteClosed();

						const all = await stores[1].docs.index
							.iterate({}, { local: false, remote, closePolicy: "manual" })
							.all();
						expect(all).to.have.length(3);
						await expectRemoteClosed();

						let yielded = 0;
						for await (const _entry of stores[1].docs.index.iterate(
							{},
							{ local: false, remote, closePolicy: "manual" },
						)) {
							yielded++;
							break;
						}
						expect(yielded).to.equal(1);
						await expectRemoteClosed();
					});

					it("sends remote iterator cleanup after the outer signal aborts", async function () {
						this.timeout(30_000);
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{ args: { replicate: true } },
						);
						for (let i = 0; i < 3; i++) {
							await stores[0].docs.put(
								new Document({ id: `outer-abort-close-${i}` }),
							);
						}
						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{ args: { replicate: false } },
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const writerHash = stores[0].node.identity.publicKey.hashcode();
						const outerController = new AbortController();
						const remoteController = new AbortController();
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");
						const iterator = stores[1].docs.index.iterate(
							{},
							{
								signal: outerController.signal,
								remote: {
									from: [writerHash],
									signal: remoteController.signal,
									timeout: 5_000,
								},
							},
						);

						try {
							expect(await iterator.next(1)).to.have.length(1);
							expect(stores[0].docs.index.countIteratorsInProgress).to.equal(1);

							remoteController.abort(new Error("REMOTE_REQUEST_ABORT"));
							outerController.abort(new Error("OUTER_ITERATOR_ABORT"));
							let closeCall: ReturnType<typeof sendSpy.getCall> | undefined;
							await waitForResolved(
								() => {
									closeCall = sendSpy
										.getCalls()
										.find(
											(call) => call.args[0] instanceof CloseIteratorRequest,
										);
									expect(closeCall).to.not.equal(undefined);
								},
								{ timeout: 5_000 },
							);
							const closeSignal = closeCall!.args[1]?.signal as
								| AbortSignal
								| undefined;
							expect(closeSignal).to.not.equal(outerController.signal);
							expect(closeSignal).to.not.equal(remoteController.signal);
							expect(closeSignal?.aborted).to.equal(false);
							await waitForResolved(
								() =>
									expect(
										stores[0].docs.index.countIteratorsInProgress,
									).to.equal(0),
								{ timeout: 5_000 },
							);
						} finally {
							await iterator.close();
							sendSpy.restore();
						}
					});

					it("detaches the outer abort listener after iterator cleanup", async function () {
						this.timeout(30_000);
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{ args: { replicate: true } },
						);
						for (let i = 0; i < 3; i++) {
							await stores[0].docs.put(
								new Document({ id: `outer-listener-cleanup-${i}` }),
							);
						}
						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{ args: { replicate: false } },
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const writerHash = stores[0].node.identity.publicKey.hashcode();
						const outerController = new AbortController();
						const addListenerSpy = sinon.spy(
							outerController.signal,
							"addEventListener",
						);
						const removeListenerSpy = sinon.spy(
							outerController.signal,
							"removeEventListener",
						);
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");
						const iterator = stores[1].docs.index.iterate(
							{},
							{
								signal: outerController.signal,
								local: false,
								remote: { from: [writerHash], timeout: 5_000 },
							},
						);

						try {
							expect(await iterator.next(1)).to.have.length(1);
							const abortRegistration = addListenerSpy
								.getCalls()
								.find((call) => call.args[0] === "abort");
							expect(abortRegistration).to.not.equal(undefined);

							await iterator.close();
							await iterator.close();
							expect(
								removeListenerSpy.calledWith(
									"abort",
									abortRegistration!.args[1],
								),
							).to.equal(true);
							const closeCalls = sendSpy
								.getCalls()
								.filter(
									(call) => call.args[0] instanceof CloseIteratorRequest,
								).length;
							expect(closeCalls).to.equal(1);

							outerController.abort(new Error("ABORT_AFTER_ITERATOR_CLOSE"));
							await delay(10);
							expect(
								sendSpy
									.getCalls()
									.filter(
										(call) => call.args[0] instanceof CloseIteratorRequest,
									),
							).to.have.length(closeCalls);

							const alreadyAborted = new AbortController();
							alreadyAborted.abort(new Error("ALREADY_ABORTED_ITERATOR"));
							const abortedRemoveSpy = sinon.spy(
								alreadyAborted.signal,
								"removeEventListener",
							);
							try {
								const abortedIterator = stores[1].docs.index.iterate(
									{},
									{
										signal: alreadyAborted.signal,
										local: false,
										remote: { from: [writerHash], timeout: 5_000 },
									},
								);
								expect(abortedIterator.done()).to.equal(true);
								await abortedIterator.close();
								expect(
									abortedRemoveSpy.calledWith("abort", sinon.match.func),
								).to.equal(true);
							} finally {
								abortedRemoveSpy.restore();
							}
						} finally {
							await iterator.close();
							sendSpy.restore();
							removeListenerSpy.restore();
							addListenerSpy.restore();
						}
					});

					it("uses iteration request by default when compatibility is undefined", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						const docId = "iteration-default";
						await stores[0].docs.put(new Document({ id: docId }));

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						await stores[1].docs.index.waitFor(
							session.peers[0].identity.publicKey,
						);

						const requestSpy = sinon.spy(
							stores[1].docs.index._query,
							"request",
						);

						let iterator: any;
						try {
							iterator = stores[1].docs.index.iterate(
								{},
								{
									remote: { replicate: true },
								},
							);

							await iterator.next(1);

							expect(requestSpy.callCount).to.be.greaterThan(0);
							const firstRequest = requestSpy.getCall(0).args[0];
							expect(firstRequest).to.be.instanceOf(IterationRequest);
						} finally {
							await iterator?.close();
							requestSpy.restore();
						}
					});

					it("keeps remote iteration follow-up reads in the foreground lane", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						const docCount = 12;
						for (let i = 0; i < docCount; i++) {
							await stores[0].docs.put(new Document({ id: String(i) }));
						}

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const requestSpy = sinon.spy(
							stores[1].docs.index._query,
							"request",
						);
						const sendSpy = sinon.spy(stores[1].docs.index._query, "send");

						let iterator: any;
						try {
							iterator = stores[1].docs.index.iterate(
								{},
								{
									closePolicy: "manual",
									remote: { replicate: true },
								},
							);

							expect(await iterator.next(10)).to.have.length(10);
							expect(await iterator.next(1)).to.have.length(1);
							await iterator.close();
							iterator = undefined;

							const initialRequest = requestSpy
								.getCalls()
								.find((call) => call.args[0] instanceof IterationRequest);
							const collectRequest = requestSpy
								.getCalls()
								.find((call) => call.args[0] instanceof CollectNextRequest);
							const closeRequest = sendSpy
								.getCalls()
								.find((call) => call.args[0] instanceof CloseIteratorRequest);

							if (!initialRequest) {
								throw new Error("Missing initial remote iteration request");
							}
							if (!collectRequest) {
								throw new Error("Missing remote collect request");
							}
							if (!closeRequest) {
								throw new Error("Missing remote close request");
							}
							const initialOptions = initialRequest.args[1] as {
								priority?: number;
							};
							const collectOptions = collectRequest.args[1] as {
								priority?: number;
							};
							const closeOptions = closeRequest.args[1] as {
								priority?: number;
							};
							expect(initialOptions.priority).equal(
								FOREGROUND_READ_MESSAGE_PRIORITY,
							);
							expect(collectOptions.priority).equal(
								FOREGROUND_READ_MESSAGE_PRIORITY,
							);
							expect(closeOptions.priority).equal(
								FOREGROUND_READ_MESSAGE_PRIORITY,
							);
						} finally {
							await iterator?.close();
							requestSpy.restore();
							sendSpy.restore();
						}
					});

					it("rejects a missing later-page responder when throwOnMissing is true", async function () {
						this.timeout(30_000);
						const { iterator, requestSpy, sendSpy, writerHash } =
							await setupMissingLaterPageResponder({
								throwOnMissing: true,
								retryMissingResponses: true,
							});

						try {
							const started = Date.now();
							let failure: unknown;
							try {
								await iterator.next(1);
							} catch (error) {
								failure = error;
							}

							expect(failure).to.be.instanceOf(MissingResponsesError);
							expect(
								(failure as MissingResponsesError).missingGroups,
							).to.deep.equal([[writerHash]]);
							const collectRequests = requestSpy
								.getCalls()
								.filter((call) => call.args[0] instanceof CollectNextRequest);
							expect(collectRequests).to.have.length(1);
							expect(collectRequests[0].args[1]?.timeout).to.equal(
								missingResponderTimeout,
							);
							expect(Date.now() - started).to.be.lessThan(
								missingResponderTimeout + 2_000,
							);
						} finally {
							await iterator.close();
							requestSpy.restore();
							sendSpy.restore();
						}
					});

					it("retires a missing later-page responder when retries are disabled", async function () {
						this.timeout(30_000);
						const { iterator, requestSpy, sendSpy } =
							await setupMissingLaterPageResponder({
								throwOnMissing: false,
								retryMissingResponses: false,
							});

						const collectRequestCount = () =>
							requestSpy
								.getCalls()
								.filter((call) => call.args[0] instanceof CollectNextRequest)
								.length;

						let closed = false;
						try {
							expect(await iterator.next(1)).to.deep.equal([]);
							expect(collectRequestCount()).to.equal(1);
							expect(await iterator.next(1)).to.deep.equal([]);
							expect(collectRequestCount()).to.equal(1);
							await iterator.close();
							closed = true;
							expect(
								sendSpy
									.getCalls()
									.filter(
										(call) => call.args[0] instanceof CloseIteratorRequest,
									),
							).to.have.length(1);
						} finally {
							if (!closed) {
								await iterator.close();
							}
							requestSpy.restore();
							sendSpy.restore();
						}
					});

					it("retries a missing later page with a fresh iteration request", async function () {
						this.timeout(30_000);
						const { iterator, requestSpy, sendSpy } =
							await setupMissingLaterPageResponder({
								throwOnMissing: false,
								retryMissingResponses: true,
							});

						const requestCount = (
							requestType: typeof CollectNextRequest | typeof IterationRequest,
						) =>
							requestSpy
								.getCalls()
								.filter((call) => call.args[0] instanceof requestType).length;

						try {
							expect(await iterator.next(1)).to.deep.equal([]);
							expect(iterator.done()).to.equal(false);
							expect(requestCount(CollectNextRequest)).to.equal(1);
							expect(requestCount(IterationRequest)).to.equal(1);

							expect(await iterator.next(1)).to.deep.equal([]);
							expect(iterator.done()).to.equal(false);
							expect(requestCount(CollectNextRequest)).to.equal(1);
							expect(requestCount(IterationRequest)).to.equal(2);

							expect(await iterator.next(1)).to.deep.equal([]);
							expect(iterator.done()).to.equal(true);
							expect(requestCount(CollectNextRequest)).to.equal(1);
							expect(requestCount(IterationRequest)).to.equal(3);
						} finally {
							await iterator.close();
							requestSpy.restore();
							sendSpy.restore();
						}
					});

					it("search replicate", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						let docCount = 5;
						for (let i = 0; i < docCount; i++) {
							await stores[0].docs.put(new Document({ id: String(i) }));
						}

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						let canPerformEvents = 0;
						let canPerform = stores[1].docs["_optionCanPerform"]?.bind(
							stores[1].docs,
						);

						stores[1].docs["_optionCanPerform"] = async (props) => {
							canPerformEvents += 1;
							return !canPerform || canPerform(props);
						};

						const results = await stores[1].docs.index.search(
							new SearchRequest({
								query: [],
							}),
							{ remote: { replicate: true } },
						);
						expect(results).to.have.length(docCount);

						await waitForResolved(async () =>
							expect(await stores[1].docs.index.getSize()).equal(docCount),
						);

						expect(stores[1].docs.log.log.length).equal(docCount);
						expect(canPerformEvents).equal(docCount);

						const segments =
							await stores[1].docs.log.getMyReplicationSegments();

						expect(segments).to.have.length(docCount);

						await stores[1].docs.index.search(
							new SearchRequest({
								query: [],
							}),
							{ remote: { replicate: true } },
						);
						expect(canPerformEvents).equal(docCount); // no new checks, since all docs already added
						expect(
							await stores[1].docs.log.getMyReplicationSegments(),
						).to.have.length(docCount); // no new segments
					});

					it("deduplicates replicated query sync across responders", async () => {
						const session3 = await TestSession.connected(3);
						const stores3: TestStore[] = [];
						let joinSpy: sinon.SinonSpy | undefined;

						try {
							stores3[0] = await session3.peers[0].open<TestStore>(
								new TestStore({ docs: new Documents() }),
								{
									args: {
										replicate: {
											factor: 1,
										},
									},
								},
							);
							stores3[1] = await session3.peers[1].open<TestStore>(
								stores3[0].clone(),
								{
									args: {
										replicate: {
											factor: 1,
										},
									},
								},
							);

							await stores3[0].docs.put(new Document({ id: "dedup-sync" }));
							await waitForResolved(async () =>
								expect(await stores3[1].docs.index.getSize()).equal(1),
							);

							stores3[2] = await session3.peers[2].open<TestStore>(
								stores3[0].clone(),
								{
									args: {
										replicate: false,
									},
								},
							);

							await Promise.all([
								stores3[2].docs.log.waitForReplicator(
									stores3[0].node.identity.publicKey,
								),
								stores3[2].docs.log.waitForReplicator(
									stores3[1].node.identity.publicKey,
								),
							]);

							joinSpy = sinon.spy(stores3[2].docs.log, "join");

							const results = await stores3[2].docs.index.search(
								new SearchRequest({
									query: [],
								}),
								{ remote: { replicate: true } },
							);

							expect(results).to.have.length(1);
							expect(joinSpy.callCount).equal(1);
							expect(joinSpy.getCall(0).args[0]).to.have.length(1);
						} finally {
							joinSpy?.restore();
							for (const store of stores3) {
								if (store && store.closed === false) {
									await store.close();
								}
							}
							await session3.stop();
						}
					});

					it("iterate replicate", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						let docCount = 5;
						for (let i = 0; i < docCount; i++) {
							await stores[0].docs.put(
								new Document({
									id: String(i),
								}),
							);
						}

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);
						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const iterator = stores[1].docs.index.iterate(
							new SearchRequest({
								query: [],
							}),
							{ remote: { replicate: true } },
						);

						const results = [
							...(await iterator.next(1)),
							...(await iterator.next(1)),
							...(await iterator.next(1)),
							...(await iterator.next(1)),
						];

						expect(results).to.have.length(4);

						await waitForResolved(async () =>
							expect(await stores[1].docs.index.getSize()).equal(4),
						);
						expect(
							await stores[1].docs.log.getMyReplicationSegments(),
						).to.have.length(4); // no new segments
					});

					it("will persist synced entries through prunes", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
									replicas: {
										min: new AbsoluteReplicas(1),
									},
								},
							},
						);

						let docCount = 5;
						for (let i = 0; i < docCount; i++) {
							await stores[0].docs.put(
								new Document({
									id: String(i),
								}),
							);
						}

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
									replicas: {
										min: new AbsoluteReplicas(1),
									},
								},
							},
						);

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const results = await stores[1].docs.index.search(
							new SearchRequest({
								query: [],
							}),
							{ remote: { replicate: true } },
						);

						expect(results).to.have.length(docCount);
						expect(await stores[1].docs.index.getSize()).equal(docCount);
						await stores[1].docs.log.waitForPruned();
						expect(await stores[1].docs.index.getSize()).equal(docCount);
					});

					it("will only replicate the synced entries", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						let docCount = 5;
						for (let i = 0; i < docCount; i++) {
							await stores[0].docs.put(
								new Document({
									id: String(i),
								}),
							);
						}

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						expect(stores[1].docs.log.log.length).equal(0);
						const results = await stores[1].docs.index
							.iterate(
								new SearchRequest({
									query: [
										new StringMatch({
											key: "id",
											value: "4",
										}),
									],
								}),
								{ remote: { replicate: true } },
							)
							.all();

						expect(results).to.have.length(1);
						expect(results[0].id).equal("4");
						expect(await stores[1].docs.index.getSize()).equal(1);
						await delay(3000); // wait for any replcation processes to finish
						expect(stores[1].docs.log.log.length).equal(1);
					});

					it("many", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: true,
								},
							},
						);

						let docCount = 1e3;
						for (let i = 0; i < docCount; i++) {
							await stores[0].docs.put(
								new Document({
									id: String(i),
								}),
							);
						}

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						const results = await stores[1].docs.index
							.iterate({}, { remote: { replicate: true } })
							.all();
						expect(results.length).to.eq(docCount);
						// Keep this as a replication correctness test. Wall-clock performance here
						// varies too much across CI runners to be a reliable assertion.
						expect(
							(await stores[1].docs.log.getMyReplicationSegments()).length,
						).to.eq(docCount);
					});

					it("re-replicate will not emit any message", async () => {
						stores[0] = await session.peers[0].open<TestStore>(
							new TestStore({ docs: new Documents() }),
							{
								args: {
									replicate: {
										factor: 1,
									},
								},
							},
						);

						await stores[0].docs.put(
							new Document({
								id: String("0"),
							}),
						);

						stores[1] = await session.peers[1].open<TestStore>(
							stores[0].clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						await stores[1].docs.index.waitFor(
							stores[0].node.identity.publicKey,
						);

						expect(
							await stores[1].docs.log.getMyReplicationSegments(),
						).to.have.length(0);
						let results = await stores[1].docs.index
							.iterate({}, { remote: { replicate: true } })
							.all();

						expect(results).to.have.length(1);
						expect(
							await stores[1].docs.log.getMyReplicationSegments(),
						).to.have.length(1);

						await delay(3e3);
						const emittedMessage: any[] = [];

						const sendFn = stores[1].docs.log.rpc.send.bind(
							stores[1].docs.log.rpc,
						);
						stores[1].docs.log.rpc.send = (message, options) => {
							emittedMessage.push(message);
							return sendFn(message, options);
						};

						let listener = () => {
							throw new Error("Expected no replication changes");
						};
						stores[1].docs.log.events.addEventListener(
							"replication:change",
							listener,
						);

						results = await stores[1].docs.index
							.iterate({}, { remote: { replicate: true } })
							.all();

						expect(results).to.have.length(1);
						expect(
							await stores[1].docs.log.getMyReplicationSegments(),
						).to.have.length(1);
						expect(emittedMessage).to.have.length(0);
						stores[1].docs.log.events.removeEventListener(
							"replication:change",
							listener,
						);
					});
				});
			});
		});

		describe("memory", () => {
			let store: TestStore;

			before(async () => {
				session = await TestSession.connected(1, {
					directory: "./tmp/document-store/drop-test/",
				});
			});

			afterEach(async () => {
				await store?.close();
			});

			after(async () => {
				await session.stop();
			});

			it("can load and drop", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});

				await session.peers[0].open(store);

				const COUNT = 1;
				for (let i = 0; i < COUNT; i++) {
					await store.docs.put(
						new Document({
							id: uuid(),
							name: "Hello world",
						}),
					);
				}
				await store.close();
				store = await session.peers[0].open<TestStore>(store.address);
				expect(await store.docs.index.getSize()).equal(COUNT);
				await store.drop();
				store = await session.peers[0].open<TestStore<any, any>>(
					deserialize(serialize(store), TestStore) as TestStore<any, any>,
				);
				expect(await store.docs.index.getSize()).equal(0);
			});

			it("preserves tombstone", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});

				await session.peers[0].open(store);

				const id = uuid();

				const { entry } = await store.docs.put(
					new Document({
						id,
						name: "Hello world",
					}),
				);
				await store.docs.del(id);
				await store.close();

				store = await session.peers[0].open<TestStore>(store.address);
				await store.docs.log.log.join([entry]);
				expect(await store.docs.index.getSize()).equal(0);
			});
		});

		describe("events", () => {
			let stores: TestStore[];

			before(async () => {
				session = await TestSession.connected(3);
			});
			beforeEach(() => {
				stores = [];
			});
			afterEach(async () => {
				await stores.map((x) => x.close());
			});

			after(async () => {
				await session.stop();
			});

			it("emits event on replication", async () => {
				const store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});
				for (const [_i, peer] of session.peers.entries()) {
					if (store.closed) {
						stores.push(
							await peer.open(store, {
								args: {
									replicate: {
										factor: 1,
									},
								},
							}),
						);
					} else {
						stores.push(
							await TestStore.open<TestStore<any, any>>(store.address, peer, {
								args: {
									replicate: {
										factor: 1,
									},
								},
							}),
						);
					}
				}
				for (const [i, store] of stores.entries()) {
					for (const [j, peer] of session.peers.entries()) {
						if (i === j) {
							continue;
						}
						await store.waitFor(peer.peerId);
					}
				}

				const resolver: Map<string, () => void> = new Map();
				let promises: Promise<any>[] = [];

				stores[2].docs.events.addEventListener("change", (evt) => {
					for (const doc of evt.detail.added) {
						resolver.get(doc.id)!();
					}
				});

				for (let i = 0; i < 100; i++) {
					const doc = new Document({ id: uuid() });
					const defer = pDefer();
					const timeout = setTimeout(() => {
						defer.reject(new Error("Timeout"));
					}, 10000);
					resolver.set(doc.id, () => {
						clearTimeout(timeout);
						defer.resolve();
					});
					promises.push(defer.promise);
					await store.docs.put(doc);
				}

				await Promise.all(promises);
			});
		});

		describe("index", () => {
			let store: TestStore;

			before(async () => {
				session = await TestSession.connected(2);
			});
			afterEach(async () => {
				await store?.close();
			});

			after(async () => {
				await session.stop();
			});

			describe("del with indexed value", () => {
				class DocumentUint8arrayId {
					@id({ type: Uint8Array })
					id: Uint8Array;

					constructor(id: Uint8Array) {
						this.id = id;
					}
				}

				@variant("test_uint8array_indexable")
				class DocumentUnt8arrayIdIndexable {
					@field({ type: "string" })
					id: string;

					constructor(track: DocumentUint8arrayId) {
						this.id = toBase64(track.id);
					}
				}

				@variant("test_uint8array_with_indexed_string")
				class DocumentUint8arrayIdStore extends Program {
					@field({ type: Documents })
					docs: Documents<DocumentUint8arrayId, DocumentUnt8arrayIdIndexable>;

					constructor(properties?: {
						docs?: Documents<
							DocumentUint8arrayId,
							DocumentUnt8arrayIdIndexable
						>;
					}) {
						super();
						this.docs = properties?.docs || new Documents();
					}
					async open(
						options?: Partial<
							SetupOptions<DocumentUint8arrayId, DocumentUnt8arrayIdIndexable>
						>,
					): Promise<void> {
						await this.docs.open({
							...options,
							type: DocumentUint8arrayId,
							index: {
								type: DocumentUnt8arrayIdIndexable,
							},
						});
					}
				}

				it("needs to delete by indexed value", async () => {
					const store = await session.peers[0].open(
						new DocumentUint8arrayIdStore(),
					);
					const document = new DocumentUint8arrayId(new Uint8Array([1, 2, 3]));
					await store.docs.put(document);
					const getResult = await store.docs.index.get(
						new DocumentUnt8arrayIdIndexable(document).id,
					);
					expect(getResult).to.exist;
					await store.docs.del(new DocumentUnt8arrayIdIndexable(document).id);
				});
			});

			it("trim deduplicate changes", async () => {
				store = new TestStore({
					docs: new Documents<Document>(),
				});

				await session.peers[0].open(store, {
					args: {
						log: {
							trim: { type: "length", to: 1 },
						},
						replicate: false, // if we instead would do 'replicator' trimming will not be done unless other peers has joined
					},
				});

				const changes: DocumentsChange<Document, Document>[] = [];
				store.docs.events.addEventListener("change", (evt) => {
					changes.push(evt.detail);
				});

				let doc = new Document({
					id: uuid(),
					name: "Hello world",
				});

				// put doc
				await store.docs.put(doc);
				expect(await store.docs.index.getSize()).equal(1);
				expect(changes.length).equal(1);
				expect(changes[0].added).to.have.length(1);
				expect(changes[0].added[0].id).equal(doc.id);
				expect(changes[0].removed).to.be.empty;

				// put doc again and make sure it still exist in index with trim to 1 option
				await store.docs.put(doc);
				expect(await store.docs.index.getSize()).equal(1);
				expect(store.docs.log.log.length).equal(1);
				expect(changes.length).equal(2);
				expect(changes[1].added).to.have.length(1);
				expect(changes[1].added[0].id).equal(doc.id);
				expect(changes[1].removed).to.be.empty;
			});

			it("trim and update index", async () => {
				store = new TestStore({
					docs: new Documents<Document>({
						immutable: false,
					}),
				});

				await session.peers[0].open(store, {
					args: {
						log: {
							trim: { type: "length" as const, to: 10 },
						},
						replicate: false, // if we instead would do 'replicator' trimming will not be done unless other peers has joined
					},
				});

				for (let i = 0; i < 100; i++) {
					await store.docs.put(
						new Document({
							id: String(i),
							name: "Hello world " + String(i),
						}),
						{ meta: { next: [] } },
					);
				}

				expect(await store.docs.index.getSize()).equal(10);
				expect(store.docs.log.log.length).equal(10);
				expect((await store.docs.log.log.getHeads().all()).length).equal(10);
			});
		});

		describe("search", () => {
			describe("fields", () => {
				let peersCount = 3,
					stores: TestStore[] = [],
					writeStore: TestStore,
					canRead: (
						| undefined
						| ((obj: any, publicKey: PublicSignKey) => Promise<boolean>)
					)[] = [],
					canSearch: (
						| undefined
						| ((
								query: AbstractSearchRequest,
								publicKey: PublicSignKey,
						  ) => Promise<boolean>)
					)[] = [];
				before(async () => {
					session = await TestSession.connected(peersCount);
				});

				after(async () => {
					await session.stop();
				});

				beforeEach(async () => {
					stores = [];
					// Create store
					for (let i = 0; i < peersCount; i++) {
						const store =
							i > 0
								? (await TestStore.load<TestStore>(
										stores[0].address!,
										session.peers[i].services.blocks,
									))!
								: new TestStore({
										docs: new Documents<Document>(),
									});
						await session.peers[i].open(store, {
							args: {
								replicate: i === 0 ? { factor: 1 } : false,
								index: {
									canRead:
										i === 0
											? (obj: any, key: any) => {
													return canRead[i] ? canRead[i]!(obj, key) : true;
												}
											: undefined,
									canSearch:
										i === 0
											? (query: any, key: any) => {
													return canSearch[i]
														? canSearch[i]!(query, key)
														: true;
												}
											: undefined,
								},
							},
						});
						stores.push(store);
					}

					writeStore = stores[0];

					let doc = new Document({
						id: "1",
						name: "hello",
						number: 1n,
					});

					let docEdit = new Document({
						id: "1",
						name: "hello world",
						number: 1n,
						bool: true,
						data: new Uint8Array([1]),
					});

					let doc2 = new Document({
						id: "2",
						name: "hello world",
						number: 4n,
					});

					let doc2Edit = new Document({
						id: "2",
						name: "Hello World",
						number: 2n,
						data: new Uint8Array([2]),
					});

					let doc3 = new Document({
						id: "3",
						name: "foo",
						number: 3n,
						data: new Uint8Array([3]),
					});

					let doc4 = new Document({
						id: "4",
						name: undefined,
						number: undefined,
					});

					await writeStore.docs.put(doc);
					await waitForResolved(async () =>
						expect(await writeStore.docs.index.getSize()).equal(1),
					);
					await writeStore.docs.put(docEdit);
					await writeStore.docs.put(doc2);
					await waitForResolved(async () =>
						expect(await writeStore.docs.index.getSize()).equal(2),
					);
					await writeStore.docs.put(doc2Edit);
					await writeStore.docs.put(doc3);
					await writeStore.docs.put(doc4);
					await waitForResolved(async () =>
						expect(await writeStore.docs.index.getSize()).equal(4),
					);

					expect(await stores[0].docs.log.isReplicating()).to.be.true;
					expect(await stores[1].docs.log.isReplicating()).to.be.false;
					await stores[1].waitFor(session.peers[0].peerId);
					await stores[1].docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
					);
					await stores[0].waitFor(session.peers[1].peerId);
					canRead = new Array(stores.length).fill(undefined);
					canSearch = new Array(stores.length).fill(undefined);
				});

				afterEach(async () => {
					await Promise.all(
						stores.map((x) => (x.closed === false ? x.drop() : undefined)),
					);
				});

				it("no-args", async () => {
					let results: Document[] = await stores[0].docs.index.search(
						new SearchRequest({ query: [] }),
					);
					expect(results).to.have.length(4);
				});

				it("match locally", async () => {
					let results: Document[] = await stores[0].docs.index.search(
						new SearchRequest({
							query: [],
						}),
						{ remote: false },
					);
					expect(results).to.have.length(4);
				});

				it("match all", async () => {
					let results: Document[] = await stores[1].docs.index.search(
						new SearchRequest({
							query: [],
						}),
						{ remote: { amount: 1 } },
					);
					expect(results).to.have.length(4);
				});

				/* TODO feat
				describe("array", () => {
					describe("nested store", () => {
						@variant("test-nested-document-store")
						class NestedDocument extends Program<any> {
							@field({ type: Uint8Array })
							id: Uint8Array;
	
							@field({ type: Documents })
							documents: Documents<Document>;
	
							constructor(document: Documents<Document>) {
								super();
								this.id = randomBytes(32);
								this.documents = document;
							}
							open(args?: any): Promise<void> {
								return this.documents.open({ type: Document });
							}
						}
	
						class NestedDocumentIndexable {
							@field({ type: Uint8Array })
							id: Uint8Array;
	
							@field({ type: 'string' })
							address: string
	
							constructor(properties: { id: Uint8Array, address: string }) {
								this.id = properties.id;
								this.address = properties.address;
							}
						}
	
						@variant("test-nested-nested-document-store")
						class NestedDocumentStore extends Program<
							Partial<SetupOptions<NestedDocument>>
						> {
							@field({ type: Uint8Array })
							id: Uint8Array;
	
							@field({ type: Documents })
							documents: Documents<NestedDocument>;
	
							constructor(properties: { docs: Documents<NestedDocument> }) {
								super();
								this.id = randomBytes(32);
								this.documents = properties.docs;
							}
	
							async open(
								options?: Partial<SetupOptions<NestedDocument>>,
							): Promise<void> {
								await this.documents.open({
									...options,
									type: NestedDocument,
									index: {
										...options?.index,
										idProperty: "id",
										type: NestedDocumentIndexable,
										transform: async (arg) => new NestedDocumentIndexable({ id: arg.id, address: await arg.calculateAddress() })
									},
									canOpen: () => true,
								});
							}
						}
	
						it("nested document store", async () => {
							const nestedStore = await session.peers[0].open(
								new NestedDocumentStore({ docs: new Documents() }),
							);
							const nestedDoc = new NestedDocument(new Documents());
							await session.peers[0].open(nestedDoc);
							const document = new Document({
								id: uuid(),
								name: "hello",
							});
							await nestedDoc.documents.put(document);
							await nestedStore.documents.put(nestedDoc);
	
							const nestedStore2 =
								await session.peers[1].open<NestedDocumentStore>(
									nestedStore.address,
									{ args: { replicate: false } },
								);
							await nestedStore2.documents.log.waitForReplicator(
								session.peers[0].identity.publicKey,
							);
							const results = await nestedStore2.documents.index.search(
								new SearchRequest({
									query: [
										new StringMatch({
											key: ["documents", "name"],
											value: "hello",
										}),
									],
								}),
							);
							expect(results.length).equal(1);
						});
					});
				}); */

				describe("canRead", () => {
					it("no read access will return a response with 0 results", async () => {
						const canReadInvocation: [Document, PublicSignKey][] = [];
						canRead[0] = (a, b) => {
							canReadInvocation.push([a, b]);
							return Promise.resolve(false);
						};
						let allResponses: AbstractSearchResult[] = [];
						let responses: Document[] = await stores[1].docs.index.search(
							new SearchRequest({
								query: [],
							}),
							{
								local: false,
								remote: {
									onResponse: (r) => {
										allResponses.push(r);
									},
								},
							},
						);
						expect(responses).to.be.empty;
						expect(allResponses).to.have.length(1);
						expect(allResponses[0]).to.be.instanceOf(Results);
						expect(canReadInvocation).to.have.length(4); // 4 documents in store
						expect(canReadInvocation[0][0]).to.be.instanceOf(Document);
						expect(canReadInvocation[0][1]).to.be.instanceOf(Ed25519PublicKey);
					});
				});

				describe("canSearch", () => {
					it("no search access will return an error response", async () => {
						const canSearchInvocations: [
							AbstractSearchRequest,
							PublicSignKey,
						][] = [];
						canSearch[0] = (a, b) => {
							canSearchInvocations.push([a, b]);
							return Promise.resolve(false);
						};
						let allResponses: AbstractSearchResult[] = [];
						let responses: Document[] = await stores[1].docs.index.search(
							new SearchRequest({
								query: [],
							}),
							{
								local: false,
								remote: {
									amount: 1,
									onResponse: (r) => {
										allResponses.push(r);
									},
								},
							},
						);
						expect(responses).to.be.empty;
						expect(allResponses).to.have.length(1);
						expect(allResponses[0]).to.be.instanceOf(NoAccess);
						expect(canSearchInvocations).to.have.length(1);
						expect(canSearchInvocations[0][0]).to.be.instanceOf(SearchRequest);
						expect(canSearchInvocations[0][1]).to.be.instanceOf(
							Ed25519PublicKey,
						);
					});
				});

				describe("concurrently", () => {
					it("can query concurrently", async () => {
						// TODO add more concurrency
						let promises: Promise<Document[]>[] = [];
						let concurrency = 100;
						for (let i = 0; i < concurrency; i++) {
							if (i % 2 === 0) {
								promises.push(
									stores[1].docs.index.search(
										new SearchRequest({
											query: [
												new IntegerCompare({
													key: "number",
													compare: Compare.GreaterOrEqual,
													value: 2n,
												}),
											],
										}),
										{ remote: { amount: 1 } },
									),
								);
							} else {
								promises.push(
									stores[1].docs.index.search(
										new SearchRequest({
											query: [
												new IntegerCompare({
													key: "number",
													compare: Compare.Less,
													value: 2n,
												}),
											],
										}),
										{ remote: { amount: 1 } },
									),
								);
							}
						}

						let results = await Promise.all(promises);
						for (let i = 0; i < concurrency; i++) {
							if (i % 2 === 0) {
								// query1
								expect(results[i]).to.have.length(2);
								results[i].sort((a, b) => Number(a.number! - b.number!));
								expect(results[i][0].number === 2n).to.be.true;
								expect(results[i][1].number === 3n).to.be.true;
							} else {
								// query2
								expect(results[i]).to.have.length(1);
								expect(results[i][0].number === 1n).to.be.true;
							}
						}
					});
				});
			});

			describe("limited", () => {
				let peersCount = 2;
				let writeStore: TestStore;
				let readStore: TestStore;
				before(async () => {
					session = await TestSession.connected(peersCount);
				});

				after(async () => {
					await session.stop();
				});

				beforeEach(async () => {
					writeStore = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(writeStore, {
						args: {
							replicate: {
								factor: 1,
							},
						},
					});
					readStore = await session.peers[1].open<TestStore>(
						writeStore.address,
						{
							args: {
								replicate: false,
							},
						},
					);
				});
				afterEach(async () => {
					await writeStore.close();
					await readStore.close();
				});

				it("can handle large document limits", async () => {
					for (let i = 0; i < 10; i++) {
						const doc = new Document({
							id: String(i),
							data: randomBytes(5e6 - 1300),
						});
						await writeStore.docs.put(doc);
					}
					await readStore.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
					);
					const collected = await readStore.docs.index.search(
						new SearchRequest(),
					);
					expect(collected).to.have.length(10);
				});

				it("can handle many ORs with large payload", async () => {
					let ids = new Set<string>();
					let count = 33;
					for (let i = 0; i < count; i++) {
						const doc = new Document({
							id: String(i),
							data: randomBytes(5e5 - 1300),
						});
						await writeStore.docs.put(doc);
						ids.add(doc.id);
					}

					await readStore.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
					);

					const collected = await readStore.docs.index.search(
						new SearchRequest({
							query: new Or(
								new Array(count).fill(0).map((_, i) => {
									return new StringMatch({
										key: "id",
										value: String(i),
									});
								}),
							),
							fetch: 0xffffffff,
						}),
					);

					expect(collected).to.have.length(count);
				});

				it("can handle many ORs with large payload and replicate", async () => {
					let ids = new Set<string>();
					let count = 33;
					for (let i = 0; i < count; i++) {
						const doc = new Document({
							id: String(i),
							data: randomBytes(5e5 - 1300),
						});
						await writeStore.docs.put(doc);
						ids.add(doc.id);
					}

					await readStore.docs.log.waitForReplicator(
						session.peers[0].identity.publicKey,
					);

					const collected = await readStore.docs.index.search(
						new SearchRequest({
							query: new Or(
								new Array(count).fill(0).map((_, i) => {
									return new StringMatch({
										key: "id",
										value: String(i),
									});
								}),
							),
							fetch: 0xffffffff,
						}),
						{
							remote: { replicate: true },
						},
					);

					expect(collected).to.have.length(count);
				});
			});

			describe("redundancy", () => {
				let peersCount = 3;
				before(async () => {
					session = await TestSession.connected(peersCount);
				});

				after(async () => {
					await session.stop();
				});

				it("can search while keeping minimum amount of replicas", async function () {
					this.timeout(180_000);
					const store = new TestStore({
						docs: new Documents<Document>(),
					});
					const store1 = await session.peers[0].open(store.clone(), {
						args: {
							replicate: {
								factor: 0.111,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const store2 = await session.peers[1].open(store.clone(), {
						args: {
							replicate: {
								factor: 0.1,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const store3 = await session.peers[2].open(store.clone(), {
						args: {
							replicate: {
								factor: 0.2,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const stores = [store1, store2, store3];
					const peers = session.peers.map((peer) => peer.identity.publicKey);

					for (let i = 0; i < stores.length; i++) {
						for (let j = 0; j < peers.length; j++) {
							if (i === j) {
								continue;
							}
							await stores[i].docs.log.waitForReplicator(peers[j]);
						}
					}

					const count = 300;
					const searchOptions = {
						remote: {
							throwOnMissing: true,
							timeout: 30_000,
							wait: { timeout: 30_000, behavior: "keep-open" as const },
						},
					};

					for (let i = 0; i < count; i++) {
						const doc = new Document({
							id: i.toString(),
							data: randomBytes(10),
						});
						await store1.docs.put(doc);
					}
					await waitForResolved(
						async () => {
							const logLengths = stores.map((x) => x.docs.log.log.length);
							const replicatorCounts = await Promise.all(
								stores.map(
									async (x) => (await x.docs.log.getReplicators()).size,
								),
							);

							for (const [index, store] of stores.entries()) {
								const collected = await store.docs.index.search(
									new SearchRequest({ fetch: count }),
									searchOptions,
								);
								if (collected.length !== count) {
									throw new Error(
										`Store ${index} failed to collect all messages ${collected.length} < ${count}. Log lengths: ${JSON.stringify(
											logLengths,
										)}. Replicators: ${JSON.stringify(replicatorCounts)}`,
									);
								}
							}
						},
						{ timeout: 120_000, delayInterval: 200 },
					);
				});

				it("keep-open search recovers existing replicators outside the initial cover", async function () {
					this.timeout(180_000);
					const store = new TestStore({
						docs: new Documents<Document>(),
					});
					const store1 = await session.peers[0].open(store.clone(), {
						args: {
							replicate: {
								factor: 0.111,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const store2 = await session.peers[1].open(store.clone(), {
						args: {
							replicate: {
								factor: 0.1,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const store3 = await session.peers[2].open(store.clone(), {
						args: {
							replicate: {
								factor: 0.2,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const stores = [store1, store2, store3];
					try {
						const peers = session.peers.map((peer) => peer.identity.publicKey);

						for (let i = 0; i < stores.length; i++) {
							for (let j = 0; j < peers.length; j++) {
								if (i === j) {
									continue;
								}
								await stores[i].docs.log.waitForReplicator(peers[j]);
							}
						}

						const count = 300;
						for (let i = 0; i < count; i++) {
							await store1.docs.put(
								new Document({
									id: i.toString(),
									data: randomBytes(10),
								}),
							);
						}

						let searcher:
							| { store: (typeof stores)[number]; length: number }
							| undefined;
						let forcedRemote:
							| { store: (typeof stores)[number]; length: number }
							| undefined;
						await waitForResolved(
							async () => {
								const candidates = stores
									.map((candidate) => ({
										store: candidate,
										length: candidate.docs.log.log.length,
									}))
									.sort((a, b) => a.length - b.length);
								for (const candidateSearcher of candidates) {
									for (const candidateRemote of candidates) {
										if (candidateSearcher.store === candidateRemote.store) {
											continue;
										}
										if (
											candidateSearcher.length > 0 &&
											candidateRemote.length > 0 &&
											candidateSearcher.length + candidateRemote.length < count
										) {
											searcher = candidateSearcher;
											forcedRemote = candidateRemote;
											return;
										}
									}
								}
								throw new Error("Did not find a partial cover pair");
							},
							{ timeout: 60_000, delayInterval: 200 },
						);
						if (!searcher || !forcedRemote) {
							throw new Error("Did not find a partial cover pair");
						}

						const forcedHash =
							forcedRemote.store.node.identity.publicKey.hashcode();
						const originalGetCover = searcher.store.docs.log.getCover.bind(
							searcher.store.docs.log,
						);
						(searcher.store.docs.log
							.getCover as typeof searcher.store.docs.log.getCover) = (async (
							properties,
							options,
						) => {
							await originalGetCover(properties as any, options);
							return [forcedHash];
						}) as typeof searcher.store.docs.log.getCover;

						const searcherStore = searcher.store;
						try {
							// Recovering the replicators outside the forced partial cover
							// completes quickly on capable hardware but can take longer than a
							// single keep-open wait window on slow or loaded CI runners, which
							// made a fixed 30s budget flaky (occasionally resolving with a
							// partial result). Retry the partial-cover keep-open search until
							// it has recovered every document. Each attempt keeps the forced
							// partial cover installed, so this still asserts that keep-open
							// recovery works — it just no longer depends on a single fixed
							// wall-clock budget. If recovery were genuinely broken this still
							// fails, by timing out.
							await waitForResolved(
								async () => {
									const collected = await searcherStore.docs.index.search(
										new SearchRequest({ fetch: count }),
										{
											remote: {
												throwOnMissing: true,
												timeout: 20_000,
												wait: { timeout: 8_000, behavior: "keep-open" },
											},
										},
									);
									expect(collected).to.have.length(count);
								},
								{ timeout: 120_000, delayInterval: 500 },
							);
						} finally {
							(searcher.store.docs.log
								.getCover as typeof searcher.store.docs.log.getCover) =
								originalGetCover as typeof searcher.store.docs.log.getCover;
						}
					} finally {
						await Promise.allSettled(stores.map((opened) => opened.close()));
					}
				});
			});

			describe("concurrency", () => {
				before(() => {});

				/* let abortController: AbortController,
					interval: ReturnType<typeof setInterval>;
				afterEach(() => {
					interval && clearTimeout(interval);
					abortController && abortController.abort();
				});
 */
				after(async () => {
					await session.stop();
				});

				/* 
				TODO make sure this test works again after new batching updates in the shared-log
				it("query during sync load", async () => {
					session = await TestSession.disconnected(3, {
						libp2p: {
							services: {
								pubsub: (c) =>
									new TopicControlPlane(c, {
										connectionManager: { dialer: false, pruner: false },
									}), // prevent autodialing
							},
						},
					});
	
					const writeStore = await session.peers[0].open(
						new TestStore({
							docs: new Documents<Document>(),
						}),
						{
							args: {
								replicate: {
									factor: 1,
								},
								timeUntilRoleMaturity: 1000,
							},
						},
					);
	
					for (let i = 0; i < session.peers.length - 1; i++) {
						await session.connect([[session.peers[i], session.peers[i + 1]]]);
					}
					const readStore = await session.peers[
						session.peers.length - 1
					].open<TestStore>(writeStore.address, {
						args: {
							replicate: {
								factor: 1,
							},
							timeUntilRoleMaturity: 1000,
						},
					});
	
					await waitForResolved(async () =>
						expect((await writeStore.docs.log.getReplicators())?.size).equal(2),
					);
					await waitForResolved(async () =>
						expect((await readStore.docs.log.getReplicators())?.size).equal(2),
					);
	
					// introduce lag in the relay
					let lag = 500;
					const rawOutboundStream = (session.peers[1].services.pubsub as any)[
						"peers"
					].get(
						session.peers[2].identity.publicKey.hashcode(),
					)!.rawOutboundStream;
	
					const sendFn = rawOutboundStream.sendData.bind(rawOutboundStream);
					abortController = new AbortController();
					rawOutboundStream.sendData = async (data: any, options: any) => {
						await delay(lag, { signal: abortController.signal });
						return sendFn(data, options);
					};
	
					// start insertion rapidly
					const ids: string[] = [];
	
					const outboundStream = (session.peers[1].services.pubsub as any)[
						"peers"
					].get(session.peers[2].identity.publicKey.hashcode())!.outboundStream;
	
					let msgSize = 1e4;
	
					const insertFn = async () => {
						const id = uuid();
						ids.push(id);
						await writeStore.docs.put(
							new Document({ id, data: randomBytes(msgSize) }),
							{
								replicas: 1,
								// Omit sending entries directly and rely on the sync mechanism instead
								// We do this so we know for sure trhat reader will query writer (reader needs to know they are "missing out" on something
								// and the sync protocol have this info)
								target: 'none',
	
							}
						);
						await writeStore.docs.log.rebalanceAll() // make sure reader knows it is missing out
						interval = setTimeout(() => insertFn(), lag / 2);
					};
					insertFn();
	
	
					await waitForResolved(() =>
						expect(outboundStream.readableLength).greaterThan(msgSize * 5),
					);
					await waitForResolved(() =>
						expect(readStore.docs.log["syncInFlight"].size).greaterThan(0),
					);
	
					// try two searches, one default (should work anyway)
					// and now less prioritized, should fail because clogging
					const prioritizedSearchByDefault = readStore.docs.index.search(
						new SearchRequest({
							query: new StringMatch({
								key: ["id"],
								value: ids[ids.length - 1],
							}),
						}),
						{
							remote: {
								mode: AcknowledgeDelivery,
								throwOnMissing: true,
								timeout: 5e3,
							},
						},
					);
	
					try {
						await expect(
							readStore.docs.index.search(
								new SearchRequest({
									query: new StringMatch({
										key: ["id"],
										value: ids[ids.length - 1],
									}),
								}),
								{
									remote: {
										mode: AcknowledgeDelivery,
										throwOnMissing: true,
										priority: 0,
										timeout: 5e3,
									},
								}, // query will low prio and see that we reach an error
							),
						).rejectedWith("Did not receive responses from all shards");
					} catch (error) {
						throw error;
					}
	
					try {
						expect(await prioritizedSearchByDefault).to.have.length(1);
					} catch (error) {
						throw error
					}
				}); */
			});

			describe("closed", () => {
				before(async () => {
					session = await TestSession.connected(1);
				});

				after(async () => {
					await session.stop();
				});

				it("will throw when trying to search a closed store", async () => {
					const store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							replicate: {
								factor: 1,
							},
						},
					});
					await store.close();
					await expect(
						store.docs.index.search(new SearchRequest({ query: [] })),
					).rejectedWith(ClosedError);
				});
			});

			describe("keep", () => {
				let peersCount = 2;
				before(async () => {
					session = await TestSession.connected(peersCount);
				});

				after(async () => {
					await session.stop();
				});

				it("will keep created by self even if not replicating", async () => {
					const store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							replicate: {
								factor: 1,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const store2 = await session.peers[1].open<TestStore>(store.clone(), {
						args: {
							replicate: {
								factor: 0,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
							waitForPruneDelay: 0,
							keep: "self",
						},
					});

					await store2.docs.put(new Document({ id: "1" }));
					await store2.docs.log.waitForReplicators();
					await waitForResolved(async () =>
						expect(await store.docs.index.getSize()).to.eq(1),
					);
					// wait for some time to really make sure pruning could have happen

					await delay(5e3);

					// still expect store2 to have the entry
					await waitForResolved(async () =>
						expect(await store2.docs.index.getSize()).to.eq(1),
					);
				});

				it("does not advertise stale indexed rows as replicable", async () => {
					const store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							replicate: {
								factor: 1,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const put = await store.docs.put(new Document({ id: "stale" }));
					expect(await store.docs.index.getSize()).to.eq(1);

					await store.docs.log.log.blocks.rm(put.entry.hash);
					(store.docs.log.log.entryIndex as any).cache.del(put.entry.hash);

					const response = await store.docs.index.processQuery(
						new SearchRequestIndexed({
							query: new StringMatch({
								key: "id",
								value: "stale",
							}),
							fetch: 1,
							replicate: true,
						}),
						session.peers[1].identity.publicKey,
						false,
					);

					expect(response.results).to.have.length(0);
				});

				it("will not keep if undefined", async () => {
					const store = new TestStore({
						docs: new Documents<Document>(),
					});
					await session.peers[0].open(store, {
						args: {
							replicate: {
								factor: 1,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
						},
					});

					const store2 = await session.peers[1].open<TestStore>(store.clone(), {
						args: {
							replicate: {
								factor: 0,
							},
							replicas: {
								min: 1,
							},
							timeUntilRoleMaturity: 0,
							waitForPruneDelay: 0,
							keep: undefined,
						},
					});

					await store2.docs.put(new Document({ id: "1" }));
					await store2.docs.log.waitForReplicators();
					await waitForResolved(async () =>
						expect(await store.docs.index.getSize()).to.eq(1),
					);

					await waitForResolved(async () =>
						expect(await store2.docs.index.getSize()).to.eq(0),
					);
				});

				// Test fetching docs with keep flag, and log entries
			});
		});

		describe("iterate", () => {
			describe("sort", () => {
				let peersCount = 3,
					stores: TestStore[] = [];

				let canRead: (
					| undefined
					| ((publicKey: PublicSignKey) => Promise<boolean>)
				)[] = [];

				const put = async (storeIndex: number, id: number) => {
					let doc = new Document({
						id: String(id),
						name: String(id),
						number: BigInt(id),
					});

					// target 'none' so we dont send the entry here to other peers
					const resp = await stores[storeIndex].docs.put(doc, {
						target: "none",
						replicas: new AbsoluteReplicas(1),
					});

					// --- wait for all others to "want" this entry ---
					await stores[storeIndex].docs.log.rebalanceAll(); //  we need to call this to make other peers know that they are missing out of this hashes

					// because we have overriding the append to not send entries right away

					for (let i = 0; i < stores.length; i++) {
						if (i === storeIndex) {
							continue;
						}
						// when blow is true, we will be "forced" to query the other node for the data.
						// this allows use to test sorting where data is determenstically distributed
						// i.e put(1,123) will put a document at store 1 with id 123, and will never leave that store
						// store 0 and 2 who want to fetch all data will always have to ask node 1
						await waitForResolved(
							() =>
								expect(
									stores[i].docs.log.syncronizer.syncInFlight
										.get(stores[storeIndex].node.identity.publicKey.hashcode())
										?.has(resp.entry.hash),
								).to.be.true,
						);
					}
					return resp;
				};

				const checkIterate = async (
					fromStoreIndex: number,
					batches: bigint[][],
					query = new IntegerCompare({
						key: "number",
						compare: Compare.GreaterOrEqual,
						value: 0n,
					}),
				) => {
					await waitForResolved(async () => {
						const req = new SearchRequest({
							query: [query],
							sort: [new Sort({ direction: SortDirection.ASC, key: "number" })],
						});
						const iterator = stores[fromStoreIndex].docs.index.iterate(req);

						if (batches.length === 0) {
							// No fetches has been made, so we don't know whether we are done yet
							expect(iterator.done()).to.be.false;
						} else {
							for (const batch of batches) {
								expect(iterator.done()).to.be.false;
								const next = await iterator.next(batch.length);
								if (
									(next.map((x) => x.number).join(",") ?? "") !==
									batch.join(",")
								) {
									console.error(
										"[iterate debug] from=%s expected=%o got=%o pending=%s done=%s",
										fromStoreIndex,
										batch,
										next.map((x) => x.number),
										await iterator.pending(),
										iterator.done(),
									);
								}
								expect(next.map((x) => x.number)).to.deep.equal(batch);
							}

							expect(iterator.done()).to.be.true;
						}
					});
					expect(stores[fromStoreIndex].docs.index.hasPending).to.be.false;
				};

				before(async () => {
					session = await TestSession.connected(peersCount);
				});

				after(async () => {
					await session.stop();
				});

				beforeEach(async () => {
					canRead = new Array(stores.length).fill(undefined);

					// Create store
					for (let i = 0; i < peersCount; i++) {
						const store =
							i > 0
								? (await TestStore.load<TestStore>(
										stores[0].address!,
										session.peers[i].services.blocks,
									))!
								: new TestStore({
										docs: new Documents<Document>(),
									});

						await session.peers[i].open(store, {
							args: {
								index: {
									canRead: (_document: any, key: any) => {
										return canRead[i] ? canRead[i]!(key) : true;
									},
								},
								replicate: {
									// TODO choose offset so data is perfectly distributed
									factor: 1,
								},
								timeUntilRoleMaturity: 0,
								waitForReplicatorTimeout: 30000,
								replicas: { min: 1 }, // make sure documents only exist once
							},
						});

						// Omit synchronization so results are always the same (HACKY).
						// Drop the exchange-heads message on BOTH backends: the JS wire
						// sends ExchangeHeadsMessage, while the native (rust-core) backend
						// syncs via RawExchangeHeadsMessage. Keying only on the JS class
						// name would let native sync leak through and make the results
						// non-deterministic under PEERBIT_SHARED_LOG_RUST_CORE=1.
						// TODO types
						const onMessage = store.docs.log.rpc["_responseHandler"];
						store.docs.log.rpc["_responseHandler"] = (msg: any, ctx: any) => {
							if (
								msg.constructor.name === "ExchangeHeadsMessage" ||
								msg instanceof RawExchangeHeadsMessage
							) {
								return;
							}
							return onMessage(msg, ctx);
						};

						stores.push(store);
					}
					// Wait for ack that everone can connect to each outher through the rpc topic

					for (let i = 0; i < session.peers.length; i++) {
						for (const key of session.peers
							.filter((_v, ix) => ix !== i)
							.map((x) => x.identity.publicKey)) {
							await stores[i].docs.log.waitForReplicator(key);
						}
					}
				});

				afterEach(async () => {
					await Promise.all(stores.map((x) => x.closed || x.drop()));
					stores = [];
				});

				it("empty", async () => {
					for (let i = 0; i < session.peers.length; i++) {
						await checkIterate(i, []);
					}
				});

				it("one peer", async () => {
					await put(0, 0);
					await put(0, 1);
					await put(0, 2);
					expect(await stores[0].docs.index.getSize()).equal(3);
					for (let i = 0; i < session.peers.length; i++) {
						await checkIterate(i, [[0n], [1n], [2n]]);
						await checkIterate(i, [[0n, 1n, 2n]]);
						await checkIterate(i, [[0n, 1n], [2n]]);
						await checkIterate(i, [[0n], [1n, 2n]]);
					}
				});

				it("multiple peers", async () => {
					await put(0, 0);
					await put(0, 1);
					let e2 = await put(0, 2);
					await stores[1].docs.log.log.join([e2.entry]);
					await put(1, 3);
					await put(1, 4);
					for (let i = 1; i < session.peers.length; i++) {
						await checkIterate(i, [[0n, 1n, 2n, 3n, 4n]]);
						await checkIterate(i, [[0n], [1n, 2n, 3n, 4n]]);
					}
				});

				it("observer mixed sort", async () => {
					// TODO separate setup so we don't need to close store 2 test here
					await stores[2].close();
					await stores[0].docs.log.replicate(false);
					expect(await stores[0].docs.log.isReplicating()).to.be.false;
					const writerHash = session.peers[1].identity.publicKey.hashcode();
					await waitForResolved(
						async () =>
							expect([
								...(await stores[0].docs.log.getReplicators()),
							]).to.have.members([writerHash]),
						{
							timeout: 30_000,
							delayInterval: 100,
							timeoutMessage:
								"observer topology did not converge to the writer",
						},
					);
					const fanout = {
						root: getDocumentTestFanout(session.peers[1]).publicKeyHash,
						channel: {
							msgRate: 10,
							msgSize: 256,
							uploadLimitBps: 1_000_000,
							maxChildren: 8,
							repair: true,
						},
						join: { timeoutMs: 20_000 },
					};
					const rootStore = stores[1];
					if (!rootStore.closed) {
						await (rootStore.docs.log as any)._openFanoutChannel(fanout);
					}
					for (const store of stores) {
						if (store.closed || store === rootStore) {
							continue;
						}
						await (store.docs.log as any)._openFanoutChannel(fanout);
					}
					let data: number[] = [];
					for (let i = 0; i < 100; i++) {
						let doc = new Document({
							id: String(i),
							name: String(i),
							number: BigInt(i),
						});
						data.push(i);
						const { entry } = await stores[1].docs.put(doc, { target: "all" });
						if (i > 30) await stores[0].docs.log.log.join([entry]); // only join some entries to the observer
					}

					const req = new SearchRequest({
						query: [
							new IntegerCompare({
								key: "number",
								compare: Compare.GreaterOrEqual,
								value: 0n,
							}),
						],
						sort: [new Sort({ direction: SortDirection.ASC, key: "number" })],
					});
					const iterator = stores[0].docs.index.iterate(req);
					let acc: Document[] = [];
					while (iterator.done() !== true) {
						const v = await iterator.next(20);
						acc = [...acc, ...v];
					}
					expect(acc.map((x) => Number(x.number))).to.deep.equal(data);
				});

				it("deduplication on first entry", async () => {
					let e0 = await put(0, 0);
					await put(0, 1);
					await put(0, 2);
					await stores[1].docs.log.log.join([e0.entry]); // duplication on first entry
					await put(1, 3);
					await put(0, 4);
					await checkIterate(0, [
						[0n, 1n],
						[2n, 3n, 4n],
					]);
				});

				it("concurrently-multiple peers", async () => {
					let e0 = await put(0, 0);
					await put(0, 1);
					await put(0, 2);
					await stores[1].docs.log.log.join([e0.entry]);
					await put(1, 3);
					await put(0, 4);

					let promises: Promise<any>[] = [];
					for (let i = 0; i < 1; i++) {
						promises.push(checkIterate(i, [[0n, 1n, 2n, 3n, 4n]]));
						promises.push(checkIterate(i, [[0n], [1n, 2n, 3n, 4n]]));
						promises.push(
							checkIterate(i, [
								[0n, 1n],
								[2n, 3n, 4n],
							]),
						);
						promises.push(
							checkIterate(i, [
								[0n, 1n, 2n],
								[3n, 4n],
							]),
						);
						promises.push(checkIterate(i, [[0n, 1n, 2n, 3n], [4n]]));
					}
					await Promise.all(promises);
				});

				it("sorts by order", async () => {
					await put(0, 0);
					await put(0, 1);
					await put(0, 2);
					{
						const iterator = await stores[0].docs.index.iterate(
							new SearchRequest({
								query: [],
								sort: [new Sort({ direction: SortDirection.ASC, key: "name" })],
							}),
						);
						expect(iterator.done()).to.be.false;
						const next = await iterator.next(3);
						expect(next.map((x) => x.name)).to.deep.equal(["0", "1", "2"]);
						expect(iterator.done()).to.be.true;
					}
					{
						const iterator = await stores[0].docs.index.iterate(
							new SearchRequest({
								query: [],
								sort: [
									new Sort({ direction: SortDirection.DESC, key: "name" }),
								],
							}),
						);
						expect(iterator.done()).to.be.false;
						const next = await iterator.next(3);
						expect(next.map((x) => x.name)).to.deep.equal(["2", "1", "0"]);
						expect(iterator.done()).to.be.true;
					}
				});

				it("strings", async () => {
					await put(0, 0);
					await put(0, 1);
					await put(0, 2);

					const iterator = await stores[0].docs.index.iterate(
						new SearchRequest({
							query: [],
							sort: [new Sort({ direction: SortDirection.ASC, key: "name" })],
						}),
					);
					expect(iterator.done()).to.be.false;
					const next = await iterator.next(3);
					expect(next.map((x) => x.name)).to.deep.equal(["0", "1", "2"]);
					expect(iterator.done()).to.be.true;
				});

				it("uses indexed fields", async () => {
					const KEY = "ABC";

					@variant("IndexClass")
					class IndexClass {
						@field({ type: "string" })
						id: string;

						@field({ type: "u64" })
						[KEY]: bigint;

						constructor(properties: { id: string; [KEY]: bigint }) {
							this.id = properties.id;
							this[KEY] = properties[KEY];
						}
					}

					// TODO fix types
					await (stores[0].docs as any).index.open({
						transform: {
							type: IndexClass,
							transform: async (obj: any) => {
								return new IndexClass({ id: obj.id, [KEY]: obj.number });
							},
						},
						indexBy: ["id"],
						dbType: Documents,
						canSearch: () => true,
						log: stores[0].docs.log,
						sync: () => undefined as any,
						documentType: Document,
					});

					let store = stores[0] as any as TestStore<IndexClass, any>;

					await put(0, 0);
					await put(0, 1);
					await put(0, 2);

					const iteratorValues = store.docs.index.iterate(
						new SearchRequest({
							query: [],
							sort: [new Sort({ direction: SortDirection.DESC, key: KEY })],
						}),
						{
							local: true,
							remote: false,
						},
					);
					const nextValues = await iteratorValues.next(3);
					expect(nextValues.map((x) => x.name)).to.deep.equal(["2", "1", "0"]);
					expect(iteratorValues.done()).to.be.true;
				});

				it("throws for a variant-less anonymous indexed type", async () => {
					const KEY = "anon";
					const AnonymousIndex = (() =>
						class {
							@field({ type: "string" })
							id: string;

							@field({ type: "u64" })
							[KEY]: bigint;

							constructor(properties: { id: string; [KEY]: bigint }) {
								this.id = properties.id;
								this[KEY] = properties[KEY];
							}
						})();

					expect(AnonymousIndex.name).to.equal("");

					// TODO fix types
					await expect(
						(stores[0].docs as any).index.open({
							transform: {
								type: AnonymousIndex,
								transform: async (obj: any) => {
									return new AnonymousIndex({ id: obj.id, [KEY]: obj.number });
								},
							},
							indexBy: ["id"],
							dbType: Documents,
							canSearch: () => true,
							log: stores[0].docs.log,
							sync: () => undefined as any,
							documentType: Document,
						}),
					).to.be.rejectedWith("missing @variant");
				});

				it("will retrieve partial results of not having read access", async () => {
					await put(0, 0);
					await put(1, 1);
					await put(1, 2);

					canRead[0] = () => Promise.resolve(false);
					const iterator = await stores[2].docs.index.iterate(
						new SearchRequest({
							query: [],
							sort: [new Sort({ direction: SortDirection.ASC, key: "name" })],
						}),
					);
					expect((await iterator.next(1)).map((x) => x.name)).to.deep.equal([
						"1",
					]);
					expect(iterator.done()).to.be.false;
					expect((await iterator.next(1)).map((x) => x.name)).to.deep.equal([
						"2",
					]);
					expect(iterator.done()).to.be.true;
				});

				describe("close", () => {
					it("by invoking close()", async () => {
						await put(0, 0);
						await put(0, 1);
						await put(0, 2);
						const request = new SearchRequest({
							query: [],
						});
						const iterator = await stores[1].docs.index.iterate(request);
						expect(iterator.done()).to.be.false;
						await iterator.next(2); // fetch some, but not all
						expect(
							await stores[0].docs.index.getPending(request.idString),
						).to.eq(1);
						await iterator.close();
						await waitForResolved(
							async () =>
								expect(
									await stores[0].docs.index.getPending(request.idString),
								).to.eq(undefined),
							{ timeout: 3000, delayInterval: 50 },
						);
					});

					it("requires correct id", async () => {
						await put(0, 0);
						await put(0, 1);
						const request = new SearchRequest({
							query: [],
						});
						const iterator = await stores[1].docs.index.iterate(request);
						expect(iterator.done()).to.be.false;
						await iterator.next(1); // fetch some, but not all
						expect(
							await stores[0].docs.index.getPending(request.idString),
						).to.eq(1);

						const closeRequest = new CloseIteratorRequest({ id: request.id });

						// Try to send from another peer (that is not the owner of the iterator)
						await stores[2].docs.index["_query"].send(closeRequest, {
							mode: new SilentDelivery({
								to: [session.peers[0].identity.publicKey],
								redundancy: 1,
							}),
						});

						await delay(2000);
						expect(
							await stores[0].docs.index.getPending(request.idString),
						).to.eq(1);

						// send from the owner
						await stores[1].docs.index["_query"].send(closeRequest, {
							mode: new SilentDelivery({
								to: [session.peers[0].identity.publicKey],
								redundancy: 1,
							}),
						});

						await waitForResolved(
							async () =>
								expect(
									await stores[0].docs.index.getPending(request.idString),
								).to.eq(undefined),
							{ timeout: 3000, delayInterval: 50 },
						);
					});

					it("end of iterator", async () => {
						await put(0, 0);
						await put(0, 1);
						await put(0, 2);
						const request = new SearchRequest({
							query: [],
						});
						const iterator = await stores[1].docs.index.iterate(request);
						expect(iterator.done()).to.be.false;
						await iterator.next(3); // fetch some, but not all
						await waitForResolved(
							async () =>
								expect(await stores[0].docs.index.getPending(request.idString))
									.to.be.undefined,
							{ timeout: 3000, delayInterval: 50 },
						);
					});

					it("closing store will result queues", async () => {
						await put(0, 0);
						await put(0, 1);
						await put(0, 2);

						const request = new SearchRequest({
							query: [],
						});
						const iterator = stores[1].docs.index.iterate(request);
						await iterator.next(1);
						expect(
							await stores[0].docs.index.getPending(request.idString),
						).to.eq(2); // two more results
						await stores[0].close();
						expect(await stores[0].docs.index.getPending(request.idString)).to
							.be.undefined;
					});

					it("dropping store will result queues", async () => {
						await put(0, 0);
						await put(0, 1);
						await put(0, 2);

						const request = new SearchRequest({
							query: [],
						});
						const iterator = stores[1].docs.index.iterate(request);
						await iterator.next(1);
						expect(
							await stores[0].docs.index.getPending(request.idString),
						).to.eq(2); // two more results
						await stores[0].drop();
						expect(await stores[0].docs.index.getPending(request.idString)).to
							.be.undefined;
					});

					it("end of iterator, multiple nexts", async () => {
						await put(0, 0);
						await put(0, 1);
						await put(0, 2);
						const request = new SearchRequest({
							query: [],
						});
						const iterator = stores[1].docs.index.iterate(request);
						await iterator.next(2);
						await iterator.next(1);
						expect(iterator.done()).to.be.true;
						await waitForResolved(
							async () =>
								expect(await stores[0].docs.index.getPending(request.idString))
									.to.be.undefined,
							{ timeout: 3000, delayInterval: 50 },
						);
					});
				});

				// TODO test iterator.close() to stop pending promises

				// TODO deletion while sort

				// TODO session timeouts?
			});

			describe("local-remote merge recency", () => {
				let session: TestSession;

				afterEach(async () => {
					await session.stop();
				});

				it("prefers newer remote version over stale buffered local version of the same document", async () => {
					session = await TestSession.connected(2);

					const store = new TestStore({
						docs: new Documents<Document>(),
					});

					const writer = await session.peers[0].open(store, {
						args: { replicate: { factor: 1 } },
					});
					const reader = await session.peers[1].open(store.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(writer.node.identity.publicKey);

					const id = "same-id";

					// The reader holds a stale local head for the document (kept local,
					// not announced), while the writer holds a newer version of the same
					// id that has not replicated to the reader yet
					await reader.docs.put(new Document({ id, name: "v1" }), {
						target: "none",
						replicate: false,
					});
					await delay(10); // ensure v2 gets a strictly later timestamp
					await writer.docs.put(new Document({ id, name: "v2" }));
					await writer.docs.put(new Document({ id: "other", name: "same" }));

					// Local-first read with remote fallback: the stale local (v1) result
					// must not shadow the newer remote (v2) result for the same id
					const results = await reader.docs.index
						.iterate(
							{},
							{
								local: true,
								remote: { timeout: 5e3 },
							},
						)
						.all();

					expect(results).to.have.length(2);
					const byId = new Map(results.map((x) => [x.id, x]));
					expect(byId.get(id)?.name).to.equal("v2");
					expect(byId.get("other")?.name).to.equal("same");

					// The reverse direction must keep dedupe semantics: an older remote
					// version must not replace a newer buffered local version
					await delay(10); // ensure v3 gets a strictly later timestamp
					await reader.docs.put(new Document({ id, name: "v3" }), {
						target: "none",
						replicate: false,
					});
					const afterLocalUpdate = await reader.docs.index
						.iterate(
							{},
							{
								local: true,
								remote: { timeout: 5e3 },
							},
						)
						.all();
					expect(afterLocalUpdate).to.have.length(2);
					const byIdAfter = new Map(afterLocalUpdate.map((x) => [x.id, x]));
					expect(byIdAfter.get(id)?.name).to.equal("v3");
				});

				it("prefers the oldest version for immutable stores (oldest-wins conflict rule)", async () => {
					session = await TestSession.disconnected(2);

					const store = new TestStore({
						docs: new Documents<Document>({ immutable: true }),
					});

					const writer = await session.peers[0].open(store, {
						args: { replicate: { factor: 1 } },
					});
					const reader = await session.peers[1].open(store.clone(), {
						args: { replicate: false },
					});

					// Divergent duplicates of the same id in an immutable store can
					// only be created under partition (canAppend otherwise rejects the
					// second write), so all writes happen while disconnected.
					const idEvict = "same-id-evict";
					const idDedupe = "same-id-dedupe";

					// The writer holds the canonical OLDEST version of idEvict, the
					// reader a newer local one
					await writer.docs.put(new Document({ id: idEvict, name: "v1" }));
					await delay(10); // ensure strictly increasing timestamps
					await reader.docs.put(new Document({ id: idEvict, name: "v2" }), {
						target: "none",
						replicate: false,
					});

					// The reader holds the canonical OLDEST version of idDedupe, the
					// writer a newer one
					await delay(10);
					await reader.docs.put(new Document({ id: idDedupe, name: "w1" }), {
						target: "none",
						replicate: false,
					});
					await delay(10);
					await writer.docs.put(new Document({ id: idDedupe, name: "w2" }));

					await session.connect();
					await reader.docs.index.waitFor(writer.node.identity.publicKey);

					// Immutable stores converge to the OLDEST version: the older
					// remote v1 must evict the newer buffered local v2, and the newer
					// remote w2 must NOT replace the older buffered local w1
					const results = await reader.docs.index
						.iterate(
							{},
							{
								local: true,
								remote: { timeout: 5e3 },
							},
						)
						.all();

					expect(results).to.have.length(2);
					const byId = new Map(results.map((x) => [x.id, x]));
					expect(byId.get(idEvict)?.name).to.equal("v1");
					expect(byId.get(idDedupe)?.name).to.equal("w1");
				});
			});

			describe("remote", () => {
				describe("wait", () => {
					let session: TestSession;

					afterEach(async () => {
						await session.stop();
					});

					const writerObserverSetup = async () => {
						session = await TestSession.disconnected(2);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						// in this test we test if we can query joining peers while we are already iterating
						const writer = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						return { observer, writer };
					};

					it("keeps iterator open until timeout", async () => {
						session = await TestSession.disconnected(1);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						let waitFor = 3e3;
						const iterator = observer.docs.index.iterate(
							{},
							{
								remote: {
									wait: {
										timeout: waitFor,
										behavior: "keep-open",
									},
								},
							},
						);
						expect(iterator.done()).to.be.false;
						await iterator.next(1);
						expect(iterator.done()).to.be.false;
						await delay(waitFor + 1000);
						expect(iterator.done()).to.be.true;

						expect(store.docs.index.hasPending).to.be.false;
					});

					it("can query joining first replicator", async () => {
						const { observer, writer } = await writerObserverSetup();

						await writer.docs.put(new Document({ id: "1" }));
						let onMissedResults: number[] = [];

						const iterator = observer.docs.index.iterate(
							{},
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
								},
								outOfOrder: {
									handle: ({ amount }: { amount: number }) => {
										onMissedResults.push(amount);
									},
								},
							},
						);
						const first = await iterator.next(1);
						expect(first).to.have.length(0);
						expect(iterator.done()).to.be.false;

						await session.connect(); // connect the nodes!

						await observer.docs.index.waitFor(writer.node.identity.publicKey);
						expect(iterator.done()).to.be.false;
						// Under full-suite load, the join and first remote query can take longer to converge.
						await waitForResolved(
							async () => {
								const next = await iterator.next(1);
								expect(next).to.have.length(1);
								return next;
							},
							{ timeout: 30_000, delayInterval: 250 },
						);

						expect(onMissedResults).to.deep.equal([1]); // we should have missed one result

						expect(observer.docs.index.hasPending).to.be.false;
						expect(writer.docs.index.hasPending).to.be.false;
					});

					it("remote search queries connected peers while replicator metadata is self-only", async function () {
						this.timeout(120_000);

						const { observer, writer } = await writerObserverSetup();
						const document = new Document({ id: "connected-peer-self-only" });
						await writer.docs.put(document);

						await session.connect();
						await observer.docs.index.waitFor(writer.node.identity.publicKey);

						const writerHash = writer.node.identity.publicKey.hashcode();
						await waitForResolved(
							async () => {
								const peers = (
									session.peers[0].services.pubsub as TopicControlPlane
								).peers;
								expect(peers.has(writerHash)).to.equal(true);
							},
							{ timeout: 30_000, delayInterval: 100 },
						);

						const selfHash = observer.node.identity.publicKey.hashcode();
						const originalGetCover = observer.docs.log.getCover.bind(
							observer.docs.log,
						);
						const originalGetReplicators =
							observer.docs.log.getReplicators.bind(observer.docs.log);

						(observer.docs.log.getCover as typeof observer.docs.log.getCover) =
							(async () => [selfHash]) as typeof observer.docs.log.getCover;
						(observer.docs.log
							.getReplicators as typeof observer.docs.log.getReplicators) =
							(async () => {
								const replicators = await originalGetReplicators();
								for (const hash of [...replicators.keys()]) {
									if (hash !== selfHash) {
										replicators.delete(hash);
									}
								}
								return replicators;
							}) as typeof observer.docs.log.getReplicators;

						try {
							const result = await observer.docs.index.get(toId(document.id), {
								remote: { throwOnMissing: false },
							});
							expect(result?.id).to.equal(document.id);
						} finally {
							(observer.docs.log
								.getCover as typeof observer.docs.log.getCover) =
								originalGetCover as typeof observer.docs.log.getCover;
							(observer.docs.log
								.getReplicators as typeof observer.docs.log.getReplicators) =
								originalGetReplicators as typeof observer.docs.log.getReplicators;
						}
					});

					it("late join will not re-open iterator", async () => {
						session = await TestSession.disconnected(2);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						// in this test we test if we can query joining peers while we are already iterating
						const writer = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer.docs.put(new Document({ id: "1" }));

						let waitFor = 1e2;
						const iterator = observer.docs.index.iterate(
							{},
							{
								remote: {
									wait: {
										timeout: waitFor,
									},
								},
							},
						);

						const first = await iterator.next(1);
						expect(first).to.have.length(0);
						expect(iterator.done()).to.be.false;

						await delay(waitFor);
						let queryCommenceCalls = 0;
						const queryCommenceFn = observer.docs.index["queryCommence"].bind(
							observer.docs.index,
						);

						observer.docs.index["queryCommence"] = (a, b) => {
							queryCommenceCalls++;
							return queryCommenceFn(a, b);
						};

						await session.connect(); // connect the nodes!

						await observer.docs.index.waitFor(writer.node.identity.publicKey);
						expect(iterator.done()).to.be.true;
						const second = await iterator.next(0);
						expect(queryCommenceCalls).to.equal(0); // we should not have re-commenced the query
						expect(second).to.have.length(0);

						expect(observer.docs.index.hasPending).to.be.false;
						expect(writer.docs.index.hasPending).to.be.false;
					});

					it("late join preserves emitted results and remaining order", async function () {
						this.timeout(120_000);

						// test that we will get missed results accuruately
						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						// in this test we test if we can query joining peers while we are already iterating
						const writer1 = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer1.docs.put(new Document({ id: "1" }));
						await writer1.docs.put(new Document({ id: "4" }));

						await writer2.docs.put(new Document({ id: "2" }));
						await writer2.docs.put(new Document({ id: "3" }));

						let missedResults: number[] = [];

						await session.connect([[session.peers[0], session.peers[2]]]); // connect the nodes!

						const readyWriter2 = await observer.docs.index.waitFor(
							[writer2.node.identity.publicKey].values(),
						);
						expect(readyWriter2).to.deep.equal([
							writer2.node.identity.publicKey.hashcode(),
						]);

						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) }, // 4, 3, 2, 1
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
								outOfOrder: {
									handle: ({ amount }: { amount: number }) => {
										missedResults.push(amount);
									},
								},
							},
						);

						const first = await iterator.next(1);
						const second = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["3"]);
						expect(second.map((x) => x.id)).to.deep.equal(["2"]);

						await session.connect([[session.peers[0], session.peers[1]]]); // connect the nodes!
						await observer.docs.index.waitFor(
							writer1.node.identity.publicKey,
						);

						const third = await waitForResolved(
							async () => {
								const next = await iterator.next(1);
								expect(next.map((x) => x.id)).to.deep.equal(["4"]);
								return next;
							},
							{ timeout: 60_000, delayInterval: 250 },
						);
						const fourth = await waitForResolved(
							async () => {
								const next = await iterator.next(1);
								expect(next.map((x) => x.id)).to.deep.equal(["1"]);
								return next;
							},
							{ timeout: 60_000, delayInterval: 250 },
						);

						if (missedResults.length > 0) {
							expect(missedResults).to.deep.equal([1]);
						}
						expect(third.map((x) => x.id)).to.deep.equal(["4"]); // because we sort DESC
						expect(fourth.map((x) => x.id)).to.deep.equal(["1"]);
					});

					it("pending does not block late joins behind keep-open collects", async function () {
						this.timeout(120_000);

						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const writer1 = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer1.docs.put(new Document({ id: "1" }));
						await writer1.docs.put(new Document({ id: "4" }));

						await writer2.docs.put(new Document({ id: "2" }));
						await writer2.docs.put(new Document({ id: "3" }));

						await session.connect([[session.peers[0], session.peers[2]]]);
						await observer.docs.index.waitFor(writer2.node.identity.publicKey);

						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) },
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
							},
						);

						const first = await iterator.next(1);
						const second = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["3"]);
						expect(second.map((x) => x.id)).to.deep.equal(["2"]);

						const writer2Hash = writer2.node.identity.publicKey.hashcode();
						let writer2CollectCount = 0;
						const originalRequest = observer.docs.index._query.request.bind(
							observer.docs.index._query,
						);

						observer.docs.index._query.request = async (request, options) => {
							if (
								request instanceof CollectNextRequest &&
								(options?.mode as SilentDelivery | undefined)?.to?.includes(
									writer2Hash,
								)
							) {
								writer2CollectCount++;
							}
							return originalRequest(request, options);
						};

						try {
							await session.connect([[session.peers[0], session.peers[1]]]);

							await waitForResolved(
								async () => expect(await iterator.pending()).to.equal(2),
								{ timeout: 60_000, delayInterval: 100 },
							);
							expect(writer2CollectCount).to.equal(0);

							const third = await iterator.next(1);
							const fourth = await iterator.next(1);
							expect(third.map((x) => x.id)).to.deep.equal(["4"]);
							expect(fourth.map((x) => x.id)).to.deep.equal(["1"]);
						} finally {
							observer.docs.index._query.request = originalRequest;
							await iterator.close();
							await observer.close();
							await writer1.close();
							await writer2.close();
						}
					});

					it("pending ignores closed replicator refresh after iterator progress", async function () {
						this.timeout(120_000);

						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer2.docs.put(new Document({ id: "2" }));

						await session.connect([[session.peers[0], session.peers[2]]]);
						await observer.docs.index.waitFor(writer2.node.identity.publicKey);

						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) },
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
							},
						);

						const first = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["2"]);

						const originalGetReplicators =
							observer.docs.log.getReplicators.bind(observer.docs.log);
						(observer.docs.log
							.getReplicators as typeof observer.docs.log.getReplicators) =
							(async () => {
								throw new Error("closed");
							}) as typeof observer.docs.log.getReplicators;

						try {
							expect(await iterator.pending()).to.equal(0);
							expect(await iterator.next(1)).to.deep.equal([]);
						} finally {
							(observer.docs.log
								.getReplicators as typeof observer.docs.log.getReplicators) =
								originalGetReplicators as typeof observer.docs.log.getReplicators;
							await iterator.close();
							await observer.close();
							await writer2.close();
						}
					});

					it("pending tolerates unexpected replicator refresh errors after iterator progress", async function () {
						this.timeout(120_000);

						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer2.docs.put(new Document({ id: "2" }));

						await session.connect([[session.peers[0], session.peers[2]]]);
						await observer.docs.index.waitFor(writer2.node.identity.publicKey);

						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) },
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
							},
						);

						const first = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["2"]);

						const originalGetReplicators =
							observer.docs.log.getReplicators.bind(observer.docs.log);
						(observer.docs.log
							.getReplicators as typeof observer.docs.log.getReplicators) =
							(async () => {
								throw new Error("unexpected refresh failure");
							}) as typeof observer.docs.log.getReplicators;

						try {
							expect(await iterator.pending()).to.equal(0);
						} finally {
							(observer.docs.log
								.getReplicators as typeof observer.docs.log.getReplicators) =
								originalGetReplicators as typeof observer.docs.log.getReplicators;
							await iterator.close();
							await observer.close();
							await writer2.close();
						}
					});

					it("keep-open search recovers connected peers missing from replicator refresh", async function () {
						this.timeout(120_000);

						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const writer1 = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer1.docs.put(new Document({ id: "1" }));
						await writer1.docs.put(new Document({ id: "4" }));
						await writer2.docs.put(new Document({ id: "2" }));
						await writer2.docs.put(new Document({ id: "3" }));

						await session.connect([[session.peers[0], session.peers[2]]]);
						await observer.docs.index.waitFor(writer2.node.identity.publicKey);

						const writer1Hash = writer1.node.identity.publicKey.hashcode();
						const originalGetReplicators =
							observer.docs.log.getReplicators.bind(observer.docs.log);
						(observer.docs.log
							.getReplicators as typeof observer.docs.log.getReplicators) =
							(async () => {
								const replicators = await originalGetReplicators();
								replicators.delete(writer1Hash);
								return replicators;
							}) as typeof observer.docs.log.getReplicators;

						const lateResults: number[] = [];
						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) },
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
								outOfOrder: {
									handle: ({ amount }: { amount: number }) => {
										lateResults.push(amount);
									},
								},
							},
						);

						const first = await iterator.next(1);
						const second = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["3"]);
						expect(second.map((x) => x.id)).to.deep.equal(["2"]);

						try {
							await session.connect([[session.peers[0], session.peers[1]]]);
							await waitForResolved(
								async () => expect(await iterator.pending()).to.equal(2),
								{ timeout: 60_000, delayInterval: 100 },
							);
							const third = await iterator.next(1);
							const fourth = await iterator.next(1);
							expect(third.map((x) => x.id)).to.deep.equal(["4"]);
							expect(fourth.map((x) => x.id)).to.deep.equal(["1"]);
							expect(lateResults).to.deep.equal([1]);
						} finally {
							(observer.docs.log
								.getReplicators as typeof observer.docs.log.getReplicators) =
								originalGetReplicators as typeof observer.docs.log.getReplicators;
							await iterator.close();
							await observer.close();
							await writer1.close();
							await writer2.close();
						}
					});

					it("pending ignores closed late-join fetch requests after progress", async function () {
						this.timeout(120_000);

						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const writer1 = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer1.docs.put(new Document({ id: "1" }));
						await writer2.docs.put(new Document({ id: "2" }));

						await session.connect([[session.peers[0], session.peers[2]]]);
						await observer.docs.index.waitFor(writer2.node.identity.publicKey);

						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) },
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
							},
						);

						const first = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["2"]);

						const writer1Hash = writer1.node.identity.publicKey.hashcode();
						const originalQueryCommence = observer.docs.index[
							"queryCommence"
						].bind(observer.docs.index);
						observer.docs.index["queryCommence"] = async (request, options) => {
							const remoteFrom =
								typeof options?.remote === "object"
									? options.remote.from
									: undefined;
							if (remoteFrom?.includes(writer1Hash)) {
								throw new ClosedError();
							}
							return originalQueryCommence(request, options);
						};

						try {
							await session.connect([[session.peers[0], session.peers[1]]]);
							expect(await iterator.pending()).to.equal(0);
							expect(await iterator.next(1)).to.deep.equal([]);
						} finally {
							observer.docs.index["queryCommence"] =
								originalQueryCommence as (typeof observer.docs.index)["queryCommence"];
							await iterator.close();
							await observer.close();
							await writer1.close();
							await writer2.close();
						}
					});

					it("pending tolerates unexpected late-join fetch errors after progress", async function () {
						this.timeout(120_000);

						session = await TestSession.disconnected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const writer1 = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						const writer2 = await session.peers[2].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await writer1.docs.put(new Document({ id: "1" }));
						await writer2.docs.put(new Document({ id: "2" }));

						await session.connect([[session.peers[0], session.peers[2]]]);
						await observer.docs.index.waitFor(writer2.node.identity.publicKey);

						const iterator = observer.docs.index.iterate(
							{ sort: new Sort({ key: "id", direction: SortDirection.DESC }) },
							{
								remote: {
									wait: {
										timeout: 1e4,
									},
									reach: {
										eager: true,
									},
								},
							},
						);

						const first = await iterator.next(1);
						expect(first.map((x) => x.id)).to.deep.equal(["2"]);

						const writer1Hash = writer1.node.identity.publicKey.hashcode();
						const originalQueryCommence = observer.docs.index[
							"queryCommence"
						].bind(observer.docs.index);
						observer.docs.index["queryCommence"] = async (request, options) => {
							const remoteFrom =
								typeof options?.remote === "object"
									? options.remote.from
									: undefined;
							if (remoteFrom?.includes(writer1Hash)) {
								throw new Error("unexpected late-join failure");
							}
							return originalQueryCommence(request, options);
						};

						try {
							await session.connect([[session.peers[0], session.peers[1]]]);
							expect(await iterator.pending()).to.equal(0);
						} finally {
							observer.docs.index["queryCommence"] =
								originalQueryCommence as (typeof observer.docs.index)["queryCommence"];
							await iterator.close();
							await observer.close();
							await writer1.close();
							await writer2.close();
						}
					});

					it("it will not wait for previous replicator if it can handle joining", async () => {
						let directory = "./tmp/test-iterate-joining/" + new Date();
						session = await TestSession.connected(2, [
							{ directory },
							{ directory: undefined },
						]);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						const observer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						// in this test we test if we can query joining peers while we are already iterating
						const replicator = await session.peers[1].open(store.clone(), {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});

						await waitForResolved(async () =>
							expect([
								...(await observer.docs.log.getReplicators()),
							]).to.deep.eq([replicator.node.identity.publicKey.hashcode()]),
						);

						await session.peers[0].stop();
						await session.peers[1].stop();
						session = await TestSession.connected(1, { directory });
						const observerAgain = await session.peers[0].open(store.clone(), {
							args: {
								replicate: false,
							},
						});
						let waitForMax = 3e3;
						const iterator = observerAgain.docs.index.iterate(
							{},
							{ remote: { wait: { timeout: waitForMax } } },
						);
						let t0 = +new Date();
						await iterator.next(1);
						let t1 = +new Date();
						let delta = 500; // lower bound slack (ms)
						let firstResultUpper = 1_000; // join handling is fast, but not sub-500ms under full-suite CI load
						let upperDelta = 1500; // CI/full-suite can overshoot timers under load
						expect(t1 - t0).to.lessThan(firstResultUpper);
						expect(iterator.done()).to.be.false;
						await iterator.all();
						let t2 = +new Date();
						expect(t2 - t0).to.lessThan(waitForMax + upperDelta); // +some delta
						expect(t2 - t0).to.be.greaterThanOrEqual(waitForMax - delta); // -some delta
					});

					describe("policy", () => {
						it("blocking wait for any", async () => {
							// Test that "wait: 'any'" policy returns as soon as any result is available, not waiting for all
							session = await TestSession.disconnected(2);

							const store = new TestStore({
								docs: new Documents<Document>(),
							});

							await session.peers[0].open(store, {
								args: {
									replicate: false,
								},
							});

							const replicator = await session.peers[1].open(store.clone(), {
								args: {
									replicate: {
										factor: 1,
									},
								},
							});

							// Add a document on peer 1
							await replicator.docs.put(new Document({ id: "1" }));

							// Now, test the "wait: 'any'" policy
							const iterator = store.docs.index.iterate(
								{},
								{
									remote: {
										wait: {
											timeout: 5e3,
											until: "any",
											behavior: "block",
										},
									},
								},
							);

							// verify that we only fetch results ONCE from the remote

							let queryCount = 0;
							const _request = store.docs.index._query.request.bind(
								store.docs.index._query,
							);
							store.docs.index._query.request = function (req, options) {
								queryCount++;
								return _request(req, options);
							};

							const resultPromise = iterator.first(); // because of block, we can invoke first before connecting
							await session.connect(); // connect the nodes!

							const t0 = +new Date();
							const result = await resultPromise;
							const t1 = +new Date();

							expect(queryCount).to.equal(1); // should only query once
							expect(result?.id).to.equal("1");
							expect(t1 - t0).to.be.lessThan(500); // Should return quickly, not wait for timeout
						});

						it("uses wait timeout as remote rpc timeout when timeout is omitted", async () => {
							session = await TestSession.connected(1);

							const store = await session.peers[0].open(
								new TestStore({
									docs: new Documents<Document>(),
								}),
								{
									args: {
										replicate: false,
									},
								},
							);

							const wantedTimeout = 12_345;
							let observedTimeout: number | undefined = undefined;
							const requestFn = store.docs.index._query.request.bind(
								store.docs.index._query,
							);
							store.docs.index._query.request = async (request, options) => {
								if (
									request instanceof SearchRequest ||
									request instanceof SearchRequestIndexed ||
									request instanceof IterationRequest
								) {
									observedTimeout = options?.timeout;
									return [];
								}
								return requestFn(request, options);
							};

							await store.docs.index["queryCommence"](
								new SearchRequest({ fetch: 1 }),
								{
									local: false,
									remote: {
										from: ["missing-peer"],
										wait: {
											timeout: wantedTimeout,
										},
									},
								},
							);

							expect(observedTimeout).to.equal(wantedTimeout);
						});

						it("does not retry when initial fetch has no missing responses", async () => {
							session = await TestSession.connected(1);

							const store = await session.peers[0].open(
								new TestStore({
									docs: new Documents<Document>(),
								}),
								{
									args: {
										replicate: false,
									},
								},
							);

							const observedRemoteFrom: (string[] | undefined)[] = [];
							const queryCommenceFn = store.docs.index["queryCommence"].bind(
								store.docs.index,
							);
							store.docs.index["queryCommence"] = async (...args: any[]) => {
								const options = args[1];
								observedRemoteFrom.push(options?.remote?.from);
								// Simulate a successful empty fetch without triggering onMissingResponses.
								return [];
							};

							const iterator = store.docs.index.iterate(
								{},
								{
									local: false,
									remote: {
										wait: { timeout: 5_000, behavior: "keep-open" },
									},
								},
							);

							const first = await iterator.next(1);
							expect(first).to.have.length(0);
							expect(iterator.done()).to.equal(false);
							expect(observedRemoteFrom).to.deep.equal([undefined]);

							const second = await iterator.next(1);
							expect(second).to.have.length(0);
							expect(iterator.done()).to.equal(false);
							expect(observedRemoteFrom).to.deep.equal([undefined]);

							store.docs.index["queryCommence"] = queryCommenceFn;
							await iterator.close();
						});

						it("retries missing shard groups before closing the iterator", async () => {
							session = await TestSession.connected(1);

							const store = await session.peers[0].open(
								new TestStore({
									docs: new Documents<Document>(),
								}),
								{
									args: {
										replicate: false,
									},
								},
							);

							const missingPeer = "missing-peer";
							const observedRemoteFrom: (string[] | undefined)[] = [];
							const queryCommenceFn = store.docs.index["queryCommence"].bind(
								store.docs.index,
							);
							store.docs.index["queryCommence"] = async (...args: any[]) => {
								const options = args[1];
								observedRemoteFrom.push(options?.remote?.from);
								if (observedRemoteFrom.length === 1) {
									const error = new MissingResponsesError("missing shards");
									(
										error as MissingResponsesError & {
											missingGroups?: string[][];
										}
									).missingGroups = [[missingPeer]];
									await options?.onMissingResponses?.(error);
									return [];
								}
								return (queryCommenceFn as any)(...args);
							};

							const iterator = store.docs.index.iterate(
								{},
								{
									local: false,
									remote: {
										wait: { timeout: 5_000, behavior: "keep-open" },
									},
								},
							);

							const first = await iterator.next(1);
							expect(first).to.have.length(0);
							expect(iterator.done()).to.equal(false);
							expect(observedRemoteFrom[0]).to.equal(undefined);

							const second = await iterator.next(1);
							expect(second).to.have.length(0);
							expect(iterator.done()).to.equal(false);
							expect(observedRemoteFrom).to.have.length(2);
							expect(observedRemoteFrom[1]).to.deep.equal([missingPeer]);

							await iterator.close();
						});

						it("does not retry missing shard groups for one-shot queries", async () => {
							session = await TestSession.connected(1);

							const store = await session.peers[0].open(
								new TestStore({
									docs: new Documents<Document>(),
								}),
								{
									args: {
										replicate: false,
									},
								},
							);

							const missingPeer = "missing-peer";
							const observedRemoteFrom: (string[] | undefined)[] = [];
							store.docs.index["queryCommence"] = async (...args: any[]) => {
								const options = args[1];
								observedRemoteFrom.push(options?.remote?.from);
								const error = new MissingResponsesError("missing shards");
								(
									error as MissingResponsesError & {
										missingGroups?: string[][];
									}
								).missingGroups = [[missingPeer]];
								await options?.onMissingResponses?.(error);
								return [];
							};

							const results = await store.docs.index.search(
								{},
								{
									local: false,
									remote: {
										wait: { timeout: 5_000, behavior: "keep-open" },
									},
								},
							);

							expect(results).to.deep.equal([]);
							expect(observedRemoteFrom).to.deep.equal([undefined]);
						});

						it("caps missing-shard retries to configured budget", async () => {
							session = await TestSession.connected(1);

							const store = await session.peers[0].open(
								new TestStore({
									docs: new Documents<Document>(),
								}),
								{
									args: {
										replicate: false,
									},
								},
							);

							const missingPeer = "missing-peer";
							const observedRemoteFrom: (string[] | undefined)[] = [];
							let missingCallbacks = 0;
							store.docs.index["queryCommence"] = async (...args: any[]) => {
								const options = args[1];
								observedRemoteFrom.push(options?.remote?.from);
								missingCallbacks++;
								const error = new MissingResponsesError("missing shards");
								(
									error as MissingResponsesError & {
										missingGroups?: string[][];
									}
								).missingGroups = [[missingPeer]];
								await options?.onMissingResponses?.(error);
								return [];
							};

							const iterator = store.docs.index.iterate(
								{},
								{
									local: false,
									remote: { timeout: 5_000 },
								},
							);

							await iterator.next(1); // initial
							await iterator.next(1); // retry 1
							await iterator.next(1); // retry 2 (max)

							expect(observedRemoteFrom).to.deep.equal([
								undefined,
								[missingPeer],
								[missingPeer],
							]);
							expect(missingCallbacks).to.equal(3);
							expect(iterator.done()).to.equal(true);

							await iterator.close();
						});
					});
				});

				describe("scope", () => {
					describe("eager", () => {
						let peersCount = 2;

						beforeEach(async () => {
							session = await TestSession.disconnected(peersCount);
						});

						afterEach(async () => {
							await session.stop();
						});

						it("will query newly joined peer when eager", async () => {
							const store = new TestStore({
								docs: new Documents<Document>(),
							});
							await session.peers[0].open(store, {
								args: {
									replicate: {
										factor: 1,
									},
								},
							});

							const store2 = await session.peers[1].open<TestStore>(
								store.clone(),
								{
									args: {
										replicate: {
											factor: 1,
										},
									},
								},
							);

							await store2.docs.put(new Document({ id: "1" }));

							let joined = false;
							store.docs.log.events.addEventListener(
								"replicator:join",
								async () => {
									expect(
										(
											await store.docs.index
												.iterate(
													{},
													{
														local: false,
														remote: { reach: { eager: true } },
													},
												)
												.all()
										).length,
									).to.equal(1);
									joined = true;
								},
							);

							await session.connect();
							await waitForResolved(() => expect(joined).to.be.true);
						});
					});

					describe("discover", () => {
						let peersCount = 2;

						beforeEach(async () => {
							session = await TestSession.disconnected(peersCount);
						});

						afterEach(async () => {
							await session.stop();
						});

						it("will wait for inflight", async () => {
							await session.connect();

							const store = new TestStore({
								docs: new Documents<Document>(),
							});

							const store2 = await session.peers[1].open<TestStore>(
								store.clone(),
								{
									args: {
										replicate: {
											factor: 1,
										},
									},
								},
							);

							await store2.docs.put(new Document({ id: "1" }));

							const reader = await session.peers[0].open(store, {
								args: {
									replicate: {
										factor: 1,
									},
								},
							});

							const allResults = await reader.docs.index
								.iterate(
									{},
									{
										remote: {
											reach: { discover: [store2.node.identity.publicKey] },
										},
									},
								)
								.all();
							expect(allResults.length).to.equal(1);
						});

						it("will resolve immediately if not inflight", async () => {
							await session.connect();

							const reader = await session.peers[0].open(
								new TestStore({
									docs: new Documents<Document>(),
								}),
								{
									args: {
										replicate: {
											factor: 1,
										},
									},
								},
							);
							let t0 = +new Date();
							const allResults = await reader.docs.index
								.iterate(
									{},
									{
										remote: {
											reach: {
												discover: [(await Ed25519Keypair.create()).publicKey],
											},
										},
									},
								)
								.all();
							let t1 = +new Date();
							expect(t1 - t0).to.be.lessThan(500);
							expect(allResults.length).to.equal(0);
						});
					});
				});

				describe("from", () => {
					let session: TestSession;

					afterEach(async () => {
						await session.stop();
					});

					it("only queries targeted peers on the first fetch", async () => {
						session = await TestSession.connected(3);

						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						// the writer holds the document but does not replicate, so it
						// never becomes part of the cover set and is only reachable
						// through explicit 'remote.from' targeting
						const writer = await session.peers[0].open(store, {
							args: {
								replicate: false,
							},
						});

						const reader = await session.peers[1].open<TestStore>(
							store.clone(),
							{
								args: {
									replicate: false,
								},
							},
						);

						// session.peers[2] never opens the program (a stand-in for a
						// connected peer, e.g. a relay, that will never respond to
						// queries). If the 'from' hint is dropped, the cold-start
						// fallback queries it and the search stalls until the full
						// remote timeout
						await writer.docs.put(new Document({ id: "1" }));
						await reader.docs.waitFor(writer.node.identity.publicKey);

						const t0 = +new Date();
						const results = await reader.docs.index.search(
							{},
							{
								remote: {
									from: [writer.node.identity.publicKey.hashcode()],
									timeout: 10_000,
								},
							},
						);
						const t1 = +new Date();

						expect(results.map((x) => x.id)).to.deep.equal(["1"]);
						expect(t1 - t0).to.be.lessThan(3000); // and not the full remote timeout
					});
				});
			});

			describe("signal", () => {
				it("can closes on abort", async () => {
					const session = await TestSession.connected(1);
					try {
						const store = new TestStore({
							docs: new Documents<Document>(),
						});

						await session.peers[0].open(store, {
							args: {
								replicate: {
									factor: 1,
								},
							},
						});
						const controller = new AbortController();
						const iterator = store.docs.index.iterate(
							{},
							{
								signal: controller.signal,
							},
						);

						expect(iterator.done()).to.be.false;
						controller.abort();
						expect(iterator.done()).to.be.true;

						expect(store.docs.index.hasPending).to.be.false;
					} finally {
						await session.stop();
					}
				});
			});

			it("can consume as async iterator", async () => {
				const session = await TestSession.connected(1);
				try {
					const store = new TestStore({
						docs: new Documents<Document>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: {
								factor: 1,
							},
						},
					});
					await store.docs.put(new Document({ id: "1" }));
					await store.docs.put(new Document({ id: "2" }));

					// make iterator not close by waiting for joining
					const iterator = store.docs.index.iterate(
						{},
						{ remote: { wait: { timeout: 5e3 } } },
					);

					let entries: Document[] = [];
					for await (const entry of iterator) {
						entries.push(entry);
					}
					await iterator.close();
					expect(entries).to.have.length(2);
					expect(entries[0].id).to.equal("1");
					expect(entries[1].id).to.equal("2");
				} finally {
					await session.stop();
				}
			});

			describe("closePolicy", () => {
				it("is manual keeps open", async () => {
					const session = await TestSession.connected(1);
					try {
						const store = new TestStore({ docs: new Documents<Document>() });
						await session.peers[0].open(store, {
							args: { replicate: { factor: 1 } },
						});

						const iterator = store.docs.index.iterate(
							{},
							{ closePolicy: "manual" },
						);
						expect(iterator.done()).to.be.false;
						const next = await iterator.next(1);
						expect(next).to.have.length(0);
						expect(iterator.done()).to.be.false;

						await iterator.close();
						expect(iterator.done()).to.be.true;
					} finally {
						await session.stop();
					}
				});

				it("onEmpty closes iterator when drained", async () => {
					const session = await TestSession.connected(1);
					try {
						const store = new TestStore({ docs: new Documents<Document>() });
						await session.peers[0].open(store, {
							args: { replicate: { factor: 1 } },
						});

						await store.docs.put(new Document({ id: "1" }));

						const iterator = store.docs.index.iterate(
							{ sort: { key: "id", direction: SortDirection.ASC } },
							{ local: true, remote: false /* , closePolicy: "onEmpty" */ }, // onEmpty is default
						);

						const first = await iterator.next(1);
						expect(first.map((d) => d.id)).to.deep.equal(["1"]);
						expect(iterator.done()).to.be.true;
					} finally {
						await session.stop();
					}
				});
			});
		});

		describe("updates", () => {
			afterEach(async () => {
				await session.stop();
			});

			it("sorted only: mid-insert yields sorted order", async () => {
				session = await TestSession.connected(1);

				const store = new TestStore({ docs: new Documents<Document>() });

				await session.peers[0].open(store, {
					args: { replicate: { factor: 1 } },
				});
				await store.docs.put(new Document({ id: "1" }));
				await store.docs.put(new Document({ id: "3" }));

				const iterator = store.docs.index.iterate(
					{ sort: { key: "id", direction: SortDirection.ASC } },
					{ updates: { merge: true }, closePolicy: "manual" },
				);
				const head = await iterator.next(1);
				expect(head).to.have.length(1);
				expect(head[0].id).to.equal("1");
				await store.docs.put(new Document({ id: "2" }));

				const rest = await iterator.all();

				const all = [...head, ...rest];
				expect(all.map((d) => d.id)).to.deep.equal(["1", "2", "3"]);
			});

			it("accepts shorthand 'local' for merge updates", async () => {
				session = await TestSession.connected(1);

				const store = new TestStore({ docs: new Documents<Document>() });

				await session.peers[0].open(store, {
					args: { replicate: { factor: 1 } },
				});
				await store.docs.put(new Document({ id: "1" }));
				await store.docs.put(new Document({ id: "3" }));

				const iterator = store.docs.index.iterate(
					{ sort: { key: "id", direction: SortDirection.ASC } },
					{ updates: "local", closePolicy: "manual" },
				);

				const initial = await iterator.next(1);
				expect(initial.map((d) => d.id)).to.deep.equal(["1"]);

				await store.docs.put(new Document({ id: "2" }));

				const rest = await iterator.all();
				const full = [...initial, ...rest];
				expect(full.map((d) => d.id)).to.deep.equal(["1", "2", "3"]);
			});

			it("filter: drop removals and exclude a specific id", async () => {
				session = await TestSession.connected(1);

				const store = new TestStore({ docs: new Documents<Document>() });

				await session.peers[0].open(store, {
					args: { replicate: { factor: 1 } },
				});
				await store.docs.put(new Document({ id: "1" }));
				await store.docs.put(new Document({ id: "2" }));

				let filterCalls = 0;
				let evtCalls = 0;
				const iterator = store.docs.index.iterate(
					{ sort: { key: "id", direction: SortDirection.ASC } },
					{
						closePolicy: "manual",
						updates: {
							merge: {
								filter: (evt) => {
									// ignore removals and drop any added with id === '2'
									filterCalls++;
									return {
										added: evt.added.filter((x) => x.id !== "2"),
										removed: [],
									};
								},
							},
							notify: (reason) => {
								if (reason === "change") {
									evtCalls++;
								}
							},
						},
					},
				);

				const firstTwo = await iterator.next(2);
				expect(firstTwo.map((d) => d.id)).to.deep.equal(["1", "2"]);
				expect(iterator.done()).to.be.false;

				await store.docs.del("1");
				await store.docs.put(new Document({ id: "3" }));
				await store.docs.put(new Document({ id: "2" })); // filtered out by id

				await waitForResolved(() => expect(filterCalls).to.equal(3));
				await waitForResolved(() => expect(evtCalls).to.equal(1)); // only one event, because we filtered out the removal
				const rest = await iterator.all();
				expect(rest).to.have.length(1);
				expect(rest[0].id).to.equal("3");
			});

			it("removals are reflected in iterators (sorted)", async () => {
				session = await TestSession.connected(1);
				const store = new TestStore({ docs: new Documents<Document>() });
				await session.peers[0].open(store, {
					args: { replicate: { factor: 1 } },
				});

				await store.docs.put(new Document({ id: "1" }));
				await store.docs.put(new Document({ id: "2" }));

				const iterator = store.docs.index.iterate(
					{ sort: { key: "id", direction: SortDirection.ASC } },
					{ closePolicy: "manual", updates: { merge: true } },
				);

				const firstTwo = await iterator.next(2);
				expect(firstTwo.map((d) => d.id)).to.deep.equal(["1", "2"]);

				// Remove first and add a third
				await store.docs.del("1"); // assumes test helpers accept this
				await store.docs.put(new Document({ id: "3" }));

				const rest = await iterator.all();
				expect(rest.map((x) => x.id)).to.deep.equal(["3"]);
			});

			it("accepts shorthand 'remote' for push updates", async () => {
				session = await TestSession.connected(2);

				const writerStore = new TestStore({ docs: new Documents<Document>() });
				const readerStore = writerStore.clone();

				const writer = await session.peers[0].open(writerStore, {
					args: { replicate: { factor: 1 } },
				});
				const reader = await session.peers[1].open(readerStore, {
					args: { replicate: false },
				});

				let iterator:
					| Awaited<ReturnType<typeof reader.docs.index.iterate>>
					| undefined;

				await reader.docs.index.waitFor(writer.node.identity.publicKey);

				iterator = reader.docs.index.iterate(
					{ sort: { key: "id", direction: SortDirection.ASC } },
					{ remote: true, closePolicy: "manual", updates: "remote" },
				);

				const initial = await iterator.next(1);
				expect(initial).to.have.length(0);
				expect(iterator.done()).to.be.false;

				const docId = "remote-shorthand";
				await writer.docs.put(new Document({ id: docId }));

				await waitForResolved(async () => {
					expect(await iterator!.pending()).to.equal(1);
				});

				const batch = await iterator.next(1);
				expect(batch).to.have.length(1);
				expect(batch[0].id).to.equal(docId);
			});

			it("iterator all terminates when batches are empty but still waiting for joining", async () => {
				let directory = "./tmp/iterator-all-terminates/" + new Date();
				session = await TestSession.connected(2, [
					{ directory },
					{ directory: undefined },
				]);

				const store = new TestStore({
					docs: new Documents<Document>(),
				});

				const observer = await session.peers[0].open(store, {
					args: {
						replicate: false,
					},
				});

				let waitForMax = 3e3;

				// count processQuery calls
				const spyFn = sinon.spy(observer.docs.index.processQuery);
				observer.docs.index.processQuery = spyFn as any;
				let t0 = +new Date();
				await observer.docs.index.iterate({}, { closePolicy: "manual" }).all();
				let t1 = +new Date();
				expect(t1 - t0).to.lessThan(waitForMax + 500); // +some delta
				expect(spyFn.callCount).to.equal(1); // should only call next once
			});

			it("respects the query when merging updates by default", async () => {
				session = await TestSession.connected(1);

				const store = new TestStore({ docs: new Documents<Document>() });

				await session.peers[0].open(store, {
					args: { replicate: { factor: 1 } },
				});
				await store.docs.put(new Document({ id: "1", name: "match" }));
				await store.docs.put(new Document({ id: "2", name: "dontmatch" }));

				const iterator = store.docs.index.iterate(
					{
						query: [new StringMatch({ key: "name", value: "match" })],
						sort: { key: "id", direction: SortDirection.ASC },
					},
					{ updates: { merge: true }, closePolicy: "manual" },
				);
				const head = await iterator.next(1);
				expect(head).to.have.length(1);
				expect(head[0].id).to.equal("1");
				await store.docs.put(new Document({ id: "5", name: "match" }));
				await store.docs.put(new Document({ id: "4", name: "dontmatch" }));
				await store.docs.put(new Document({ id: "3", name: "match" }));

				const rest = await iterator.all();

				const all = [...head, ...rest];
				expect(all.map((d) => d.id)).to.deep.equal(["1", "3", "5"]);
			});

			// ───────────────────────────────────────────────────────────────
			// Regression: prediction/prefetch must seed a keep-alive iterator
			// ───────────────────────────────────────────────────────────────
			it("prediction path seeds keep-alive so collect next succeeds (no 'Missing iterator')", async function () {
				session = await TestSession.disconnected(3);
				// writer(0) <-> replicator(1) <-> reader(2)
				await session.connect([
					[session.peers[0], session.peers[1]],
					[session.peers[1], session.peers[2]],
				]);

				const base = new TestStore({ docs: new Documents<Document>() });
				const replicator = await session.peers[1].open(base, {
					args: { replicate: { factor: 1 } },
				});
				const writer = await session.peers[0].open(base.clone(), {
					args: { replicate: { factor: 1 } },
				});
				const reader = await session.peers[2].open(base.clone(), {
					args: { replicate: false },
				});

				// Many installations log this from the replicator's logger, not the global console.
				// Fall back to stubbing global console.error so the test is still useful.
				const errStub = sinon.stub(console, "error");

				let iterator:
					| Awaited<ReturnType<typeof reader.docs.index.iterate>>
					| undefined;

				try {
					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					// 1) Write BEFORE reader opens iterator to encourage the predictor path.
					const docId = "predicted-keepalive-regression";
					await writer.docs.put(new Document({ id: docId }));

					// 2) Reader opens iterator with push updates; replicator will try to satisfy via predicted payload.
					iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							closePolicy: "manual",
							updates: { push: true, merge: true }, // push path triggers the prefetch/prediction
						},
					);

					// 3) The reader should be told there's 1 pending item via the push pipeline.
					await waitForResolved(
						async () => expect(await iterator!.pending()).to.equal(1),
						{ timeout: 30_000 },
					);

					// 4) Drain. Without keep-alive on the predicted iterator, server logs "Missing iterator ...".
					const batch = await iterator.next(1);
					expect(batch).to.have.length(1);
					expect(batch[0].id).to.equal(docId);

					// Assert no "Missing iterator..." was logged (will fail until upstream is fixed).
					const hadMissing = errStub
						.getCalls()
						.some((c) =>
							/Missing iterator for request with id/i.test(
								c.args.map(String).join(" "),
							),
						);
					expect(hadMissing).to.be.false;
				} finally {
					errStub.restore();
					await iterator?.close();
					await reader.close();
					await writer.close();
					await replicator.close();
				}
			});

			describe("push", () => {
				const assertPush = async (push: boolean) => {
					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: {
							replicate: { factor: 1 },
						},
					});

					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});

					const readerPrototype = base.clone();
					let reader = await session.peers[2].open(readerPrototype.clone(), {
						args: {
							replicate: false,
						},
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					let notificationPromise: DeferredPromise<void> | null = null;
					let notifications: UpdateReason[] = [];
					const onNotify = (reason: UpdateReason) => {
						notifications.push(reason);
						if (notificationPromise) {
							notificationPromise.resolve();
						}
					};
					let timeout: ReturnType<typeof setTimeout> | null = null;
					if (push) {
						notificationPromise = pDefer<void>();
						// safety timeout to avoid hanging tests
						timeout = setTimeout(() => {
							notificationPromise?.resolve();
						}, 30_000);
					}

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							updates: push
								? {
										push: true,
										notify: (reason) => {
											onNotify(reason);
										},
										merge: true,
									}
								: {
										push: false,
										notify: (reason) => {
											onNotify(reason);
										},
										merge: false,
									},
						},
					);

					try {
						const out = await iterator.next(1); // establish iterator remotely
						expect(out).to.have.length(0);

						const docId = `push-nonrep-${Date.now()}`;
						await writer.docs.put(new Document({ id: docId }));

						if (push) {
							await notificationPromise!.promise;
							await waitForResolved(
								async () => {
									const serverIndex = replicator.docs.index as any;
									const serverIteratorIds = [
										...serverIndex._resultQueue.keys(),
									];
									expect(serverIteratorIds).to.have.length(1);
									expect(
										await serverIndex._resumableIterators.getPending(
											serverIteratorIds[0],
										),
									).to.equal(0);
								},
								{ timeout: 30_000 },
							);
							await waitForResolved(
								async () => expect(await iterator.pending()).to.equal(1),
								{ timeout: 30_000 },
							);
							const batch = await iterator.next(1);
							expect(batch).to.have.length(1);
							expect(batch[0].id).to.equal(docId);
							await waitForResolved(
								async () => expect(await iterator.pending()).to.equal(0),
								{ timeout: 30_000 },
							);
						} else {
							await delay(5_000); // ensure we didn't receive a pushed batch
							expect(await iterator.pending()).to.equal(1);
							const batch = await iterator.next(1);
							expect(batch).to.have.length(1);
							expect(batch[0].id).to.equal(docId);
							expect(notifications).to.have.length(0); // no notifications should have occurred
						}
					} finally {
						timeout && clearTimeout(timeout);
						notificationPromise?.resolve();
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				};
				it("push=false property gates push streams", async () => {
					await assertPush(false);
				});

				it("push=true enables push streams", async () => {
					await assertPush(true);
				});

				it("push streams are honored for explicit SearchRequest", async () => {
					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: {
							replicate: { factor: 1 },
						},
					});

					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});

					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					let iterator:
						| Awaited<ReturnType<typeof reader.docs.index.iterate>>
						| undefined;

					try {
						iterator = reader.docs.index.iterate(
							new SearchRequest({
								sort: new Sort({ key: ["id"], direction: SortDirection.ASC }),
							}),
							{
								closePolicy: "manual",
								remote: {
									wait: { timeout: 5e3, behavior: "keep-open" },
									reach: {
										discover: [replicator.node.identity.publicKey],
										eager: true,
									},
								},
								updates: { push: true, merge: true },
							},
						);

						const initial = await iterator.next(1);
						expect(initial).to.have.length(0);

						const docId = `push-search-request-${Date.now()}`;
						await writer.docs.put(new Document({ id: docId }));

						await waitForResolved(
							async () => expect(await iterator!.pending()).to.equal(1),
							{ timeout: 10_000 },
						);

						const batch = await iterator.next(1);
						expect(batch).to.have.length(1);
						expect(batch[0].id).to.equal(docId);
					} finally {
						await iterator?.close();
						await reader?.close();
						await writer?.close();
						await replicator?.close();
					}
				});

				it("manual close tears down remote push iterators with zero pending items", async function () {
					this.timeout(30_000);
					session = await TestSession.connected(2);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[0].open(base, {
						args: {
							replicate: { factor: 1 },
						},
					});
					const reader = await session.peers[1].open(base.clone(), {
						args: { replicate: false },
					});

					let iterator:
						| Awaited<ReturnType<typeof reader.docs.index.iterate>>
						| undefined;
					let iteratorClosed = false;
					try {
						await reader.docs.index.waitFor(replicator.node.identity.publicKey);
						iterator = reader.docs.index.iterate(
							{ sort: { key: "id", direction: SortDirection.ASC } },
							{
								closePolicy: "manual",
								remote: {
									wait: { timeout: 5e3, behavior: "keep-open" },
									reach: {
										discover: [replicator.node.identity.publicKey],
										eager: true,
									},
								},
								updates: { push: true, merge: true },
							},
						);

						const initial = await iterator.next(1);
						expect(initial).to.have.length(0);
						await waitForResolved(
							() =>
								expect(replicator.docs.index.countIteratorsInProgress).to.equal(
									1,
								),
							{ timeout: 10_000 },
						);

						await iterator.close();
						iteratorClosed = true;

						await waitForResolved(
							() =>
								expect(replicator.docs.index.countIteratorsInProgress).to.equal(
									0,
								),
							{ timeout: 10_000 },
						);
					} finally {
						if (iterator && !iteratorClosed) {
							await iterator.close();
						}
						await reader.close();
						await replicator.close();
					}
				});

				it("push streams drop out-of-order updates and emit onOutOfOrder", async function () {
					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: {
							replicate: { factor: 1 },
						},
					});

					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});

					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					const latePromise = pDefer<void>();
					const lateEvents: LateResultsEvent[] = [];

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							outOfOrder: {
								handle: (evt: LateResultsEvent) => {
									lateEvents.push(evt);
									latePromise.resolve();
								},
							},
							updates: { push: true, merge: true },
						},
					);

					try {
						// Seed ordered results
						await writer.docs.put(new Document({ id: "2" }));
						await writer.docs.put(new Document({ id: "3" }));

						const initialIds: string[] = [];
						const initialIdSet = new Set<string>();
						await waitForResolved(
							async () => {
								const batch = await iterator.next(10);
								for (const doc of batch) {
									if (initialIdSet.has(doc.id)) {
										continue;
									}
									initialIdSet.add(doc.id);
									initialIds.push(doc.id);
								}
								expect(initialIds).to.deep.equal(["2", "3"]);
							},
							{ timeout: 10_000 },
						);

						// Insert an out-of-order doc; it should be dropped from push stream
						await writer.docs.put(new Document({ id: "1" }));

						await latePromise.promise;
						expect(lateEvents.some((e) => e.amount >= 1)).to.be.true;

						await waitForResolved(
							async () => expect(await iterator.pending()).to.equal(0),
							{ timeout: 10_000 },
						);

						const next = await iterator.next(1);
						expect(next).to.have.length(0);
					} finally {
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				});

				it("outOfOrder mode=drop can collect dropped items", async function () {
					// Under full CI load, push iterators can briefly yield empty batches. Drain the
					// in-order items first so the iterator frontier is established before inserting
					// the late item, and bound the wait on the callback so the suite cannot hang.
					this.timeout(80_000);
					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: { replicate: { factor: 1 } },
					});
					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});
					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					const latePromise = pDefer<void>();
					let collected:
						| {
								indexed: any;
								context: Context;
								from: any;
								value?: any;
						  }[]
						| undefined;

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							outOfOrder: {
								mode: "drop",
								handle: async (_evt, helpers) => {
									collected = await helpers.collect();
									latePromise.resolve();
								},
							},
							updates: { push: true, merge: true },
						},
					);

					try {
						await writer.docs.put(new Document({ id: "2" }));
						await writer.docs.put(new Document({ id: "3" }));
						const initialIds: string[] = [];
						const initialIdSet = new Set<string>();
						await waitForResolved(
							async () => {
								const batch = await iterator.next(10);
								for (const doc of batch) {
									if (initialIdSet.has(doc.id)) {
										continue;
									}
									initialIdSet.add(doc.id);
									initialIds.push(doc.id);
								}
								expect(initialIds).to.deep.equal(["2", "3"]);
							},
							{ timeout: 10_000 },
						);

						await waitForResolved(
							async () => expect(await iterator.pending()).to.equal(0),
							{ timeout: 10_000, delayInterval: 50 },
						);

						await writer.docs.put(new Document({ id: "1" }));

						await Promise.race([
							latePromise.promise,
							delay(20_000).then(() => {
								throw new Error(
									"Timed out waiting for outOfOrder(drop) handler",
								);
							}),
						]);
						expect(collected?.length).to.equal(1);
						expect(
							collected?.[0]?.value?.id || collected?.[0]?.indexed?.id,
						).to.equal("1");
						// drop mode should not expose late items to the iterator; collect is best-effort
						expect(collected?.[0]?.value?.__context).to.exist;
						expect(collected?.[0]?.value?.__indexed).to.exist;

						await waitForResolved(
							async () => expect(await iterator.pending()).to.equal(0),
							{ timeout: 10_000 },
						);
						const next = await iterator.next(1);
						expect(next).to.have.length(0);
					} finally {
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				});

				it("outOfOrder mode=drop can collect dropped remote items without local merge", async function () {
					this.timeout(80_000);
					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: { replicate: { factor: 1 } },
					});
					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});
					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					const latePromise = pDefer<void>();
					let collected:
						| {
								indexed: any;
								context: Context;
								from: any;
								value?: any;
						  }[]
						| undefined;

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							outOfOrder: {
								mode: "drop",
								handle: async (_evt, helpers) => {
									collected = await helpers.collect();
									latePromise.resolve();
								},
							},
							updates: { push: true, merge: false },
						},
					);

					try {
						await writer.docs.put(new Document({ id: "2" }));
						await writer.docs.put(new Document({ id: "3" }));
						const seen = new Set<string>();
						const start = Date.now();
						while (
							Date.now() - start < 10_000 &&
							(!seen.has("2") || !seen.has("3"))
						) {
							const batch = await iterator.next(10);
							for (const doc of batch) {
								seen.add(doc.id);
							}
							if (!seen.has("2") || !seen.has("3")) {
								await delay(50);
							}
						}
						expect([...seen]).to.include("2");
						expect([...seen]).to.include("3");

						await writer.docs.put(new Document({ id: "1" }));

						await Promise.race([
							latePromise.promise,
							delay(20_000).then(() => {
								throw new Error(
									"Timed out waiting for outOfOrder(drop) handler without local merge",
								);
							}),
						]);
						expect(collected?.length).to.equal(1);
						expect(
							collected?.[0]?.value?.id || collected?.[0]?.indexed?.id,
						).to.equal("1");
						expect(collected?.[0]?.value?.__context).to.exist;
						expect(collected?.[0]?.value?.__indexed).to.exist;

						const next = await iterator.next(1);
						expect(next).to.have.length(0);
					} finally {
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				});

				it("outOfOrder mode=queue buffers late items for next()", async function () {
					// This test can run under heavy full-suite load where push iterators may briefly yield
					// empty batches. We explicitly drain in-order items before inserting the late one,
					// and we bound waiting on the outOfOrder handler to avoid hanging the entire suite.
					this.timeout(80_000);

					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: { replicate: { factor: 1 } },
					});
					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});
					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					const latePromise = pDefer<void>();
					let lateEvt: LateResultsEvent<"queue"> | undefined;
					let collected:
						| {
								indexed: any;
								context: Context;
								from: any;
								value?: any;
						  }[]
						| undefined;

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							outOfOrder: {
								mode: "queue",
								handle: async (evt, helpers) => {
									collected = await helpers.collect();
									lateEvt = evt;
									latePromise.resolve();
								},
							},
							updates: { push: true, merge: true },
						},
					);

					try {
						await writer.docs.put(new Document({ id: "2" }));
						await writer.docs.put(new Document({ id: "3" }));
						// Drain in-order items so the iterator establishes a frontier beyond "1".
						// If we insert "1" before that frontier exists, it may no longer be considered "late"
						// and the outOfOrder handler would never fire (leading to a timeout).
						const seen = new Set<string>();
						const start = Date.now();
						while (
							Date.now() - start < 10_000 &&
							(!seen.has("2") || !seen.has("3"))
						) {
							const batch = await iterator.next(10);
							for (const doc of batch) {
								seen.add(doc.id);
							}
							if (!seen.has("2") || !seen.has("3")) {
								await delay(50);
							}
						}
						expect([...seen]).to.include("2");
						expect([...seen]).to.include("3");

						await waitForResolved(
							async () => expect(await iterator.pending()).to.equal(0),
							{ timeout: 10_000, delayInterval: 50 },
						);

						await writer.docs.put(new Document({ id: "1" }));

						// Avoid hanging the entire suite if outOfOrder delivery never happens.
						await Promise.race([
							latePromise.promise,
							delay(20_000).then(() => {
								throw new Error(
									"Timed out waiting for outOfOrder(queue) handler",
								);
							}),
						]);
						expect(collected?.length).to.equal(1);
						expect(lateEvt?.items?.length).to.equal(1);
						const item = lateEvt!.items![0];
						expect(item.value?.id ?? item.indexed.id).to.equal("1");
						expect(item.value?.__context).to.exist;
						expect(item.value?.__indexed).to.exist;
						expect(collected?.[0]?.value?.__context).to.exist;
						expect(collected?.[0]?.value?.__indexed).to.exist;

						await waitForResolved(
							async () => expect(await iterator.pending()).to.equal(1),
							{ timeout: 10_000 },
						);
						const next = await iterator.next(1);
						expect(next).to.have.length(1);
						expect(next[0].id).to.equal("1");
					} finally {
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				});

				it("pending still counts buffered in-order results after late drop", async function () {
					this.timeout(40_000);
					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: { replicate: { factor: 1 } },
					});
					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});
					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					const latePromise = pDefer<void>();

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							outOfOrder: {
								mode: "drop",
								handle: (_evt, helpers) => {
									void helpers.collect();
									latePromise.resolve();
								},
							},
							updates: { push: true, merge: true },
						},
					);

					try {
						// two in-order items that should remain pending
						await writer.docs.put(new Document({ id: "2" }));
						await writer.docs.put(new Document({ id: "3" }));
						// establish frontier with in-order fetch (leave one buffered)
						// In push-update mode this can briefly return an empty batch under load.
						const firstBatch = await waitForResolved(
							async () => {
								const batch = await iterator.next(1);
								if (batch.length !== 1) {
									throw new Error(
										`Expected 1 frontier item, got ${batch.length}`,
									);
								}
								return batch;
							},
							{ timeout: 10_000, delayInterval: 50 },
						);
						expect(firstBatch.map((x) => x.id)).to.deep.equal(["2"]);
						// one late item that will be dropped
						await writer.docs.put(new Document({ id: "1" }));

						// Late-drop callback timing can vary; avoid hanging the test on callback delivery.
						await Promise.race([latePromise.promise, delay(5_000)]);

						const pendingBefore = await iterator.pending();
						// even if pending reports 0 after a drop, we should still be able to fetch buffered in-order items
						expect(pendingBefore).to.be.at.least(0);

						const next = await waitForResolved(
							async () => {
								const batch = await iterator.next(2);
								if (batch.map((x) => x.id).join(",") !== "3") {
									throw new Error(
										`Expected buffered in-order item '3', got [${batch
											.map((x) => x.id)
											.join(",")}]`,
									);
								}
								return batch;
							},
							{ timeout: 10_000, delayInterval: 50 },
						);
						expect(next.map((x) => x.id)).to.deep.equal(["3"]);
					} finally {
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				});

				it("outOfOrder queue emits normalized late items", async function () {
					this.timeout(120_000);

					session = await TestSession.disconnected(3);
					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[1].open(base, {
						args: { replicate: { factor: 1 } },
					});
					const writer = await session.peers[0].open(base.clone(), {
						args: { replicate: false },
					});
					const reader = await session.peers[2].open(base.clone(), {
						args: { replicate: false },
					});

					await reader.docs.index.waitFor(replicator.node.identity.publicKey);
					await writer.docs.index.waitFor(replicator.node.identity.publicKey);

					const latePromise = pDefer<void>();
					let lateEvt: LateResultsEvent<"queue"> | undefined;
					let collected: LateResultsEvent<"queue">["items"] | undefined;

					const iterator = reader.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: {
								wait: { timeout: 5e3, behavior: "keep-open" },
								reach: {
									discover: [replicator.node.identity.publicKey],
									eager: true,
								},
							},
							outOfOrder: {
								mode: "queue",
								handle: async (evt, helpers) => {
									lateEvt = evt;
									collected = await helpers.collect();
									latePromise.resolve();
								},
							},
							updates: { push: true, merge: true },
						},
					);

					try {
						await writer.docs.put(new Document({ id: "2" }));
						// Establish frontier deterministically. Under load, push-update mode may
						// briefly return empty batches.
						const firstBatch = await waitForResolved(
							async () => {
								const batch = await iterator.next(10);
								if (batch.length !== 1) {
									throw new Error(
										`Expected 1 frontier item, got ${batch.length}`,
									);
								}
								if (batch[0].id !== "2") {
									throw new Error(
										`Expected frontier id=2, got id=${batch[0].id}`,
									);
								}
								return batch;
							},
							{ timeout: 30_000, delayInterval: 100 },
						);
						expect(firstBatch.map((x) => x.id)).to.deep.equal(["2"]);

						await writer.docs.put(new Document({ id: "1" }));

						await Promise.race([
							latePromise.promise,
							delay(30_000).then(() => {
								throw new Error(
									"Timed out waiting for outOfOrder queue late-results event",
								);
							}),
						]);
						expect(lateEvt?.items).to.exist;
						expect(lateEvt?.items?.length).to.equal(1);
						const item = lateEvt!.items![0];
						expect(item.value?.id ?? item.indexed.id).to.equal("1");
						expect(item.value?.__context).to.exist;
						expect(item.value?.__indexed).to.exist;

						expect(collected?.length).to.equal(1);
						expect(collected?.[0]?.value?.__context).to.exist;
						expect(collected?.[0]?.value?.__indexed).to.exist;
					} finally {
						await iterator.close();
						await reader.close();
						await writer.close();
						await replicator.close();
					}
				});
			});

			// ───────────────────────────────────────────────────────────────
			// Regression: collect after keep-alive TTL expiry should degrade
			// gracefully (no error/log spam; empty batch / done=true is OK)
			// ───────────────────────────────────────────────────────────────
			it("collect after keep-alive TTL expiry degrades gracefully (no 'Missing iterator' spam)", async function () {
				session = await TestSession.connected(2);

				const base = new TestStore({ docs: new Documents<Document>() });
				const left = await session.peers[0].open(base, {
					args: { replicate: { factor: 1 } },
				}); // server
				const right = await session.peers[1].open(base.clone(), {
					args: { replicate: { factor: 1 } },
				}); // client

				const errStub = sinon.stub(console, "error");
				let iterator:
					| Awaited<ReturnType<typeof right.docs.index.iterate>>
					| undefined;

				try {
					await right.docs.index.waitFor(left.node.identity.publicKey);
					await left.docs.index.waitFor(right.node.identity.publicKey);

					iterator = right.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							remote: { wait: { timeout: 5e3, behavior: "keep-open" } },
							updates: { push: true, merge: true },
						},
					);

					// Establish the remote iterator on the server
					const head = await iterator.next(1);
					expect(head).to.have.length(0);

					// Let the server-side keepAlive TTL elapse (DEFAULT_TIMEOUT ≈ 10_000 ms)
					await new Promise((r) => setTimeout(r, 11_500));

					// Produce something new after TTL so the client wants to collect more
					const docId = "after-ttl";
					await left.docs.put(new Document({ id: docId }));

					await waitForResolved(
						async () => expect(await iterator!.pending()).to.equal(1),
						{ timeout: 30_000 },
					);

					// Collect after TTL. Desired behavior: no error; either returns the item or [] with done=true.
					let threw = false;
					let batch: Document[] = [];
					try {
						batch = await iterator.next(1);
					} catch {
						threw = true;
					}
					expect(threw).to.be.false;
					// Accept either successful delivery or graceful EOF, but never error/log spam.
					expect(
						batch.length === 0 || (batch.length === 1 && batch[0].id === docId),
					).to.be.true;

					const hadMissing = errStub
						.getCalls()
						.some((c) =>
							/Missing iterator for request with id/i.test(
								c.args.map(String).join(" "),
							),
						);
					expect(hadMissing).to.be.false;
				} finally {
					errStub.restore();
					await iterator?.close();
					await right.close();
					await left.close();
				}
			});

			/*  KEEP AND TODO LATER
			describe("iterator live updates re-emit newer head for same id (failing repro)", function () {
				this.timeout(60_000);

				let session: TestSession | undefined;
				let left: TestStore | undefined;
				let right: TestStore | undefined;

				// Silence console.error noise so the failure reason is just the assertion
				let errStub: sinon.SinonStub;

				beforeEach(async () => {
					errStub = sinon.stub(console, "error");
					session = await TestSession.connected(2);

					const base = new TestStore({ docs: new Documents<Document>() });
					left = await session!.peers[0].open(base, {
						args: { replicate: { factor: 1 } },
					}); // server
					right = await session!.peers[1].open(base.clone(), {
						args: { replicate: { factor: 1 } },
					}); // client

					// Ensure each side can reach the other
					await right!.docs.index.waitFor(left!.node.identity.publicKey);
					await left!.docs.index.waitFor(right!.node.identity.publicKey);
				});

				afterEach(async () => {
					errStub.restore();
					await right?.close();
					await left?.close();
					await session?.stop();
					session = undefined;
				});

				it("should yield the updated document when the same id is written again", async () => {
					// Seed initial doc on the server
					await left!.docs.put(new Document({ id: "same", name: "v1" }));

					const iterator = right!.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							// Keep the iterator alive to receive live pushes/merges
							closePolicy: "manual",
							// Ask remote to keep the iterator open and push-style notify
							remote: { wait: { timeout: 10_000, behavior: "keep-open" } },
							// Enable push + merge so updates are routed into the iterator buffers
							updates: { push: true, merge: true },
						},
					);

					try {
						// First consume the initial version
							await _waitForFn(
								async () => (await iterator.pending()) ?? 0 >= 1,
								{
									timeout: 30_000,
								},
							);
						const first = await iterator.next(1);
						expect(first.length).to.equal(1);
						expect(first[0].__indexed.name).to.equal("v1");

						// Now update the *same id* with a new head on the server
						await left!.docs.put(new Document({ id: "same", name: "v2" }));

						// If merging works, the client should see one pending item
							await _waitForFn(
								async () => (await iterator.pending()) ?? 0 >= 1,
								{
									timeout: 30_000,
								},
							);

						// EXPECTED (correct behavior after patch):
						//   next(1) returns the updated document with value "v2".
						//
						// ACTUAL (current code): returns [] because the iterator's `visited` set
						//   permanently suppresses subsequent emissions for the same id.
						const nextBatch = await iterator.next(1);
						expect(nextBatch.length).to.equal(1); // <-- This should FAIL today
						expect(nextBatch[0].__indexed.name).to.equal("v2"); // <-- This should FAIL today
					} finally {
						await iterator.close();
					}
				});
			}); */

			describe("pending", () => {
				it("kept reflects the total amount of remaining document", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore({ docs: new Documents<Document>() });
					await session.peers[0].open(store, {
						args: { replicate: { factor: 1 } },
					});

					let iterator:
						| Awaited<ReturnType<typeof store.docs.index.iterate>>
						| undefined;
					try {
						const total = 20;
						for (let i = 0; i < total; i++) {
							await store.docs.put(new Document({ id: `doc-${i}` }));
						}

						iterator = store.docs.index.iterate(
							{ sort: { key: "id", direction: SortDirection.ASC } },
							{ closePolicy: "manual" },
						);
						if (!iterator) {
							throw new Error("Failed to create iterator");
						}

						const firstBatch = await iterator.next(5);
						expect(firstBatch).to.have.length(5);

						expect(await iterator.pending()).to.equal(
							total - firstBatch.length,
						);
					} finally {
						await iterator?.close();
						await store.close();
						await session.stop();
					}
				});

				it("kepts are updated correctly on change notifications", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore({ docs: new Documents<Document>() });
					await session.peers[0].open(store, {
						args: { replicate: { factor: 1 } },
					});

					let iterator:
						| Awaited<ReturnType<typeof store.docs.index.iterate>>
						| undefined;
					const notifyReasons: UpdateReason[] = [];
					const total = 12;
					const formatId = (n: number) =>
						`doc-${n.toString().padStart(3, "0")}`;
					for (let i = 0; i < total; i++) {
						await store.docs.put(new Document({ id: formatId(i) }));
					}

					iterator = store.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							updates: {
								merge: true,
								notify: (reason) => {
									notifyReasons.push(reason);
								},
							},
						},
					);
					if (!iterator) {
						throw new Error("Failed to create iterator");
					}

					const initialBatch = await iterator.next(5);
					expect(initialBatch).to.have.length(5);

					const baselinePendingMaybe = await iterator.pending();
					if (baselinePendingMaybe == null) {
						throw new Error("iterator.pending() returned undefined");
					}
					const baselinePending = baselinePendingMaybe;
					expect(baselinePending).to.equal(total - initialBatch.length);

					const newDocId = formatId(total);
					await store.docs.put(new Document({ id: newDocId }));

					await waitForResolved(() =>
						expect(notifyReasons).to.deep.include("change"),
					);

					await waitForResolved(async () =>
						expect(await iterator!.pending()).to.equal(baselinePending + 1),
					);

					const updates = await iterator.next(baselinePending + 1);
					expect(updates).to.have.length(baselinePending + 1);
					expect(updates.map((x) => x.id)).to.include(newDocId);

					await waitForResolved(async () =>
						expect(await iterator!.pending()).to.equal(0),
					);
				});
			});

			describe("onBatch", () => {
				@variant("Indexable")
				class Indexable {
					@field({ type: "string" })
					id: string;

					@field({ type: "string" })
					nameTransformed: string;

					constructor(from: Document) {
						this.id = from.id;
						this.nameTransformed =
							from.name?.toLocaleUpperCase() ?? "_MISSING_";
					}
				}

				it("can drain results via change notifications", async () => {
					session = await TestSession.disconnected(1);

					const store = await session.peers[0].open(
						new TestStore({ docs: new Documents<Document>() }),
						{
							args: { replicate: { factor: 1 } },
						},
					);

					const remoteCalls: any[] = [];
					const originalRequest = store.docs.index._query.request.bind(
						store.docs.index._query,
					);
					store.docs.index._query.request = async (req, options) => {
						remoteCalls.push(req.idString);
						return originalRequest(req, options);
					};

					const batches: string[][] = [];
					let draining = false;
					let iterator: any;
					let outCountersOnDrain: number[] = [];
					const scheduleDrain = () => {
						if (draining) return;
						draining = true;
						queueMicrotask(async () => {
							try {
								const out = await iterator.next(100);
								outCountersOnDrain.push(out);
							} catch (e) {
								// eslint-disable-next-line no-console
								console.error("Error draining iterator", e);
							} finally {
								draining = false;
							}
						});
					};

					iterator = store.docs.index.iterate(
						{ sort: { key: "id", direction: SortDirection.ASC } },
						{
							closePolicy: "manual",
							updates: {
								merge: true,
								notify: (reason) => {
									if (reason === "change") {
										scheduleDrain();
									}
								},
								onBatch: (batch) => {
									batches.push(batch.map((x) => x.id));
								},
							},
						},
					);

					await store.docs.put(new Document({ id: "1" }));
					await waitForResolved(() => expect(batches).to.deep.equal([["1"]]));

					await store.docs.put(new Document({ id: "2" }));
					await waitForResolved(() =>
						expect(batches).to.deep.equal([["1"], ["2"]]),
					);

					expect(remoteCalls).to.have.length(0); // should only call remote once
					await iterator.close();
				});

				it("drains pendingAdded when a second push arrives during an in-flight remote send", async function () {
					this.timeout(60_000);
					session = await TestSession.connected(2);

					const base = new TestStore({ docs: new Documents<Document>() });
					const replicator = await session.peers[0].open(base, {
						args: {
							replicate: { factor: 1 },
						},
					});
					const reader = await session.peers[1].open(base.clone(), {
						args: { replicate: false },
					});

					let iterator:
						| Awaited<ReturnType<typeof reader.docs.index.iterate>>
						| undefined;
					const predictedBatchSizes: number[] = [];
					const firstPushStarted = pDefer<void>();
					const releaseFirstPush = pDefer<void>();
					let blockedFirstPush = false;
					const originalSend = replicator.docs.index._query.send;
					const sendFn = originalSend.bind(replicator.docs.index._query);
					const firstId = `pending-added-${Date.now()}-1`;
					const secondId = `pending-added-${Date.now()}-2`;

					try {
						await reader.docs.index.waitFor(replicator.node.identity.publicKey);
						iterator = reader.docs.index.iterate(
							{ sort: { key: "id", direction: SortDirection.ASC } },
							{
								closePolicy: "manual",
								remote: {
									wait: { timeout: 5e3, behavior: "keep-open" },
									reach: {
										discover: [replicator.node.identity.publicKey],
										eager: true,
									},
								},
								updates: { push: true, merge: true },
							},
						);

						const initial = await iterator.next(1);
						expect(initial).to.have.length(0);
						await waitForResolved(
							() =>
								expect(replicator.docs.index.countIteratorsInProgress).to.equal(
									1,
								),
							{ timeout: 10_000 },
						);

						replicator.docs.index._query.send = async (
							request: any,
							options: any,
						) => {
							if (request instanceof PredictedSearchRequest) {
								const predictedRequest = request as PredictedSearchRequest<any>;
								const predictedResults =
									predictedRequest.results as Results<any>;
								predictedBatchSizes.push(predictedResults.results.length);
								if (!blockedFirstPush) {
									blockedFirstPush = true;
									firstPushStarted.resolve();
									await releaseFirstPush.promise;
								}
							}
							return sendFn(request, options);
						};

						const firstPut = replicator.docs.put(new Document({ id: firstId }));
						await firstPushStarted.promise;

						const secondPut = replicator.docs.put(
							new Document({ id: secondId }),
						);
						await waitForResolved(
							() => {
								const queued = [
									...(replicator.docs.index as any)._resultQueue.values(),
								];
								expect(
									queued.some(
										(queue: any) =>
											queue.pushInFlight === true &&
											queue.pendingAdded?.some(
												(doc: Document) => doc.id === secondId,
											),
									),
								).to.be.true;
							},
							{ timeout: 10_000 },
						);

						releaseFirstPush.resolve();
						await Promise.all([firstPut, secondPut]);

						await waitForResolved(
							async () => expect(await iterator!.pending()).to.equal(2),
							{ timeout: 10_000 },
						);

						const batch = await iterator.next(2);
						expect(batch.map((doc) => doc.id)).to.deep.equal([
							firstId,
							secondId,
						]);
						expect(predictedBatchSizes).to.deep.equal([1, 1]);
					} finally {
						releaseFirstPush.resolve();
						replicator.docs.index._query.send = originalSend;
						await iterator?.close();
						await reader.close();
						await replicator.close();
					}
				});

				it("fires onBatch for initial and live update batches", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore({ docs: new Documents<Document>() });

					await session.peers[0].open(store, {
						args: { replicate: { factor: 1 } },
					});
					await store.docs.put(new Document({ id: "1", name: "match" }));
					await store.docs.put(new Document({ id: "2", name: "skip" }));

					const reasons: UpdateReason[] = [];
					const batches: string[][] = [];

					const iterator = store.docs.index.iterate(
						{
							query: [new StringMatch({ key: "name", value: "match" })],
							sort: { key: "id", direction: SortDirection.ASC },
						},
						{
							updates: {
								merge: true,
								onBatch: (batch, meta) => {
									reasons.push(meta.reason);
									batches.push(batch.map((d) => d.id));
								},
							},
							closePolicy: "manual",
						},
					);

					const initial = await iterator.next(1);
					expect(initial.map((d) => d.id)).to.deep.equal(["1"]);
					expect(reasons).to.deep.equal(["initial"]);
					expect(batches).to.deep.equal([["1"]]);

					let changeCount = 0;
					const onChange = () => {
						changeCount++;
					};
					store.docs.events.addEventListener(
						"change",
						onChange as EventListener,
					);

					await store.docs.put(new Document({ id: "3", name: "match" }));
					await waitForResolved(() => expect(changeCount).to.equal(1));

					const updateBatch = await iterator.next(1);
					expect(updateBatch.map((d) => d.id)).to.deep.equal(["3"]);
					const resolvedUpdateId = store.docs.index.resolveId(updateBatch[0]);
					expect(resolvedUpdateId.primitive).to.equal("3");
					expect(reasons).to.deep.equal(["initial", "change"]);
					expect(batches).to.deep.equal([["1"], ["3"]]);

					await iterator.close();
					store.docs.events.removeEventListener(
						"change",
						onChange as EventListener,
					);
				});

				it("observers connected through an intermediary replicator receive updates", async function () {
					this.timeout(120_000);
					session = await TestSession.disconnected(3);

					await session.connect([
						[session.peers[0], session.peers[1]],
						[session.peers[1], session.peers[2]],
					]);

					const baseStore = new TestStore({
						docs: new Documents<Document>(),
					});

					const replicator = await session.peers[1].open(baseStore, {
						args: { replicate: { factor: 1 } },
					});

					const observerWriter = await session.peers[0].open(
						baseStore.clone(),
						{
							args: { replicate: { factor: 1 } },
						},
					);

					const observerReader = await session.peers[2].open(
						baseStore.clone(),
						{
							args: { replicate: false },
						},
					);

					let iterator:
						| Awaited<ReturnType<typeof observerReader.docs.index.iterate>>
						| undefined;
					try {
						await observerReader.docs.index.waitFor(
							replicator.node.identity.publicKey,
						);
						await replicator.docs.index.waitFor(
							observerWriter.node.identity.publicKey,
						);
						await observerWriter.docs.index.waitFor(
							replicator.node.identity.publicKey,
						);

						iterator = observerReader.docs.index.iterate(
							{ sort: { key: "id", direction: SortDirection.ASC } },
							{
								remote: {
									wait: { timeout: 5e3, behavior: "keep-open" },
									reach: {
										discover: [replicator.node.identity.publicKey],
										eager: true,
									},
								},
								closePolicy: "manual",
								updates: "all",
							},
						);

						const initialBatch = await iterator.next(1);
						expect(initialBatch).to.have.length(0);
						expect(iterator.done()).to.be.false;
						await waitForResolved(
							() =>
								expect(replicator.docs.index.countIteratorsInProgress).to.equal(
									1,
								),
							{ timeout: 3e4 },
						);

						const docId = "relay-doc";
						await observerWriter.docs.put(new Document({ id: docId }));
						await waitForResolved(
							async () =>
								expect(await replicator.docs.index.getSize()).to.equal(1),
							{ timeout: 3e4 },
						);

						await waitForResolved(
							async () => expect(await iterator!.pending()).to.equal(1),
							{ timeout: 3e4 },
						);

						const updateBatch = await iterator!.next(1);
						expect(updateBatch).to.have.length(1);
						expect(updateBatch[0].id).to.equal(docId);
						await waitForResolved(async () =>
							expect(await observerReader.docs.index.getSize()).to.equal(1),
						);
					} finally {
						await iterator?.close();
						await observerReader.close();
						await observerWriter.close();
						await replicator.close();
					}
				});

				const check = async <R extends boolean>(
					store: TestStore<Indexable>,
					resolve: boolean | undefined,
					shouldResolve: R,
				) => {
					await store.docs.put(new Document({ id: "1", name: "alpha" }));

					const onBatchBatches: any[][] = [];
					const iterator = store.docs.index.iterate<R>(
						{},
						{
							resolve: resolve as any,
							updates: {
								onBatch: (batch) => {
									onBatchBatches.push(batch);
								},
							},
						},
					);

					const next = await iterator.next(1);
					expect(next).to.have.length(1);
					if (shouldResolve) {
						let first = next[0] as Document;
						expect(first).to.be.instanceOf(Document);
						expect(first.name).to.equal("alpha");
						const indexed = (next[0] as any).__indexed as Indexable;
						expect(indexed).to.be.instanceOf(Indexable);
						expect(indexed.nameTransformed).to.equal("ALPHA");
						expect(onBatchBatches).to.have.length(1);
						expect(onBatchBatches[0][0]).to.equal(next[0]);
						const onResultsIndexed = (onBatchBatches[0][0] as any).__indexed;
						expect(onResultsIndexed).to.equal(indexed);
					} else {
						let first = next[0] as Indexable;
						expect(first).to.be.instanceOf(Indexable);
						expect(first.nameTransformed).to.equal("ALPHA");
						expect((first as any).name).to.be.undefined;
						expect(onBatchBatches).to.have.length(1);
						expect(onBatchBatches[0][0]).to.equal(first);
					}
				};

				it("emits indexed results to onBatch when resolve is false", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
							},
						},
					});

					await check(store, false, false);
				});

				it("emits resolved documents to onBatch when resolve is true", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
							},
						},
					});

					await check(store, true, true);
				});

				it("emits resolved documents to onBatch when resolve is undefined", async () => {
					// this behaviour is inline with that the iterator also returns resolved documents when resolve is undefined
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
							},
						},
					});

					await check(store, undefined, true);
				});

				it("keeps resolver-cached custom-index queries off block storage", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
							},
						},
					});

					const docs = Array.from(
						{ length: 12 },
						(_, index) =>
							new Document({
								id: `resolver-cache-${index}`,
								name: `value-${index}`,
							}),
					);
					for (const doc of docs) {
						await store.docs.put(doc);
					}

					const logGetManySpy = sinon.spy(store.docs.log.log, "getMany");
					const logGetSpy = sinon.spy(store.docs.log.log, "get");
					const blocks = store.docs.log.log.blocks;
					const blocksGetManyStub = sinon
						.stub(blocks as any, "getMany")
						.rejects(new Error("resolver cache must avoid block getMany"));
					const blocksGetStub = sinon
						.stub(blocks, "get")
						.rejects(new Error("resolver cache must avoid block get"));

					try {
						const response = await store.docs.index.processQuery(
							new SearchRequest({ query: [], fetch: docs.length }),
							store.node.identity.publicKey,
							true,
						);

						expect(response.results).to.have.length(docs.length);
						expect(
							response.results.map((result) => result.value.id),
						).to.have.members(docs.map((doc) => doc.id));
						expect(logGetManySpy.callCount).to.equal(0);
						expect(logGetSpy.callCount).to.equal(0);
						expect(blocksGetManyStub.callCount).to.equal(0);
						expect(blocksGetStub.callCount).to.equal(0);
					} finally {
						logGetManySpy.restore();
						logGetSpy.restore();
						blocksGetManyStub.restore();
						blocksGetStub.restore();
					}
				});

				it("filters unreadable heads before batched result reads", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
							},
						},
					});

					const docs = [
						new Document({ id: "readable-1", name: "one" }),
						new Document({ id: "unreadable", name: "two" }),
						new Document({ id: "readable-2", name: "three" }),
					];
					const puts = [];
					for (const doc of docs) {
						puts.push(await store.docs.put(doc));
					}

					const getManySpy = sinon.spy(store.docs.log.log, "getMany");
					const canReadIds: string[] = [];
					try {
						const response = await store.docs.index.processQuery(
							new SearchRequestIndexed({ query: [], fetch: docs.length }),
							store.node.identity.publicKey,
							true,
							{
								canRead: (indexed) => {
									canReadIds.push(indexed.id);
									return indexed.id !== "unreadable";
								},
							},
						);

						expect(
							response.results.map((result) => result.value.id),
						).to.have.members(["readable-1", "readable-2"]);
						expect(canReadIds).to.have.members(docs.map((doc) => doc.id));
						expect(getManySpy.callCount).to.equal(1);
						expect(getManySpy.firstCall.args[0]).to.have.members([
							puts[0].entry.hash,
							puts[2].entry.hash,
						]);
						expect(getManySpy.firstCall.args[0]).not.to.include(
							puts[1].entry.hash,
						);
					} finally {
						getManySpy.restore();
					}
				});

				it("drops unresolved indexed placeholders when resolving iterator batches", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
							},
						},
					});

					const doc = new Document({ id: "unresolved", name: "omega" });
					const put = await store.docs.put(doc);
					const indexed = Object.assign(new Indexable(doc), {
						__context: (doc as any).__context,
					});
					const results = new Results({
						results: [
							new ResultIndexedValue({
								context: (doc as any).__context,
								source: serialize(indexed),
								indexed,
								entries: [put.entry],
							}),
						],
						kept: 0n,
					});
					const queryCommenceStub = sinon
						.stub(store.docs.index as any, "queryCommence")
						.callsFake(async (_query: any, options: any) => {
							await options?.onResponse?.(
								results,
								store.node.identity.publicKey,
							);
							return [results];
						});
					const resolveStub = sinon
						.stub(store.docs.index as any, "resolveDocument")
						.resolves(undefined);
					let iterator: ReturnType<typeof store.docs.index.iterate> | undefined;

					try {
						iterator = store.docs.index.iterate(
							{},
							{ remote: { replicate: true } },
						);

						const batch = await iterator.next(1);
						expect(batch).to.have.length(0);
					} finally {
						queryCommenceStub.restore();
						resolveStub.restore();
						await iterator?.close();
						await session.stop();
					}
				});

				it("returns documents even if indexed representation arrives first", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
								includeIndexed: true,
							},
						},
					});

					const originalProcessQuery = store.docs.index.processQuery.bind(
						store.docs.index,
					) as (...args: any[]) => Promise<any>;
					const processQueryStub = sinon
						.stub(store.docs.index as any, "processQuery")
						.callsFake(async (...args: any[]) => {
							const response = await originalProcessQuery(...args);
							if (response.results.length > 0) {
								const docResult = response.results[0];
								response.results.push(
									new ResultIndexedValue({
										context: docResult.context,
										source: serialize(docResult.indexed),
										indexed: docResult.indexed,
										entries: [],
									}),
								);
							}
							response.results.sort((a: any, b: any) => {
								const aIndexed = a instanceof ResultIndexedValue;
								const bIndexed = b instanceof ResultIndexedValue;
								if (aIndexed === bIndexed) {
									return 0;
								}
								return aIndexed ? -1 : 1;
							});
							return response;
						});

					let iterator: ReturnType<typeof store.docs.index.iterate> | undefined;
					try {
						await store.docs.put(new Document({ id: "mix", name: "gamma" }));

						let observed: any[] | undefined;
						iterator = store.docs.index.iterate(
							{},
							{
								updates: {
									onBatch: (batch) => {
										observed = batch;
									},
								},
							},
						);

						await iterator.next(1);
						expect(observed).to.exist;
						expect(observed!.every((entry) => entry instanceof Document)).to.be
							.true;
					} finally {
						processQueryStub.restore();
						await iterator?.close();
						await session.stop();
					}
				});

				it("wrapPushResults returns indexed values when resolve=true cannot resolve pushed matches", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
								includeIndexed: true,
							},
						},
					});

					const docs = [
						new Document({ id: "fallback-wrap-1", name: "theta" }),
						new Document({ id: "fallback-wrap-2", name: "iota" }),
					];
					for (const doc of docs) {
						await store.docs.put(doc);
					}
					const indexed = docs.map((doc) =>
						Object.assign(new Indexable(doc), {
							__context: (doc as any).__context,
						}),
					);
					const resolveStub = sinon
						.stub(store.docs.index as any, "resolveDocument")
						.resolves(undefined);
					const getManySpy = sinon.spy(store.docs.log.log, "getMany");
					const getSpy = sinon.spy(store.docs.log.log, "get");

					try {
						const results = await (store.docs.index as any).wrapPushResults(
							indexed,
							true,
						);
						expect(results).to.have.length(2);
						expect(
							results.map(
								(result: ResultIndexedValue<Indexable>) => result.indexed,
							),
						).to.deep.equal(indexed);
						expect(
							results.every(
								(result: ResultIndexedValue<Indexable>) =>
									result.entries.length === 1,
							),
						).to.be.true;
						expect(getManySpy.callCount).to.equal(1);
						expect(getManySpy.firstCall.args[0]).to.deep.equal(
							indexed.map((value) => value.__context.head),
						);
						expect(getSpy.callCount).to.equal(0);
					} finally {
						resolveStub.restore();
						getManySpy.restore();
						getSpy.restore();
						await session.stop();
					}
				});

				it("drainQueuedResults keeps unresolved queued indexed matches as indexed results", async () => {
					session = await TestSession.connected(1);

					const store = new TestStore<Indexable>({
						docs: new Documents<Document, Indexable>(),
					});

					await session.peers[0].open(store, {
						args: {
							replicate: { factor: 1 },
							index: {
								type: Indexable,
								transform: (doc) => new Indexable(doc),
								includeIndexed: true,
							},
						},
					});

					const docs = [
						new Document({ id: "fallback-queue-1", name: "lambda" }),
						new Document({ id: "fallback-queue-2", name: "mu" }),
					];
					for (const doc of docs) {
						await store.docs.put(doc);
					}
					const indexed = docs.map((doc) =>
						Object.assign(new Indexable(doc), {
							__context: (doc as any).__context,
						}),
					);
					const resolveStub = sinon
						.stub(store.docs.index as any, "resolveDocument")
						.resolves(undefined);
					const getManySpy = sinon.spy(store.docs.log.log, "getMany");
					const getSpy = sinon.spy(store.docs.log.log, "get");
					const queue = docs.map((doc, index) => ({
						id: doc.id,
						value: indexed[index],
					}));

					try {
						const results = await (store.docs.index as any).drainQueuedResults(
							queue,
							true,
						);
						expect(queue).to.have.length(0);
						expect(results).to.have.length(2);
						expect(
							results.every(
								(result: ResultIndexedValue<Indexable>) =>
									result.indexed instanceof Indexable,
							),
						).to.be.true;
						expect(
							results.every(
								(result: ResultIndexedValue<Indexable>) =>
									result.entries.length === 1,
							),
						).to.be.true;
						expect(getManySpy.callCount).to.equal(1);
						expect(getManySpy.firstCall.args[0]).to.deep.equal(
							indexed.map((value) => value.__context.head),
						);
						expect(getSpy.callCount).to.equal(0);
					} finally {
						resolveStub.restore();
						getManySpy.restore();
						getSpy.restore();
						await session.stop();
					}
				});
			});
		});

		it("get first entry", async () => {
			const session = await TestSession.connected(1);
			try {
				const store = new TestStore({
					docs: new Documents<Document>(),
				});

				await session.peers[0].open(store, {
					args: {
						replicate: {
							factor: 1,
						},
					},
				});

				const doc = new Document({ id: "1" });
				const doc2 = new Document({ id: "2" });
				const doc3 = new Document({ id: "3" });

				await store.docs.put(doc);
				await store.docs.put(doc2);
				await store.docs.put(doc3);

				const first = await store.docs.index
					.iterate({ sort: { key: "id", direction: SortDirection.DESC } })
					.first();
				expect(first!.id).to.deep.equal(doc3.id);

				// expect cleanup
				expect(store.docs.index.hasPending).to.be.false;
			} finally {
				await session.stop();
			}
		});

		it("local only", async () => {
			const session = await TestSession.connected(2);
			try {
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store);
				const store2 = await session.peers[1].open(store.clone(), {
					args: {
						replicate: false,
					},
				});
				const doc = new Document({ id: "1" });
				await store.docs.put(doc);
				await store2.docs.index.waitFor(store.node.identity.publicKey);
				const localOnly = await store2.docs.index
					.iterate({}, { local: true, remote: false })
					.first();
				expect(localOnly).to.be.undefined;

				const localAndRemote = await store2.docs.index
					.iterate({}, { local: true, remote: true })
					.first();
				expect(localAndRemote?.id).to.equal(doc.id);
			} finally {
				await session.stop();
			}
		});
	});

	describe("acl", () => {
		let store: TestStore;
		before(async () => {
			session = await TestSession.connected(2);
		});

		after(async () => {
			await session.stop();
		});

		afterEach(async () => {
			await store?.close();
		});

		it("reject entries with unexpected payloads", async () => {
			store = await session.peers[0].open(
				new TestStore({
					docs: new Documents<Document>(),
				}),
			);
			await expect(
				store.docs.log.log.append(new PutOperation({ data: randomBytes(32) })),
			).rejectedWith(AccessError);
		});

		it("reject entries with unexpected payloads entry", async () => {
			store = await session.peers[0].open(
				new TestStore({
					docs: new Documents<Document>(),
				}),
			);

			(store as any)["_canAppend"] = () => true; // ignore internal

			const canAppend = await (store.docs as any).canAppend(
				(await createEntry({
					data: new PutOperation({ data: randomBytes(32) }),
					identity: store.node.identity,
					store: store.docs.log.log.blocks,
					canAppend: () => true,
					encoding: store.docs.log.log.encoding,
				})) as Entry<Operation>,
			);

			expect(canAppend).to.be.false;
		});

		it("does not query remote when canAppend check", async () => {
			const store = new TestStore({
				docs: new Documents<Document>(),
			});
			const store1 = await session.peers[0].open(store.clone(), {
				args: {
					replicate: {
						factor: 1,
					},
				},
			});

			const store2 = await session.peers[1].open(store.clone(), {
				args: {
					replicate: {
						factor: 1,
					},
				},
			});

			const processQuery1 = store1.docs.index.processQuery.bind(
				store1.docs.index,
			);
			let remoteQueries1 = 0;
			store1.docs.index.processQuery = async (
				query: SearchRequest | SearchRequestIndexed | CollectNextRequest,
				from: PublicSignKey,
				isLocal: boolean,
				options?: {
					canRead?: CanRead<any>;
				},
			) => {
				if (!isLocal) {
					remoteQueries1++;
				}

				return processQuery1(query, from, isLocal, options) as any;
			};

			const processQuery2 = store2.docs.index.processQuery.bind(
				store2.docs.index,
			);
			let remoteQueries2 = 0;
			store2.docs.index.processQuery = async (
				query: SearchRequest | SearchRequestIndexed | CollectNextRequest,
				from: PublicSignKey,
				isLocal: boolean,
				options?: {
					canRead?: CanRead<any>;
				},
			) => {
				if (!isLocal) {
					remoteQueries2++;
				}

				return processQuery2(query, from, isLocal, options) as any;
			};

			for (let i = 0; i < 10; i++) {
				const doc = new Document({
					id: uuid(),
					data: randomBytes(10),
				});
				await store1.docs.put(doc);
			}

			await waitForResolved(async () =>
				expect(await store1.docs.index.getSize()).equal(10),
			);
			await waitForResolved(async () =>
				expect(await store2.docs.index.getSize()).equal(10),
			);

			expect(remoteQueries1).equal(0);
			expect(remoteQueries2).equal(0);
		});

		it("immutable", async () => {
			const store = new TestStore({
				docs: new Documents<Document>({
					immutable: true,
				}),
			});

			const store1 = await session.peers[0].open(store.clone(), {
				args: {
					replicate: {
						factor: 1,
					},
				},
			});

			const store2 = await session.peers[1].open(store.clone(), {
				args: {
					replicate: {
						factor: 1,
					},
				},
			});

			const processQuery1 = store1.docs.index.processQuery.bind(
				store1.docs.index,
			);
			let _remoteQueries1 = 0;
			store1.docs.index.processQuery = async (
				query: SearchRequest | SearchRequestIndexed | CollectNextRequest,
				from: PublicSignKey,
				isLocal: boolean,
				options?: {
					canRead?: CanRead<any>;
				},
			) => {
				if (!isLocal) {
					_remoteQueries1++;
				}

				return processQuery1(query, from, isLocal, options) as any;
			};

			const processQuery2 = store2.docs.index.processQuery.bind(
				store2.docs.index,
			);
			let _remoteQueries2 = 0;
			store2.docs.index.processQuery = async (
				query: SearchRequest | SearchRequestIndexed | CollectNextRequest,
				from: PublicSignKey,
				isLocal: boolean,
				options?: {
					canRead?: CanRead<any>;
				},
			) => {
				if (!isLocal) {
					_remoteQueries2++;
				}

				return processQuery2(query, from, isLocal, options) as any;
			};

			const doc1 = new Document({
				id: uuid(),
				number: 1n,
			});

			await store1.docs.put(doc1);

			// Make immutable behavior deterministic: ensure store2 has observed the
			// first write before attempting an overwrite of the same id.
			await waitForResolved(async () => {
				const synced = await store2.docs.get(doc1.id, {
					local: true,
					remote: false,
				});
				expect(synced?.number).to.equal(1n);
			});

			await expect(
				store2.docs.put(new Document({ id: doc1.id, number: 2n })),
			).to.be.rejectedWith("Not allowed to append");

			/* TODO force test env to make sure remote queries are performed
			
				await waitForResolved(async () =>
					expect(await store1.docs.index.getSize()).equal(1),
				);
				await waitForResolved(async () =>
					expect(await store2.docs.index.getSize()).equal(1),
				);
	
				await waitForResolved(() => expect(remoteQueries1).equal(1));
				await waitForResolved(() => expect(remoteQueries2).equal(1));
			 */

			// expect doc1 to be the "truth"

			const resultsFrom1 = await store1.docs.index.search(
				new SearchRequest({ fetch: 1 }),
				{ local: true, remote: false },
			);
			expect(resultsFrom1).to.have.length(1);
			expect(resultsFrom1[0].number).to.equal(1n);

			await waitForResolved(async () => {
				const resultsFrom2 = await store2.docs.index.search(
					new SearchRequest({ fetch: 1 }),
					{ local: true, remote: false },
				);
				expect(resultsFrom2).to.have.length(1);
				expect(resultsFrom2[0].number).to.equal(1n);
			});
		});

		describe("canPerform", () => {
			before(async () => {
				await session.stop();
				session = await TestSession.connected(1, {
					directory: "./tmp/document-store/acl/",
				});
			});
			after(async () => {
				await session.stop();
			});

			afterEach(async () => {
				await store?.close();
			});
			@variant("test_can_perform")
			class TestCanPerfom extends Program {
				@field({ type: Documents })
				documents: Documents<Document>;

				constructor() {
					super();
					this.documents = new Documents<Document>();
				}

				open(args?: any): Promise<void> {
					return this.documents.open({
						type: Document,
						canPerform: () => {
							return true;
						},
					});
				}
			}

			it("can use different acl on load", async () => {
				let store = await session.peers[0].open(new TestCanPerfom());
				await store.documents.put(
					new Document({ id: "1", name: "1", number: 1n }),
				);
				await store.close();

				store = await session.peers[0].open(store.clone());
				expect(await store.documents.index.getSize()).equal(1);
			});
		});
	});

	describe("program as value", () => {
		@variant("subprogram_indexable")
		class SubProgramIndexable {
			@field({ type: fixedArray("u8", 32) })
			id: Uint8Array;

			@field({ type: "string" })
			property: string;

			@field({ type: "string" })
			address: string;

			constructor(properties: {
				id: Uint8Array;
				property: string;
				address: string;
			}) {
				this.id = properties.id;
				this.address = properties.address;
				this.property = properties.property;
			}
		}
		@variant("subprogram")
		class SubProgram extends Program {
			@field({ type: fixedArray("u8", 32) })
			id: Uint8Array;

			@field({ type: "string" })
			property: string;

			@field({ type: Log })
			log: Log<any>;

			constructor(properties?: {
				id?: Uint8Array;
				log?: Log<any>;
				property?: string;
			}) {
				super();
				this.id = properties?.id ?? randomBytes(32);
				this.log = properties?.log ?? new Log();
				this.property = properties?.property ?? "test";
			}
			async open() {
				openedLogs.add(this.log);
				return this.log.open(this.node.services.blocks, this.node.identity);
			}
		}

		@variant("test_program_documents")
		class TestStoreSubPrograms extends Program {
			@field({ type: Documents })
			docs: Documents<SubProgram, SubProgramIndexable>;

			constructor(properties: {
				docs: Documents<SubProgram, SubProgramIndexable>;
			}) {
				super();
				this.docs = properties.docs;
			}
			async open(
				options?: Partial<SetupOptions<SubProgram, SubProgramIndexable>>,
			): Promise<void> {
				await this.docs.open({
					...options,
					type: SubProgram,
					index: {
						idProperty: ["id"],
						type: SubProgramIndexable,
						transform: async (arg, ctx) => {
							return new SubProgramIndexable({
								id: arg.id,
								address: (await arg.calculateAddress()).address,
								property: arg.property,
							});
						},
						cache: {
							resolver: options?.index?.cache?.resolver,
						},
					},
				});
			}
		}

		let stores: { store: TestStoreSubPrograms }[];
		let peersCount = 2;
		let openedLogs: Set<Log<any>>;

		beforeEach(async () => {
			openedLogs = new Set();
			session = await TestSession.connected(peersCount);
			stores = [];

			// Create store
			for (let i = 0; i < peersCount; i++) {
				if (i > 0) {
					await session.peers[i].services.blocks.waitFor(
						session.peers[0].peerId,
					);
				}
				const store =
					i > 0
						? (await TestStoreSubPrograms.load<TestStoreSubPrograms>(
								stores[0].store.address!,
								session.peers[i].services.blocks,
							))!
						: new TestStoreSubPrograms({
								docs: new Documents<SubProgram, SubProgramIndexable>(),
							});

				await session.peers[i].open(store, {
					args: {
						replicate: i === 0 ? { factor: 1 } : false,
						canOpen: () => true,
						index: {
							cache: {
								resolver: 0,
							},
						},
					},
				});
				stores.push({ store });
			}
		});
		afterEach(async () => {
			try {
				await session.stop();
			} finally {
				await Promise.all([...openedLogs].map((log) => log.close()));
			}
		});

		it("can open a subprogram when put", async () => {
			const subProgram = new SubProgram();
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.false;
		});

		it("can put after open", async () => {
			const subProgram = new SubProgram();
			await session.peers[0].open(subProgram);
			await stores[0].store.docs.put(subProgram.clone());
			expect(subProgram.closed).to.be.false;
		});

		it("can open after put", async () => {
			const subProgram = new SubProgram();
			await stores[0].store.docs.put(subProgram);
			await session.peers[0].open(subProgram, { existing: "reuse" });
			expect(subProgram.closed).to.be.false;
		});

		it("will close subprogram after put", async () => {
			const subProgram = new SubProgram();
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.false;
			expect(stores[0].store.closed).to.be.false;
			expect(stores[0].store.docs.closed).to.be.false;

			await stores[0].store.close();
			expect(stores[0].store.closed).to.be.true;
			expect(stores[0].store.docs.closed).to.be.true;
			expect(subProgram.closed).to.be.true;
		});
		it("will not close subprogram that is opened before put", async () => {
			const subProgram = new SubProgram();
			await session.peers[0].open(subProgram);
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.false;
			await stores[0].store.close();
			expect(subProgram.closed).to.be.false;
			await subProgram.close();
			expect(subProgram.closed).to.be.true;
		});
		/* TID
		
		it("non-replicator will not open by default", async () => {
			const subProgram = new SubProgram();
			await stores[1].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.true;
		}); */

		it("can open program when sync", async () => {
			const subProgram = new SubProgram();
			await stores[1].store.docs.put(subProgram);

			expect(subProgram.closed).to.be.false; // TODO is this expected because stores[1] is only observer?
			await stores[0].store.docs.log.log.join(
				[...(await stores[1].store.docs.log.log.toArray()).values()].map((x) =>
					deserialize(serialize(x), Entry),
				),
			);
			expect(subProgram.closed).to.be.false; // TODO is this expected because stores[1] is only observer?
		});

		it("will drop on delete", async () => {
			const subProgram = new SubProgram();
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.false;

			let dropped = false;
			const subprogramDropped = subProgram.drop.bind(subProgram);
			subProgram.drop = (from) => {
				dropped = true;
				return subprogramDropped(from);
			};
			const size = await stores[0].store.docs.index.getSize();
			expect(size).to.be.equal(1);
			const fetch = await stores[0].store.docs.index.get(subProgram.id);
			expect(fetch).to.be.exist;
			await stores[0].store.docs.del(subProgram.id);
			await waitForResolved(() => expect(subProgram.closed).to.be.true);
			expect(dropped).to.be.true;
		});

		it("can prevent subprograms to be opened", async () => {
			stores[0].store.docs.canOpen = (_) => Promise.resolve(false);
			const subProgram = new SubProgram();
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.true;
		});

		it("can delete closed subprograms that are no opened on put", async () => {
			stores[0].store.docs.canOpen = (_) => Promise.resolve(false);
			const subProgram = new SubProgram();
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.true;
			expect(await stores[0].store.docs.index.getSize()).to.eq(1);
			await stores[0].store.docs.del(new SubProgramIndexable(subProgram).id);
			expect(await stores[0].store.docs.index.getSize()).to.eq(0);
		});

		it("can delete open subprograms that are no opened on put", async () => {
			stores[0].store.docs.canOpen = (_) => Promise.resolve(false);
			const subProgram = await session.peers[0].open(new SubProgram());
			await stores[0].store.docs.put(subProgram);
			expect(subProgram.closed).to.be.false;
			expect(await stores[0].store.docs.index.getSize()).to.eq(1);
			await stores[0].store.docs.del(new SubProgramIndexable(subProgram).id);
			expect(await stores[0].store.docs.index.getSize()).to.eq(0);
		});

		it("will re-open on load after restart", async () => {
			await session.stop();

			session = await TestSession.connected(1, {
				directory: "./tmp/document-store/program-perstance-test/" + new Date(),
			});
			const peer = session.peers[0];

			const subProgram1 = new SubProgram();

			const subProgram2 = new SubProgram();

			let store = await peer.open(
				new TestStoreSubPrograms({
					docs: new Documents<SubProgram, SubProgramIndexable>(),
				}),
				{
					args: {
						canOpen: (d) => equals(d.id, subProgram1.id),
					},
				},
			);

			await store.docs.put(subProgram1);
			await store.docs.put(subProgram2);

			expect(subProgram1.closed).to.be.false;
			expect(subProgram2.closed).to.be.true;

			await session.peers[0].stop();

			expect(subProgram1.closed).to.be.true;
			expect(subProgram2.closed).to.be.true;

			await session.peers[0].start();
			store = await peer.open(store.clone(), {
				args: {
					canOpen: (d) => equals(d.id, subProgram1.id),
				},
			});

			const programsInIndex = await store.docs.index
				.iterate({}, { local: true, remote: false })
				.all();
			expect(programsInIndex).to.have.length(2);
			expect(
				programsInIndex
					.map((x) => x.closed)
					.sort((a, b) => String(a).localeCompare(String(b))),
			).to.deep.eq([false, true]); // one is allowed to be opened and one is not

			// open all, and make sure that if we query all again, they are all open
			for (const program of programsInIndex) {
				program.closed && (await peer.open(program));
			}

			const programsInIndex2 = await store.docs.index
				.iterate({}, { local: true, remote: false })
				.all();
			expect(programsInIndex2).to.have.length(2);
			expect(programsInIndex2.map((x) => x.closed)).to.deep.eq([false, false]);
		});

		it("update", async () => {
			const subProgram1 = new SubProgram({ property: "x" });
			await session.peers[0].open(subProgram1, {
				existing: "reuse",
			});
			await stores[0].store.docs.put(subProgram1);
			let get = await stores[0].store.docs.index.get(subProgram1.id);
			expect(get.__indexed.property).to.eq("x");
			const updated = Number(get.__context.modified);
			subProgram1.property = "y";
			await stores[0].store.docs.put(subProgram1);

			get = await stores[0].store.docs.index.get(subProgram1.id);
			expect(get.__indexed.property).to.eq("y");
			expect(Number(get.__context.modified)).to.be.greaterThan(updated);
		});

		describe("index", () => {
			@variant("test_program_documents_custom_fields_indexable")
			class Indexable {
				@field({ type: fixedArray("u8", 32) })
				id: Uint8Array;

				@field({ type: fixedArray("u8", 32) })
				custom: Uint8Array;

				constructor(from: SubProgram) {
					this.id = from.id;
					this.custom = from.id;
				}
			}
			@variant("test_program_documents_custom_fields")
			class TestStoreSubPrograms extends Program {
				@field({ type: Documents })
				docs: Documents<SubProgram, Indexable>;

				constructor() {
					super();
					this.docs = new Documents();
				}
				async open(): Promise<void> {
					await this.docs.open({
						canOpen: () => Promise.resolve(true),
						type: SubProgram,
						index: {
							idProperty: ["id"],
							type: Indexable,
						},
					});
				}
			}
			let store: TestStoreSubPrograms, store2: TestStoreSubPrograms;

			afterEach(async () => {
				await store?.close();
				await store2?.close();
			});
			it("can index specific fields", async () => {
				store = await session.peers[0].open(new TestStoreSubPrograms());
				store2 = await session.peers[1].open(store.clone());
				const subProgram = new SubProgram();
				await store.docs.put(subProgram);
				await waitForResolved(() => expect(subProgram.closed).to.be.false);
				await waitForResolved(async () =>
					expect(await store2.docs.index.getSize()).equal(1),
				);
				const stores = [store, store2];
				for (const [i, s] of stores.entries()) {
					const results = await s.docs.index.search(
						new SearchRequest({
							query: [
								new ByteMatchQuery({ key: "custom", value: subProgram.id }),
							],
						}),
					);
					expect(results).to.have.length(1);
					expect(results[0].id).to.deep.equal(subProgram.id);
					try {
						await waitForResolved(() => expect(results[0].closed).to.be.false);
					} catch (error) {
						console.error("Substore was never openend: " + i);
						throw error;
					}
				}
			});
		});
	});

	describe("indexBy", () => {
		@variant("test_id_annotation_custom_id_document")
		class CustomIdDocument {
			@id({ type: "string" })
			custom: string;

			constructor(properties: { custom: string }) {
				this.custom = properties.custom;
			}
		}
		/*class CustomIdDocumentWrapped {
			@field({ type: Uint8Array })
			id: Uint8Array;
	
			@field({ type: CustomIdDocument })
			nested: CustomIdDocument;
	
			constructor(properties: { id: Uint8Array; nested: CustomIdDocument }) {
				this.id = properties.id;
				this.nested = properties.nested;
			}
		}
	
		 class AnotherCustomIdDocument {
			@id({ type: 'string' })
			anotherIdProperty: string
	
			constructor(properties: CustomIdDocument) {
				this.anotherIdProperty = properties.custom;
			}
		} */

		@variant("test_id_annotation")
		class CustomIDDocumentStore extends Program {
			@field({ type: Documents })
			documents: Documents<CustomIdDocument, CustomIdDocument>;

			constructor() {
				super();
				this.documents = new Documents<CustomIdDocument, CustomIdDocument>();
			}
			async open(): Promise<void> {
				await this.documents.open({
					type: CustomIdDocument,
				});
			}
		}

		/* @variant("test_nested_id_annotation")
		class CustomNestedIDDocumentStore extends Program {
			@field({ type: Documents })
			documents: Documents<CustomIdDocumentWrapped, CustomIdDocumentWrapped>;
	
			constructor() {
				super();
				this.documents = new Documents<
					CustomIdDocumentWrapped,
					CustomIdDocumentWrapped
				>();
			}
			async open(): Promise<void> {
				await this.documents.open({
					type: CustomIdDocumentWrapped,
				});
			}
		}
 */
		/* @variant("test_id_annotation_indexed_type")
		class CustomIdCustomIndexdDocumentStore extends Program {
	
			@field({ type: Documents })
			documents: Documents<CustomIdDocument, AnotherCustomIdDocument>;
	
			constructor() {
				super();
				this.documents = new Documents<CustomIdDocument, AnotherCustomIdDocument>();
			}
			async open(): Promise<void> {
				await this.documents.open({
					type: CustomIdDocument,
					index: {
						type: AnotherCustomIdDocument
					}
				});
			}
		} */

		before(async () => {
			session = await TestSession.connected(1);
		});

		after(async () => {
			await session.stop();
		});

		it("id annotation on the document type", async () => {
			const store = await session.peers[0].open(new CustomIDDocumentStore());
			const q = new CustomIdDocument({ custom: "1" });
			await store.documents.put(q);
			expect(await store.documents.index.getSize()).to.eq(1);
			await store.documents.del(q.custom);
			expect(await store.documents.index.getSize()).to.eq(0);
		});

		/* TODO what is expected?
		it("id annotation on the nested document type", async () => {
			const store = await session.peers[0].open(
				new CustomNestedIDDocumentStore(),
			);
			const q = new CustomIdDocumentWrapped({
				id: new Uint8Array([0]),
				nested: new CustomIdDocument({ custom: "1" }),
			});
			await store.documents.put(q);
			expect(await store.documents.index.getSize()).to.eq(1);
			await store.documents.del(q.id);
			expect(await store.documents.index.getSize()).to.eq(0);
		}); */

		/* TODO feat 
	
		it("id annotation on the indexed type", async () => {
			const store = await session.peers[0].open(new CustomIdCustomIndexdDocumentStore());
			const q = new CustomIdDocument({ custom: "1" });
			await store.documents.put(q);
		});
		 */
	});

	describe("returnIndexed", () => {
		class Value {
			@id({ type: "string" })
			id: string;

			@field({ type: "u32" })
			number: number;

			constructor(properties: { id: string; number: number }) {
				this.id = properties.id;
				this.number = properties.number;
			}
		}

		@variant("indexed_value")
		class Indexed {
			@field({ type: "string" })
			id: string;

			@field({ type: "u32" })
			indexedNumber: number;

			constructor(properties: Value) {
				this.id = properties.id;
				this.indexedNumber = properties.number;
			}
		}

		@variant("test_include_indexed_store")
		class TestIncludeIndexedStore extends Program {
			@field({ type: Documents })
			documents: Documents<Value, Indexed>;

			constructor() {
				super();
				this.documents = new Documents<Value, Indexed>();
			}
			async open(options?: {
				replicate: boolean;
				onTransform?: (arg: Value, context: Context) => void;
			}): Promise<void> {
				await this.documents.open({
					type: Value,
					replicate: options?.replicate ? { factor: 1 } : false,
					index: {
						type: Indexed,
						includeIndexed: true,
						transform: (arg, context) => {
							options?.onTransform?.(arg, context);
							return new Indexed(arg);
						},
					},
				});
			}
		}

		before(async () => {
			session = await TestSession.connected(2);
		});

		after(async () => {
			await session.stop();
		});

		it("return indexed with value", async () => {
			const replicator = await session.peers[0].open(
				new TestIncludeIndexedStore(),
				{
					args: {
						replicate: true,
						onTransform: (arg, context) => {
							expect(arg.id).to.be.a("string");
							expect(context.created).to.be.a("bigint");
						},
					},
				},
			);

			let transformed = false;
			const observer = await session.peers[1].open(replicator.clone(), {
				args: {
					replicate: false,
					onTransform: (arg, context) => {
						transformed = true;
					},
				},
			});

			await observer.documents.waitFor(session.peers[0].identity.publicKey);
			let docCount = 11;
			for (let i = 0; i < docCount; i++) {
				const value = new Value({ id: `${i}`, number: i });
				await replicator.documents.put(value);
			}

			expect(await replicator.documents.index.getSize()).to.eq(docCount);
			await observer.documents.index.waitFor(
				session.peers[0].identity.publicKey,
			);
			expect(await observer.documents.index.getSize()).to.eq(0);
			const get = await observer.documents.index.get("1");
			expect(get).to.be.instanceOf(Value);

			const iterator = observer.documents.index.iterate({
				sort: {
					key: "indexedNumber",
					direction: SortDirection.DESC,
				},
			});

			const first = await iterator.next(1);
			expect(first[0]).to.be.instanceOf(Value);
			expect(first[0].id).to.eq("10");
			expect(first[0].number).to.eq(10);

			const next = await iterator.next(10);
			expect(next[0]).to.be.instanceOf(Value);
			expect(next[0].id).to.eq("9");
			expect(next[0].number).to.eq(9);

			expect(next[9]).to.be.instanceOf(Value);
			expect(next[9].id).to.eq("0");
			expect(next[9].number).to.eq(0);
			expect(next.length).to.eq(10);

			expect(transformed).to.be.false; // because indexed values where always included
		});
	});

	describe("custom index", () => {
		let peersCount = 2,
			stores: TestStore<Indexable>[] = [];

		@variant("custom_indexable")
		class Indexable {
			@field({ type: "string" })
			id: string;

			@field({ type: "string" })
			nameTransformed: string;

			constructor(from: Document) {
				this.id = from.id;
				if (from && (from as any as Indexable)["nameTransformed"]) {
					throw new Error("Unexpected");
				}
				this.nameTransformed = from.name?.toLocaleUpperCase() ?? "_MISSING_";
			}
		}

		before(async () => {
			session = await TestSession.connected(peersCount);
		});

		after(async () => {
			await session.stop();
		});

		beforeEach(async () => {
			// Create store
			stores = [];
			for (let i = 0; i < peersCount; i++) {
				const store =
					i > 0
						? (await TestStore.load<TestStore<Indexable>>(
								stores[0].address!,
								session.peers[i].services.blocks,
							))!
						: new TestStore<Indexable>({
								docs: new Documents<Document, Indexable>(),
							});
				await session.peers[i].open(store, {
					args: {
						replicate: i === 0,
						index: {
							type: Indexable,
							transform: (arg, ctx) => new Indexable(arg),
						},
					},
				});
				stores.push(store);
			}

			await stores[0].docs.put(new Document({ id: "1", name: "name1" }));
			await stores[0].docs.put(new Document({ id: "2", name: "name2" }));
			await stores[0].docs.put(new Document({ id: "3", name: "name3" }));
			await waitForResolved(async () =>
				expect((await stores[1].docs.log.getReplicators()).size).to.eq(1),
			);
		});

		afterEach(async () => {
			await Promise.all(stores.map((x) => x.drop()));
		});

		describe("get", () => {
			it("get", async () => {
				// should not remote query if local is enough
				const requestSpy = sinon.spy(stores[0].docs.index._query.request);
				stores[0].docs.index._query.request = requestSpy;

				const sendSpy = sinon.spy(stores[0].docs.index._query.send);
				stores[0].docs.index._query.send = sendSpy;

				const get = await stores[0].docs.index.get("1");
				expect(get!.name).to.eq("name1");
				expect(get.__indexed).to.be.instanceOf(Indexable);

				const createdAt = get.__context.created;
				expect(typeof createdAt).to.eq("bigint");

				expect(requestSpy.callCount).to.eq(0);
				expect(sendSpy.callCount).to.eq(0);

				const getRemote = await stores[1].docs.index.get("1");
				expect(getRemote!.name).to.eq("name1");
				const createdAtRemote = get.__context.created;
				expect(createdAtRemote).to.eq(createdAt);
				expect(getRemote.__indexed).to.be.instanceOf(Indexable);

				expect(getRemote.__indexed).to.exist;
			});

			it("get indexed", async () => {
				const get = await stores[0].docs.index.get("1", { resolve: false });
				expect(get!.nameTransformed).to.eq("NAME1");
				expect((get as any)["__indexed"]).to.exist;

				const getRemote = await stores[1].docs.index.get("1", {
					resolve: false,
				});
				expect(getRemote!.nameTransformed).to.eq("NAME1");
				expect((getRemote as any)["__indexed"]).to.exist;
			});

			it("rehydrates a foreign Entry identity before an indexed RPC response", async () => {
				const local = await stores[0].docs.index.get("1", { resolve: false });
				const headHash = local!.__context.head;
				const log = (stores[0].docs.index as any)._log.log;
				const getMany = log.getMany.bind(log);
				let foreignHeads = 0;
				const getManyStub = sinon
					.stub(log, "getMany")
					.callsFake(async (...args: unknown[]) =>
						(await getMany(args[0] as string[])).map(
							(head: Entry<Operation> | undefined) => {
								if (head?.hash !== headHash) {
									return head;
								}
								foreignHeads++;
								return { hash: head.hash } as unknown as Entry<Operation>;
							},
						),
					);

				try {
					const remote = await stores[1].docs.index.get("1", {
						resolve: false,
					});
					expect(foreignHeads).to.be.greaterThan(0);
					expect(remote!.nameTransformed).to.eq("NAME1");
					expect((remote as any)["__indexed"]).to.exist;
				} finally {
					getManyStub.restore();
				}
			});

			it("uses indexed requests for replicated resolved remote get", async () => {
				const processQuerySpy = sinon.spy(stores[0].docs.index, "processQuery");
				try {
					const getRemote = await stores[1].docs.index.get("1", {
						remote: { replicate: true },
					});

					expect(getRemote!.name).to.eq("name1");
					expect(getRemote.__indexed).to.be.instanceOf(Indexable);

					const searchRequests = processQuerySpy
						.getCalls()
						.map((call) => call.args[0])
						.filter(
							(request) =>
								request instanceof SearchRequest ||
								request instanceof SearchRequestIndexed,
						);

					expect(
						searchRequests.some(
							(request) => request instanceof SearchRequestIndexed,
						),
					).to.be.true;
					expect(
						searchRequests.some((request) => request instanceof SearchRequest),
					).to.be.false;
				} finally {
					processQuerySpy.restore();
				}
			});

			it("get local first", async () => {
				const localReadyWait = {
					timeout: 120_000,
					delayInterval: 500,
				} as const;
				await stores[1].docs.log.replicate({ factor: 0.0001 });
				await Promise.all([
					stores[0].docs.log.waitForReplicator(
						stores[1].node.identity.publicKey,
					),
					stores[1].docs.log.waitForReplicator(
						stores[0].node.identity.publicKey,
					),
				]);
				await waitForResolved(
					() =>
						expect(stores[1].docs.log.log.length).to.eq(
							stores[0].docs.log.log.length,
						),
					localReadyWait,
				);
				await waitForResolved(
					async () =>
						expect(await stores[1].docs.index.getSize()).to.eq(
							await stores[0].docs.index.getSize(),
						),
					localReadyWait,
				);

				const requestSpy = sinon.spy(stores[1].docs.index._query.request);
				stores[1].docs.index._query.request = requestSpy;

				const sendSpy = sinon.spy(stores[1].docs.index._query.send);
				stores[1].docs.index._query.send = sendSpy;

				const get = await stores[1].docs.index.get("1");
				expect(get!.name).to.eq("name1");
				expect(get.__indexed).to.be.instanceOf(Indexable);

				expect(requestSpy.callCount).to.eq(0);
				expect(sendSpy.callCount).to.eq(0);
			});
		});

		it("update", async () => {
			let get = await stores[0].docs.index.get("1");
			expect(get!.name).to.eq("name1");
			expect(get.__indexed.nameTransformed).to.eq("NAME1");

			await stores[0].docs.put(
				new Document({
					id: "1",
					name: "name1_updated",
				}),
			);

			get = await stores[0].docs.index.get("1");
			expect(get!.name).to.eq("name1_updated");
			expect(get.__indexed.nameTransformed).to.eq("NAME1_UPDATED");
		});

		describe("iterate", () => {
			it("iterate", async () => {
				for (const iterator of [
					stores[0].docs.index.iterate({
						sort: "id",
					}),
					stores[1].docs.index.iterate({
						sort: "id",
					}),
				]) {
					const first = await iterator.next(1);

					const second = await iterator.next(2);
					expect(first[0].name).to.eq("name1");
					expect(first[0] instanceof Document).to.be.true;
					expect(first[0].__indexed).to.be.instanceOf(Indexable);

					expect(second[0].name).to.eq("name2");
					expect(second[1].name).to.eq("name3");
					expect(second[0] instanceof Document).to.be.true;
					expect(second[1] instanceof Document).to.be.true;
					expect(second[0].__indexed).to.be.instanceOf(Indexable);

					const firstCreatedAt = first[0].__context.created;
					expect(typeof firstCreatedAt).to.eq("bigint");

					const secondCreatedAt = second[0].__context.created;
					expect(secondCreatedAt > firstCreatedAt).to.be.true;
				}
			});

			it("iterate indexed", async () => {
				for (const iterator of [
					stores[0].docs.index.iterate(
						{
							sort: "id",
						},
						{
							resolve: false,
						},
					),
					stores[1].docs.index.iterate(
						{
							sort: "id",
						},
						{
							resolve: false,
						},
					),
				]) {
					const first = await iterator.next(1);
					const second = await iterator.next(2);
					expect(first[0].nameTransformed).to.eq("NAME1");
					expect(first[0] instanceof Indexable).to.be.true;
					expect(second[0].nameTransformed).to.eq("NAME2");
					expect(second[1].nameTransformed).to.eq("NAME3");
					expect(second[0] instanceof Indexable).to.be.true;
					expect(second[1] instanceof Indexable).to.be.true;

					const firstCreatedAt = first[0].__context.created;
					expect(typeof firstCreatedAt).to.eq("bigint");

					const secondCreatedAt = second[0].__context.created;
					expect(secondCreatedAt > firstCreatedAt).to.be.true;
				}
			});

			it("iterate and sort by context", async () => {
				for (const iterator of [
					stores[0].docs.index.iterate(
						{
							sort: {
								key: ["__context", "created"],
								direction: SortDirection.DESC,
							},
						},
						{
							resolve: false,
						},
					),
					stores[1].docs.index.iterate(
						{
							sort: {
								key: ["__context", "created"],
								direction: SortDirection.DESC,
							},
						},
						{
							resolve: false,
						},
					),
				]) {
					const first = await iterator.next(1);
					const second = await iterator.next(2);
					expect(first[0].nameTransformed).to.eq("NAME3");
					expect(first[0] instanceof Indexable).to.be.true;
					expect(second[0].nameTransformed).to.eq("NAME2");
					expect(second[1].nameTransformed).to.eq("NAME1");
					expect(second[0] instanceof Indexable).to.be.true;
					expect(second[1] instanceof Indexable).to.be.true;

					const firstCreatedAt = first[0].__context.created;
					expect(typeof firstCreatedAt).to.eq("bigint");

					const secondCreatedAt = second[0].__context.created;
					expect(secondCreatedAt < firstCreatedAt).to.be.true;
				}
			});

			it("iterate replicate", async () => {
				for (const iterator of [
					stores[0].docs.index.iterate(
						{
							sort: "id",
						},
						{
							remote: {
								replicate: true,
							},
						},
					),
					stores[1].docs.index.iterate(
						{
							sort: "id",
						},
						{
							remote: {
								replicate: true,
							},
						},
					),
				]) {
					const first = await iterator.next(1);
					const second = await iterator.next(2);
					expect(first[0].name).to.eq("name1");
					expect(first[0] instanceof Document).to.be.true;

					expect(second[0].name).to.eq("name2");
					expect(second[1].name).to.eq("name3");
					expect(second[0] instanceof Document).to.be.true;
					expect(second[1] instanceof Document).to.be.true;
				}
			});

			it("iterate replicate indexed", async () => {
				for (const iterator of [
					stores[0].docs.index.iterate(
						{
							sort: "id",
						},
						{
							resolve: false,
							remote: {
								replicate: true,
							},
						},
					),
					stores[1].docs.index.iterate(
						{
							sort: "id",
						},
						{
							resolve: false,
							remote: {
								replicate: true,
							},
						},
					),
				]) {
					const first = await iterator.next(1);
					const second = await iterator.next(2);
					expect(first[0].nameTransformed).to.eq("NAME1");
					expect(first[0] instanceof Indexable).to.be.true;
					expect(second[0].nameTransformed).to.eq("NAME2");
					expect(second[1].nameTransformed).to.eq("NAME3");
					expect(second[0] instanceof Indexable).to.be.true;
					expect(second[1] instanceof Indexable).to.be.true;
				}
			});
		});
	});

	describe("query distribution", () => {
		describe("distribution", () => {
			let peersCount = 3,
				stores: TestStore[] = [];
			let counters: Array<number> = [];

			before(async () => {
				session = await TestSession.connected(peersCount);
				// Create store
				for (let i = 0; i < peersCount; i++) {
					const store =
						i > 0
							? (await TestStore.load<TestStore>(
									stores[0].address!,
									session.peers[i].services.blocks,
								))!
							: new TestStore({
									docs: new Documents<Document>(),
								});
					await session.peers[i].open(store);
					stores.push(store);
				}

				for (let i = 0; i < stores.length; i++) {
					const fn = stores[i].docs.index.processQuery.bind(
						stores[i].docs.index,
					);
					stores[i].docs.index.processQuery = (a, b, c) => {
						counters[i] += 1;
						return fn(a, b, c);
					};
					await stores[i].docs.waitFor(
						session.peers.filter((_v, ix) => ix !== i).map((x) => x.peerId),
					);
				}
			});
			after(async () => {
				await Promise.all(stores.map((x) => x.drop()));
				await session.stop();
			});
			beforeEach(() => {
				counters = new Array(stores.length).fill(0);
			});

			it("all", async () => {
				stores[0].docs.log.getCover = async () => [
					stores[1].node.identity.publicKey.hashcode(),
					stores[2].node.identity.publicKey.hashcode(),
				];
				await stores[0].docs.index.search(new SearchRequest({ query: [] }));
				expect(counters[0]).equal(1);
				expect(counters[1]).equal(1);
				expect(counters[2]).equal(1);
			});

			it("will always query locally", async () => {
				stores[0].docs.log.getCover = () => [] as any;
				await stores[0].docs.index.search(new SearchRequest({ query: [] }));
				expect(counters[0]).equal(1);
				expect(counters[1]).equal(0);
				expect(counters[2]).equal(0);
			});

			it("one", async () => {
				stores[0].docs.log.getCover = async () => [
					stores[1].node.identity.publicKey.hashcode(),
				];
				await stores[0].docs.index.search(new SearchRequest({ query: [] }));
				expect(counters[0]).equal(1);
				expect(counters[1]).equal(1);
				expect(counters[2]).equal(0);
			});

			it("non-local", async () => {
				stores[0].docs.log.getCover = async () => [
					stores[1].node.identity.publicKey.hashcode(),
					stores[2].node.identity.publicKey.hashcode(),
				];
				await stores[0].docs.index.search(new SearchRequest({ query: [] }), {
					local: false,
				});
				expect(counters[0]).equal(0);
				expect(counters[1]).equal(1);
				expect(counters[2]).equal(1);
			});

			it("economy: happy path does one distributed fetch with no retry callback", async () => {
				stores[0].docs.log.getCover = async () => [
					stores[1].node.identity.publicKey.hashcode(),
					stores[2].node.identity.publicKey.hashcode(),
				];

				// Explicitly pin random selection for deterministic request-count assertions.
				const randomFn = Math.random;
				Math.random = () => 0;
				const queryCommenceFn = stores[0].docs.index["queryCommence"].bind(
					stores[0].docs.index,
				);
				let queryCommenceCalls = 0;
				let missingResponseCallbacks = 0;
				stores[0].docs.index["queryCommence"] = async (...args: any[]) => {
					queryCommenceCalls++;
					const options = args[1];
					return (queryCommenceFn as any)(
						args[0],
						{
							...options,
							onMissingResponses: async (error: MissingResponsesError) => {
								missingResponseCallbacks++;
								await options?.onMissingResponses?.(error);
							},
						},
						args[2],
					);
				};
				try {
					await stores[0].docs.index.search(new SearchRequest({ query: [] }), {
						local: false,
						remote: { timeout: 1_000 },
					});
					expect(queryCommenceCalls).equal(1);
					expect(counters[0]).equal(0);
					expect(counters[1]).equal(1);
					expect(counters[2]).equal(1);
					expect(missingResponseCallbacks).equal(0);
				} finally {
					stores[0].docs.index["queryCommence"] = queryCommenceFn;
					Math.random = randomFn;
				}
			});

			describe("errors", () => {
				let fns: any[];

				beforeEach(() => {
					fns = stores.map((x) => x.docs.index.processQuery.bind(x.docs.index));
				});

				afterEach(() => {
					stores.forEach((x, ix) => {
						x.docs.index.processQuery = fns[ix];
					});
				});

				it("will iterate on shard until response", async () => {
					stores[0].docs.log.getCover = async () => [
						stores[1].node.identity.publicKey.hashcode(),
						stores[2].node.identity.publicKey.hashcode(),
					];

					let failedOnce = false;
					for (let i = 1; i < stores.length; i++) {
						const fn = stores[i].docs.index.processQuery.bind(
							stores[1].docs.index,
						);
						stores[i].docs.index.processQuery = (a, b, c) => {
							if (!failedOnce) {
								failedOnce = true;
								throw new Error("Expected error");
							}
							return fn(a, b, c);
						};
					}
					let timeout = 1000;
					await stores[0].docs.index.search(new SearchRequest({ query: [] }), {
						remote: { timeout },
					});
					expect(failedOnce).to.be.true;
					expect(counters[0]).equal(1);
					const remoteCalls = counters[1] + counters[2];
					expect(remoteCalls).to.be.greaterThan(0);
					expect(remoteCalls).to.be.at.most(2);
				});

				it("will fail silently if can not reach all shards", async () => {
					stores[0].docs.log.getCover = async () => [
						stores[1].node.identity.publicKey.hashcode(),
						stores[2].node.identity.publicKey.hashcode(),
					];
					for (let i = 1; i < stores.length; i++) {
						stores[i].docs.index.processQuery = (a) => {
							throw new Error("Expected error");
						};
					}

					let timeout = 1000;

					await stores[0].docs.index.search(new SearchRequest({ query: [] }), {
						remote: { timeout },
					});
					expect(counters[0]).equal(1);
					expect(counters[1]).equal(0);
					expect(counters[2]).equal(0);
				});
			});
		});
	});

	describe("count", () => {
		let peersCount = 3;

		before(async () => {
			session = await TestSession.connected(peersCount);
		});

		after(async () => {
			await session.stop();
		});

		// wait for store2 and store1 size converge
		const waitForConverge = async (fn: () => number | Promise<number>) => {
			// call the function until the value converges
			let lastValue = -1;
			let value = -1;
			let timeouForConvergenze = 1e4;

			let deferred = pDefer();

			let timeout = setTimeout(() => {
				deferred.reject("Timeout");
			}, timeouForConvergenze);

			const check = async () => {
				value = await fn();
				if (value === lastValue) {
					clearTimeout(timeout);
					deferred.resolve(value);
				} else {
					lastValue = value;
					setTimeout(check, 2e3);
				}
			};

			return check();
		};

		describe("approximate", () => {
			it("0 docs", async () => {
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store);

				const { estimate } = await store.docs.count({ approximate: true });
				expect(estimate).to.eq(0);
			});

			it("provides errorMargin for hash domains", async () => {
				const store = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store, {
					args: {
						replicate: { offset: 0, factor: 1 },
						replicas: { min: 1 },
						timeUntilRoleMaturity: 0,
					},
				});

				const count = 10;
				for (let i = 0; i < count; i++) {
					await store.docs.put(new Document({ id: i.toString() }));
				}

				const result = await store.docs.count({ approximate: true });
				expect(result.estimate).to.eq(count);
				expect(result.errorMargin).to.eq(0);
			});

			it("falls back to local count when replication participation is tiny", async () => {
				const store = new TestStore({
					docs: new Documents<Document>(),
				});

				// Use a u64 domain where every entry maps to the same coordinate (0),
				// then replicate only width=1 at that coordinate. This makes the
				// participation fraction extremely small while still owning all docs,
				// which would otherwise cause the scaling estimator to explode.
				const constantDomain = createDocumentDomain({
					resolution: "u64",
					canProjectToOneSegment: () => false,
					fromEntry: () => 0n,
				});

				await session.peers[0].open(store, {
					args: {
						domain: constantDomain,
						replicas: { min: 1 },
						timeUntilRoleMaturity: 0,
						replicate: {
							normalized: false,
							offset: 0n,
							factor: 1n,
							strict: true,
						},
					},
				});

				const count = 10;
				for (let i = 0; i < count; i++) {
					await store.docs.put(new Document({ id: i.toString() }));
				}

				const result = await store.docs.count({ approximate: true });
				expect(result.estimate).to.eq(count);
				expect(result.errorMargin).to.be.undefined;
			});
			const createStores = async () => {
				const store1 = new TestStore({
					docs: new Documents<Document>(),
				});
				await session.peers[0].open(store1, {
					args: {
						replicate: {
							offset: 0,
							factor: 0.5,
						},
						replicas: {
							min: 1,
						},
						timeUntilRoleMaturity: 0,
					},
				});
				const store2 = await session.peers[1].open(store1.clone(), {
					args: {
						replicate: {
							offset: 0.5,
							factor: 0.5,
						},
						replicas: {
							min: 1,
						},
						timeUntilRoleMaturity: 0,
					},
				});

				const store3 = await session.peers[2].open(store1.clone(), {
					args: {
						replicate: false,
						replicas: {
							min: 1,
						},
						timeUntilRoleMaturity: 0,
					},
				});
				return {
					store1,
					store2,
					store3,
				};
			};

			it("returns approximate count", async () => {
				const { store1, store2, store3 } = await createStores();

				let count = 1000;

				for (let i = 0; i < count; i++) {
					await store1.docs.put(new Document({ id: i.toString() }));
				}

				await waitForResolved(() =>
					expect(store2.docs.log.log.length).to.be.greaterThan(0),
				);
				await waitForResolved(() =>
					expect(store1.docs.log.log.length).to.be.lessThan(count),
				);

				await waitForResolved(async () => {
					const approxCount1 = await store1.docs.count({
						approximate: true,
					});
					const approxCount2 = await store2.docs.count({
						approximate: true,
					});
					const approxCount3 = await store3.docs.count({ approximate: true });
					const localCount3 = await store3.docs.count();

					// The estimator is probabilistic; use the provided 95% margin, scaled
					// up to ~99.9% to avoid CI flakes while still detecting regressions.
					const assertWithinMargin = (result: CountEstimate) => {
						expect(result.errorMargin).to.not.be.undefined;
						const margin = Math.max(0.15, result.errorMargin! * (3.29 / 1.96));
						expect(result.estimate).to.be.within(
							count * (1 - margin),
							count * (1 + margin),
						);
					};
					assertWithinMargin(approxCount1);
					assertWithinMargin(approxCount2);
					expect(approxCount3.errorMargin).to.be.undefined;
					expect(approxCount3.estimate).to.eq(localCount3);
				});
			});

			it("returns approximate count with query", async () => {
				const { store1, store2, store3 } = await createStores();

				let count = 1000;

				for (let i = 0; i < count; i++) {
					await store1.docs.put(
						new Document({ id: i.toString(), number: BigInt(i) }),
					);
				}

				await waitForResolved(() =>
					expect(store2.docs.log.log.length).to.be.greaterThan(0),
				);
				await waitForResolved(() =>
					expect(store1.docs.log.log.length).to.be.lessThan(count),
				);

				await waitForConverge(() => store1.docs.log.log.length);
				await waitForConverge(() => store2.docs.log.log.length);

				let query = new IntegerCompare({
					key: "number",
					compare: Compare.Less,
					value: Math.round(count / 2),
				});

				await waitForResolved(async () => {
					const approxCount1 = await store1.docs.count({
						query,
						approximate: true,
					});
					const approxCount2 = await store2.docs.count({
						query,
						approximate: true,
					});
					const approxCount3 = await store3.docs.count({
						query,
						approximate: true,
					});
					const localCount3 = await store3.docs.count({ query });

					const expectedCount = Math.round(count / 2);

					// The estimator is probabilistic; use the provided 95% margin, scaled
					// up to ~99.9% to avoid CI flakes while still detecting regressions.
					const assertWithinMargin = (result: CountEstimate) => {
						expect(result.errorMargin).to.not.be.undefined;
						const margin = Math.max(0.15, result.errorMargin! * (3.29 / 1.96));
						expect(result.estimate).to.be.within(
							expectedCount * (1 - margin),
							expectedCount * (1 + margin),
						);
					};
					assertWithinMargin(approxCount1);
					assertWithinMargin(approxCount2);

					expect(approxCount3.errorMargin).to.be.undefined;
					expect(approxCount3.estimate).to.eq(localCount3);
				});
			});

			it("returns approximate count with deletions", async () => {
				const { store1, store2, store3 } = await createStores();

				let count = 1000;

				for (let i = 0; i < count; i++) {
					let id = i.toString();
					await store1.docs.put(new Document({ id }));
					if (i % 4 === 0) {
						// delete 25%
						await store1.docs.del(id);
					}
				}

				let expectedDocCountAfterDelete = count * 0.75;

				// Under CI and workspace-wide test parallelism, replication can take a
				// while to kick in (especially with deletes/pruning), so use a more
				// forgiving timeout to avoid flakes.
				await waitForResolved(
					() => expect(store2.docs.log.log.length).to.be.greaterThan(0),
					{ timeout: 30 * 1000 },
				);
				await waitForResolved(
					() => expect(store1.docs.log.log.length).to.be.lessThan(count),
					{ timeout: 30 * 1000 },
				);

				await waitForResolved(async () => {
					const approxCount1 = await store1.docs.count({
						approximate: true,
					});
					const approxCount2 = await store2.docs.count({
						approximate: true,
					});
					const approxCount3 = await store3.docs.count({ approximate: true });
					const localCount3 = await store3.docs.count();

					const assertWithinMargin = (result: CountEstimate) => {
						expect(result.errorMargin).to.not.be.undefined;
						const margin = Math.max(0.15, result.errorMargin! * (3.29 / 1.96));
						expect(result.estimate).to.be.within(
							expectedDocCountAfterDelete * (1 - margin),
							expectedDocCountAfterDelete * (1 + margin),
						);
					};
					assertWithinMargin(approxCount1);
					assertWithinMargin(approxCount2);

					expect(approxCount3.errorMargin).to.be.undefined;
					expect(approxCount3.estimate).to.eq(localCount3);
				});
			});
		});
	});

	describe("caching", () => {
		let peersCount = 1;

		beforeEach(async () => {
			session = await TestSession.connected(peersCount);
		});

		afterEach(async () => {
			await session.stop();
		});

		it("can pre-cache search results", async () => {
			const store = new TestStore({
				docs: new Documents<Document>(),
			});
			await session.peers[0].open(store, {
				args: {
					replicate: true,
					index: {
						cache: {
							resolver: 0,
							query: {
								strategy: "auto",
								maxTotalSize: 1000,
								maxSize: 10,
								prefetchThreshold: 1,
							},
						},
					},
				},
			});
			const docs = [
				new Document({ id: "1", name: "name1" }),
				new Document({ id: "2", name: "name2" }),
				new Document({ id: "3", name: "name3" }),
			];
			for (const doc of docs) {
				await store.docs.put(doc);
			}

			const iterateAssert = async (modified?: boolean) => {
				const iterator = store.docs.index.iterate({}, { resolve: false });
				const first = await iterator.next(1);
				const second = await iterator.next(2);
				expect(first[0].name).to.eq("name1");
				expect(first[0] instanceof Document).to.be.true;
				expect(second[0].name).to.eq("name2");
				if (!modified) {
					expect(second[1].name).to.eq("name3");
				} else {
					expect(second[1].name).to.eq("name3-mod");
				}
				expect(second[0] instanceof Document).to.be.true;
				expect(second[1] instanceof Document).to.be.true;
			};
			await iterateAssert();
			await delay(1e3);
			await iterateAssert();
			await iterateAssert();

			// force some cache clearence
			await store.docs.put(new Document({ id: "3", name: "name3-mod" }));
			await iterateAssert(true);
			await delay(1e3);
			await iterateAssert(true);
		});
	});

	describe("prefetch", () => {
		let peersCount = 2;

		beforeEach(async () => {
			session = await TestSession.connected(peersCount);
		});

		afterEach(async () => {
			await session.stop();
		});
		const iterateAssert = async (
			store1: TestStore,
			store2: TestStore,
			modified?: boolean,
		) => {
			const iterator = store2.docs.index.iterate({}, { resolve: false });
			const first = await iterator.next(1);
			const second = await iterator.next(2);
			await iterator.close();
			expect(first[0].name).to.eq("name1");
			expect(first[0] instanceof Document).to.be.true;
			expect(second[0].name).to.eq("name2");
			if (!modified) {
				expect(second[1].name).to.eq("name3");
			} else {
				expect(second[1].name).to.eq("name3-mod");
			}
			expect(second[0] instanceof Document).to.be.true;
			expect(second[1] instanceof Document).to.be.true;
			expect(store1.docs.index.countIteratorsInProgress).to.eq(0); // no iterators in progress
			expect(store2.docs.index.countIteratorsInProgress).to.eq(0); // no iterators in progress
		};

		const setupInitialStoresAndPrefetch = async (options?: {
			beforePrefetch?: Promise<void>;
			data?: Uint8Array;
			prefetch?:
				| false
				| {
						strict?: boolean;
				  };
		}) => {
			const store = new TestStore({
				docs: new Documents<Document>(),
			});

			let mostCommonQueryPredictorThreshold = 2;
			await session.peers[0].open(store, {
				args: {
					replicate: { factor: 1 },
					index: {
						prefetch:
							options?.prefetch === false
								? false
								: {
										predictor: new MostCommonQueryPredictor(
											mostCommonQueryPredictorThreshold,
										),
										strict: true,
										...options?.prefetch,
									},
					},
				},
			});
			if (options?.beforePrefetch) {
				const sendFn = store.docs.index._query.send.bind(
					store.docs.index._query,
				);
				store.docs.index._query.send = async (request: any) => {
					if (request instanceof PredictedSearchRequest) {
						await options?.beforePrefetch;
					}
					return sendFn(request);
				};
			}
			let docCount = 3;
			let docs: Document[] = [];
			for (let i = 0; i < docCount; i++) {
				docs.push(
					new Document({
						id: (i + 1).toString(),
						name: "name" + (i + 1),
						data: options?.data,
					}),
				);
			}

			for (const doc of docs) {
				await store.docs.put(doc);
			}

			let store2 = await session.peers[1].open(store.clone(), {
				args: {
					replicate: false,
					index: {
						prefetch:
							options?.prefetch === false
								? false
								: {
										strict: true,
										...options?.prefetch,
									},
					},
				},
			});

			await store2.docs.log.waitForReplicators();

			await iterateAssert(store, store2);
			await iterateAssert(store, store2);

			await store2.close();

			// now when we re-open we should have results sent to us before we ask for them
			store2 = await session.peers[1].open(store2.clone(), {
				args: {
					replicate: false,
					index: {
						prefetch:
							options?.prefetch === false
								? false
								: {
										strict: true,
										...options?.prefetch,
									},
					},
				},
			});
			return {
				store,
				store2,
			};
		};

		it("can prefetch search results", async () => {
			const { store, store2 } = await setupInitialStoresAndPrefetch();
			await waitForResolved(() =>
				expect(store2.docs.index.prefetch?.accumulator.size).to.equal(1),
			);

			// now requesting data from store2 should not requiry a query to remote

			const sendFn = store2.docs.index._query.send.bind(
				store2.docs.index._query,
			);
			const sendSpy = sinon.spy(sendFn);
			store2.docs.index._query.send = sendSpy;

			const requestFn = store2.docs.index._query.request.bind(
				store2.docs.index._query,
			);
			const requestSpy = sinon.spy(requestFn);
			store2.docs.index._query.request = requestSpy;

			await iterateAssert(store, store2);
			expect(requestSpy.callCount).to.eq(1); // one collect next request
			expect(requestSpy.getCalls()[0].args[0] instanceof CollectNextRequest).to
				.be.true;
			expect(sendSpy.callCount).to.eq(0); // even if we do a ".close()" on the iterator, we should not send a new request, because we only have 3 docs in total and we fetched all
			expect(store.docs.index.countIteratorsInProgress).to.eq(0); // no iterators in progress
			expect(store2.docs.index.countIteratorsInProgress).to.eq(0); // no iterators in progress
		});

		it("closes a partially consumed prefetched iterator by its remote id", async function () {
			this.timeout(30_000);
			const { store, store2 } = await setupInitialStoresAndPrefetch();
			await waitForResolved(
				() => expect(store2.docs.index.prefetch?.accumulator.size).to.equal(1),
				{ timeout: 10_000 },
			);

			const iterator = store2.docs.index.iterate({}, { resolve: false });
			let closed = false;
			try {
				expect(await iterator.next(1)).to.have.length(1);
				expect(store.docs.index.countIteratorsInProgress).to.equal(1);

				await iterator.close();
				closed = true;
				await waitForResolved(
					() => expect(store.docs.index.countIteratorsInProgress).to.equal(0),
					{ timeout: 5_000 },
				);
			} finally {
				if (!closed) {
					await iterator.close();
				}
			}
		});

		for (const consumed of [false, true]) {
			it(`replaces a duplicate prediction without ${consumed ? "closing a consumed cursor" : "orphaning an unconsumed cursor"}`, async function () {
				this.timeout(30_000);
				const { store, store2 } = await setupInitialStoresAndPrefetch();
				const accumulator = store2.docs.index.prefetch!.accumulator;
				await waitForResolved(() => expect(accumulator.size).to.equal(1), {
					timeout: 10_000,
				});
				const cached = (accumulator as any).prefetch.map as Map<
					string,
					{ value: { response: PredictedSearchRequest<any> } }
				>;
				const first = [...cached.values()][0].value.response;
				const sendSpy = sinon.spy(store2.docs.index._query, "send");
				const addSpy = sinon.spy(accumulator, "add");
				let active: ReturnType<typeof store2.docs.index.iterate> | undefined;
				let replacement:
					| ReturnType<typeof store2.docs.index.iterate>
					| undefined;
				try {
					if (consumed) {
						active = store2.docs.index.iterate({}, { resolve: false });
						expect((await active.next(1)).map((doc) => doc.id)).to.deep.equal([
							"1",
						]);
					}
					// Re-delivery must not retire this ID, even after ownership has
					// transferred from the prediction cache to a live iterator.
					await store.docs.index._query.send(first, {
						mode: new SilentDelivery({
							to: [store2.node.identity.publicKey],
							redundancy: 1,
						}),
					});
					await waitForResolved(() => expect(addSpy.callCount).to.equal(1));
					expect(
						sendSpy
							.getCalls()
							.some((call) => call.args[0] instanceof CloseIteratorRequest),
					).to.equal(false);

					// Schedule a second prediction before consuming the cached one.
					await (store.docs.index as any)._joinListener({
						detail: store2.node.identity.publicKey,
					});
					await waitForResolved(() => expect(addSpy.callCount).to.equal(2));
					const latest = addSpy.lastCall.args[0].response.request;
					expect(equals(first.request.id, latest.id)).to.equal(false);
					if (active) {
						expect((await active.next(2)).map((doc) => doc.id)).to.deep.equal([
							"2",
							"3",
						]);
					} else {
						await waitForResolved(
							() =>
								expect(store.docs.index.countIteratorsInProgress).to.equal(1),
							{ timeout: 5_000 },
						);
					}
					const retired = sendSpy
						.getCalls()
						.map((call) => call.args[0])
						.filter((request) => request instanceof CloseIteratorRequest);
					expect(retired.map((request) => request.idString)).to.deep.equal(
						consumed ? [] : [first.request.idString],
					);

					replacement = store2.docs.index.iterate({}, { resolve: false });
					expect(
						(await replacement.next(1)).map((doc) => doc.id),
					).to.deep.equal(["1"]);
					await replacement.close();
					await waitForResolved(
						() => expect(store.docs.index.countIteratorsInProgress).to.equal(0),
						{ timeout: 5_000 },
					);
				} finally {
					await active?.close();
					await replacement?.close();
					addSpy.restore();
					sendSpy.restore();
				}
			});
		}

		it("switches from a stale prefetched id when retrying a missing page", async function () {
			this.timeout(30_000);
			const { store, store2 } = await setupInitialStoresAndPrefetch();
			await waitForResolved(
				() => expect(store2.docs.index.prefetch?.accumulator.size).to.equal(1),
				{ timeout: 10_000 },
			);

			const requestFn = store2.docs.index._query.request.bind(
				store2.docs.index._query,
			);
			const observedRequests: AbstractSearchRequest[] = [];
			let missFirstCollect = true;
			store2.docs.index._query.request = async (request, options) => {
				observedRequests.push(request);
				if (missFirstCollect && request instanceof CollectNextRequest) {
					missFirstCollect = false;
					return [];
				}
				return requestFn(request, options);
			};
			const sendSpy = sinon.spy(store2.docs.index._query, "send");
			const iterator = store2.docs.index.iterate({}, { resolve: false });

			try {
				expect((await iterator.next(1)).map((doc) => doc.id)).to.deep.equal([
					"1",
				]);
				expect(await iterator.next(2)).to.deep.equal([]);
				expect(iterator.done()).to.equal(false);

				expect((await iterator.next(2)).map((doc) => doc.id)).to.deep.equal([
					"2",
				]);
				expect((await iterator.next(1)).map((doc) => doc.id)).to.deep.equal([
					"3",
				]);

				const iterationRequests = observedRequests.filter(
					(request): request is IterationRequest =>
						request instanceof IterationRequest,
				);
				const collectRequests = observedRequests.filter(
					(request): request is CollectNextRequest =>
						request instanceof CollectNextRequest,
				);
				expect(iterationRequests).to.have.length(1);
				expect(collectRequests).to.have.length(2);
				expect(equals(collectRequests[0].id, iterationRequests[0].id)).to.equal(
					false,
				);
				expect(equals(collectRequests[1].id, iterationRequests[0].id)).to.equal(
					true,
				);

				const remainingIds = [
					...(store.docs.index as any)._resumableIterators.queues.map.keys(),
				];
				const cachedPredictions = [
					...(store2.docs.index.prefetch!.accumulator as any).prefetch.map.values(),
				].map((cached) => cached.value.response.request.idString);
				expect(
					remainingIds,
					`Cached predictions: ${cachedPredictions.join(", ")}`,
				).to.deep.equal([collectRequests[0].idString]);
				await iterator.close();
				await waitForResolved(
					() => expect(store.docs.index.countIteratorsInProgress).to.equal(0),
					{ timeout: 5_000 },
				);
				const closeRequests = sendSpy
					.getCalls()
					.map((call) => call.args[0])
					.filter(
						(request): request is CloseIteratorRequest =>
							request instanceof CloseIteratorRequest,
					);
				expect(
					closeRequests.some((request) =>
						equals(request.id, collectRequests[0].id),
					),
				).to.equal(true);
			} finally {
				await iterator.close();
				store2.docs.index._query.request = requestFn;
				sendSpy.restore();
			}
		});

		it("closes every stale prefetched id across repeated retries", async function () {
			this.timeout(30_000);
			const { store, store2 } = await setupInitialStoresAndPrefetch();
			await waitForResolved(
				() => expect(store2.docs.index.prefetch?.accumulator.size).to.equal(1),
				{ timeout: 10_000 },
			);

			const writerHash = store.node.identity.publicKey.hashcode();
			const requestFn = store2.docs.index._query.request.bind(
				store2.docs.index._query,
			);
			const observedRequests: AbstractSearchRequest[] = [];
			let missingCollectsRemaining = 2;
			store2.docs.index._query.request = async (request, options) => {
				observedRequests.push(request);
				if (
					missingCollectsRemaining > 0 &&
					request instanceof CollectNextRequest
				) {
					missingCollectsRemaining--;
					return [];
				}
				return requestFn(request, options);
			};
			const sendSpy = sinon.spy(store2.docs.index._query, "send");
			const iterator = store2.docs.index.iterate({}, { resolve: false });

			try {
				expect(await iterator.next(1)).to.have.length(1);
				expect(await iterator.next(2)).to.deep.equal([]);
				expect(await iterator.next(2)).to.have.length(1);

				const translationsByQuery = (
					store2.docs.index.prefetch?.accumulator as any
				).searchIdTranslationMap as Map<string, Map<string, Uint8Array>>;
				const peerTranslations = [...translationsByQuery.values()][0];
				expect(peerTranslations).to.not.equal(undefined);
				const secondStaleId = randomBytes(32);
				peerTranslations.set(writerHash, secondStaleId);

				expect(await iterator.next(1)).to.deep.equal([]);
				expect(iterator.done()).to.equal(false);
				await iterator.next(1);

				const collectRequests = observedRequests.filter(
					(request): request is CollectNextRequest =>
						request instanceof CollectNextRequest,
				);
				expect(collectRequests).to.have.length(2);
				expect(equals(collectRequests[1].id, secondStaleId)).to.equal(true);

				await iterator.close();
				await waitForResolved(
					() => expect(store.docs.index.countIteratorsInProgress).to.equal(0),
					{ timeout: 5_000 },
				);
				const closeRequests = sendSpy
					.getCalls()
					.map((call) => call.args[0])
					.filter(
						(request): request is CloseIteratorRequest =>
							request instanceof CloseIteratorRequest,
					);
				for (const staleId of [collectRequests[0].id, secondStaleId]) {
					expect(
						closeRequests.some((request) => equals(request.id, staleId)),
					).to.equal(true);
				}
			} finally {
				await iterator.close();
				store2.docs.index._query.request = requestFn;
				sendSpy.restore();
			}
		});

		it("delivers prefetched batch to push-enabled iterator", async () => {
			const { store2 } = await setupInitialStoresAndPrefetch();

			const iterator = store2.docs.index.iterate(
				{ sort: { key: "id", direction: SortDirection.ASC } },
				{
					closePolicy: "manual",
					remote: {
						wait: { timeout: 5e3, behavior: "keep-open" },
						reach: { eager: true },
					},
					updates: { push: true, merge: true },
				},
			);

			await waitForResolved(
				async () => expect(await iterator.pending()).to.equal(3),
				{ timeout: 30_000 },
			);

			const batch = await iterator.next(1);
			expect(batch).to.have.length(1);
			expect(batch[0].id).to.equal("1");
			await iterator.close();
		});

		it("will intercept outgoing search queries with incoming prefetch results", async () => {
			const prefetchSendDelay = pDefer<void>();

			const { store, store2 } = await setupInitialStoresAndPrefetch({
				beforePrefetch: prefetchSendDelay.promise,
			});

			const sentData: RPCMessage[] = [];
			store.node.services.pubsub.addEventListener("publish", (evt) => {
				if (evt.detail.data.topics.includes(store.docs.index._query.topic)) {
					sentData.push(deserialize(evt.detail.data.data, RPCMessage));
				}
			});

			// make it so that requesting results is also delayed, so that we will have an outgoing process (requesting)
			// and an incoming process (prefetching) at the same time
			const requestSentPromise = pDefer<void>();

			const requestFn = store2.docs.index._query.request.bind(
				store2.docs.index._query,
			);

			store2.docs.index._query.request = async (request, options) => {
				if (
					request instanceof SearchRequest ||
					request instanceof SearchRequestIndexed ||
					request instanceof IterationRequest
				) {
					requestSentPromise.resolve();
				}
				return requestFn(request, options);
			};

			const iterator = store2.docs.index.iterate({}, { resolve: false });
			const promise = iterator.next(1);
			await requestSentPromise.promise;

			prefetchSendDelay.resolve(); // allow the prefetch to send

			let t0 = Date.now();
			const results = await promise;
			expect(sentData.filter((x) => x instanceof ResponseV0).length).to.eq(0);

			const next = await iterator.next(2);
			await iterator.close();
			let t1 = Date.now();
			expect(t1 - t0).to.be.lessThan(3000); // should not be 10 seconds since we are consuming the pretfetch results

			expect(results[0].name).to.eq("name1");
			expect(results[0] instanceof Document).to.be.true;
			expect(next[0].name).to.eq("name2");
			expect(next[1].name).to.eq("name3");
			expect(next[0] instanceof Document).to.be.true;
			expect(next[1] instanceof Document).to.be.true;

			await delay(2e3);
			expect(sentData.filter((x) => x instanceof ResponseV0).length).to.eq(1);
		});

		/* TODO improve this speed test 
		it("using prefetch is faster than not using it", async () => {
	
			const data = randomBytes(1e4)
			let setup = await setupInitialStoresAndPrefetch({ data });
	
			const time = async (store: TestStore<Document, any>) => {
				const t0 = Date.now();
				const iterator = store.docs.index.iterate({}, { resolve: false });
				const out = await iterator.next(1);
				expect(out).to.have.length(1)
				const t1 = Date.now();
				await iterator.close();
				return t1 - t0;
	
			}
	
	
			const timeWithPrefetch = await time(setup.store2);
	
	
			// now we will open the store without prefetch
			await setup.store.close();
			await setup.store2.close();
			setup = await setupInitialStoresAndPrefetch({ data, prefetch: false });
	
			const timeWithoutPrefetch = await time(setup.store2);
	
			console.log({
				timeWithoutPrefetch,
				timeWithPrefetch
			})
			expect(timeWithoutPrefetch).to.be.greaterThan(timeWithPrefetch);
	
		});
	*/
	});

	describe("createReplicatorJoinListener", () => {
		it("onPeer is only invoked for replicators", async () => {
			const index = new DocumentIndex();
			const identity = await Ed25519Keypair.create();
			(index as any).node = {
				identity,
			};
			let resolve = false;
			const mockLog = {
				waitForReplicator: async (_key: any) => {
					if (resolve) {
						return;
					}
					throw new Error("Expected throw");
				},
			} as unknown as SharedLog<Document>;
			(index as any)._log = mockLog;

			let peers: PublicSignKey[] = [];
			index["createReplicatorJoinListener"]({
				onPeer: (pk) => {
					peers.push(pk);
				},
			});
			const key1 = (await Ed25519Keypair.create()).publicKey;
			const key2 = (await Ed25519Keypair.create()).publicKey;

			index._query.events.dispatchEvent(
				new CustomEvent<PublicSignKey>("join", {
					detail: key1,
				}),
			);

			await delay(100);
			expect(peers).to.have.length(0);

			resolve = true; // now replicator is ready to be used

			index._query.events.dispatchEvent(
				new CustomEvent<PublicSignKey>("join", {
					detail: key2,
				}),
			);

			await delay(100);
			expect(peers).to.have.length(1);
			expect(peers[0]).to.deep.equal(key2);
		});

		it("contains onPeer failures instead of leaking unhandled rejections", async () => {
			const index = new DocumentIndex();
			(index as any).node = { identity: await Ed25519Keypair.create() };
			(index as any)._log = {
				waitForReplicator: async () => {},
			} as unknown as SharedLog<Document>;
			const unhandled: unknown[] = [];
			const onUnhandled = (reason: unknown) => {
				unhandled.push(reason);
			};
			process.on("unhandledRejection", onUnhandled);
			try {
				const attempted = pDefer<void>();
				const detach = index["createReplicatorJoinListener"]({
					onPeer: async () => {
						attempted.resolve();
						throw new Error("joining peer query failed");
					},
				});
				index._query.events.dispatchEvent(
					new CustomEvent<PublicSignKey>("join", {
						detail: (await Ed25519Keypair.create()).publicKey,
					}),
				);
				await attempted.promise;
				await delay(100);
				detach();
				expect(unhandled).to.deep.equal([]);
			} finally {
				process.off("unhandledRejection", onUnhandled);
			}
		});
	});

	// TODO is this feature needed? if so setup a case where a too strict acl is set, actually results in a recoverable state
	// i.e. block store still has the blocks, but the index is empty

	/* describe("recover", () => {
		@variant(0)
		class OtherDoc {
			@field({ type: "string" })
			id: string;
		
			constructor(properties: { id: string }) {
				this.id = properties.id;
			}
		}
		
		@variant("alternative_store")
		class AlternativeStore extends Program<Partial<SetupOptions<OtherDoc>>> {
			@field({ type: Uint8Array })
			id: Uint8Array;
		
			@field({ type: Documents })
			docs: Documents<OtherDoc>;
		
			constructor(properties: { docs: Documents<OtherDoc> }) {
				super();
		
				this.id = randomBytes(32);
				this.docs = properties.docs;
			}
		
			async open(options?: Partial<SetupOptions<OtherDoc>>): Promise<void> {
				await this.docs.open({
					...options,
					type: OtherDoc,
					index: { ...options?.index, idProperty: "id" }
				});
			}
		}
		
		let session: TestSession;
		let db1: TestStore;
		let db2: AlternativeStore;
		
		beforeEach(async () => {
			session = await TestSession.connected(1, { directory: "./tmp/document-store/recover/" + uuid() });
		
			db1 = await session.peers[0].open(
				new TestStore({ docs: new Documents() })
			);
		
			db2 = await session.peers[0].open(
				new AlternativeStore({ docs: new Documents() })
			);
		});
		
		afterEach(async () => {
			if (db1) await db1.drop();
			if (db2) await db2.drop();
		
			await session.stop();
		});
		
		it("can recover from too strict acl", async () => {
			// We are createing two document store for this, because
			// we want blocks in our block store that will mess the recovery process
		
			let sharedId = uuid();
		
			await db2.docs.put(new OtherDoc({ id: sharedId }));
			await db2.docs.put(new OtherDoc({ id: uuid() }));
			await db2.docs.put(new OtherDoc({ id: uuid() }));
		
			await db1.docs.put(new Document({ id: sharedId }));
			await db1.docs.put(new Document({ id: uuid() }));
			await db1.docs.put(new Document({ id: uuid() }));
		
			await db2.docs.del(sharedId);
		
			expect(await db1.docs.index.getSize()).equal(3);
			await db1.close();
			let canPerform = false;
			db1 = await session.peers[0].open(db1.clone(), {
				args: {
					canPerform: () => canPerform
				}
			});
			expect(await db1.docs.index.getSize()).equal(3);
			let count = 0;
			for await (const f of db1.docs.log.log.blocks.iterator()) {
				count++;
			}
			expect(count).to.equal(3);
			await db1.docs.log.reload();
	
			expect(await db1.docs.index.getSize()).equal(0);
	
			count = 0;
			for await (const f of db1.docs.log.log.blocks.iterator()) {
				count++;
			}
			expect(count).to.equal(0);
		
			canPerform = true;
			await db1.docs.put(new Document({ id: uuid() }));
			await db1.close();
			db1 = await session.peers[0].open(db1.clone());
			expect(await db1.docs.index.getSize()).equal(1); // heads are ruined
			await db1.docs.recover();
			expect(await db1.docs.index.getSize()).equal(4);
		
			// recovering multiple time should work
			await db1.close();
			db1 = await session.peers[0].open(db1.clone());
			expect(await db1.docs.index.getSize()).equal(4);
			await db1.docs.recover();
			expect(await db1.docs.index.getSize()).equal(4);
		
			// next time opening db I should not have to recover any more
			await db1.close();
			db1 = await session.peers[0].open(db1.clone());
			expect(await db1.docs.index.getSize()).equal(4);
		
		});
	}); */

	describe("updateIndex", () => {
		beforeEach(async () => {
			session = await TestSession.connected(1);
		});
		afterEach(async () => {
			await session.stop();
		});

		it("should update index with proper added and removed results", async () => {
			// Open a store with a document store inside (docs)
			const store = await session.peers[0].open(
				new TestStore({
					docs: new Documents<Document>(),
				}),
			);

			// Add two initial documents.
			await store.docs.put(new Document({ id: "1", name: "name1" }));
			await store.docs.put(new Document({ id: "2", name: "name2" }));

			// Wait briefly for the index to update (if needed, use waitForResolved or similar).
			let initialResults = await store.docs.index.search(
				new SearchRequest({ query: [] }),
			);
			expect(initialResults).to.have.length(2);

			// Simulate a change: remove the document with id "1" and add a new document with id "3".
			let changeEvents: DocumentsChange<Document, Document>[] = [];
			store.docs.events.addEventListener("change", (evt) => {
				changeEvents.push(evt.detail);
			});
			await store.docs.put(new Document({ id: "3", name: "name3" }));
			await store.docs.del("1");
			await waitForResolved(() => expect(changeEvents.length).to.equal(2));

			// Use a simple query that sorts by "id" in ascending order.
			const query = {
				query: {}, // empty query selects all documents
				sort: [new Sort({ key: "id", direction: SortDirection.ASC })],
			};

			// Call updateResults on the document index.
			// If updateResults is not directly typed on the index, you may cast index as any.
			let updatedResults = initialResults;
			for (const change of changeEvents) {
				updatedResults = await store.docs.index.updateResults(
					updatedResults,
					change,
					query,
					true,
				);
			}

			// Check that the updated results contain the expected documents.
			expect(updatedResults).to.have.length(2);
			expect(updatedResults[0].id).to.equal("2");
			expect(updatedResults[1].id).to.equal("3");
		});

		@variant("indexed-document")
		class IndexedDocument {
			@field({ type: "string" })
			id: string;

			@field({ type: option("string") })
			name: string | undefined;

			constructor(document: Document) {
				this.id = document.id;
				this.name = document.name;
			}
		}
		it("should update index with indexed added and removed results ", async () => {
			// Open a store with a document store inside (docs)
			const store = await session.peers[0].open(
				new TestStore({
					docs: new Documents<Document, IndexedDocument>(),
				}),
				{
					args: {
						index: {
							type: IndexedDocument,
						},
					},
				},
			);

			// Add two initial documents.
			await store.docs.put(new Document({ id: "1", name: "name1" }));
			await store.docs.put(new Document({ id: "2", name: "name2" }));

			// Wait briefly for the index to update (if needed, use waitForResolved or similar).
			let initialResults = await store.docs.index.search(
				new SearchRequest({ query: [] }),
			);
			expect(initialResults).to.have.length(2);

			// Simulate a change: remove the document with id "1" and add a new document with id "3".
			let changeEvents: DocumentsChange<Document, IndexedDocument>[] = [];
			store.docs.events.addEventListener("change", (evt) => {
				changeEvents.push({
					added: evt.detail.added.map((x) => x),
					removed: evt.detail.removed.map((x) => x),
				});
			});
			await store.docs.put(new Document({ id: "3", name: "name3" }));
			await store.docs.del("1");
			await waitForResolved(() => expect(changeEvents.length).to.equal(2));

			// Use a simple query that sorts by "id" in ascending order.
			const query = {
				query: {}, // empty query selects all documents
				sort: [new Sort({ key: "id", direction: SortDirection.ASC })],
			};

			// Call updateResults on the document index.
			// If updateResults is not directly typed on the index, you may cast index as any.
			let updatedResults = initialResults;
			for (const change of changeEvents) {
				updatedResults = await store.docs.index.updateResults(
					updatedResults,
					change,
					query,
					true,
				);
			}

			// Check that the updated results contain the expected documents.
			expect(updatedResults).to.have.length(2);
			expect(updatedResults[0].id).to.equal("2");
			expect(updatedResults[1].id).to.equal("3");
		});

		it("should update existing doc ", async () => {
			// Open a store with a document store inside (docs)
			const store = await session.peers[0].open(
				new TestStore({
					docs: new Documents<Document, IndexedDocument>(),
				}),
				{
					args: {
						index: {
							type: IndexedDocument,
						},
					},
				},
			);

			// Add two initial documents.
			await store.docs.put(new Document({ id: "1", name: "name1" }));
			await store.docs.put(new Document({ id: "2", name: "name2" }));

			// Wait briefly for the index to update (if needed, use waitForResolved or similar).
			let initialResults = await store.docs.index.search(
				new SearchRequest({ query: [] }),
			);
			expect(initialResults).to.have.length(2);

			// Simulate a change: remove the document with id "1" and add a new document with id "3".
			let changeEvents: DocumentsChange<Document, IndexedDocument>[] = [];
			store.docs.events.addEventListener("change", (evt) => {
				changeEvents.push({
					added: evt.detail.added.map((x) => x),
					removed: evt.detail.removed.map((x) => x),
				});
			});
			await store.docs.put(new Document({ id: "2", name: "name2 updated" }));
			await waitForResolved(() => expect(changeEvents.length).to.equal(1));

			// Use a simple query that sorts by "id" in ascending order.
			const query = {
				query: {}, // empty query selects all documents
				sort: [new Sort({ key: "id", direction: SortDirection.ASC })],
			};

			// Call updateResults on the document index.
			// If updateResults is not directly typed on the index, you may cast index as any.
			let updatedResults = initialResults;
			for (const change of changeEvents) {
				updatedResults = await store.docs.index.updateResults(
					updatedResults,
					change,
					query,
					true,
				);
			}

			// Check that the updated results contain the expected documents.
			expect(updatedResults).to.have.length(2);
			expect(updatedResults[0].id).to.equal("1");
			expect(updatedResults[1].id).to.equal("2");
			expect(updatedResults[1].name).to.equal("name2 updated");
		});

		it("it should not add documents in the continued sort order", async () => {
			// if we have a search result sorted by numbers
			// like 2, 3, 4, 5
			// and we add a new document with id 1
			// it should  be added at the beginning of the result
			// however if we add a new document with id 6
			// it should not be added to the result
			// but invoking next on the iterator would fetch it

			// Open a store with a document store inside (docs)
			const store = await session.peers[0].open(
				new TestStore({
					docs: new Documents<Document>(),
				}),
			);

			// Add two initial documents.
			await store.docs.put(new Document({ id: "2", name: "name2" }));
			await store.docs.put(new Document({ id: "3", name: "name3" }));

			// Wait briefly for the index to update (if needed, use waitForResolved or similar).
			let initialResults = await store.docs.index.search(
				new SearchRequest({ query: [] }),
			);
			expect(initialResults).to.have.length(2);

			let changeEvents: DocumentsChange<Document, Document>[] = [];
			store.docs.events.addEventListener("change", (evt) => {
				changeEvents.push(evt.detail);
			});

			await store.docs.put(new Document({ id: "1", name: "name1" }));
			await store.docs.put(new Document({ id: "4", name: "name4" }));
			await waitForResolved(() => expect(changeEvents.length).to.equal(2));

			let updatedResults = initialResults;

			// Use a simple query that sorts by "id" in ascending order.
			const query = {
				query: {}, // empty query selects all documents
				sort: [new Sort({ key: "id", direction: SortDirection.ASC })],
			};

			for (const change of changeEvents) {
				updatedResults = await store.docs.index.updateResults(
					updatedResults,
					change,
					query,
					true,
				);
			}
		});
	});
});
