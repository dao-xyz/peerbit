import { serialize } from "@dao-xyz/borsh";
import { keys } from "@libp2p/crypto";
import { DecryptedThing, getKeypairFromPrivateKey } from "@peerbit/crypto";
import { create as createRustIndexer } from "@peerbit/indexer-rust";
import { Entry } from "@peerbit/log";
import {
	NativeBackboneCoordinatePersistence,
	NativeBackboneMemoryCoordinatePersistenceStore,
	createNativeWireSyncSession,
} from "@peerbit/native-backbone";
import { PubSubData } from "@peerbit/pubsub-interface";
import { RequestV0 } from "@peerbit/rpc";
import { TestSession } from "@peerbit/test-utils";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import { v4 as uuid } from "uuid";
import {
	EntryWithRefs,
	ExchangeHeadsMessage,
	RawEntryWithRefs,
	RawExchangeHeadsMessage,
	RequestIPruneV2,
	ResponseIPruneV2,
	SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
	SYNC_CAPABILITY_PIPELINED_PERSISTED_RECEIPTS,
	SYNC_CAPABILITY_PLAIN_ROOT_PAIRS,
	SYNC_CAPABILITY_PLAIN_SINGLETONS,
	SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM,
	collectRawExchangeHeadSendPlan,
	createRawExchangeHeadsMessages,
} from "../src/exchange-heads.js";
import { createReplicationDomainHash } from "../src/replication-domain-hash.js";
import type { SyncProfileEvent } from "../src/sync/index.js";
import {
	ResponseMaybeSync,
	ResponseMaybeSyncCapabilities,
	SimpleSyncronizer,
} from "../src/sync/simple.js";
import { groupByGid, tryGroupByGidSync } from "../src/utils.js";
import { EventStore } from "./utils/stores/event-store.js";

describe("raw exchange-head sync", () => {
	const waitForRawCapability = (
		left: EventStore<string, any>,
		right: EventStore<string, any>,
	) =>
		waitForResolved(() => {
			expect(
				(left.log as any).peerSupportsRawExchangeHeads(
					right.node.identity.publicKey.hashcode(),
				),
			).to.equal(true);
			expect(
				(right.log as any).peerSupportsRawExchangeHeads(
					left.node.identity.publicKey.hashcode(),
				),
			).to.equal(true);
		});

	it("groups already-materialized entry refs without async meta reads", async () => {
		const session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		try {
			const store = await session.peers[0].open(new EventStore<string, any>(), {
				args: {
					replicate: false,
					setup: {
						domain: createReplicationDomainHash("u32"),
						type: "u32" as const,
						syncronizer: SimpleSyncronizer,
						name: "u32-simple-raw",
					},
				},
			});
			const first = await store.add(uuid(), { meta: { next: [] } });
			const second = await store.add(uuid(), { meta: { next: [] } });
			const firstGetMetaSpy = sinon.spy(first.entry, "getMeta");
			const secondGetMetaSpy = sinon.spy(second.entry, "getMeta");
			try {
				const heads = [
					new EntryWithRefs({
						entry: first.entry,
						gidRefrences: [],
					}),
					new EntryWithRefs({
						entry: second.entry,
						gidRefrences: [],
					}),
				];
				const syncGrouped = tryGroupByGidSync(heads);
				expect(syncGrouped?.size).equal(2);
				const grouped = await groupByGid(heads);
				expect(grouped.size).equal(2);
				expect(firstGetMetaSpy.callCount).equal(0);
				expect(secondGetMetaSpy.callCount).equal(0);
			} finally {
				secondGetMetaSpy.restore();
				firstGetMetaSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("uses raw exchange heads for capable simple-sync peers", async () => {
		const session = await TestSession.disconnected(2, [
			{
				libp2p: {
					privateKey: keys.privateKeyFromRaw(
						new Uint8Array([
							204, 234, 187, 172, 226, 232, 70, 175, 62, 211, 147, 91,
							229, 157, 168, 15, 45, 242, 144, 98, 75, 58, 208, 9,
							223, 143, 251, 52, 252, 159, 64, 83, 52, 197, 24, 246,
							24, 234, 141, 183, 151, 82, 53, 142, 57, 25, 148, 150,
							26, 209, 223, 22, 212, 40, 201, 6, 191, 72, 148, 82, 66,
							138, 199, 185,
						]),
					),
				},
				indexer: (directory) => createRustIndexer(directory),
			},
			{
				libp2p: {
					privateKey: keys.privateKeyFromRaw(
						new Uint8Array([
							237, 55, 205, 86, 40, 44, 73, 169, 196, 118, 36, 69, 214,
							122, 28, 157, 208, 163, 15, 215, 104, 193, 151, 177, 62,
							231, 253, 120, 122, 222, 174, 242, 120, 50, 165, 97, 8,
							235, 97, 186, 148, 251, 100, 168, 49, 10, 119, 71, 246,
							246, 174, 163, 198, 54, 224, 6, 174, 212, 159, 187, 2,
							137, 47, 192,
						]),
					),
				},
				indexer: (directory) => createRustIndexer(directory),
			},
		]);

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const openArgs = {
				replicate: { factor: 1 },
				setup,
				nativeGraph: true,
				sync: {
					rawExchangeHeads: true,
					profile: (event: any) => profileEvents.push(event),
				},
			};
			const db1 = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const db2 = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});
			const putKnownSpy = sinon.spy(db2.log.log.blocks as any, "putKnown");
			const putKnownManySpy = sinon.spy(
				db2.log.log.blocks as any,
				"putKnownMany",
			);
			const putKnownManyColumnsSpy =
				"putKnownManyColumns" in db2.log.log.blocks &&
				typeof (db2.log.log.blocks as any).putKnownManyColumns === "function"
					? sinon.spy(db2.log.log.blocks as any, "putKnownManyColumns")
					: undefined;
			const lowerNativeGraph = db2.log.log.entryIndex.properties.nativeGraph!
				.graph as any;
			const planJoinBatchSpy = sinon.spy(lowerNativeGraph, "planJoinBatch");
			const planJoinSpy = sinon.spy(lowerNativeGraph, "planJoin");
			const lowerPutAppendBatchSpy = sinon.spy(
				db2.log.log.entryIndex,
				"putAppendBatch",
			);
			const lowerPutAppendFactsBatchSpy = sinon.spy(
				db2.log.log.entryIndex,
				"putAppendFactsBatch",
			);
			const coordinateIndex = db2.log.entryCoordinatesIndex as any;
			const coordinateBatchSpy = sinon.spy(
				coordinateIndex,
				"putSharedLogCoordinateFieldsAndDeleteHashesBatchNoReturn",
			);
			const coordinatePrepareSpy = sinon.spy(
				(db2.log as any)._coordinates,
				"createCoordinatePersistenceEntryFromNativePlan",
			);
			const coordinatePrepareFromLeaderPlanSpy = sinon.spy(
				(db2.log as any)._coordinates,
				"createCoordinatePersistenceEntryFromLeaderPlan",
			);
			const sharedOnChangeSpy = sinon.spy(db2.log as any, "onChange");
			const entryAddedHashSpy = sinon.spy(db2.log as any, "onEntryAddedHash");
			const entryAddedHashesSpy = sinon.spy(
				db2.log.syncronizer as any,
				"onEntryAddedHashes",
			);
			const markKnownSpy = sinon.spy(db2.log as any, "markEntriesKnownByPeer");
			const receivedEntriesSpy = sinon.spy(
				db2.log.syncronizer as any,
				"onReceivedEntries",
			);
			const receivedEntryHashesSpy = sinon.spy(
				db2.log.syncronizer as any,
				"onReceivedEntryHashes",
			);

			let exchangeHeads = 0;
			let rawExchangeHeads = 0;
			for (const db of [db1, db2]) {
				const send = db.log.rpc.send.bind(db.log.rpc);
				db.log.rpc.send = async (message, options) => {
					if (message instanceof RawExchangeHeadsMessage) {
						rawExchangeHeads += 1;
					} else if (message instanceof ExchangeHeadsMessage) {
						exchangeHeads += 1;
					}
					return send(message, options);
				};
			}

			const entryCount = 10;
			const hashes: string[] = [];
			for (let i = 0; i < entryCount; i++) {
				const { entry } = await db1.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}
			expect(db1.log.log.length).to.equal(entryCount);

			await waitForResolved(() =>
				session.peers[0].dial(session.peers[1].getMultiaddrs()),
			);
			await waitForRawCapability(db1, db2);
			await (
				db1.log.syncronizer as SimpleSyncronizer<any>
			).onMaybeMissingHashes({
				hashes,
				targets: [db2.node.identity.publicKey.hashcode()],
			});
			await waitForResolved(
				() => {
					expect(db2.log.log.length).to.equal(entryCount);
				},
				{ timeout: 30_000, delayInterval: 100 },
			);

			expect(rawExchangeHeads).to.be.greaterThan(0);
			expect(exchangeHeads).to.equal(0);
			expect(
				putKnownSpy.callCount +
					putKnownManySpy.callCount +
					(putKnownManyColumnsSpy?.callCount ?? 0),
			).to.be.greaterThan(0);
			expect(
				putKnownManySpy.callCount +
					(putKnownManyColumnsSpy?.callCount ?? 0),
			).to.be.greaterThan(0);
			expect(planJoinBatchSpy.callCount).to.be.greaterThan(0);
			expect(planJoinSpy.callCount).to.equal(0);
			const preparedLowerJoinCall = lowerPutAppendBatchSpy
				.getCalls()
				.find(
					(call) =>
						call.args[0]?.length === entryCount &&
						call.args[1]?.prepared?.shallowEntries?.length === entryCount,
				);
			const preparedLowerJoin = preparedLowerJoinCall?.args[1]?.prepared as
				| {
						nativeEntries?: unknown[];
				  }
				| undefined;
			if (preparedLowerJoin) {
				expect(preparedLowerJoin.nativeEntries).to.have.length(entryCount);
			} else {
				const preparedFactsJoinCall = lowerPutAppendFactsBatchSpy
					.getCalls()
					.find((call) => call.args[0]?.length === entryCount);
				expect(preparedFactsJoinCall).to.exist;
				expect(
					preparedFactsJoinCall!.args[0].every(
						(row: { shallowEntry?: unknown }) => !!row.shallowEntry,
					),
				).to.equal(true);
			}
			expect(coordinateBatchSpy.callCount).to.be.greaterThan(0);
			expect(
				coordinateBatchSpy.getCalls().some(
					(call) => call.args[0].length === entryCount,
				),
			).to.equal(true);
			expect(
				coordinatePrepareSpy.callCount +
					coordinatePrepareFromLeaderPlanSpy.callCount,
			).to.be.greaterThan(0);
			expect(
				[
					...coordinatePrepareSpy.returnValues,
					...coordinatePrepareFromLeaderPlanSpy.returnValues,
				].some(
					(prepared: any) =>
						prepared &&
						prepared !== false &&
						typeof prepared.fields?.hash === "string" &&
						typeof prepared.fields?.gid === "string",
				),
			).equal(true);
			expect(receivedEntriesSpy.callCount).to.equal(0);
			expect(receivedEntryHashesSpy.callCount).to.equal(1);
			expect(receivedEntryHashesSpy.firstCall.args[0].hashes).to.have.length(
				entryCount,
			);
			expect(markKnownSpy.callCount).to.equal(1);
			expect([...markKnownSpy.firstCall.args[0]]).to.have.length(entryCount);
			expect(sharedOnChangeSpy.callCount).to.equal(0);
			expect(entryAddedHashSpy.callCount).to.equal(0);
			expect(entryAddedHashesSpy.callCount).to.be.greaterThan(0);
			expect(
				entryAddedHashesSpy
					.getCalls()
					.reduce((total, call) => total + (call.args[0]?.length ?? 0), 0),
			).to.equal(entryCount);
			const profileNames = profileEvents.map((event) => event.name);
			expect(profileNames).to.include("sharedLog.rawReceive.materialize");
			expect(profileNames).to.include("sharedLog.receive.lowerLogJoin");
			const materializeProfile = profileEvents.find(
				(event) => event.name === "sharedLog.rawReceive.materialize",
			);
			expect(materializeProfile.entries).to.equal(entryCount);
			expect(materializeProfile.bytes).to.be.greaterThan(0);
			const metadataProfile = profileEvents.find(
				(event) => event.name === "sharedLog.canAppendBatch.metadata",
			);
			expect(metadataProfile.details.replicaCacheHits).to.equal(entryCount);
			const receivePlanProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.plan",
			);
			expect(receivePlanProfile.details.predecodedReplicaHits).to.equal(
				entryCount,
			);
			const lowerLogJoinProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.lowerLogJoin",
			);
			expect(lowerLogJoinProfile.details.hashOnlyEntryAdded).to.equal(true);
			entryAddedHashesSpy.restore();
			receivedEntryHashesSpy.restore();
			receivedEntriesSpy.restore();
			markKnownSpy.restore();
			entryAddedHashSpy.restore();
			sharedOnChangeSpy.restore();
			coordinatePrepareFromLeaderPlanSpy.restore();
			coordinatePrepareSpy.restore();
			coordinateBatchSpy.restore();
			lowerPutAppendBatchSpy.restore();
			planJoinSpy.restore();
			planJoinBatchSpy.restore();
			putKnownSpy.restore();
			putKnownManySpy.restore();
			putKnownManyColumnsSpy?.restore();
		} finally {
			await session.stop();
		}
	});

	it("uses prepared raw join for a single received raw head", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const openArgs = {
				replicate: false,
				setup,
				nativeGraph: true,
				sync: { rawExchangeHeads: true },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const db1 = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const db2 = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});
			const { entry } = await db1.add(uuid(), { meta: { next: [] } });

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				db1.log.log,
				[entry.hash],
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const lowerNativeGraph = db2.log.log.entryIndex.properties.nativeGraph!
				.graph as any;
			const putAppendChainSpy = sinon.spy(lowerNativeGraph, "putAppendChain");
			const putBatchSpy = sinon.spy(lowerNativeGraph, "putBatch");
			const lowerPutAppendBatchSpy = sinon.spy(
				db2.log.log.entryIndex,
				"putAppendBatch",
			);
			const lowerPutAppendFactsBatchSpy = sinon.spy(
				db2.log.log.entryIndex,
				"putAppendFactsBatch",
			);
			try {
				await db2.log.onMessage(message!, {
					from: db1.node.identity.publicKey,
				} as any);

				expect(db2.log.log.length).to.equal(1);
				expect(lowerPutAppendFactsBatchSpy.callCount).to.equal(1);
				expect(lowerPutAppendFactsBatchSpy.firstCall.args[0]).to.have.length(1);
				const [{ shallowEntry }] = lowerPutAppendFactsBatchSpy.firstCall.args[0];
				expect(shallowEntry?.payloadSize).to.equal(entry.payload.byteLength);
				expect(entry.toShallow(true).payloadSize).to.equal(
					shallowEntry?.payloadSize,
				);
				expect(putAppendChainSpy.callCount).to.equal(1);
				expect(putBatchSpy.callCount).to.equal(0);
				expect(lowerPutAppendBatchSpy.callCount).to.equal(0);
			} finally {
				lowerPutAppendFactsBatchSpy.restore();
				lowerPutAppendBatchSpy.restore();
				putBatchSpy.restore();
				putAppendChainSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("batch plans independent raw heads before joining when not replicating", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const openArgs = {
				replicate: false,
				setup,
				nativeGraph: true,
				sync: { rawExchangeHeads: true },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const db1 = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const db2 = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});
			const lowerHasManySpy = sinon.spy(db2.log.log, "hasMany");

			const entryCount = 6;
			const hashes: string[] = [];
			for (let i = 0; i < entryCount; i++) {
				const { entry } = await db1.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				db1.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);
			const sharedPlanEntryLeaderBatchSpy = sinon.spy(
				db2.log as any,
				"planEntryLeaderBatch",
			);
			const nativePlanner = (db2.log as any)._nativeRangePlanner;
			expect(nativePlanner).to.exist;
			const batchSpy = sinon.spy(nativePlanner, "planLeadersForGidsBatch");
			const singleSpy = sinon.spy(nativePlanner, "planLeadersForGid");
			const hasAnyHeadBatchSpy = sinon.spy(
				db2.log.log.entryIndex,
				"hasAnyHeadBatch",
			);
			const hasAnyHeadSpy = sinon.spy(db2.log.log.entryIndex, "hasAnyHead");
			try {
				await db2.log.onMessage(message!, {
					from: db1.node.identity.publicKey,
				} as any);

				expect(db2.log.log.length).to.equal(entryCount);
				expect(sharedPlanEntryLeaderBatchSpy.callCount).to.equal(1);
				expect(batchSpy.callCount).to.be.greaterThan(0);
				expect(batchSpy.firstCall.args[0]).to.have.length(entryCount);
				expect(singleSpy.callCount).to.equal(0);
				expect(hasAnyHeadBatchSpy.callCount).to.equal(0);
				expect(hasAnyHeadSpy.callCount).to.equal(0);
				expect(lowerHasManySpy.callCount).to.equal(1);
				expect(lowerHasManySpy.firstCall.args[0]).to.have.length(entryCount);
			} finally {
				lowerHasManySpy.restore();
				hasAnyHeadSpy.restore();
				hasAnyHeadBatchSpy.restore();
				singleSpy.restore();
				batchSpy.restore();
				sharedPlanEntryLeaderBatchSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("commits raw receive blocks and graph through native backbone", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const openArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: { rawExchangeHeads: true },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});

			const hashes: string[] = [];
			for (let i = 0; i < 3; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveBatch",
			);
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeCommitSpy = sinon.spy(
				backbone.graph,
				"commitBlocksAndGraphBatch",
			);
			const blockPutColumnsSpy = sinon.spy(
				target.log.log.blocks as any,
				"putKnownManyColumns",
			);
			const lowerNativeGraph = target.log.log.entryIndex.properties.nativeGraph!
				.graph as any;
			const graphPutBatchSpy = sinon.spy(lowerNativeGraph, "putBatch");
				const graphPutAppendChainSpy = sinon.spy(
					lowerNativeGraph,
					"putAppendChain",
				);
				const lowerPutAppendFactsBatchSpy = sinon.spy(
					target.log.log.entryIndex,
					"putAppendFactsBatch",
				);
				const lowerPutNativeCommittedAppendFactsBatchSpy = sinon.spy(
					target.log.log.entryIndex as any,
					"putNativeCommittedAppendFactsBatch",
				);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(hashes.length);
				expect(
					nativePreparedJoinCommitSpy.callCount +
						(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0) +
						(nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0),
				).to.equal(1);
				const preparedJoinCall =
					nativeVerifiedPreparedJoinCommitSpy?.firstCall ??
					nativeVerifiedAllPreparedJoinCommitSpy?.firstCall ??
					nativePreparedJoinCommitSpy.firstCall;
				expect(preparedJoinCall.args[0]).to.have.length(
					hashes.length,
				);
				expect(nativePreparedCommitSpy.callCount).to.equal(0);
				expect(nativeCommitSpy.callCount).to.equal(0);
				expect(blockPutColumnsSpy.callCount).to.equal(0);
				expect(graphPutBatchSpy.callCount).to.equal(0);
				expect(graphPutAppendChainSpy.callCount).to.equal(0);
				expect(lowerPutAppendFactsBatchSpy.callCount).to.equal(0);
				expect(
					lowerPutNativeCommittedAppendFactsBatchSpy.callCount,
				).to.equal(1);
				expect(
					lowerPutNativeCommittedAppendFactsBatchSpy.firstCall.args[0],
				).to.have.length(hashes.length);
				expect(
					lowerPutNativeCommittedAppendFactsBatchSpy.firstCall.args[0].every(
						(row: { unique: boolean }) => row.unique === true,
					),
				).to.equal(true);
			} finally {
				lowerPutNativeCommittedAppendFactsBatchSpy.restore();
				lowerPutAppendFactsBatchSpy.restore();
				graphPutAppendChainSpy.restore();
				graphPutBatchSpy.restore();
				blockPutColumnsSpy.restore();
				nativeCommitSpy.restore();
				nativeVerifiedAllPreparedJoinCommitSpy?.restore();
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
				nativePreparedCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	describe("native receive coordinate completion", () => {
		let session: TestSession;
		let source: EventStore<string, any>;
		let target: EventStore<string, any>;
		let parent: Entry<any>;
		let child: Entry<any>;
		let message: RawExchangeHeadsMessage;
		let shared: any;
		let coordinates: any;
		let completion: any;
		let nativeCommits: sinon.SinonSpy[];
		let lowerCommit: sinon.SinonSpy;
		let finish: sinon.SinonSpy;
		let genericPersist: sinon.SinonSpy;
		let confirmation: sinon.SinonSpy;
		const sandbox = sinon.createSandbox();

		beforeEach(async () => {
			session = await TestSession.disconnected(2, {
				indexer: (directory) => createRustIndexer(directory),
			});
			const args = {
				replicate: false as const,
				setup: {
					domain: createReplicationDomainHash("u32"),
					type: "u32" as const,
					syncronizer: SimpleSyncronizer,
					name: "native-coordinate-completion",
				},
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: { rawExchangeHeads: true },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			source = await session.peers[0].open(new EventStore<string, any>(), {
				args,
			});
			parent = (await source.add("parent", { meta: { next: [] } })).entry;
			child = (await source.add("child", { meta: { next: [parent] } })).entry;
			target = await session.peers[1].open(source.clone(), {
				args: {
					...args,
					replicate: { factor: 1 },
					nativeBackbone: {
						optional: false,
						coordinatePersistence: new NativeBackboneCoordinatePersistence(
							new NativeBackboneMemoryCoordinatePersistenceStore(),
						),
					},
				},
			});
			message = new RawExchangeHeadsMessage({
				heads: await Promise.all(
					[child, parent].map(async (entry) => {
						const bytes = await source.log.log.blocks.get(entry.hash);
						expect(bytes).to.be.instanceOf(Uint8Array);
						return new RawEntryWithRefs({
							hash: entry.hash,
							bytes: bytes!,
							gidRefrences: [],
						});
					}),
				),
			});
			shared = target.log as any;
			coordinates = shared._coordinates;
			expect(shared._nativeBackbone).to.exist;
			expect(coordinates.canUseBackboneOnlyCoordinatePersistence()).to.equal(
				true,
			);
			const prepare =
				coordinates.prepareReceiveCoordinateCompletion.bind(coordinates);
			completion = undefined;
			sandbox
				.stub(coordinates, "prepareReceiveCoordinateCompletion")
				.callsFake((items: any) => {
					completion = prepare(items);
					return completion;
				});
			nativeCommits = [
				"commitPreparedRawReceiveJoinBatch",
				"commitVerifiedPreparedRawReceiveJoinBatch",
				"commitVerifiedAllPreparedRawReceiveJoinBatch",
			]
				.filter(
					(name) => typeof shared._nativeBackbone.graph[name] === "function",
				)
				.map((name) => sandbox.spy(shared._nativeBackbone.graph, name));
			lowerCommit = sandbox.spy(
				shared.log.entryIndex,
				"putNativeCommittedAppendFactsBatch",
			);
			finish = sandbox.spy(
				coordinates,
				"finishBackboneOnlyReceiveCoordinateBatch",
			);
			genericPersist = sandbox.spy(coordinates, "persistCoordinatesBatch");
			confirmation = sandbox.spy(shared, "sendRepairConfirmation");
		});

		afterEach(async () => {
			sandbox.restore();
			await session?.stop();
		});

		const assertNativeCommittedHeads = async () => {
			expect(
				nativeCommits.reduce((sum, spy) => sum + spy.callCount, 0),
			).to.equal(1);
			expect(lowerCommit.callCount).to.equal(1);
			expect(
				lowerCommit.firstCall.args[0].map((row: { hash: string }) => row.hash),
			).to.have.members([parent.hash, child.hash]);
			expect(finish.callCount).to.equal(1);
			expect(
				finish.firstCall.args[0].rows.map((row: any) => row.item.entry.hash),
			).to.deep.equal([child.hash]);
			for (const entry of [parent, child]) {
				expect(await shared.log.has(entry.hash)).to.equal(true);
				expect(await shared.log.blocks.has(entry.hash)).to.equal(true);
			}
			expect(shared._nativeBackbone.getEntryCoordinateHashes()).to.deep.equal([
				child.hash,
			]);
			expect([...shared._residentEntryCoordinatesByHash.keys()]).to.deep.equal([
				child.hash,
			]);
			expect(
				await coordinates.getAuthoritativeCoordinateEntryForReceipt(
					parent.hash,
				),
			).to.equal(undefined);
			expect(
				(
					await coordinates.getAuthoritativeCoordinateEntryForReceipt(
						child.hash,
					)
				)?.hash,
			).to.equal(child.hash);
			expect(genericPersist.callCount).to.equal(0);
			expect(
				await target.log.entryCoordinatesIndex.iterate({}).all(),
			).to.have.length(0);
		};

		it("handles native coordinate rows and obsolete parents without generic repersistence", async () => {
			await target.log.onMessage(message, {
				from: source.node.identity.publicKey,
			} as any);
			await assertNativeCommittedHeads();
			expect([...completion.handledHashes]).to.have.members([
				child.hash,
				parent.hash,
			]);
		});

		it("fails closed after a post-commit coordinate flush failure without rolling back admitted metadata", async () => {
			const failure = new Error("injected receive coordinate flush failure");
			const expectRecoveryRequired = async (operation: () => unknown) => {
				const rejected = await Promise.resolve()
					.then(operation)
					.then(
						() => undefined,
						(error: unknown) => error,
					);
				expect(rejected).to.be.instanceOf(Error);
				expect((rejected as Error).message).to.include("recovery is required");
				expect((rejected as Error).cause).to.equal(failure);
			};
			const flush = sandbox
				.stub(coordinates, "flushNativeBackboneCoordinateJournalOnAppend")
				.callsFake(async () => {
					// Fail only after the genuine native callback and lower index commit.
					expect(lowerCommit.callCount).to.equal(1);
					expect(await shared.log.has(child.hash)).to.equal(true);
					throw failure;
				});
			await expectRecoveryRequired(() =>
				target.log.onMessage(message, {
					from: source.node.identity.publicKey,
				} as any),
			);
			expect(flush.callCount).to.equal(1);
			await assertNativeCommittedHeads();
			expect(shared._replicationRangeMutationFailure).to.equal(failure);
			await expectRecoveryRequired(() =>
				shared.captureReplicationOwnershipLifecycle(),
			);
			await expectRecoveryRequired(() =>
				target.add("after-coordinate-failure", { target: "none" }),
			);
			expect(confirmation.callCount).to.equal(0);
		});
	});

	it("reports committed hashes from the generic native raw receive fallback", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const openArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: { rawExchangeHeads: true },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});

			const hashes: string[] = [];
			const entries: any[] = [];
			for (let i = 0; i < 3; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
				entries.push(entry);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const committedHashBatches: string[][] = [];
			const nativePreparedJoinCommitStub = sinon
				.stub(backbone.graph, "commitPreparedRawReceiveJoinBatch")
				.returns(undefined as any);
			const nativeVerifiedPreparedJoinCommitStub =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon
							.stub(
								backbone.graph,
								"commitVerifiedPreparedRawReceiveJoinBatch",
							)
							.returns(undefined as any)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitStub =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon
							.stub(
								backbone.graph,
								"commitVerifiedAllPreparedRawReceiveJoinBatch",
							)
							.returns(undefined as any)
					: undefined;
			const nativePreparedCommitStub = sinon
				.stub(backbone.graph, "commitPreparedRawReceiveBatch")
				.returns(false);
			const nativeCommitSpy = sinon.spy(
				backbone.graph,
				"commitBlocksAndGraphBatch",
			);
			const nativeCombinedCommitSpy = sinon.spy(
				backbone.graph,
				"commitBlocksGraphAndCoordinatesBatch",
			);
			try {
				const preparedCommit =
					sharedLog._coordinates.createNativeBackbonePreparedJoinCommit(
						undefined,
						undefined,
						undefined,
						false,
						undefined,
						(committedHashes: string[]) => {
							committedHashBatches.push([...committedHashes]);
						},
					);
				expect(preparedCommit).to.be.a("function");
				const rawHeads = (message as RawExchangeHeadsMessage).heads;
				const preparedEntries = rawHeads.map((head, index) => {
					const entry = entries[index]!;
					return {
						hash: head.hash,
						bytes: head.bytes,
						byteLength: head.bytes.byteLength,
						meta: entry.meta,
						nativeEntry: {
							hash: head.hash,
							gid: entry.meta.gid,
							next: entry.meta.next,
							type: entry.meta.type,
							clock: entry.meta.clock,
							payloadSize: entry.payloadSize ?? entry.size,
							data: entry.meta.data,
						},
					};
				});
				const committed = preparedCommit!({
					entries: preparedEntries,
					hashes,
					headFlags: hashes.map(() => true),
					headFlagsBytes: new Uint8Array(hashes.map(() => 1)),
					trustedMissing: true,
					validatePlan: true,
				});

				expect(committed).to.equal(true);
				expect(
					nativePreparedJoinCommitStub.callCount +
						(nativeVerifiedPreparedJoinCommitStub?.callCount ?? 0) +
						(nativeVerifiedAllPreparedJoinCommitStub?.callCount ?? 0),
				).to.be.greaterThan(0);
				expect(nativePreparedCommitStub.callCount).to.equal(1);
				expect(
					nativeCommitSpy.callCount + nativeCombinedCommitSpy.callCount,
				).to.equal(1);
				expect(committedHashBatches).to.deep.equal([hashes]);
			} finally {
				nativeCombinedCommitSpy.restore();
				nativeCommitSpy.restore();
				nativePreparedCommitStub.restore();
				nativeVerifiedAllPreparedJoinCommitStub?.restore();
				nativeVerifiedPreparedJoinCommitStub?.restore();
				nativePreparedJoinCommitStub.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("can preverify raw receive signatures during native prepare", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const openArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: {
					rawExchangeHeads: true,
					rawExchangeHeadsVerifySignaturesDuringPrepare: true,
					profile: (event: any) => profileEvents.push(event),
				},
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});

			const hashes: string[] = [];
			for (let i = 0; i < 2; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(hashes.length);
				expect(nativePreparedJoinCommitSpy.callCount).to.equal(1);
				expect(nativePreparedJoinCommitSpy.firstCall.args[0]).to.have.length(
					hashes.length,
				);
				expect(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0).to.equal(0);
				const metadataProfile = profileEvents.find(
					(event) => event.name === "sharedLog.canAppendBatch.metadata",
				);
				expect(metadataProfile.count).to.equal(0);
				expect(
					profileEvents.some(
						(event) =>
							event.name === "sharedLog.receive.nativeVerifiedCommit",
					),
				).to.equal(false);
				expect(
					profileEvents.some(
						(event) =>
							event.name === "sharedLog.rawReceive.nativePrepare.prepare",
					),
				).to.equal(true);
				const joinPlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.joinPlan",
				);
				expect(
					joinPlanProfile.details.nativeSynchronousJoinPlan,
				).to.equal(true);
				expect(
					joinPlanProfile.details.nativeAllKeptJoinPlan,
				).to.equal(true);
			} finally {
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	describe("immediate native admission proof", () => {
		const sandbox = sinon.createSandbox();
		let session: TestSession;
		let target: EventStore<string, any>;
		let log: any;
		let backbone: any;
		const args = {
			domain: createReplicationDomainHash("u32"),
			replicas: { min: 1 },
			nativeGraph: true,
			nativeRangePlanner: false as const,
			nativeBackbone: { optional: false },
			strictFullReplicaFallback: false,
			sync: { rawExchangeHeads: true },
			timeUntilRoleMaturity: 0,
		};

		beforeEach(async () => {
			session = await TestSession.disconnected(2, {
				indexer: (directory) => createRustIndexer(directory),
			});
			target = await session.peers[0].open(new EventStore<string, any>(), {
				args: { ...args, replicate: { factor: 1 } },
			});
			log = target.log;
			backbone = log._nativeBackbone;
		});

		afterEach(async () => {
			sandbox.restore();
			await session?.stop();
		});

		for (const wire of ["plain", "raw"] as const) {
			it(`preserves exact ${wire} coordinates and boundaries without subscriber discovery`, async () => {
				const source = await session.peers[1].open(target.clone(), {
					args: { ...args, replicate: false, keep: () => true },
				});
				// The larger group comes first. The proof must cover the
				// smallest count, but only the larger group is under-replicated.
				const entries = [];
				for (const replicas of [3, 1]) {
					const { entry } = await source.add(uuid(), {
						meta: { next: [] },
						replicas,
						target: "none",
					});
					entries.push(entry);
				}
				const message =
					wire === "raw"
						? new RawExchangeHeadsMessage({
								heads: await Promise.all(
									entries.map(
										async ({ hash }) =>
											new RawEntryWithRefs({
												hash,
												bytes: (await source.log.log.blocks.get(hash))!,
												gidRefrences: [],
											}),
									),
								),
							})
						: new ExchangeHeadsMessage({
								heads: entries.map(
									(entry) =>
										new EntryWithRefs({
											entry,
											gidRefrences: [],
										}),
								),
							});
				const proof = sandbox.spy(backbone, "getRoutingFullReplicaLeaders");
				const batch = sandbox.spy(
					backbone,
					wire === "raw"
						? "planPreparedRawReceiveGroupAssignments"
						: "planLeadersForGidsBatch",
				);
				const discovery = sandbox.spy(log, "_getTopicSubscribers");
				await target.log.onMessage(message, {
					from: source.node.identity.publicKey,
				} as any);
				expect(proof.calledOnce).to.equal(true);
				const [minimum, options] = proof.firstCall.args;
				expect(minimum).to.equal(1);
				expect(options).to.include({
					roleAge: 0,
					peerFilter: undefined,
					expandPeerFilter: false,
					includeStrictFullReplica: false,
				});
				expect(batch.firstCall.args[wire === "raw" ? 2 : 1]).to.equal(options);
				expect(discovery.notCalled).to.equal(true);
				for (const [i, entry] of entries.entries()) {
					const row =
						await log._coordinates.getAuthoritativeCoordinateEntryForReceipt(
							entry.hash,
						);
					expect(row.coordinates).to.deep.equal(
						backbone.getGidCoordinates(entry.meta.gid, i === 0 ? 3 : 1),
					);
					expect(row.assignedToRangeBoundary).to.equal(i === 0);
				}
			});
		}

		it("uses a complete native proof for persisted append planning, not settlement", async () => {
			log._logProperties.canGroupIndependentRoots = async () => true;
			const proof = sandbox.spy(backbone, "getRoutingFullReplicaLeaders");
			const plan = sandbox.spy(backbone, "planAppendForGid");
			const candidates = sandbox.spy(backbone, "fullReplicaCandidatesFor");
			const context = sandbox.spy(log, "createLeaderSelectionContext");
			const settle = sandbox.stub(log, "settlePersistedDelivery").resolves();
			const write = () =>
				target.add(uuid(), {
					meta: { next: [] },
					replicas: 3,
					target: "replicators",
					delivery: { reliability: "persisted", minAcks: 1 },
				});
			const { entry } = await write();
			expect(settle.calledOnce).to.equal(true);
			expect(plan.calledOnce).to.equal(true);
			expect(proof.firstCall.args[0]).to.equal(3);
			expect(plan.firstCall.args[1]).to.equal(proof.firstCall.args[1]);
			expect(context.notCalled).to.equal(true);
			expect(plan.firstCall.args[0].fullReplicaCandidates).to.deep.equal(
				new Set(candidates.firstCall.returnValue),
			);
			const row =
				await log._coordinates.getAuthoritativeCoordinateEntryForReceipt(
					entry.hash,
				);
			expect(row.coordinates).to.deep.equal(
				backbone.getGidCoordinates(entry.meta.gid, 3),
			);
			expect(row.assignedToRangeBoundary).to.equal(true);

			// A non-zero maturity policy or an incomplete proof must use
			// normal discovery, even immediately after the successful proof.
			log.timeUntilRoleMaturity = 5000;
			await write();
			expect(context.calledOnce).to.equal(true);
			log.timeUntilRoleMaturity = 0;
			log._logProperties.canGroupIndependentRoots = undefined;
			await write();
			expect(context.calledTwice).to.equal(true);
			log._logProperties.canGroupIndependentRoots = async () => true;
			proof.restore();
			sandbox.stub(backbone, "getRoutingFullReplicaLeaders").returns(undefined);
			await write();
			expect(context.calledThrice).to.equal(true);
			expect(settle.callCount).to.equal(4);
		});

		it("plans a single linked append without treating it as an independent root", async () => {
			const { entry: parent } = await target.add(uuid(), {
				meta: { next: [] },
				target: "none",
			});
			log._logProperties.canGroupIndependentRoots = async () => true;
			const proof = sandbox.spy(backbone, "getRoutingFullReplicaLeaders");
			const plan = sandbox.spy(backbone, "planAppendForGid");
			const context = sandbox.spy(log, "createLeaderSelectionContext");
			const settle = sandbox.stub(log, "settlePersistedDelivery").resolves();
			const { entry: child } = await target.add(uuid(), {
				meta: { next: [parent] },
				replicas: 3,
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1 },
			});
			expect(context.notCalled).to.equal(true);
			expect(plan.calledOnce).to.equal(true);
			expect(plan.firstCall.args[1]).to.equal(proof.firstCall.args[1]);
			expect(plan.firstCall.args[0].nextHashes).to.deep.equal([parent.hash]);
			expect(settle.calledOnce).to.equal(true);
			const [record] = settle.firstCall.args[0];
			expect(record.canonicalHash).to.equal(child.hash);
			expect(record.rootTransferBytes).to.equal(undefined);
			const row =
				await log._coordinates.getAuthoritativeCoordinateEntryForReceipt(
					child.hash,
				);
			expect(row.coordinates).to.deep.equal(
				backbone.getGidCoordinates(child.meta.gid, 3),
			);
			expect(row.assignedToRangeBoundary).to.equal(true);
			expect(
				await log._coordinates.getAuthoritativeCoordinateEntryForReceipt(
					parent.hash,
				),
			).to.equal(undefined);
			expect(await log.log.has(parent.hash)).to.equal(true);
		});

		it("keeps ordinary planning for merges and unproven or deadline-bound children", async () => {
			const root = async () =>
				(await target.add(uuid(), { meta: { next: [] }, target: "none" }))
					.entry;
			const a = await root();
			const b = await root();
			log._logProperties.canGroupIndependentRoots = async () => true;
			const context = sandbox.spy(log, "createLeaderSelectionContext");
			const settle = sandbox.stub(log, "settlePersistedDelivery").resolves();
			const write = async (
				next: (typeof a)[],
				options?: { timeout?: number; signal?: AbortSignal },
			) => {
				context.resetHistory();
				const { entry } = await target.add(uuid(), {
					meta: { next },
					replicas: 3,
					target: "replicators",
					delivery: { reliability: "persisted", minAcks: 1, ...options },
				});
				expect(context.calledOnce).to.equal(true);
				return entry;
			};
			const merged = await write([a, b]);
			const timed = await write([merged], { timeout: 5000 });
			const cancellable = await write([timed], {
				signal: new AbortController().signal,
			});
			log.timeUntilRoleMaturity = 5000;
			const mature = await write([cancellable]);
			log.timeUntilRoleMaturity = 0;
			sandbox.stub(backbone, "getRoutingFullReplicaLeaders").returns(undefined);
			await write([mature]);
			expect(settle.callCount).to.equal(5);
		});

		it("uses plain singleton planning only with a current session on every owner", async () => {
			const peer = session.peers[1].identity.publicKey.hashcode();
			const self = session.peers[0].identity.publicKey.hashcode();
			const range = {
				id: "plain-owner",
				hash: peer,
				timestamp: 0,
				start1: 0,
				end1: 10,
				start2: 0,
				end2: 10,
				width: 10,
				mode: 0,
			};
			const known = log.uniqueReplicators;
			const controller = log.captureReplicationOwnershipLifecycle();
			const attempt = (allowPlain = true) =>
				log.tryImmediateNativeLeaderOptions(
					2,
					log._instanceLifecycle._receiveOwnershipRevision,
					controller,
					true,
					allowPlain,
				);
			try {
				backbone.putRange(range);
				log.uniqueReplicators = new Set([self, peer]);
				log._logProperties.sync = { rawExchangeHeads: false };
				log._logProperties.canGroupIndependentRoots = async () => true;
				const prior =
					SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS |
					SYNC_CAPABILITY_PIPELINED_PERSISTED_RECEIPTS |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM |
					SYNC_CAPABILITY_PLAIN_ROOT_PAIRS;
				log._peerSyncCapabilitySessions.set(peer, 1n);
				log._peerSyncCapabilityTimestamps.set(peer, 1n);
				sandbox.stub(log._peerSessions, "current").withArgs(peer).returns({
					phase: "open",
					isActive: () => true,
				});
				sandbox.stub(log._v2Receive, "isCurrentActive").returns(true);
				log._peerSyncCapabilities.set(peer, prior);
				expect(attempt()).to.equal(undefined);
				log._peerSyncCapabilities.set(
					peer,
					prior | SYNC_CAPABILITY_PLAIN_SINGLETONS,
				);
				expect(attempt()).to.exist;
				// Raw writers still need a small signed block for a plain-only owner.
				log._logProperties.sync = { rawExchangeHeads: true };
				expect(attempt(false)).to.equal(undefined);
				expect(attempt()).to.exist;
				log._peerSyncCapabilityTimestamps.delete(peer);
				expect(attempt()).to.equal(undefined);
			} finally {
				log.uniqueReplicators = known;
				backbone.deleteRange(range.id);
			}
		});

		it("declines incomplete, unknown or strict-only owners and invalidates on ownership changes", () => {
			const controller = log.captureReplicationOwnershipLifecycle();
			const lifecycle = log._instanceLifecycle;
			const revision = lifecycle._receiveOwnershipRevision;
			const attempt = (min = 2) =>
				log.tryImmediateNativeLeaderOptions(min, revision, controller);
			expect(attempt()).to.exist;
			for (const count of [0, -1, 1.5, 0x1_0000_0000, NaN]) {
				expect(attempt(count)).to.equal(undefined);
			}
			expect(
				log.tryImmediateNativeLeaderOptions(2, revision + 1, controller),
			).to.equal(undefined);
			lifecycle._receiveOwnershipMutationAdmissions++;
			try {
				expect(attempt()).to.equal(undefined);
			} finally {
				lifecycle._receiveOwnershipMutationAdmissions--;
			}
			const self = target.node.identity.publicKey.hashcode();
			const peer = session.peers[1].identity.publicKey.hashcode();
			const range = {
				id: "second-owner",
				hash: peer,
				timestamp: 0,
				start1: 0,
				end1: 10,
				start2: 0,
				end2: 10,
				width: 10,
			};
			const known = log.uniqueReplicators;
			try {
				backbone.putRange({ ...range, mode: 0 });
				expect(attempt()).to.equal(undefined);
				log.uniqueReplicators = new Set([peer]);
				expect(attempt()).to.equal(undefined);
				log.uniqueReplicators.add(self);
				expect(attempt()).to.exist;
				expect(attempt(1)).to.equal(undefined);
				backbone.putRange({ ...range, mode: 0, timestamp: Date.now() + 60_000 });
				expect(attempt()).to.equal(undefined);
				backbone.putRange({ ...range, mode: 1 });
				expect(attempt()).to.equal(undefined);
			} finally {
				log.uniqueReplicators = known;
				backbone.deleteRange(range.id);
			}
		});
	});

	it("auto-defers replicating raw receive signature verification to native commit", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const source = await session.peers[0].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: { rawExchangeHeads: true },
					keep: () => true,
					timeUntilRoleMaturity: 0,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					replicate: { factor: 1 },
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: {
						rawExchangeHeads: true,
						profile: (event: any) => profileEvents.push(event),
					},
					timeUntilRoleMaturity: 0,
				},
			});

			const hashes = [
				(await source.add("first", { meta: { next: [] } })).entry.hash,
				(await source.add("second", { meta: { next: [] } })).entry.hash,
			];
			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeGroupAssignmentSpy = sinon.spy(
				backbone,
				"planPreparedRawReceiveGroupAssignments",
			);
			const nativeGroupLeaderSpy = sinon.spy(
				backbone,
				"planPreparedRawReceiveGroupLeaders",
			);
			const retry = sinon.spy(sharedLog._checkedPrune, "setRetry");
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				// Assignment-only plans omit the leader map. The sole replica must
				// be able to prove presence immediately, without a prune retry.
				expect(target.log.log.length).to.equal(hashes.length);
				expect(retry.notCalled).to.equal(true);
				for (const hash of hashes) {
					expect(sharedLog._checkedPrune.hasActiveWork(hash)).to.equal(false);
					expect(await target.log.log.blocks.has(hash)).to.equal(true);
					expect(await target.log.log.entryIndex.getShallow(hash)).to.exist;
					expect(
						await sharedLog._coordinates.getAuthoritativeCoordinateEntryForReceipt(
							hash,
						),
					).to.have.property("hash", hash);
				}
				expect(nativeGroupAssignmentSpy.callCount).to.be.greaterThan(0);
				expect(nativeGroupLeaderSpy.callCount).to.equal(0);
				expect(nativePreparedJoinCommitSpy.callCount).to.equal(0);
				expect(
					nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0,
				).to.equal(1);
				expect(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0).to.equal(
					0,
				);
				const prepareProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.prepareFacts",
				);
				expect(prepareProfile.details.verifySignatures).to.equal(false);
				expect(
					profileEvents.some(
						(event) =>
							event.name === "sharedLog.receive.nativeVerifiedCommit",
					),
				).to.equal(true);
				const joinPlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.joinPlan",
				);
				expect(
					joinPlanProfile.details.nativeSynchronousJoinPlan,
				).to.equal(true);
				const receivePlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.plan",
				);
				expect(
					receivePlanProfile.details.nativeRawGroupAssignmentPlans,
				).to.equal(true);
				expect(
					receivePlanProfile.details.nativeRawGroupLeaderPlans,
				).to.equal(false);
				const committedProfile = profileEvents.find(
					(event) => event.name === "log.joinPreparedFacts.committed",
				);
				expect(
					committedProfile.details.nativePreparedCommitted,
				).to.equal(true);
			} finally {
				retry.restore();
				nativeGroupLeaderSpy.restore();
				nativeGroupAssignmentSpy.restore();
				nativeVerifiedAllPreparedJoinCommitSpy?.restore();
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("keeps async raw receive keep predicates on the fallback join planner", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const openArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: {
					rawExchangeHeads: true,
					rawExchangeHeadsVerifySignaturesDuringPrepare: true,
					profile: (event: any) => profileEvents.push(event),
				},
				keep: async () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});

			const { entry } = await source.add(uuid(), { meta: { next: [] } });
			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				[entry.hash],
			)) {
				message = generated;
				break;
			}

			await target.log.onMessage(message!, {
				from: source.node.identity.publicKey,
			} as any);

			expect(target.log.log.length).to.equal(1);
			const joinPlanProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.joinPlan",
			);
			expect(
				joinPlanProfile.details.nativeSynchronousJoinPlan,
			).to.equal(false);
			expect(joinPlanProfile.details.nativeAllKeptJoinPlan).to.equal(false);
		} finally {
			await session.stop();
		}
	});

	it("respects disabled raw receive signature preverification for replicating logs", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const source = await session.peers[0].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: { rawExchangeHeads: true },
					keep: () => true,
					timeUntilRoleMaturity: 0,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					replicate: { factor: 1 },
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: {
						rawExchangeHeads: true,
						rawExchangeHeadsVerifySignaturesDuringPrepare: false,
						profile: (event: any) => profileEvents.push(event),
					},
					timeUntilRoleMaturity: 0,
				},
			});

			const { entry } = await source.add(uuid(), { meta: { next: [] } });
			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				[entry.hash],
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(1);
				expect(nativePreparedJoinCommitSpy.callCount).to.equal(0);
				expect(
					nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0,
				).to.equal(1);
				expect(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0).to.equal(
					0,
				);
				const prepareProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.prepareFacts",
				);
				expect(prepareProfile.details.verifySignatures).to.equal(false);
				expect(
					profileEvents.some(
						(event) =>
							event.name === "sharedLog.receive.nativeVerifiedCommit",
					),
				).to.equal(true);
			} finally {
				nativeVerifiedAllPreparedJoinCommitSpy?.restore();
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("persists receive coordinate items through native backbone WAL without generic coordinate index writes", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const coordinateStore = new NativeBackboneMemoryCoordinatePersistenceStore();
			const coordinatePersistence = new NativeBackboneCoordinatePersistence(
				coordinateStore,
			);
			const sourceOpenArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const targetOpenArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: {
					optional: false,
					coordinatePersistence,
				},
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: sourceOpenArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: targetOpenArgs,
			});

			const hashes: string[] = [];
			const entries: any[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
				entries.push(entry);
			}

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const coordinateIndex = sharedLog.entryCoordinatesIndex as any;
			expect(sharedLog._nativeBackboneCoordinatePersistence).to.exist;
			expect(sharedLog._residentEntryCoordinatesByHash).to.be.instanceOf(Map);
			expect(
				sharedLog._coordinates.canUseBackboneOnlyCoordinatePersistence(),
			).to.equal(true);
			const backboneCommitSpy = sinon.spy(
				backbone,
				"commitEntryCoordinatesColumnsBatch",
			);
			const backboneOnlyPersistSpy = sinon.spy(
				(sharedLog as any)._coordinates,
				"persistBackboneOnlyReceiveCoordinateBatch",
			);
			const flushOnAppendSpy = sinon.spy(
				sharedLog._nativeBackboneCoordinatePersistence,
				"flushJournalOnAppend",
			);
			const coordinateIndexBatchPutSpy =
				coordinateIndex.putSharedLogCoordinateFieldsAndDeleteHashesBatchNoReturn
					? sinon.spy(
							coordinateIndex,
							"putSharedLogCoordinateFieldsAndDeleteHashesBatchNoReturn",
						)
					: undefined;
			const coordinateIndexPutSpy =
				coordinateIndex.putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn
					? sinon.spy(
							coordinateIndex,
							"putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn",
						)
					: undefined;
			try {
				const persistItems: any[] = [];
				for (const entry of entries) {
					const replicas = 1;
					const plan = await sharedLog.planEntryLeaders(entry, replicas, {
						roleAge: 0,
						persist: false,
					});
					const prepared =
						sharedLog._coordinates.createCoordinatePersistenceEntryFromLeaderPlan({
							entry,
							plan,
							replicas,
						});
					expect(prepared).to.not.equal(false);
					persistItems.push({
						coordinates: plan.coordinates,
						entry,
						leaders: plan.leaders,
						replicas,
						assignedToRangeBoundary: plan.assignedToRangeBoundary,
						prepared,
					});
				}
				const persisted =
					await sharedLog._coordinates.persistBackboneOnlyReceiveCoordinateBatch(
						persistItems,
					);

				expect(backboneOnlyPersistSpy.callCount).to.equal(1);
				expect(persisted?.size).to.equal(hashes.length);
				expect(backboneCommitSpy.callCount).to.equal(1);
				expect(backboneCommitSpy.firstCall.args[0].hashes).to.have.length(
					hashes.length,
				);
				expect(coordinateIndexBatchPutSpy?.callCount ?? 0).to.equal(0);
				expect(coordinateIndexPutSpy?.callCount ?? 0).to.equal(0);
				expect(flushOnAppendSpy.callCount).to.equal(1);
				expect(backbone.getEntryCoordinateHashes()).to.have.length(
					hashes.length,
				);
				expect(
					coordinateStore.files.get("coordinates.wal")?.byteLength,
				).to.be.greaterThan(backbone.coordinateJournalHeader().byteLength);
			} finally {
				coordinateIndexPutSpy?.restore();
				coordinateIndexBatchPutSpy?.restore();
				flushOnAppendSpy.restore();
				backboneOnlyPersistSpy.restore();
				backboneCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("commits raw receive blocks graph and coordinates through one native backbone transaction", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const coordinateStore = new NativeBackboneMemoryCoordinatePersistenceStore();
			const coordinatePersistence = new NativeBackboneCoordinatePersistence(
				coordinateStore,
			);
			const sourceOpenArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: { rawExchangeHeads: true },
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const targetOpenArgs: any = {
				...sourceOpenArgs,
				nativeBackbone: {
					optional: false,
					coordinatePersistence,
				},
			};
			const source = await session.peers[0].open(store.clone(), {
				args: sourceOpenArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: targetOpenArgs,
			});

			const hashes: string[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveBatch",
			);
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const combinedCommitSpy = sinon.spy(
				backbone.graph,
				"commitBlocksGraphAndCoordinatesBatch",
			);
			const blockGraphCommitSpy = sinon.spy(
				backbone.graph,
				"commitBlocksAndGraphBatch",
			);
			const coordinateCommitSpy = sinon.spy(
				backbone,
				"commitEntryCoordinatesColumnsBatch",
			);
			const backboneOnlyPersistSpy = sinon.spy(
				(sharedLog as any)._coordinates,
				"persistBackboneOnlyReceiveCoordinateBatch",
			);
			const finishSpy = sinon.spy(
				(sharedLog as any)._coordinates,
				"finishBackboneOnlyReceiveCoordinateBatch",
			);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(hashes.length);
				expect(
					nativePreparedJoinCommitSpy.callCount +
						(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0) +
						(nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0),
				).to.equal(1);
				const preparedJoinCall =
					nativeVerifiedPreparedJoinCommitSpy?.firstCall ??
					nativeVerifiedAllPreparedJoinCommitSpy?.firstCall ??
					nativePreparedJoinCommitSpy.firstCall;
				expect(preparedJoinCall.args[0]).to.have.length(
					hashes.length,
				);
				const coordinateColumns = preparedJoinCall.args.find(
					(arg: any) =>
						arg &&
						Array.isArray(arg.hashes) &&
						Array.isArray(arg.gids) &&
						(Array.isArray(arg.coordinateBatches) ||
							arg.coordinateValues instanceof BigUint64Array),
				);
				expect(coordinateColumns.hashes).to.have.length(hashes.length);
				expect(nativePreparedCommitSpy.callCount).to.equal(0);
				expect(combinedCommitSpy.callCount).to.equal(0);
				expect(blockGraphCommitSpy.callCount).to.equal(0);
				expect(coordinateCommitSpy.callCount).to.equal(0);
				expect(backboneOnlyPersistSpy.callCount).to.equal(0);
				expect(finishSpy.callCount).to.equal(1);
				expect(backbone.getEntryCoordinateHashes()).to.have.length(
					hashes.length,
				);
				expect(
					coordinateStore.files.get("coordinates.wal")?.byteLength,
				).to.be.greaterThan(backbone.coordinateJournalHeader().byteLength);
			} finally {
				finishSpy.restore();
				backboneOnlyPersistSpy.restore();
				coordinateCommitSpy.restore();
				blockGraphCommitSpy.restore();
				combinedCommitSpy.restore();
				nativeVerifiedAllPreparedJoinCommitSpy?.restore();
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
				nativePreparedCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("covers native raw receive runtime matrix without generic commit fallback", async function () {
		this.timeout(90_000);

		const rows: Array<{
			name: string;
			nativeBackbone: boolean;
			coordinateWal: boolean;
		}> = [
			{
				name: "native graph",
				nativeBackbone: false,
				coordinateWal: false,
			},
			{
				name: "native backbone",
				nativeBackbone: true,
				coordinateWal: false,
			},
			{
				name: "native backbone coordinate WAL",
				nativeBackbone: true,
				coordinateWal: true,
			},
		];

		for (const row of rows) {
			const session = await TestSession.disconnected(2, {
				indexer: (directory) => createRustIndexer(directory),
			});
			try {
				const setup = {
					domain: createReplicationDomainHash("u32"),
					type: "u32" as const,
					syncronizer: SimpleSyncronizer,
					name: `u32-simple-raw-${row.name}`,
				};
				const store = new EventStore<string, any>();
				const profileEvents: any[] = [];
				const coordinateStore = row.coordinateWal
					? new NativeBackboneMemoryCoordinatePersistenceStore()
					: undefined;
				const coordinatePersistence = coordinateStore
					? new NativeBackboneCoordinatePersistence(coordinateStore)
					: undefined;
				const baseArgs: any = {
					replicate: false,
					setup,
					nativeGraph: true,
					sync: {
						rawExchangeHeads: true,
						profile: (event: any) => profileEvents.push(event),
					},
					keep: () => true,
					timeUntilRoleMaturity: 0,
				};
				const source = await session.peers[0].open(store.clone(), {
					args: {
						...baseArgs,
						...(row.nativeBackbone
							? { nativeBackbone: { optional: false } }
							: {}),
					},
				});
				const target = await session.peers[1].open(store.clone(), {
					args: {
						...baseArgs,
						...(row.nativeBackbone
							? {
									nativeBackbone: {
										optional: false,
										...(coordinatePersistence
											? { coordinatePersistence }
											: {}),
									},
								}
							: {}),
					},
				});

				const hashes: string[] = [];
				for (let i = 0; i < 2; i++) {
					const { entry } = await source.add(uuid(), { meta: { next: [] } });
					hashes.push(entry.hash);
				}

				let message:
					| RawExchangeHeadsMessage
					| ExchangeHeadsMessage<any>
					| undefined;
				for await (const generated of createRawExchangeHeadsMessages(
					source.log.log,
					hashes,
				)) {
					message = generated;
					break;
				}
				expect(message, row.name).to.be.instanceOf(RawExchangeHeadsMessage);

				const sharedLog = target.log as any;
				const backbone = sharedLog._nativeBackbone;
				expect(!!backbone, row.name).to.equal(row.nativeBackbone);
				const blockPutKnownSpy = sinon.spy(
					target.log.log.blocks as any,
					"putKnown",
				);
				const blockPutKnownManySpy = sinon.spy(
					target.log.log.blocks as any,
					"putKnownMany",
				);
				const blockPutKnownManyColumnsSpy =
					"putKnownManyColumns" in target.log.log.blocks &&
					typeof (target.log.log.blocks as any).putKnownManyColumns ===
						"function"
						? sinon.spy(target.log.log.blocks as any, "putKnownManyColumns")
						: undefined;
				const lowerPutAppendBatchSpy = sinon.spy(
					target.log.log.entryIndex,
					"putAppendBatch",
				);
					const lowerPutAppendFactsBatchSpy = sinon.spy(
						target.log.log.entryIndex,
						"putAppendFactsBatch",
					);
					const lowerPutNativeCommittedAppendFactsBatchSpy = sinon.spy(
						target.log.log.entryIndex as any,
						"putNativeCommittedAppendFactsBatch",
					);
				const finishBackboneOnlyCoordinateSpy = sinon.spy(
					(sharedLog as any)._coordinates,
					"finishBackboneOnlyReceiveCoordinateBatch",
				);
				const coordinateIndex = sharedLog.entryCoordinatesIndex as any;
				const coordinateIndexBatchPutSpy =
					coordinateIndex.putSharedLogCoordinateFieldsAndDeleteHashesBatchNoReturn
						? sinon.spy(
								coordinateIndex,
								"putSharedLogCoordinateFieldsAndDeleteHashesBatchNoReturn",
							)
						: undefined;
				const coordinateIndexPutSpy =
					coordinateIndex.putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn
						? sinon.spy(
								coordinateIndex,
								"putSharedLogCoordinateFieldsEncodedAndDeleteHashesNoReturn",
							)
						: undefined;
				const nativePreparedJoinCommitSpy = backbone
					? sinon.spy(backbone.graph, "commitPreparedRawReceiveJoinBatch")
					: undefined;
				const nativeVerifiedPreparedJoinCommitSpy =
					backbone?.graph.commitVerifiedPreparedRawReceiveJoinBatch
						? sinon.spy(
								backbone.graph,
								"commitVerifiedPreparedRawReceiveJoinBatch",
							)
						: undefined;
				const nativeVerifiedAllPreparedJoinCommitSpy =
					backbone?.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
						? sinon.spy(
								backbone.graph,
								"commitVerifiedAllPreparedRawReceiveJoinBatch",
							)
						: undefined;
				const nativeBlocksGraphCommitSpy = backbone
					? sinon.spy(backbone.graph, "commitBlocksAndGraphBatch")
					: undefined;
				try {
					await target.log.onMessage(message!, {
						from: source.node.identity.publicKey,
					} as any);

						expect(target.log.log.length, row.name).to.equal(hashes.length);
						expect(lowerPutAppendBatchSpy.callCount, row.name).to.equal(0);
						if (row.nativeBackbone) {
							expect(
								lowerPutAppendFactsBatchSpy.callCount,
								row.name,
							).to.equal(0);
							expect(
								lowerPutNativeCommittedAppendFactsBatchSpy.callCount,
								row.name,
							).to.equal(1);
							expect(
								lowerPutNativeCommittedAppendFactsBatchSpy.firstCall.args[0],
								row.name,
							).to.have.length(hashes.length);
						} else {
							expect(
								lowerPutAppendFactsBatchSpy.callCount,
								row.name,
							).to.equal(1);
							expect(
								lowerPutAppendFactsBatchSpy.firstCall.args[0],
								row.name,
							).to.have.length(hashes.length);
							expect(
								lowerPutNativeCommittedAppendFactsBatchSpy.callCount,
								row.name,
							).to.equal(0);
						}
					const profileNames = profileEvents.map((event) => event.name);
					expect(profileNames, row.name).to.include.members([
						"sharedLog.rawReceive.materialize",
						"sharedLog.receive.lowerLogJoin",
					]);
					const receivePlanProfile = profileEvents.find(
						(event) => event.name === "sharedLog.receive.plan",
					);
					const coordinateProfile = profileEvents.find(
						(event) => event.name === "sharedLog.receive.coordinatePersist",
					);
					const lowerLogJoinProfile = profileEvents.find(
						(event) => event.name === "sharedLog.receive.lowerLogJoin",
					);
					const committedProfile = profileEvents.find(
						(event) => event.name === "log.joinPreparedFacts.committed",
					);
					const checkedPrunePlanProfile = profileEvents.find(
						(event) => event.name === "sharedLog.receive.checkedPrune.plan",
					);
					if (row.nativeBackbone) {
						expect(
							checkedPrunePlanProfile?.details.reusableLeaderPlanHits,
							row.name,
						).to.equal(hashes.length);
						expect(
							receivePlanProfile?.details.nativeRawGroups,
							row.name,
						).to.equal(true);
						expect(
							receivePlanProfile?.details.nativeRawGroupIndexes,
							row.name,
						).to.equal(true);
						expect(
							receivePlanProfile?.details.nativeRawGroupLeaderPlans,
							row.name,
						).to.equal(true);
						expect(
							receivePlanProfile?.details.nativeReceiveGroupLeaderPlans,
							row.name,
						).to.equal(true);
						expect(
							(nativePreparedJoinCommitSpy?.callCount ?? 0) +
								(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0) +
								(nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0),
							row.name,
						).to.equal(1);
						expect(nativeBlocksGraphCommitSpy?.callCount ?? 0, row.name).to.equal(
							0,
						);
						expect(blockPutKnownSpy.callCount, row.name).to.equal(0);
						expect(blockPutKnownManySpy.callCount, row.name).to.equal(0);
						expect(
							blockPutKnownManyColumnsSpy?.callCount ?? 0,
							row.name,
						).to.equal(0);
						const joinCall =
							nativeVerifiedPreparedJoinCommitSpy?.firstCall ??
							nativeVerifiedAllPreparedJoinCommitSpy?.firstCall ??
							nativePreparedJoinCommitSpy?.firstCall;
						const coordinateColumns = joinCall?.args.find(
							(arg: any) =>
								arg &&
								Array.isArray(arg.hashes) &&
								Array.isArray(arg.gids) &&
								(Array.isArray(arg.coordinateBatches) ||
									arg.coordinateValues instanceof BigUint64Array),
						);
						if (row.coordinateWal) {
							expect(coordinateColumns?.hashes, row.name).to.have.length(
								hashes.length,
							);
							expect(finishBackboneOnlyCoordinateSpy.callCount, row.name).to.equal(
								1,
							);
							expect(
								committedProfile?.details.nativePreparedCommitted,
								row.name,
							).to.equal(true);
							expect(
								lowerLogJoinProfile?.details
									.nativePreparedCoordinatesFinished,
								row.name,
							).to.equal(true);
							expect(coordinateIndexBatchPutSpy?.callCount ?? 0, row.name).to.equal(
								0,
							);
							expect(coordinateIndexPutSpy?.callCount ?? 0, row.name).to.equal(
								0,
							);
							expect(
								coordinateStore!.files.get("coordinates.wal")?.byteLength,
								row.name,
							).to.be.greaterThan(backbone.coordinateJournalHeader().byteLength);
							expect(
								coordinateProfile?.details.nativeBackboneOnly,
								row.name,
							).to.equal(hashes.length);
						} else {
							expect(coordinateColumns, row.name).to.equal(undefined);
							expect(finishBackboneOnlyCoordinateSpy.callCount, row.name).to.equal(
								0,
							);
						}
					} else {
						expect(finishBackboneOnlyCoordinateSpy.callCount, row.name).to.equal(
							0,
						);
						expect(
							coordinateProfile?.details.nativeBackboneOnly ?? 0,
							row.name,
						).to.equal(
							0,
						);
					}
					if (!row.coordinateWal) {
						expect(coordinateIndexBatchPutSpy?.callCount, row.name).to.equal(1);
						expect(
							coordinateIndexBatchPutSpy!.firstCall.args[0].map(
								(write: any) => write.fields.hash,
							),
							row.name,
						).to.have.members(hashes);
						expect(coordinateIndexPutSpy?.callCount ?? 0, row.name).to.equal(0);
					}
				} finally {
					nativeBlocksGraphCommitSpy?.restore();
					nativeVerifiedAllPreparedJoinCommitSpy?.restore();
					nativeVerifiedPreparedJoinCommitSpy?.restore();
					nativePreparedJoinCommitSpy?.restore();
					coordinateIndexPutSpy?.restore();
					coordinateIndexBatchPutSpy?.restore();
						finishBackboneOnlyCoordinateSpy.restore();
						lowerPutNativeCommittedAppendFactsBatchSpy.restore();
						lowerPutAppendFactsBatchSpy.restore();
					lowerPutAppendBatchSpy.restore();
					blockPutKnownManyColumnsSpy?.restore();
					blockPutKnownManySpy.restore();
					blockPutKnownSpy.restore();
				}
			} finally {
				await session.stop();
			}
		}
	});

	it("uses native raw receive group planning for repeated gids", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const openArgs: any = {
				replicate: false,
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: {
					rawExchangeHeads: true,
					profile: (event: any) => profileEvents.push(event),
				},
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: openArgs,
			});
			const target = await session.peers[1].open(store.clone(), {
				args: openArgs,
			});

			const hashes: string[] = [];
			for (let i = 0; i < 3; i++) {
				const { entry } = await source.add(uuid(), {
					meta: { next: [], gidSeed: new Uint8Array([9]) },
				});
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			await target.log.onMessage(message!, {
				from: source.node.identity.publicKey,
			} as any);

			expect(target.log.log.length).to.equal(hashes.length);
			const receivePlanProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.plan",
			);
			expect(receivePlanProfile.details.nativeRawGroups).to.equal(true);
			expect(receivePlanProfile.details.predecodedReplicaHits).to.equal(
				hashes.length,
			);
			const metadataProfile = profileEvents.find(
				(event) => event.name === "sharedLog.canAppendBatch.metadata",
			);
			expect(metadataProfile.count).to.equal(hashes.length);
			const nativeVerifiedCommitProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.nativeVerifiedCommit",
			);
			expect(nativeVerifiedCommitProfile.entries).to.equal(hashes.length);
			expect(nativeVerifiedCommitProfile.count).to.equal(hashes.length);
		} finally {
			await session.stop();
		}
	});

	it("plans replicating raw receive leaders from native groups", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: {
					rawExchangeHeads: true,
				},
				keep: () => true,
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					replicate: false,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					replicate: { factor: 1 },
					sync: {
						...baseArgs.sync,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const hashes: string[] = [];
			for (let i = 0; i < 3; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			await target.log.onMessage(message!, {
				from: source.node.identity.publicKey,
			} as any);

			expect(target.log.log.length).to.equal(hashes.length);
			const receivePlanProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.plan",
			);
			expect(receivePlanProfile.details.nativeRawGroups).to.equal(true);
			const immediatePlanProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.immediateLeaderPlan",
			);
			expect(
				immediatePlanProfile.details.nativeReceiveGroupLeaderPlans,
			).to.equal(true);
			expect(immediatePlanProfile.count).to.equal(hashes.length);
		} finally {
			await session.stop();
		}
	});

	it("fast-drops native raw receive entries with no local retention", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					sync: {
						...baseArgs.sync,
						rawExchangeHeadsVerifySignaturesDuringPrepare: true,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const hashes: string[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const verifyPreparedSpy = sinon.spy(
				(target.log as any)._nativeBackbone,
				"verifyPreparedRawReceiveEntries",
			);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(0);
				const prepareProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.prepareFacts",
				);
				expect(prepareProfile.details.verifySignatures).to.equal(false);
				expect(prepareProfile.details.deferredVerifySignatures).to.equal(true);
				expect(verifyPreparedSpy.callCount).to.equal(0);
				expect(
					profileEvents.some(
						(event) =>
							event.name === "sharedLog.rawReceive.nativePrepare.verifyBatch",
					),
				).to.equal(false);
				const receivePlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.plan",
				);
				expect(receivePlanProfile.details.nativeRawGroups).to.equal(true);
				expect(
					receivePlanProfile.details.nativeReceiveGroupLeaderSamples,
				).to.equal(true);
				expect(receivePlanProfile.details.nativePreparedFastDropPlan).to.equal(
					true,
				);
				expect(receivePlanProfile.details.nativeFastDropEarly).to.equal(true);
				const joinPlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.joinPlan",
				);
				expect(joinPlanProfile.details.nativeFastDrop).to.equal(true);
				expect(joinPlanProfile.details.nativeFastDropEarly).to.equal(true);
				expect(joinPlanProfile.count).to.equal(0);
				expect(
					profileEvents.some(
						(event) => event.name === "sharedLog.rawReceive.wrapPrepared",
					),
				).to.equal(false);
				const materializeProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.materialize",
				);
				expect(materializeProfile.details.nativeFastDropEarly).to.equal(true);
			} finally {
				verifyPreparedSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("reuses full-retain native raw receive selection plans", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					sync: {
						...baseArgs.sync,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const entries: { hash: string; gid: string }[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), {
					meta: {
						next: [],
						gidSeed: new Uint8Array([i & 0xff, (i >>> 8) & 0xff]),
					},
				});
				entries.push({ hash: entry.hash, gid: entry.meta.gid });
			}

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const targetHash = target.node.identity.publicKey.hashcode();
			for (let i = 0; i < entries.length; i++) {
				for (const [coordinateIndex, coordinate] of backbone
					.getGidCoordinates(entries[i]!.gid, 2)
					.entries()) {
					const start = BigInt(String(coordinate));
					backbone.putRange({
						id: `target-retain-${i}-${coordinateIndex}`,
						hash: targetHash,
						timestamp: 0,
						start1: start,
						end1: start + 1n,
						start2: start,
						end2: start + 1n,
						width: 1,
						mode: 0,
					});
				}
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				entries.map((entry) => entry.hash),
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const groupLeaderSpy = sinon.spy(
				backbone,
				"planPreparedRawReceiveGroupLeaders",
			);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(entries.length);
				expect(groupLeaderSpy.callCount).to.equal(0);
				const receivePlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.plan",
				);
				expect(
					receivePlanProfile.details.nativeRawGroupLeaderPlansFromSelection,
				).to.equal(true);
				expect(
					receivePlanProfile.details.nativeRawGroupLeaderPlans,
				).to.equal(true);
				expect(
					profileEvents.some(
						(event) => event.name === "sharedLog.rawReceive.nativeSelect",
					),
				).to.equal(false);
			} finally {
				groupLeaderSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("keeps full-retain hash-only native raw receive entries unmaterialized", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					sync: {
						...baseArgs.sync,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const entries: { hash: string; gid: string }[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), {
					meta: {
						next: [],
						gidSeed: new Uint8Array([i & 0xff, (i >>> 8) & 0xff]),
					},
				});
				entries.push({ hash: entry.hash, gid: entry.meta.gid });
			}

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const targetHash = target.node.identity.publicKey.hashcode();
			for (let i = 0; i < entries.length; i++) {
				for (const [coordinateIndex, coordinate] of backbone
					.getGidCoordinates(entries[i]!.gid, 2)
					.entries()) {
					const start = BigInt(String(coordinate));
					backbone.putRange({
						id: `target-retain-unmaterialized-${i}-${coordinateIndex}`,
						hash: targetHash,
						timestamp: 0,
						start1: start,
						end1: start + 1n,
						start2: start,
						end2: start + 1n,
						width: 1,
						mode: 0,
					});
				}
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				entries.map((entry) => entry.hash),
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const prepareMultihashSpy = sinon.spy(Entry, "prepareMultihashBytes");
			const receivedEntriesSpy = sinon.spy(
				target.log.syncronizer as any,
				"onReceivedEntries",
			);
			const receivedEntryHashesSpy = sinon.spy(
				target.log.syncronizer as any,
				"onReceivedEntryHashes",
			);
			const entryAddedHashesSpy = sinon.spy(
				target.log.syncronizer as any,
				"onEntryAddedHashes",
			);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(entries.length);
				expect(prepareMultihashSpy.callCount).to.equal(0);
				expect(receivedEntriesSpy.callCount).to.equal(0);
				expect(receivedEntryHashesSpy.callCount).to.equal(1);
				expect(entryAddedHashesSpy.callCount).to.equal(1);
				const lowerJoinProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.lowerLogJoin",
				);
				expect(lowerJoinProfile.details.hashOnlyEntryAdded).to.equal(true);
				expect(lowerJoinProfile.details.batchHashOnlyEntryAdded).to.equal(true);
				expect(lowerJoinProfile.details.joinedPreparedFacts).to.equal(true);
				const receivePlanProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.plan",
				);
				expect(
					receivePlanProfile.details.nativeRawGroupLeaderPlansFromSelection,
				).to.equal(true);
			} finally {
				entryAddedHashesSpy.restore();
				receivedEntryHashesSpy.restore();
				receivedEntriesSpy.restore();
				prepareMultihashSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("materializes a raw batch hash when a waiter registers during the lower join", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: baseArgs,
			});

			const entries: { hash: string; gid: string }[] = [];
			for (let i = 0; i < 2; i++) {
				const { entry } = await source.add(uuid(), {
					meta: {
						next: [],
						gidSeed: new Uint8Array([i & 0xff, (i >>> 8) & 0xff]),
					},
				});
				entries.push({ hash: entry.hash, gid: entry.meta.gid });
			}

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const targetHash = target.node.identity.publicKey.hashcode();
			for (let i = 0; i < entries.length; i++) {
				for (const [coordinateIndex, coordinate] of backbone
					.getGidCoordinates(entries[i]!.gid, 2)
					.entries()) {
					const start = BigInt(String(coordinate));
					backbone.putRange({
						id: `target-late-waiter-${i}-${coordinateIndex}`,
						hash: targetHash,
						timestamp: 0,
						start1: start,
						end1: start + 1n,
						start2: start,
						end2: start + 1n,
						width: 1,
						mode: 0,
					});
				}
			}

			let message: RawExchangeHeadsMessage | undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				entries.map((entry) => entry.hash),
			)) {
				message = generated as RawExchangeHeadsMessage;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const lowerJoinEntered = pDefer<void>();
			const releaseLowerJoin = pDefer<void>();
			const lowerLog = target.log.log as any;
			const originalJoinPrepared =
				lowerLog.joinPreparedAppendFactsBatch.bind(lowerLog);
			const lowerJoinStub = sinon
				.stub(lowerLog, "joinPreparedAppendFactsBatch")
				.callsFake(async (...args: any[]) => {
					lowerJoinEntered.resolve();
					await releaseLowerJoin.promise;
					return originalJoinPrepared(...args);
				});
			const prepareLazySpy = sinon.spy(Entry, "prepareMultihashBytesLazy");
			const entryAddedHashSpy = sinon.spy(sharedLog, "onEntryAddedHash");
			const entryAddedSpy = sinon.spy(
				target.log.syncronizer as any,
				"onEntryAdded",
			);
			const entryAddedHashesSpy = sinon.spy(
				target.log.syncronizer as any,
				"onEntryAddedHashes",
			);
			let waiterCallbackCount = 0;
			let waiterEntry: Entry<any> | undefined;
			try {
				const receiving = target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);
				await lowerJoinEntered.promise;

				const waiterHash = entries[0]!.hash;
				sharedLog._pendingIHave.set(waiterHash, {
					requesting: new Set(["requester"]),
					resetTimeout: () => {},
					clear: () => {},
					callback: (entry: Entry<any>) => {
						waiterCallbackCount++;
						waiterEntry = entry;
					},
				});
				releaseLowerJoin.resolve();
				await receiving;
				await waitForResolved(() =>
					expect(sharedLog._pendingIHave.has(waiterHash)).to.equal(false),
				);

				expect(waiterCallbackCount).to.equal(1);
				expect(waiterEntry?.hash).to.equal(waiterHash);
				expect(prepareLazySpy.callCount).to.equal(1);
				expect(entryAddedHashSpy.callCount).to.equal(1);
				expect(entryAddedHashSpy.firstCall.args[0]).to.equal(waiterHash);
				expect(entryAddedSpy.callCount).to.equal(1);
				expect(entryAddedSpy.firstCall.args[0]).to.equal(waiterEntry);
				expect(entryAddedHashesSpy.callCount).to.equal(1);
				expect(entryAddedHashesSpy.firstCall.args[0]).to.deep.equal([
					entries[1]!.hash,
				]);
			} finally {
				releaseLowerJoin.resolve();
				entryAddedHashesSpy.restore();
				entryAddedSpy.restore();
				entryAddedHashSpy.restore();
				prepareLazySpy.restore();
				lowerJoinStub.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("selects retained native raw receive hashes before wrapping entries", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
					sync: {
						...baseArgs.sync,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const hashes: string[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const retainedHashes = hashes.slice(0, 2);
			const droppedHashes = hashes.slice(2);
			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const fastDropStub = sinon
				.stub(sharedLog, "tryFastDropPreparedRawReceive")
				.resolves(false);
			const selectStub = sinon
				.stub(sharedLog, "selectNativePreparedRawReceiveHashes")
				.resolves({
					hashes: retainedHashes,
					indexes: [0, 1],
					droppedIndexes: [2, 3],
				});
			const selectionPlanSpy = sinon.spy(
				sharedLog,
				"planNativePreparedRawReceiveSelection",
			);
			const clearPreparedSpy = sinon.spy(
				backbone,
				"clearPreparedRawReceiveEntries",
			);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(retainedHashes.length);
				expect(fastDropStub.callCount).to.equal(1);
				expect(selectStub.callCount).to.equal(1);
				expect(selectionPlanSpy.callCount).to.equal(1);
				const clearedHashes = clearPreparedSpy
					.getCalls()
					.flatMap((call) => Array.from(call.args[0] ?? []));
				expect(clearedHashes).to.include.members(droppedHashes);
				const wrapProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.wrapPrepared",
				);
				expect(wrapProfile.entries).to.equal(retainedHashes.length);
				expect(wrapProfile.count).to.equal(droppedHashes.length);
			} finally {
				clearPreparedSpy.restore();
				selectionPlanSpy.restore();
				selectStub.restore();
				fastDropStub.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("defers retained native raw receive verification to commit by default", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					sync: {
						...baseArgs.sync,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const entries: { hash: string; gid: string }[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), {
					meta: {
						next: [],
						gidSeed: new Uint8Array([i & 0xff, (i >>> 8) & 0xff]),
					},
				});
				entries.push({ hash: entry.hash, gid: entry.meta.gid });
			}

			const retainedHashes = entries.slice(0, 2).map((entry) => entry.hash);
			const droppedHashes = entries.slice(2).map((entry) => entry.hash);
			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const targetHash = target.node.identity.publicKey.hashcode();
			for (let i = 0; i < entries.length; i++) {
				const retain = i < retainedHashes.length;
				for (const [coordinateIndex, coordinate] of backbone
					.getGidCoordinates(entries[i]!.gid, 2)
					.entries()) {
					const start = BigInt(String(coordinate));
					backbone.putRange({
						id: `target-selected-retain-${i}-${coordinateIndex}`,
						hash: retain
							? targetHash
							: `target-selected-other-${i}-${coordinateIndex}`,
						timestamp: 0,
						start1: start,
						end1: start + 1n,
						start2: start,
						end2: start + 1n,
						width: 1,
						mode: 0,
					});
				}
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				entries.map((entry) => entry.hash),
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const verifyPreparedSpy = sinon.spy(
				backbone,
				"verifyPreparedRawReceiveEntries",
			);
			const prepareAndSelectionSpy = sinon.spy(
				backbone,
				"prepareRawReceiveExpectedColumnsAndSelectionBatch",
			);
			const selectionPlanSpy = sinon.spy(
				sharedLog,
				"planNativePreparedRawReceiveSelection",
			);
			const commitVerifiedSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const commitVerifiedAllSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(retainedHashes.length);
				expect(prepareAndSelectionSpy.callCount).to.equal(1);
				expect(selectionPlanSpy.callCount).to.equal(0);
				expect(verifyPreparedSpy.callCount).to.equal(0);
				expect(
					(commitVerifiedSpy?.callCount ?? 0) +
						(commitVerifiedAllSpy?.callCount ?? 0),
				).to.equal(1);
				const verifiedCommitCall =
					commitVerifiedAllSpy?.firstCall ?? commitVerifiedSpy?.firstCall;
				expect(verifiedCommitCall?.args[0]).to.deep.equal(retainedHashes);
				if (commitVerifiedSpy?.firstCall) {
					expect(commitVerifiedSpy.firstCall.args[2]).to.deep.equal(
						retainedHashes,
					);
				}
				if (commitVerifiedAllSpy?.firstCall) {
					expect(commitVerifiedAllSpy.firstCall.args[0]).to.deep.equal(
						retainedHashes,
					);
				}
				const prepareProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.prepareFacts",
				);
				expect(prepareProfile.details.verifySignatures).to.equal(false);
				expect(prepareProfile.details.deferredVerifySignatures).to.equal(true);
				expect(
					prepareProfile.details.deferredVerifySignaturesUntilCommit,
				).to.equal(true);
				const deferVerifySelectedProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.deferVerifySelected",
				);
				expect(deferVerifySelectedProfile.entries).to.equal(
					retainedHashes.length,
				);
				expect(deferVerifySelectedProfile.count).to.equal(
					droppedHashes.length,
				);
				expect(
					profileEvents.some(
						(event) => event.name === "sharedLog.rawReceive.verifySelected",
					),
				).to.equal(false);
				const nativeSelectProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.nativeSelect",
				);
				expect(nativeSelectProfile.count).to.equal(retainedHashes.length);
				expect(nativeSelectProfile.details.dropped).to.equal(
					droppedHashes.length,
				);
				const wrapProfile = profileEvents.find(
					(event) => event.name === "sharedLog.rawReceive.wrapPrepared",
				);
				expect(wrapProfile.entries).to.equal(retainedHashes.length);
				expect(wrapProfile.count).to.equal(droppedHashes.length);
				expect(
					profileEvents.some(
						(event) =>
							event.name === "sharedLog.rawReceive.nativePrepare.verifyBatch",
					),
				).to.equal(false);
			} finally {
				commitVerifiedAllSpy?.restore();
				commitVerifiedSpy?.restore();
				selectionPlanSpy.restore();
				prepareAndSelectionSpy.restore();
				verifyPreparedSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("fast-drops native raw receive entries when only the sender is leader", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const baseArgs: any = {
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				replicate: false,
				sync: {
					rawExchangeHeads: true,
				},
				timeUntilRoleMaturity: 0,
			};
			const source = await session.peers[0].open(store.clone(), {
				args: {
					...baseArgs,
					keep: () => true,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					...baseArgs,
					sync: {
						...baseArgs.sync,
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const entries: { hash: string; gid: string }[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), {
					meta: {
						next: [],
						gidSeed: new Uint8Array([i & 0xff, (i >>> 8) & 0xff]),
					},
				});
				entries.push({ hash: entry.hash, gid: entry.meta.gid });
			}

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const senderHash = source.node.identity.publicKey.hashcode();
			for (let i = 0; i < entries.length; i++) {
				for (const [coordinateIndex, coordinate] of backbone
					.getGidCoordinates(entries[i]!.gid, 2)
					.entries()) {
					const start = BigInt(String(coordinate));
					backbone.putRange({
						id: `sender-only-${i}-${coordinateIndex}`,
						hash: senderHash,
						timestamp: 0,
						start1: start,
						end1: start + 1n,
						start2: start,
						end2: start + 1n,
						width: 1,
						mode: 0,
					});
				}
			}

			let message:
				| RawExchangeHeadsMessage
				| ExchangeHeadsMessage<any>
				| undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				entries.map((entry) => entry.hash),
			)) {
				message = generated;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			await target.log.onMessage(message!, {
				from: source.node.identity.publicKey,
			} as any);

			expect(target.log.log.length).to.equal(0);
			const receivePlanProfile = profileEvents.find(
				(event) => event.name === "sharedLog.receive.plan",
			);
			expect(receivePlanProfile.details.nativeFastDropEarly).to.equal(true);
			expect(
				profileEvents.some(
					(event) => event.name === "sharedLog.rawReceive.wrapPrepared",
				),
			).to.equal(false);
		} finally {
			await session.stop();
		}
	});

	it("batches correlated request-prune bookkeeping and direct grants", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const db = await session.peers[1].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					timeUntilRoleMaturity: 0,
					sync: {
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});
			const hashes: string[] = [];
			const entries: any[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await db.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
				entries.push(entry);
			}
			const requests = entries.map((entry, index) => ({
				hash: entry.hash,
				requestId: new Uint8Array(32).fill(index + 1),
			}));
			const log = db.log as any;
			const sourceHash = session.peers[0].identity.publicKey.hashcode();
			const removeKnown = sinon.spy(log, "removeEntriesKnownByPeer");
			const removeOutbound = sinon.spy(log._checkedPrune, "removeRequestsSent");
			const removeConfirmations = sinon.spy(
				log._checkedPrune,
				"removeConfirmedReplicators",
			);
			const hasMany = sinon
				.stub(db.log.log.blocks as any, "hasMany")
				.resolves(hashes.map(() => true));
			const nativeMetadata = sinon
				.stub((log as any)._coordinates, "getNativeLogEntryMetadataBatch")
				.returns(
					entries.map((entry) => ({
						hash: entry.hash,
						gid: entry.meta.gid,
						data: entry.meta.data,
					})),
				);
			const selfHash = db.node.identity.publicKey.hashcode();
			const nativePlanner = log._nativeBackbone ?? log._nativeRangePlanner;
			expect(nativePlanner).to.exist;
			const batchPlan = sinon
				.stub(nativePlanner, "planLeadersForGidsBatch")
				.callsFake((...args: unknown[]) =>
					[...(args[0] as Iterable<{ gid: string; replicas: number }>)].map(
						(_item, index) => ({
							coordinates: [index],
							leaders: new Map([[selfHash, { intersecting: true }]]),
						}),
					),
				);
			const send = sinon.stub(log.rpc, "send").resolves();

			try {
				await db.log.onMessage(new RequestIPruneV2({ requests }), {
					from: session.peers[0].identity.publicKey,
				} as any);

				expect(removeKnown.calledOnce).true;
				expect([...removeKnown.firstCall.args[0]]).to.deep.equal(hashes);
				expect(removeKnown.firstCall.args[1]).to.equal(sourceHash);
				expect(removeOutbound.calledOnce).true;
				expect([...removeOutbound.firstCall.args[0]]).to.deep.equal(hashes);
				expect(removeOutbound.firstCall.args[1]).to.equal(sourceHash);
				expect(removeConfirmations.called).false;
				expect(hasMany.calledOnce).true;
				expect(batchPlan.calledOnce).true;

				const response = send
					.getCalls()
					.map((call) => call.args[0])
					.find(
						(message): message is ResponseIPruneV2 =>
							message instanceof ResponseIPruneV2,
					);
				expect(response).to.exist;
				expect(
					response!.requests.map(({ hash, requestId }) => ({
						hash,
						requestId,
					})),
				).to.deep.equal(requests);

				const profileNames = profileEvents.map(({ name }) => name);
				expect(profileNames).to.include.members([
					"sharedLog.receive.requestPrune.coordinatorCleanup",
					"sharedLog.receive.requestPrune.total",
				]);
				const total = profileEvents.find(
					({ name }) => name === "sharedLog.receive.requestPrune.total",
				);
				expect(total.details.presentEntries).to.equal(hashes.length);
				expect(total.details.leaderResponses).to.equal(hashes.length);
				expect(total.details.pendingIHaveCreated).to.equal(0);
			} finally {
				send.restore();
				batchPlan.restore();
				nativeMetadata.restore();
				hasMany.restore();
				removeConfirmations.restore();
				removeOutbound.restore();
				removeKnown.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("skips request-prune indexed lookups for missing blocks", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const source = await session.peers[0].open(store.clone(), {
				args: { replicate: false, setup, nativeGraph: true },
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					timeUntilRoleMaturity: 0,
					sync: {
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});
			const hashes: string[] = [];
			for (let i = 0; i < 4; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}
			const requests = hashes.map((hash, index) => ({
				hash,
				requestId: new Uint8Array(32).fill(index + 1),
			}));

			const getShallowSpy = sinon.spy(target.log.log.entryIndex, "getShallow");
			const hasManyStub = sinon
				.stub(target.log.log.blocks as any, "hasMany")
				.resolves(hashes.map(() => false));
			try {
				await target.log.onMessage(new RequestIPruneV2({ requests }), {
					from: source.node.identity.publicKey,
				} as any);

				expect(hasManyStub.callCount).to.equal(1);
				expect(getShallowSpy.callCount).to.equal(0);
				const pending = (target.log as any)._pendingIHave as Map<
					string,
					{
						clear?: () => void;
						requesting: Map<string, Uint8Array>;
					}
				>;
				expect(pending.size).to.equal(hashes.length);
				const sourceHash = source.node.identity.publicKey.hashcode();
				for (let index = 0; index < requests.length; index++) {
					expect(
						pending.get(requests[index]!.hash)!.requesting.get(sourceHash),
					).to.deep.equal(requests[index]!.requestId);
				}
				for (const value of pending.values()) {
					value.clear?.();
				}
				pending.clear();

				const totalProfile = profileEvents.find(
					(event) => event.name === "sharedLog.receive.requestPrune.total",
				);
				expect(totalProfile.details.presentEntries).to.equal(0);
				expect(totalProfile.details.leaderResponses).to.equal(0);
				expect(totalProfile.details.pendingIHaveCreated).to.equal(
					hashes.length,
				);
			} finally {
				hasManyStub.restore();
				getShallowSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("uses the in-lane native all-confirmed path without fallback work", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const target = await session.peers[1].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					keep: () => true,
					timeUntilRoleMaturity: 0,
					sync: {
						profile: (event: any) => profileEvents.push(event),
					},
				},
			});

			const hashes: string[] = [];
			for (let i = 0; i < 3; i++) {
				const { entry } = await target.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}
			const requests = hashes.map((hash, index) => ({
				hash,
				requestId: new Uint8Array(32).fill(index + 1),
			}));

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			expect(backbone).to.exist;
			const allConfirmedStub = sinon
				.stub(backbone, "planRequestPruneAllConfirmed")
				.returns({ allConfirmed: true, peerHistoryGids: [] });
			const hintColumnsSpy = sinon.spy(
				backbone,
				"planRequestPruneLeaderHintColumns",
			);
			const blockHasManySpy = sinon.spy(target.log.log.blocks as any, "hasMany");
			const getShallowSpy = sinon.spy(target.log.log.entryIndex, "getShallow");
			const send = sinon.stub(sharedLog.rpc, "send").resolves();
			try {
				await target.log.onMessage(new RequestIPruneV2({ requests }), {
					from: session.peers[0].identity.publicKey,
				} as any);

				expect(allConfirmedStub.callCount).to.equal(1);
				expect(hintColumnsSpy.callCount).to.equal(0);
				expect(blockHasManySpy.callCount).to.equal(0);
				expect(getShallowSpy.callCount).to.equal(0);
				const response = send
					.getCalls()
					.map((call) => call.args[0])
					.find(
						(message): message is ResponseIPruneV2 =>
							message instanceof ResponseIPruneV2,
					);
				expect(response).to.exist;
				expect(
					response!.requests.map(({ hash, requestId }) => ({
						hash,
						requestId,
					})),
				).to.deep.equal(requests);
				const total = profileEvents.find(
					(event) => event.name === "sharedLog.receive.requestPrune.total",
				);
				expect(total.details.presentEntries).to.equal(requests.length);
				expect(total.details.leaderResponses).to.equal(requests.length);
				expect(total.details.pendingIHaveCreated).to.equal(0);
			} finally {
				send.restore();
				getShallowSpy.restore();
				blockHasManySpy.restore();
				hintColumnsSpy.restore();
				allConfirmedStub.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("skips raw entry materialization for already-present heads", async () => {
		const session = await TestSession.disconnected(2, [
			{
				libp2p: {
					privateKey: keys.privateKeyFromRaw(
						new Uint8Array([
							204, 234, 187, 172, 226, 232, 70, 175, 62, 211, 147, 91,
							229, 157, 168, 15, 45, 242, 144, 98, 75, 58, 208, 9,
							223, 143, 251, 52, 252, 159, 64, 83, 52, 197, 24, 246,
							24, 234, 141, 183, 151, 82, 53, 142, 57, 25, 148, 150,
							26, 209, 223, 22, 212, 40, 201, 6, 191, 72, 148, 82, 66,
							138, 199, 185,
						]),
					),
				},
			},
			{
				libp2p: {
					privateKey: keys.privateKeyFromRaw(
						new Uint8Array([
							237, 55, 205, 86, 40, 44, 73, 169, 196, 118, 36, 69, 214,
							122, 28, 157, 208, 163, 15, 215, 104, 193, 151, 177, 62,
							231, 253, 120, 122, 222, 174, 242, 120, 50, 165, 97, 8,
							235, 97, 186, 148, 251, 100, 168, 49, 10, 119, 71, 246,
							246, 174, 163, 198, 54, 224, 6, 174, 212, 159, 187, 2,
							137, 47, 192,
						]),
					),
				},
			},
		]);

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const db1 = await session.peers[0].open(store.clone(), {
				args: { replicate: false, setup, nativeGraph: true },
			});
			const db2 = await session.peers[1].open(store.clone(), {
				args: { replicate: false, setup, nativeGraph: true },
			});
			const { entry } = await db1.add(uuid(), { meta: { next: [] } });
			await db2.log.join([entry]);
			expect(await db2.log.log.has(entry.hash)).to.equal(true);

			await db2.log.onMessage(
				new RawExchangeHeadsMessage({
					heads: [
						new RawEntryWithRefs({
							hash: entry.hash,
							bytes: new Uint8Array([255]),
							gidRefrences: [],
						}),
					],
				}),
				{ from: db2.node.identity.publicKey } as any,
			);
		} finally {
			await session.stop();
		}
	});

	const fusedReceiverPrivateKeyRaw = new Uint8Array([
		237, 55, 205, 86, 40, 44, 73, 169, 196, 118, 36, 69, 214, 122, 28, 157,
		208, 163, 15, 215, 104, 193, 151, 177, 62, 231, 253, 120, 122, 222, 174,
		242, 120, 50, 165, 97, 8, 235, 97, 186, 148, 251, 100, 168, 49, 10, 119,
		71, 246, 246, 174, 163, 198, 54, 224, 6, 174, 212, 159, 187, 2, 137, 47,
		192,
	]);

	const setupFusedSyncSession = async (options: { wireOnPubsub: boolean }) => {
		// The wire-sync session needs the receiver's public key hash before the
		// node exists, so the receiver uses a fixed identity.
		const receiverPrivateKey = keys.privateKeyFromRaw(
			fusedReceiverPrivateKeyRaw,
		);
		const receiverSelfHash =
			getKeypairFromPrivateKey(receiverPrivateKey).publicKey.hashcode();
		const wireSync = await createNativeWireSyncSession({
			selfHash: receiverSelfHash,
		});
		const session = await TestSession.disconnected(2, [
			{
				indexer: (directory) => createRustIndexer(directory),
			},
			{
				libp2p: { privateKey: receiverPrivateKey },
				indexer: (directory) => createRustIndexer(directory),
				...(options.wireOnPubsub ? { nativeWire: wireSync } : {}),
			},
		]);
		const setup = {
			domain: createReplicationDomainHash("u32"),
			type: "u32" as const,
			syncronizer: SimpleSyncronizer,
			name: "u32-simple-raw",
		};
		const profileEvents: SyncProfileEvent[] = [];
		const store = new EventStore<string, any>();
		const db1 = await session.peers[0].open(store.clone(), {
			args: {
				replicate: { factor: 1 },
				setup,
				nativeGraph: true,
				sync: { rawExchangeHeads: true },
			},
		});
		const db2 = await session.peers[1].open(store.clone(), {
			args: {
				replicate: { factor: 1 },
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				sync: {
					rawExchangeHeads: true,
					nativeWireSync: wireSync,
					profile: (event: SyncProfileEvent) => profileEvents.push(event),
				},
			},
		});
		return { session, wireSync, profileEvents, db1, db2 };
	};

	const syncFusedEntries = async (
		session: TestSession,
		db1: EventStore<string, any>,
		db2: EventStore<string, any>,
		entryCount: number,
	) => {
		const hashes: string[] = [];
		for (let i = 0; i < entryCount; i++) {
			const { entry } = await db1.add(uuid(), { meta: { next: [] } });
			hashes.push(entry.hash);
		}
		await waitForResolved(() =>
			session.peers[0].dial(session.peers[1].getMultiaddrs()),
		);
		await waitForRawCapability(db1, db2);
		await (db1.log.syncronizer as SimpleSyncronizer<any>).onMaybeMissingHashes({
			hashes,
			targets: [db2.node.identity.publicKey.hashcode()],
		});
		await waitForResolved(
			() => {
				expect(db2.log.log.length).to.equal(entryCount);
			},
			{ timeout: 30_000, delayInterval: 100 },
		);
		return hashes;
	};

	it("fuses wire-stashed raw exchange heads into the native receive without JS entry decode or copies", async () => {
		const { session, wireSync, profileEvents, db1, db2 } =
			await setupFusedSyncSession({ wireOnPubsub: true });
		try {
			const backbone = (db2.log as any)._nativeBackbone;
			expect(backbone).to.exist;
			const stashedColumnsSpy = sinon.spy(
				backbone,
				"prepareStashedRawReceiveExpectedColumnsBatch",
			);
			const stashedSelectionSpy = sinon.spy(
				backbone,
				"prepareStashedRawReceiveExpectedColumnsAndSelectionBatch",
			);
			const blocksSelectionSpy = sinon.spy(
				backbone,
				"prepareRawReceiveExpectedColumnsAndSelectionBatch",
			);
			const blocksExpectedColumnsSpy = sinon.spy(
				backbone,
				"prepareRawReceiveExpectedColumnsBatch",
			);
			const blocksColumnsSpy = sinon.spy(
				backbone,
				"prepareRawReceiveColumnsBatch",
			);
			const blocksBatchSpy = sinon.spy(backbone, "prepareRawReceiveBatch");

			const entryCount = 10;
			await syncFusedEntries(session, db1, db2, entryCount);

			// The messages were resolved from the wire stash: no TS borsh
			// decode of the RawEntryWithRefs heads happened for them.
			const resolveEvents = profileEvents.filter(
				(event) => event.name === "sharedLog.rawReceive.wireStashResolve",
			);
			expect(resolveEvents.length).to.be.greaterThan(0);
			expect(
				resolveEvents.reduce((sum, event) => sum + (event.entries ?? 0), 0),
			).to.equal(entryCount);

			// The prepared receive consumed the stashed blocks inside wasm
			// memory; no JS blocks array crossed the boundary.
			expect(
				stashedColumnsSpy.callCount + stashedSelectionSpy.callCount,
			).to.be.greaterThan(0);
			expect(blocksSelectionSpy.callCount).to.equal(0);
			expect(blocksExpectedColumnsSpy.callCount).to.equal(0);
			expect(blocksColumnsSpy.callCount).to.equal(0);
			expect(blocksBatchSpy.callCount).to.equal(0);

			// No stashed head bytes were ever copied out to JS.
			const releaseEvents = profileEvents.filter(
				(event) => event.name === "sharedLog.rawReceive.wireStashRelease",
			);
			expect(releaseEvents.length).to.equal(resolveEvents.length);
			expect(
				releaseEvents.reduce(
					(sum, event) =>
						sum + ((event.details?.bytesMaterialized as number) ?? 0),
					0,
				),
			).to.equal(0);

			const counters = wireSync.counters();
			expect(counters.stashed).to.be.greaterThan(0);
			expect(counters.blockCopyOuts).to.equal(0);
			expect(counters.released).to.equal(resolveEvents.length);
			expect(counters.evicted).to.equal(0);
			expect(wireSync.stashLength).to.equal(0);
		} finally {
			await session.stop();
		}
	});

	it("falls back to the regular decode when the wire stash is empty", async () => {
		// Registration is active but the pubsub DirectStream decodes with the
		// plain TS path, so nothing is ever stashed and every message takes
		// the regular borsh decode route.
		const { session, wireSync, profileEvents, db1, db2 } =
			await setupFusedSyncSession({ wireOnPubsub: false });
		try {
			const entryCount = 10;
			await syncFusedEntries(session, db1, db2, entryCount);

			expect(
				profileEvents.filter(
					(event) => event.name === "sharedLog.rawReceive.wireStashResolve",
				),
			).to.have.length(0);
			const counters = wireSync.counters();
			expect(counters.stashed).to.equal(0);
			expect(wireSync.stashLength).to.equal(0);
		} finally {
			await session.stop();
		}
	});

	it("dispatches program onChange with lazy entries from the prepared raw receive", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const profileEvents: any[] = [];
			const changes: any[] = [];
			const source = await session.peers[0].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: { rawExchangeHeads: true },
					keep: () => true,
					timeUntilRoleMaturity: 0,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					replicate: { factor: 1 },
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					onChange: (change) => {
						changes.push(change);
					},
					sync: {
						rawExchangeHeads: true,
						profile: (event: any) => profileEvents.push(event),
					},
					timeUntilRoleMaturity: 0,
				},
			});

			const entryCount = 3;
			const hashes: string[] = [];
			for (let i = 0; i < entryCount; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}
			let message: RawExchangeHeadsMessage | undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				source.log.log,
				hashes,
			)) {
				message = generated as RawExchangeHeadsMessage;
				break;
			}
			expect(message).to.be.instanceOf(RawExchangeHeadsMessage);

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const entryAddedHashesSpy = sinon.spy(
				target.log.syncronizer as any,
				"onEntryAddedHashes",
			);
			try {
				await target.log.onMessage(message!, {
					from: source.node.identity.publicKey,
				} as any);

				expect(target.log.log.length).to.equal(entryCount);
				// the program-level change consumer observed every commit
				const added = changes.flatMap((change) => change.added);
				expect(changes.length).to.be.greaterThan(0);
				expect(added.map((a: any) => a.entry.hash)).to.have.members(hashes);
				expect(added.every((a: any) => a.head === true)).to.equal(true);
				expect(changes.flatMap((change) => change.removed)).to.have.length(
					0,
				);
				// the hash-only synchronizer sink was replaced by the change
				// dispatch, not run in addition to it
				expect(entryAddedHashesSpy.callCount).to.equal(0);
				// the native prepared join commit still ran: the consumer does
				// not force the join off the native path
				expect(
					nativePreparedJoinCommitSpy.callCount +
						(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0) +
						(nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0),
				).to.equal(1);
				// entries handed to the consumer are lazy views: nothing was
				// borsh-decoded in JS yet
				expect(
					profileEvents.filter(
						(event) =>
							event.name === "sharedLog.rawReceive.jsEntryDecode" &&
							event.details?.lazy === true,
					),
				).to.have.length(0);
				// reading a payload materializes exactly that entry and counts it
				await added[0]!.entry.getPayloadValue();
				const lazyDecodes = profileEvents.filter(
					(event) =>
						event.name === "sharedLog.rawReceive.jsEntryDecode" &&
						event.details?.lazy === true,
				);
				expect(lazyDecodes).to.have.length(1);
				expect(lazyDecodes[0].entries).to.equal(1);
			} finally {
				entryAddedHashesSpy.restore();
				nativeVerifiedAllPreparedJoinCommitSpy?.restore();
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("runs the program canAppend hook on the raw receive path", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});

		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const changes: any[] = [];
			let allowAppends = true;
			const canAppendHashes: string[] = [];
			const source = await session.peers[0].open(store.clone(), {
				args: {
					replicate: false,
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: { rawExchangeHeads: true },
					keep: () => true,
					timeUntilRoleMaturity: 0,
				},
			});
			const target = await session.peers[1].open(store.clone(), {
				args: {
					replicate: { factor: 1 },
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					canAppend: (entry) => {
						canAppendHashes.push(entry.hash);
						return allowAppends;
					},
					onChange: (change) => {
						changes.push(change);
					},
					sync: { rawExchangeHeads: true },
					timeUntilRoleMaturity: 0,
				},
			});

			const entryCount = 3;
			const hashes: string[] = [];
			for (let i = 0; i < entryCount; i++) {
				const { entry } = await source.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}
			const collectRawMessage = async (forHashes: string[]) => {
				for await (const generated of createRawExchangeHeadsMessages(
					source.log.log,
					forHashes,
				)) {
					return generated as RawExchangeHeadsMessage;
				}
				throw new Error("Missing raw exchange heads message");
			};

			const sharedLog = target.log as any;
			const backbone = sharedLog._nativeBackbone;
			const nativePreparedJoinCommitSpy = sinon.spy(
				backbone.graph,
				"commitPreparedRawReceiveJoinBatch",
			);
			const nativeVerifiedPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedPreparedRawReceiveJoinBatch",
						)
					: undefined;
			const nativeVerifiedAllPreparedJoinCommitSpy =
				backbone.graph.commitVerifiedAllPreparedRawReceiveJoinBatch
					? sinon.spy(
							backbone.graph,
							"commitVerifiedAllPreparedRawReceiveJoinBatch",
						)
					: undefined;
			try {
				await target.log.onMessage(await collectRawMessage(hashes), {
					from: source.node.identity.publicKey,
				} as any);

				// the hook observed every entry and the entries committed
				expect(canAppendHashes).to.have.members(hashes);
				expect(target.log.log.length).to.equal(entryCount);
				const added = changes.flatMap((change) => change.added);
				expect(added.map((a: any) => a.entry.hash)).to.have.members(hashes);
				// the native join commit (which cannot run the hook) was not used
				expect(nativePreparedJoinCommitSpy.callCount).to.equal(0);
				expect(nativeVerifiedPreparedJoinCommitSpy?.callCount ?? 0).to.equal(
					0,
				);
				expect(
					nativeVerifiedAllPreparedJoinCommitSpy?.callCount ?? 0,
				).to.equal(0);

				// a rejecting hook keeps entries out of the log
				allowAppends = false;
				const rejectedHashes: string[] = [];
				for (let i = 0; i < entryCount; i++) {
					const { entry } = await source.add(uuid(), {
						meta: { next: [] },
					});
					rejectedHashes.push(entry.hash);
				}
				await target.log.onMessage(await collectRawMessage(rejectedHashes), {
					from: source.node.identity.publicKey,
				} as any);
				expect(target.log.log.length).to.equal(entryCount);
				for (const hash of rejectedHashes) {
					expect(canAppendHashes).to.include(hash);
				}
			} finally {
				nativeVerifiedAllPreparedJoinCommitSpy?.restore();
				nativeVerifiedPreparedJoinCommitSpy?.restore();
				nativePreparedJoinCommitSpy.restore();
			}
		} finally {
			await session.stop();
		}
	});

	it("encodes the fused sync payload byte-identical to the TS serialization", async () => {
		const session = await TestSession.disconnected(1, {
			indexer: (directory) => createRustIndexer(directory),
		});
		try {
			const store = await session.peers[0].open(new EventStore<string, any>(), {
				args: {
					replicate: { factor: 1 },
					setup: {
						domain: createReplicationDomainHash("u32"),
						type: "u32" as const,
						syncronizer: SimpleSyncronizer,
						name: "u32-simple-raw",
					},
					nativeGraph: true,
					nativeBackbone: { optional: false },
					sync: { rawExchangeHeads: true },
				} as any,
			});
			const hashes: string[] = [];
			for (let i = 0; i < 5; i++) {
				const { entry } = await store.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			// The TS path: borsh message built from JS block bytes, wrapped by
			// the RPC seal and PubSubData exactly like `rpc.send` would.
			let tsMessage: RawExchangeHeadsMessage | undefined;
			for await (const generated of createRawExchangeHeadsMessages(
				store.log.log,
				hashes,
			)) {
				expect(tsMessage).to.equal(undefined);
				tsMessage = generated as RawExchangeHeadsMessage;
			}
			expect(tsMessage).to.be.instanceOf(RawExchangeHeadsMessage);
			const topic = store.log.rpc.topic;
			const tsPayload = serialize(
				new PubSubData({
					topics: [topic],
					strict: true,
					data: serialize(
						new RequestV0({
							request: new DecryptedThing<Uint8Array>({
								data: serialize(tsMessage!),
							}),
						}),
					),
				}),
			);

			// The fused path: the same payload serialized inside wasm from the
			// native block store.
			const backbone = (store.log as any)._nativeBackbone;
			expect(backbone).to.exist;
			const plan = collectRawExchangeHeadSendPlan(store.log.log, hashes)!;
			expect(plan.hashes).to.deep.equal(
				tsMessage!.heads.map((head) => head.hash),
			);
			expect(plan.gidRefrences).to.deep.equal(
				tsMessage!.heads.map((head) => head.gidRefrences),
			);
			const byteLengths = backbone.syncSendBlockByteLengths(plan.hashes);
			expect(byteLengths).to.deep.equal(
				tsMessage!.heads.map((head) => head.bytes.byteLength),
			);
			const fusedPayload = backbone.encodeRawExchangeSyncPayload({
				topic,
				hashes: plan.hashes,
				gidRefrences: plan.gidRefrences,
			});
			expect(fusedPayload).to.exist;
			expect(
				Buffer.from(fusedPayload!).equals(Buffer.from(tsPayload)),
			).to.equal(true);

			// Missing native blocks make the encoder decline (callers fall back).
			expect(
				backbone.encodeRawExchangeSyncPayload({
					topic,
					hashes: ["missing-hash"],
					gidRefrences: [[]],
				}),
			).to.equal(undefined);
		} finally {
			await session.stop();
		}
	});

	it("fuses raw exchange-heads sync responses through the native payload encoder", async () => {
		const session = await TestSession.disconnected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});
		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const senderEvents: SyncProfileEvent[] = [];
			const openArgs = (events?: SyncProfileEvent[]) => ({
				replicate: { factor: 1 },
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				timeUntilRoleMaturity: 0,
				sync: {
					rawExchangeHeads: true,
					profile: events
						? (event: SyncProfileEvent) => events.push(event)
						: undefined,
				},
			});
			const db1 = await session.peers[0].open(store.clone(), {
				args: openArgs(senderEvents) as any,
			});
			const db2 = await session.peers[1].open(store.clone(), {
				args: openArgs() as any,
			});

			let tsRawMessages = 0;
			const send1 = db1.log.rpc.send.bind(db1.log.rpc);
			db1.log.rpc.send = async (message, options) => {
				if (message instanceof RawExchangeHeadsMessage) {
					tsRawMessages += 1;
				}
				return send1(message, options);
			};

			const entryCount = 10;
			const hashes: string[] = [];
			for (let i = 0; i < entryCount; i++) {
				const { entry } = await db1.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
			}

			await waitForResolved(() =>
				session.peers[0].dial(session.peers[1].getMultiaddrs()),
			);
			await waitForRawCapability(db1, db2);
			await (
				db1.log.syncronizer as SimpleSyncronizer<any>
			).onMaybeMissingHashes({
				hashes,
				targets: [db2.node.identity.publicKey.hashcode()],
			});
			await waitForResolved(
				() => {
					expect(db2.log.log.length).to.equal(entryCount);
				},
				{ timeout: 30_000, delayInterval: 100 },
			);

			// The response was serialized inside wasm and published pre-encoded:
			// no TS RawExchangeHeadsMessage and no JS block-byte materialization
			// on the send path.
			expect(tsRawMessages).to.equal(0);
			const fusedEvents = senderEvents.filter(
				(event) => event.name === "sharedLog.rawSend.fused",
			);
			expect(
				fusedEvents.reduce((sum, event) => sum + (event.entries ?? 0), 0),
			).to.equal(entryCount);
			expect(
				senderEvents.filter(
					(event) => event.name === "sharedLog.rawSend.jsBlockBytes",
				),
			).to.have.length(0);
			const exchangeEvents = senderEvents.filter(
				(event) => event.name === "simple.exchangeHeads",
			);
			expect(exchangeEvents.length).to.be.greaterThan(0);
			expect(
				exchangeEvents.every((event) => event.details?.fused === true),
			).to.equal(true);
		} finally {
			await session.stop();
		}
	});

	it("advertises raw capability and coalesces live appends into fused raw frames", async () => {
		const session = await TestSession.connected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const sandbox = sinon.createSandbox();
		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const senderEvents: SyncProfileEvent[] = [];
			const openArgs = (events?: SyncProfileEvent[]) => ({
				replicate: { factor: 1 },
				setup,
				nativeGraph: true,
				nativeBackbone: { optional: false },
				timeUntilRoleMaturity: 0,
				sync: {
					rawExchangeHeads: true,
					profile: events
						? (event: SyncProfileEvent) => events.push(event)
						: undefined,
				},
			});
			const db1 = await session.peers[0].open(store.clone(), {
				args: openArgs(senderEvents) as any,
			});
			const db2 = await session.peers[1].open(store.clone(), {
				args: openArgs() as any,
			});

			await db1.log.waitForReplicator(db2.node.identity.publicKey);
			await db2.log.waitForReplicator(db1.node.identity.publicKey);
			// One-shot capability advertisement from the subscribe flow: the
			// live raw path needs no per-request round trip.
			const peer2Hash = db2.node.identity.publicKey.hashcode();
			await waitForResolved(() => {
				expect(
					(db1.log as any).peerSupportsRawExchangeHeads(peer2Hash),
				).to.equal(true);
			});
			const liveSend = sandbox.spy(db1.log as any, "sendLiveRawGossipBatch");
			const fusedSend = sandbox.spy(
				db1.log as any,
				"sendFusedRawExchangeHeadsPlan",
			);

			// Bulk repair also emits rawSend.fused. Match actual fused calls to
			// live batches by their unchanged hash/recipient arrays instead.
			const getLiveFused = () => {
				const liveBatches = liveSend.getCalls().map((call) => call.args[0]);
				const calls = fusedSend
					.getCalls()
					.filter((call) =>
						liveBatches.some(
							(batch) =>
								call.args[0].hashes === batch.hashes &&
								call.args[1] === batch.to,
						),
					);
				expect(calls).to.have.length(liveBatches.length);
				return calls;
			};
			const waitForLiveFused = async (hashes: string[]) => {
				// Repair can arrive before a scheduled live flush, so wait for both.
				await waitForResolved(async () => {
					expect(
						getLiveFused().flatMap((call) => call.args[0].hashes),
					).to.have.members(hashes);
					expect(
						(await db2.log.log.toArray()).map((entry) => entry.hash),
					).to.have.members(hashes);
				});
				const sentMessages = await Promise.all(
					getLiveFused().map((call) => call.returnValue),
				);
				for (const messages of sentMessages) {
					expect(messages).to.be.a("number").and.greaterThan(0);
				}
				return sentMessages.reduce((sum, messages) => sum + messages, 0);
			};

			// A lone put flushes without waiting for more puts, even if repair wins.
			const first = await db1.add(uuid(), { meta: { next: [] } });
			expect(await waitForLiveFused([first.entry.hash])).to.equal(1);

			// A same-turn burst coalesces into fewer raw frames than entries.
			const burst = 8;
			const appended = await Promise.all(
				Array.from({ length: burst }, () =>
					db1.add(uuid(), { meta: { next: [] } }),
				),
			);
			const hashes = [first, ...appended].map(({ entry }) => entry.hash);
			expect(await waitForLiveFused(hashes)).to.be.lessThan(1 + burst);
			// Nothing took the plain live path and no entry block bytes
			// surfaced as JS values on the send path.
			expect(
				senderEvents.filter(
					(event) => event.name === "sharedLog.liveSend.plain",
				),
			).to.have.length(0);
			expect(
				senderEvents.filter(
					(event) => event.name === "sharedLog.rawSend.jsBlockBytes",
				),
			).to.have.length(0);
		} finally {
			sandbox.restore();
			await session.stop();
		}
	});

	it("keeps the plain live path for peers that never advertised raw capability", async () => {
		const session = await TestSession.connected(2, {
			indexer: (directory) => createRustIndexer(directory),
		});
		const releaseLive = pDefer<void>();
		try {
			const setup = {
				domain: createReplicationDomainHash("u32"),
				type: "u32" as const,
				syncronizer: SimpleSyncronizer,
				name: "u32-simple-raw",
			};
			const store = new EventStore<string, any>();
			const senderEvents: SyncProfileEvent[] = [];
			const db1 = await session.peers[0].open(store.clone(), {
				args: {
					replicate: { factor: 1 },
					setup,
					nativeGraph: true,
					nativeBackbone: { optional: false },
					timeUntilRoleMaturity: 0,
					sync: {
						rawExchangeHeads: true,
						profile: (event: SyncProfileEvent) => senderEvents.push(event),
					},
				} as any,
			});
			// The receiver never opts into raw sync, so it never advertises.
			const db2 = await session.peers[1].open(store.clone(), {
				args: {
					replicate: { factor: 1 },
					setup,
					timeUntilRoleMaturity: 0,
				} as any,
			});

			await db1.log.waitForReplicator(db2.node.identity.publicKey);
			await db2.log.waitForReplicator(db1.node.identity.publicKey);

			let plainExchangeMessages = 0;
			let rawExchangeMessages = 0;
			let plainBulkRequests = 0;
			let rawBulkRequests = 0;
			let holdingLive = false;
			let liveDelivered = false;
			let liveDeliveryError: unknown;
			const send1 = db1.log.rpc.send.bind(db1.log.rpc);
			db1.log.rpc.send = async (message, options) => {
				if (message instanceof ExchangeHeadsMessage) {
					plainExchangeMessages += 1;
					// Hold only the first live send. Simple repair has its own
					// dispatch signal and must remain able to deliver this entry.
					if (!holdingLive && !options?.signal) {
						holdingLive = true;
						await releaseLive.promise;
						try {
							return await send1(message, options);
						} catch (error) {
							liveDeliveryError = error;
							throw error;
						} finally {
							liveDelivered = true;
						}
					}
				} else if (message instanceof RawExchangeHeadsMessage) {
					rawExchangeMessages += 1;
				} else if (message instanceof ResponseMaybeSyncCapabilities) {
					rawBulkRequests += 1;
				} else if (message instanceof ResponseMaybeSync) {
					plainBulkRequests += 1;
				}
				return send1(message, options);
			};

			const entryCount = 4;
			const hashes: string[] = [];
			for (let i = 0; i < entryCount; i++) {
				const { entry } = await db1.add(uuid(), { meta: { next: [] } });
				hashes.push(entry.hash);
				if (i === 0) {
					await waitForResolved(() => expect(holdingLive).to.be.true);
					await (
						db1.log.syncronizer as SimpleSyncronizer<any>
					).onMaybeMissingHashes({
						hashes: [entry.hash],
						targets: [db2.node.identity.publicKey.hashcode()],
					});
				}
			}
			const repairMessages = () =>
				senderEvents
					.filter((event) => event.name === "simple.exchangeHeads")
					.reduce((sum, event) => sum + (event.messages ?? 0), 0);
			await waitForResolved(async () => {
				expect(
					(await db2.log.log.toArray()).map((entry) => entry.hash),
				).to.have.members(hashes);
				expect(repairMessages()).to.be.greaterThan(0);
			});

			releaseLive.resolve();
			await waitForResolved(() => expect(liveDelivered).to.be.true);
			expect(liveDeliveryError).to.equal(undefined);
			const liveEvents = senderEvents.filter(
				(event) => event.name === "sharedLog.liveSend.plain",
			);
			expect(liveEvents).to.have.length(entryCount);
			expect(
				liveEvents.every(
					(event) => event.messages === 1 && event.entries === 1,
				),
			).to.be.true;
			await waitForResolved(async () => {
				expect(plainExchangeMessages).to.equal(entryCount + repairMessages());
				expect(
					(await db2.log.log.toArray()).map((entry) => entry.hash),
				).to.have.members(hashes);
			});
			expect(rawExchangeMessages).to.equal(0);
			expect(
				senderEvents.filter(
					(event) => event.name === "sharedLog.rawSend.fused",
				),
			).to.have.length(0);
			expect(
				(db1.log as any).peerSupportsRawExchangeHeads(
					db2.node.identity.publicKey.hashcode(),
				),
			).to.equal(false);

			await (
				db2.log.syncronizer as SimpleSyncronizer<any>
			).onMaybeMissingHashes({
				hashes: ["legacy-bulk-fallback"],
				targets: [db1.node.identity.publicKey.hashcode()],
			});
			await waitForResolved(() => {
				expect(plainBulkRequests).to.equal(1);
			});
			expect(rawBulkRequests).to.equal(0);
		} finally {
			releaseLive.resolve();
			await session.stop();
		}
	});
});
