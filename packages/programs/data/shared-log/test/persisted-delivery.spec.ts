import { createStore } from "@peerbit/any-store";
import { calculateRawCid } from "@peerbit/blocks-interface";
import {
	Ed25519Keypair,
	Ed25519PublicKey,
	X25519Keypair,
	X25519PublicKey,
	X25519SecretKey,
	randomBytes,
} from "@peerbit/crypto";
import { toId } from "@peerbit/indexer-interface";
import { create as createSQLiteIndices } from "@peerbit/indexer-sqlite3";
import {
	type Entry,
	EntryType,
	LamportClock,
	ShallowEntry,
	ShallowMeta,
	Timestamp,
} from "@peerbit/log";
import { ClosedError } from "@peerbit/program";
import { AcknowledgeDelivery, SilentDelivery } from "@peerbit/stream-interface";
import { TestSession } from "@peerbit/test-utils";
import { AbortError, TimeoutError, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import fs from "fs/promises";
import os from "os";
import pDefer from "p-defer";
import path from "path";
import sinon from "sinon";
import { NoPeersError, PersistedDeliveryError } from "../src/errors.js";
import {
	EXCHANGE_HEADS_REPAIR_HINT,
	ExchangeHeadsMessage,
	RawExchangeHeadsMessage,
	SYNC_CAPABILITY_GROUPED_PERSISTED_ROOTS,
	SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
	SYNC_CAPABILITY_PIPELINED_PERSISTED_RECEIPTS,
	SYNC_CAPABILITY_PLAIN_ROOT_PAIRS,
	SYNC_CAPABILITY_PLAIN_SINGLETONS,
	SYNC_CAPABILITY_RAW_EXCHANGE_HEADS,
	SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM,
	SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM,
	SyncCapabilitiesMessage,
} from "../src/exchange-heads.js";
import {
	FullReplicationInfoV2Message,
	ReplicationInfoV2AppliedMessage,
	RequestReplicationInfoV2AppliedMessage,
} from "../src/replication.js";
import type { ExpectedConfirmation } from "../src/sync/expected-confirmations.js";
import {
	ConfirmEntriesMessage,
	RequestPersistedEntriesV1,
} from "../src/sync/messages.js";
import { PersistedReceiptBatcher } from "../src/sync/persisted-receipt-batcher.js";
import {
	GROUPED_ROOT_FRAME,
	PLAIN_SINGLETON_FRAME,
	PersistedRootTransfers,
	type RootTransferLane,
} from "../src/sync/persisted-root-transfers.js";
import {
	PERSISTED_TRANSFER_FRAME,
	PersistedTransferReceives,
} from "../src/sync/persisted-transfer-receives.js";
import { EventStore } from "./utils/stores/index.js";

describe("append delivery options — persisted receipts", function () {
	this.timeout(60_000);
	const planningRecords = (log: any, entries: any[]) =>
		entries.map((entry) => log.snapshotPersistedDeliveryPlanningEntry(entry));
	const allowPersistedReceiptFreshness = (log: any) =>
		sinon.stub(log._v2Send, "confirmLatestForPeer").resolves();

	let session: TestSession | undefined;
	let directory: string | undefined;

	const crashSafeDirectoryOptions = (directory: string) => ({
		directory,
		storage: {
			storeFactory: (storeDirectory?: string) => createStore(storeDirectory),
		},
		indexer: (indexDirectory?: string) => createSQLiteIndices(indexDirectory),
	});

	afterEach(async () => {
		sinon.restore();
		await session?.stop();
		session = undefined;
		if (directory) {
			await fs.rm(directory, { recursive: true, force: true });
			directory = undefined;
		}
	});

	const openPair = async (
		durable: boolean,
		receiverCanAppend?: () => boolean,
		nativeCoordinates?: boolean,
	) => {
		if (durable) {
			directory = await fs.mkdtemp(
				path.join(os.tmpdir(), "peerbit-persisted-delivery-"),
			);
			session = await TestSession.connected(2, [
				crashSafeDirectoryOptions(path.join(directory, "writer")),
				crashSafeDirectoryOptions(path.join(directory, "receiver")),
			]);
		} else {
			session = await TestSession.connected(2);
		}

		const coordinateOptions =
			nativeCoordinates === undefined
				? {}
				: {
						nativeGraph: nativeCoordinates,
						nativeRangePlanner: nativeCoordinates
							? { optional: false }
							: (false as const),
						nativeBackbone: nativeCoordinates
							? { optional: false }
							: (false as const),
						sync: { rawExchangeHeads: nativeCoordinates },
					};
		const writer = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				...coordinateOptions,
				replicas: { min: 2 },
				replicate: { offset: 0, factor: 1 },
				timeUntilRoleMaturity: 0,
			},
		});
		const receiver = await EventStore.open<EventStore<string, any>>(
			writer.address!,
			session.peers[1],
			{
				args: {
					...coordinateOptions,
					replicas: { min: 2 },
					replicate: { offset: 0, factor: 1 },
					timeUntilRoleMaturity: 0,
					canAppend: receiverCanAppend,
				},
			},
		);

		await writer.log.waitForReplicators({
			coverageThreshold: 1,
			roleAge: 0,
			timeout: 15_000,
		});
		await writer.log.waitForReplicator(receiver.node.identity.publicKey, {
			roleAge: 0,
			timeout: 15_000,
		});
		return { writer, receiver };
	};

	const waitForPersistedCapability = async (
		writer: EventStore<string, any>,
		receiver: EventStore<string, any>,
	) => {
		const receiverHash = receiver.node.identity.publicKey.hashcode();
		await waitForResolved(
			() => {
				const writerLog = writer.log as any;
				const receiverLog = receiver.log as any;
				const capabilities = writerLog._peerSyncCapabilities.get(receiverHash);
				expect(
					capabilities & SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
				).to.equal(SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS);
				for (const [hostLog, remote] of [
					[writerLog, receiver],
					[receiverLog, writer],
				] as const) {
					const peerHash = remote.node.identity.publicKey.hashcode();
					const peerSession = hostLog._peerSessions.current(peerHash);
					const senderTransportSession =
						hostLog._peerSyncCapabilitySessions.get(peerHash);
					expect(peerSession).to.exist;
					expect(senderTransportSession).to.not.equal(undefined);
					expect(
						hostLog._v2Receive.isCurrentActive({
							peerHash,
							peerSession,
							receiveEpoch: hostLog._peerSessions.receiveEpoch(peerHash),
							senderTransportSession,
						}),
					).to.equal(true);
				}
			},
			{ timeout: 15_000 },
		);
	};

	it("blocks a receipt after a reasonless rollback marker failure", async () => {
		const { receiver } = await openPair(true);
		const remote = receiver.log as any;
		const handle = { intent: { lowerMarkerCommitted: true } };
		const write = sinon
			.stub(remote, "writeNativeStrictDurableTransactionIntent")
			.callsFake(() => Promise.reject());
		try {
			const failed = await remote
				.markNativeStrictDurableTransactionRollback(handle)
				.then(
					() => false,
					(reason: unknown) => reason === undefined,
				);
			expect(failed).to.equal(true);
			expect(handle.intent.lowerMarkerCommitted).to.equal(true);
			const probe = sinon.spy(remote, "resolvePersistedReceiptStorage");
			const result = await remote
				.commitPersistedReceipts(
					[{ hashes: ["pending"], current: () => true }],
					new AbortController(),
				)
				.catch((error: unknown) => error);
			expect(probe.called).to.equal(false);
			expect(result).to.have.property("cause", undefined);
			expect(result.message).to.include("Native durable transaction recovery");
		} finally {
			write.restore();
			remote.clearNativeStrictDurableTransactionFailure();
		}
		remote.throwIfNativeDurableCommitFailed();
	});

	it("negotiates a pipelined probe but requires the receiver's strict barrier", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const remote = receiver.log as any;
		const peer = receiver.node.identity.publicKey.hashcode();
		expect(
			log._peerSyncCapabilities.get(peer) &
				SYNC_CAPABILITY_PIPELINED_PERSISTED_RECEIPTS,
		).not.to.equal(0);
		const { entry } = await writer.add("pipelined-durable", { target: "none" });
		const wait = sinon.spy(log, "waitForPersistedTransferAdmission");
		// Native write-through stores return a new barrier wrapper on each
		// resolution. Observe the actual receipt barrier, not the earlier
		// capability snapshot, and require successful completion.
		const resolve = remote.resolvePersistedReceiptStorage.bind(remote);
		let committed = false;
		const storage = sinon
			.stub(remote, "resolvePersistedReceiptStorage")
			.callsFake(() => {
				const current = resolve();
				if (!current) return current;
				const block = {
					...current.block,
					barrier: async () => {
						await current.block.barrier();
						committed = true;
					},
				};
				return {
					block,
					lower: current.lower === current.block ? block : current.lower,
					coordinate:
						current.coordinate === current.block ? block : current.coordinate,
				};
			});
		const frame = sinon.spy(PersistedTransferReceives.prototype, "begin");
		try {
			await writer.log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1 },
			});
			expect(wait.notCalled).to.equal(true);
			expect(frame.called).to.equal(true);
			expect(committed).to.equal(true);
			expect(await receiver.log.log.has(entry.hash)).to.equal(true);
		} finally {
			frame.restore();
			storage.restore();
			wait.restore();
		}
	});

	it("waits for the chunks of a large transfer and keeps nothing of them", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const entries: Entry<any>[] = [];
		for (let i = 0; i < 600; i++) {
			const { entry } = await writer.add(String(i), {
				target: "none",
				meta: { next: [] },
			});
			entries.push(entry);
		}
		const waits = sinon.spy(log, "waitForPersistedTransferAdmission");
		await writer.log.deliverPersistedEntries(entries, {
			target: "replicators",
			delivery: { reliability: "persisted", minAcks: 1 },
		});
		// A slow machine can need more time for a chunk than one wait lasts.
		expect(waits.callCount).to.be.greaterThanOrEqual(3);
		expect(await Promise.all(waits.returnValues)).to.include(true);
		const received = await receiver.log.log.hasMany(
			entries.map(({ hash }) => hash),
		);
		expect(received.size).to.equal(entries.length);
		expect(log._expectedConfirmations.size).to.equal(0);
	});

	it("exposes capability stages and wakes when the current session becomes capable", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const capabilities = log._peerSyncCapabilities.get(receiverHash);
		const transportSession = log._peerSyncCapabilitySessions.get(receiverHash);
		const capabilityTimestamp =
			log._peerSyncCapabilityTimestamps.get(receiverHash);
		expect(capabilities).to.be.a("number");
		expect(transportSession).to.be.a("bigint");
		expect(capabilityTimestamp).to.be.a("bigint");

		const active = sinon.stub(log._v2Receive, "isCurrentActive").returns(true);
		const confirmed = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.returns(true);
		const readinessEvents: string[] = [];
		const readinessDetailsFrozen: boolean[] = [];
		const onReadiness = (event: any) => {
			readinessEvents.push(event.detail.peerHash);
			readinessDetailsFrozen.push(Object.isFrozen(event.detail));
		};
		log.events.addEventListener("persisted-receipt:readiness", onReadiness);
		try {
			const ready = await log.getPersistedReceiptPeerReadiness(receiverKey);
			expect(ready.status).to.equal("ready");
			expect(Object.isFrozen(ready)).to.equal(true);

			log._peerSyncCapabilities.set(
				receiverHash,
				capabilities & ~SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
			);
			const oldPeer = await log.getPersistedReceiptPeerReadiness(receiverKey);
			expect(oldPeer).to.deep.include({
				status: "unsupported",
				reason: "persisted-receipts-unsupported",
			});
			expect(Object.isFrozen(oldPeer)).to.equal(true);

			log._peerSyncCapabilities.set(
				receiverHash,
				(capabilities | SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS) &
					~SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM,
			);
			expect(
				await log.getPersistedReceiptPeerReadiness(receiverKey),
			).to.deep.include({
				status: "unsupported",
				reason: "replication-confirmation-unsupported",
			});

			log._peerSyncCapabilities.set(receiverHash, capabilities);
			log._peerSyncCapabilitySessions.delete(receiverHash);
			log._peerSyncCapabilityTimestamps.delete(receiverHash);
			expect(
				await log.getPersistedReceiptPeerReadiness(receiverKey),
			).to.deep.include({
				status: "pending",
				reason: "capability-pending",
			});

			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				timeout: 5_000,
			});
			expect(
				log.observePeerSyncCapabilities({
					peerHash: receiverHash,
					capabilities,
					transportSession,
					timestamp: capabilityTimestamp + 1n,
				}),
			).to.equal(true);
			const restored = await wait;
			expect(restored.status).to.equal("ready");
			expect(Object.isFrozen(restored)).to.equal(true);
			expect(readinessEvents).to.include(receiverHash);
			expect(readinessDetailsFrozen.every(Boolean)).to.equal(true);
		} finally {
			log.events.removeEventListener(
				"persisted-receipt:readiness",
				onReadiness,
			);
			confirmed.restore();
			active.restore();
		}
	});

	it("keeps readiness snapshots compatible while exposing bounded opt-in diagnostics", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const unknownKey = (await Ed25519Keypair.create()).publicKey;
		const hashcode = sinon.spy(unknownKey, "hashcode");

		const defaultSnapshot =
			await writer.log.getPersistedReceiptPeerReadiness(unknownKey);
		expect(hashcode.calledOnce).to.equal(true);
		expect(defaultSnapshot).to.deep.equal({
			status: "pending",
			reason: "no-current-session",
		});
		expect("diagnostic" in defaultSnapshot).to.equal(false);

		const snapshot = await writer.log.getPersistedReceiptPeerReadiness(
			unknownKey,
			{ diagnostics: true },
		);
		expect(snapshot).to.deep.include({
			status: "pending",
			reason: "no-current-session",
		});
		expect(snapshot.diagnostic).to.deep.include({ version: 1, log: "open" });
		expect(snapshot.diagnostic?.session).to.deep.include({
			state: "absent",
			established: false,
			suspended: true,
		});
		expect(snapshot.diagnostic?.sender).to.deep.include({
			state: "absent",
			reason: "state-absent",
			confirmationWaiters: 0,
		});
		expect(snapshot.diagnostic?.receiver).to.deep.include({
			state: "absent",
			reason: "state-absent",
		});
		expect(Object.isFrozen(snapshot)).to.equal(true);
		expect(Object.isFrozen(snapshot.diagnostic)).to.equal(true);
		expect(Object.isFrozen(snapshot.diagnostic?.session)).to.equal(true);
		expect(Object.isFrozen(snapshot.diagnostic?.sender)).to.equal(true);
		expect(Object.isFrozen(snapshot.diagnostic?.receiver)).to.equal(true);
		expect(JSON.stringify(snapshot.diagnostic).length).to.be.lessThanOrEqual(
			2_048,
		);

		let timeoutError: Error | undefined;
		try {
			await writer.log.waitForPersistedReceiptPeerReadiness(unknownKey, {
				timeout: 5,
			});
		} catch (error) {
			timeoutError = error as Error;
		}
		expect(timeoutError).to.be.instanceOf(TimeoutError);
		expect(timeoutError?.message).to.include(
			"diagnostic: session=absent/none/suspended",
		);
		expect(timeoutError?.message.length).to.be.lessThanOrEqual(1_024);
	});

	it("diagnoses current unconfirmed state and a same-key replacement without exposing identities", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const peerSession = log._peerSessions.current(receiverHash);
		const capabilitySession = log._peerSyncCapabilitySessions.get(receiverHash);
		expect(peerSession).to.exist;
		expect(capabilitySession).to.be.a("bigint");
		await log._v2Send.drain();
		const sendState = log._v2Send._sendStates.get(receiverHash);
		expect(sendState).to.exist;
		const previousAppliedRevision = sendState.appliedRevision;
		sendState.appliedRevision = undefined;
		const nudgeConfirmations = sinon.stub(log._v2Send, "nudgeConfirmations");
		const confirmationController = new AbortController();
		const confirmation = log._v2Send.confirmLatestForPeer(
			{
				peerHash: receiverHash,
				peerSession,
				receiverTransportSession: capabilitySession,
			},
			{ timeout: 5_000, signal: confirmationController.signal },
		);
		try {
			const current = await log.getPersistedReceiptPeerReadiness(receiverKey, {
				diagnostics: true,
			});
			expect(current).to.deep.include({
				status: "pending",
				reason: "replication-confirmation-pending",
			});
			expect(current.diagnostic.session).to.deep.include({
				state: "current",
				phase: "open",
				established: true,
			});
			expect(current.diagnostic.sender).to.deep.include({
				state: "current",
				reason: "latest-unconfirmed",
				confirmationWaiters: 1,
				currentRevision: log._v2Send._revision.toString(),
			});
			expect(current.diagnostic.sender.oldestConfirmationAgeMs).to.be.within(
				0,
				5_000,
			);
			expect(current.diagnostic.receiver).to.deep.include({
				state: "current",
				reason: "active",
				phase: "active",
			});

			const replacementSession = {
				phase: "open",
				openingBarrierActive: false,
				isActive: () => true,
			};
			const replacementReceiveEpoch = {};
			const originalCurrent = log._peerSessions.current.bind(log._peerSessions);
			const originalReceiveEpoch = log._peerSessions.receiveEpoch.bind(
				log._peerSessions,
			);
			const currentSession = sinon
				.stub(log._peerSessions, "current")
				.callsFake((...args: unknown[]) => {
					const hash = args[0] as string;
					return hash === receiverHash
						? replacementSession
						: originalCurrent(hash);
				});
			const currentReceiveEpoch = sinon
				.stub(log._peerSessions, "receiveEpoch")
				.callsFake((...args: unknown[]) => {
					const hash = args[0] as string;
					return hash === receiverHash
						? replacementReceiveEpoch
						: originalReceiveEpoch(hash);
				});
			const active = sinon
				.stub(log._v2Receive, "isCurrentActive")
				.returns(true);
			try {
				const replacement = await log.getPersistedReceiptPeerReadiness(
					receiverKey,
					{
						diagnostics: true,
					},
				);
				expect(replacement.diagnostic.sender).to.deep.include({
					state: "stale",
					reason: "peer-session-mismatch",
				});
				expect(replacement.diagnostic.receiver).to.deep.include({
					state: "stale",
					reason: "peer-session-mismatch",
				});
				expect(JSON.stringify(replacement.diagnostic)).not.to.include(
					capabilitySession.toString(),
				);
				expect(
					JSON.stringify(replacement.diagnostic).length,
				).to.be.lessThanOrEqual(2_048);
			} finally {
				active.restore();
				currentReceiveEpoch.restore();
				currentSession.restore();
			}
		} finally {
			confirmationController.abort(new Error("diagnostic confirmation done"));
			await expect(confirmation).to.be.rejectedWith(
				"diagnostic confirmation done",
			);
			nudgeConfirmations.restore();
			sendState.appliedRevision = previousAppliedRevision;
		}
	});

	const assertReadinessRebind = async (
		wake: "event" | "unchanged Full" | "recovery tick" | "replicator loss",
	) => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		log.waitForReplicatorRequestIntervalMs = 50;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const oldSession = log._peerSessions.current(receiverHash);
		const oldReceiveEpoch = log._peerSessions.receiveEpoch(receiverHash);
		const oldTransportSession =
			log._peerSyncCapabilitySessions.get(receiverHash);
		const oldCapabilityTimestamp =
			log._peerSyncCapabilityTimestamps.get(receiverHash);
		const capabilities = log._peerSyncCapabilities.get(receiverHash);
		expect(oldSession).to.exist;
		expect(oldTransportSession).to.be.a("bigint");
		expect(oldCapabilityTimestamp).to.be.a("bigint");

		const newSession = { phase: "open", isActive: () => true };
		const newReceiveEpoch = {};
		const newTransportSession = oldTransportSession + 1n;
		let currentSession = oldSession;
		let currentReceiveEpoch = oldReceiveEpoch;
		const originalCurrent = log._peerSessions.current.bind(log._peerSessions);
		const originalReceiveEpoch = log._peerSessions.receiveEpoch.bind(
			log._peerSessions,
		);
		const current = sinon
			.stub(log._peerSessions, "current")
			.callsFake((...args: unknown[]) => {
				const peerHash = args[0] as string;
				return peerHash === receiverHash
					? currentSession
					: originalCurrent(peerHash);
			});
		const receiveEpoch = sinon
			.stub(log._peerSessions, "receiveEpoch")
			.callsFake((...args: unknown[]) => {
				const peerHash = args[0] as string;
				return peerHash === receiverHash
					? currentReceiveEpoch
					: originalReceiveEpoch(peerHash);
			});
		const advanceEpoch = sinon
			.stub(log._peerSessions, "advanceReceiveEpoch")
			.returns(newReceiveEpoch);
		const active = sinon
			.stub(log._v2Receive, "isCurrentActive")
			.callsFake(
				(properties: any) =>
					properties.peerSession === currentSession &&
					properties.receiveEpoch === currentReceiveEpoch,
			);
		const advanceRecovery = sinon.stub(log._v2Receive, "advanceRecovery");
		let replacementRearmed = false;
		const hasCurrentSendState = sinon
			.stub(log._v2Send, "hasCurrentStateForPeer")
			.callsFake(
				(target: any) =>
					target.peerSession === oldSession &&
					target.receiverTransportSession === oldTransportSession,
			);
		const rearmRemoteFull = sinon
			.stub(log._v2Receive, "reAdvertiseLocalCapabilityForRemoteFull")
			.callsFake((properties: any) => {
				if (
					properties.peerSession === newSession &&
					properties.receiveEpoch === newReceiveEpoch &&
					!properties.signal.aborted
				) {
					replacementRearmed = true;
					return true;
				}
				return false;
			});
		const latest = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.callsFake(
				(target: any) =>
					target.peerSession === newSession &&
					target.receiverTransportSession === newTransportSession &&
					replacementRearmed,
			);
		const oldConfirmationEntered = pDefer<AbortSignal>();
		const confirm = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.callsFake(async (...args: unknown[]) => {
				const target = args[0] as any;
				const options = args[1] as { signal: AbortSignal };
				if (target.peerSession === oldSession) {
					const { signal } = options;
					oldConfirmationEntered.resolve(signal);
					await new Promise<void>((resolve, reject) => {
						const onAbort = () => reject(signal.reason ?? new AbortError());
						if (signal.aborted) {
							onAbort();
							return;
						}
						signal.addEventListener("abort", onAbort, { once: true });
					});
					return;
				}
				if (target.peerSession === newSession) return;
				throw new Error("unexpected receipt generation");
			});
		try {
			const oldSnapshot =
				await log.getPersistedReceiptPeerReadiness(receiverKey);
			expect(oldSnapshot).to.deep.include({
				status: "pending",
				reason: "replication-confirmation-pending",
			});

			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				timeout: 5_000,
			});
			const oldConfirmationSignal = await oldConfirmationEntered.promise;
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(1);
			expect(
				log.observePeerSyncCapabilities({
					peerHash: receiverHash,
					capabilities,
					transportSession: oldTransportSession,
					timestamp: oldCapabilityTimestamp,
				}),
			).to.equal(true);
			expect(oldConfirmationSignal.aborted).to.equal(false);
			const unrelatedKey = (await Ed25519Keypair.create()).publicKey;
			log.events.dispatchEvent(
				new CustomEvent("replication:change", {
					detail: { publicKey: unrelatedKey },
				}),
			);
			expect(oldConfirmationSignal.aborted).to.equal(false);

			if (wake === "replicator loss") {
				log.uniqueReplicators.delete(receiverHash);
				await waitForResolved(
					() => expect(oldConfirmationSignal.aborted).to.equal(true),
					{ timeout: 500 },
				);
				const lost = await log.getPersistedReceiptPeerReadiness(receiverKey);
				expect(lost).to.deep.include({
					status: "pending",
					reason: "not-replicating",
				});
				log.uniqueReplicators.add(receiverHash);
			}
			currentSession = newSession;
			currentReceiveEpoch = newReceiveEpoch;
			log._peerSyncCapabilitySessions.set(receiverHash, newTransportSession);
			if (wake === "event") {
				log.advanceReplicationInfoRecoveryEpoch(receiverHash);
				expect(oldConfirmationSignal.aborted).to.equal(true);
			} else if (wake === "unchanged Full") {
				log.dispatchPersistedReceiptReadinessChange(receiverHash, true);
				expect(oldConfirmationSignal.aborted).to.equal(true);
			} else {
				// Recovery must inspect the authoritative generation even if its
				// transition event was coalesced or missed during confirmation.
				await waitForResolved(
					() => expect(oldConfirmationSignal.aborted).to.equal(true),
					{ timeout: 500 },
				);
			}

			const replacement = await wait;
			expect(replacement.status).to.equal("ready");
			expect(replacement.generation).not.to.equal(oldSnapshot.generation);
			expect(confirm.firstCall.args[0].peerSession).to.equal(oldSession);
			expect(
				latest
					.getCalls()
					.some(
						(call) =>
							call.args[0].peerSession === newSession &&
							call.args[0].receiverTransportSession === newTransportSession,
					),
			).to.equal(true);
			expect(
				rearmRemoteFull
					.getCalls()
					.some(
						(call) =>
							call.args[0].peerSession === newSession &&
							call.args[0].receiveEpoch === newReceiveEpoch,
					),
			).to.equal(true);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		} finally {
			confirm.restore();
			latest.restore();
			rearmRemoteFull.restore();
			hasCurrentSendState.restore();
			advanceRecovery.restore();
			active.restore();
			advanceEpoch.restore();
			receiveEpoch.restore();
			current.restore();
			log._peerSyncCapabilitySessions.set(receiverHash, oldTransportSession);
		}
	};
	for (const wake of [
		"event",
		"unchanged Full",
		"recovery tick",
		"replicator loss",
	] as const) {
		it(`rebinds a readiness waiter to a same-key replacement generation through ${wake}`, () =>
			assertReadinessRebind(wake));
	}

	it("follows a real same-key replacement while a quiet log waits", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const oldSession = log._peerSessions.current(receiverHash);
		const oldCapabilitySession =
			log._peerSyncCapabilitySessions.get(receiverHash);
		expect(oldSession).to.exist;
		expect(oldCapabilitySession).to.be.a("bigint");

		const originalLatest = log._v2Send.isLatestConfirmedForPeer.bind(
			log._v2Send,
		);
		const latest = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.callsFake((target: any) =>
				target.peerSession === oldSession ? false : originalLatest(target),
			);
		const originalConfirm = log._v2Send.confirmLatestForPeer.bind(log._v2Send);
		const oldConfirmationEntered = pDefer<AbortSignal>();
		const confirm = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.callsFake(async (target: any, options: any) => {
				if (target.peerSession !== oldSession) {
					return originalConfirm(target, options);
				}
				const signal = options.signal as AbortSignal;
				oldConfirmationEntered.resolve(signal);
				await new Promise<void>((resolve, reject) => {
					const onAbort = () => reject(signal.reason ?? new AbortError());
					if (signal.aborted) {
						onAbort();
						return;
					}
					signal.addEventListener("abort", onAbort, { once: true });
				});
			});
		try {
			const oldSnapshot =
				await writer.log.getPersistedReceiptPeerReadiness(receiverKey);
			expect(oldSnapshot).to.deep.include({
				status: "pending",
				reason: "replication-confirmation-pending",
			});
			const wait = writer.log.waitForPersistedReceiptPeerReadiness(
				receiverKey,
				{ timeout: 30_000 },
			);
			const oldConfirmationSignal = await oldConfirmationEntered.promise;

			await session!.peers[1].stop();
			await waitForResolved(
				() => expect(oldConfirmationSignal.aborted).to.equal(true),
				{ timeout: 5_000 },
			);
			await session!.peers[1].start();
			const replacement = await EventStore.open<EventStore<string, any>>(
				writer.address!,
				session!.peers[1],
				{
					args: {
						replicas: { min: 2 },
						replicate: { offset: 0, factor: 1 },
						timeUntilRoleMaturity: 0,
					},
				},
			);
			expect(replacement.node.identity.publicKey.equals(receiverKey)).to.equal(
				true,
			);
			await Promise.all([
				writer.waitFor(session!.peers[1].peerId),
				replacement.waitFor(session!.peers[0].peerId),
				writer.log.waitForReplicator(receiverKey, {
					eager: true,
					timeout: 15_000,
				}),
			]);
			await waitForPersistedCapability(writer, replacement);

			const ready = await wait;
			const replacementSession = log._peerSessions.current(receiverHash);
			const replacementCapabilitySession =
				log._peerSyncCapabilitySessions.get(receiverHash);
			expect(ready.status).to.equal("ready");
			expect(ready.generation).not.to.equal(oldSnapshot.generation);
			expect(replacementSession).to.exist.and.not.equal(oldSession);
			expect(replacementCapabilitySession).to.be.a("bigint");
			expect(replacementCapabilitySession).not.to.equal(oldCapabilitySession);
			expect(
				confirm
					.getCalls()
					.some((call) => call.args[0].peerSession === replacementSession),
			).to.equal(true);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		} finally {
			confirm.restore();
			latest.restore();
		}
	});

	it("keeps bounded recovery running behind one pending confirmation", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		log.waitForReplicatorRequestIntervalMs = 50;
		const latest = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.returns(false);
		const hasCurrent = sinon
			.stub(log._v2Send, "hasCurrentStateForPeer")
			.returns(false);
		const rearm = sinon
			.stub(log._v2Receive, "reAdvertiseLocalCapabilityForRemoteFull")
			.returns(true);
		const active = sinon.stub(log._v2Receive, "isCurrentActive").returns(true);
		let confirmationSignal: AbortSignal | undefined;
		const confirmationTimeouts: number[] = [];
		const confirm = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.callsFake(async (...args: unknown[]) => {
				const options = args[1] as {
					timeout: number;
					signal: AbortSignal;
				};
				confirmationSignal = options.signal;
				confirmationTimeouts.push(options.timeout);
				await new Promise<void>((resolve, reject) => {
					const onAbort = () =>
						reject(options.signal.reason ?? new AbortError());
					if (options.signal.aborted) {
						onAbort();
						return;
					}
					options.signal.addEventListener("abort", onAbort, { once: true });
				});
			});
		const nudge = sinon.spy(log, "nudgePersistedReceiptPeerReadiness");
		const clock = sinon.useFakeTimers({
			now: Date.now(),
			shouldClearNativeTimers: true,
		});
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				timeout: 180,
			});
			const rejected = expect(wait).to.be.rejectedWith(
				TimeoutError,
				"pending/replication-confirmation-pending",
			);
			await clock.tickAsync(0);
			expect(confirm.calledOnce).to.be.true;
			const initialNudges = nudge.callCount;
			const initialRearms = rearm.callCount;

			// A reserved inbound Full temporarily closes receive admission without
			// changing the peer/session or role. Keep the outbound query alive.
			active.returns(false);
			await clock.tickAsync(50);
			expect(confirm.calledOnce).to.be.true;
			expect(confirmationSignal?.aborted).to.be.false;
			active.returns(true);

			await clock.tickAsync(60);
			expect(confirm.calledOnce).to.be.true;
			expect(nudge.callCount).to.be.at.least(initialNudges + 2);
			expect(rearm.callCount).to.be.at.least(initialRearms + 1);
			expect(rearm.getCalls().every((call) => !call.args[0].signal.aborted)).to
				.be.true;
			expect(confirmationTimeouts).to.have.length(1);
			expect(confirmationTimeouts[0]).to.be.within(1, 180);

			await clock.tickAsync(70);
			await rejected;
			expect(confirmationSignal?.aborted).to.be.true;
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
			const settledNudges = nudge.callCount;
			const settledRearms = rearm.callCount;
			await clock.tickAsync(500);
			expect(nudge.callCount).to.equal(settledNudges);
			expect(rearm.callCount).to.equal(settledRearms);
		} finally {
			clock.restore();
			nudge.restore();
			active.restore();
			confirm.restore();
			rearm.restore();
			hasCurrent.restore();
			latest.restore();
		}
	});

	it("rearms a current sender only after its confirmation watchdog expires", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const peerSession = log._peerSessions.current(receiverHash);
		const receiveEpoch = log._peerSessions.receiveEpoch(receiverHash);
		const capabilitySession = log._peerSyncCapabilitySessions.get(receiverHash);
		expect(peerSession).to.exist;
		expect(capabilitySession).to.be.a("bigint");
		expect(
			log._v2Receive.isCurrentActive({
				peerHash: receiverHash,
				peerSession,
				receiveEpoch,
				senderTransportSession: capabilitySession,
			}),
		).to.equal(true);
		log.waitForReplicatorRequestIntervalMs = 50;

		let confirmed = false;
		const confirmation = pDefer<void>();
		const hasCurrent = sinon
			.stub(log._v2Send, "hasCurrentStateForPeer")
			.returns(true);
		const latest = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.callsFake(() => confirmed);
		const confirm = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.callsFake(async () => confirmation.promise);
		const rearm = sinon
			.stub(log._v2Receive, "reAdvertiseLocalCapabilityForRemoteFull")
			.callsFake((properties: any) => {
				expect(properties).to.include({
					peerHash: receiverHash,
					peerSession,
					receiveEpoch,
				});
				expect(properties.signal.aborted).to.equal(false);
				confirmed = true;
				confirmation.resolve();
				return true;
			});
		const clock = sinon.useFakeTimers({
			now: Date.now(),
			shouldClearNativeTimers: true,
		});
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				timeout: 1_000,
			});
			await clock.tickAsync(0);
			expect(confirm.calledOnce).to.equal(true);
			expect(rearm.notCalled).to.equal(true);

			await clock.tickAsync(49);
			expect(rearm.notCalled).to.equal(true);
			await clock.tickAsync(1);
			const ready = await wait;
			expect(ready.status).to.equal("ready");
			expect(rearm.calledOnce).to.equal(true);
			expect(confirm.calledOnce).to.equal(true);
			expect(hasCurrent.called).to.equal(true);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		} finally {
			clock.restore();
			rearm.restore();
			confirm.restore();
			latest.restore();
			hasCurrent.restore();
		}
	});

	it("does not diagnose internal pending checks or postpone current-sender rearm", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		log.waitForReplicatorRequestIntervalMs = 50;

		let confirmed = false;
		const hasCurrent = sinon
			.stub(log._v2Send, "hasCurrentStateForPeer")
			.returns(true);
		const latest = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.callsFake(() => confirmed);
		const confirm = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.callsFake(async (...args: unknown[]) => {
				if (confirmed) return;
				const signal = (args[1] as { signal: AbortSignal }).signal;
				await new Promise<void>((resolve, reject) => {
					const onAbort = () => reject(signal.reason ?? new AbortError());
					if (signal.aborted) {
						onAbort();
						return;
					}
					signal.addEventListener("abort", onAbort, { once: true });
				});
			});
		const rearmTimes: number[] = [];
		const rearm = sinon
			.stub(log._v2Receive, "reAdvertiseLocalCapabilityForRemoteFull")
			.callsFake(() => {
				rearmTimes.push(Date.now());
				confirmed = true;
				return true;
			});
		const diagnoseSender = sinon.spy(log._v2Send, "diagnosePeer");
		const diagnoseReceiver = sinon.spy(log._v2Receive, "diagnosePeer");
		const clock = sinon.useFakeTimers({
			now: Date.now(),
			shouldClearNativeTimers: true,
		});
		const startedAt = Date.now();
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				timeout: 1_000,
				diagnostics: true,
			});
			await clock.tickAsync(0);
			expect(confirm.calledOnce).to.equal(true);
			expect(diagnoseSender.notCalled).to.equal(true);
			expect(diagnoseReceiver.notCalled).to.equal(true);

			// Every event aborts the current confirmation and moves the recovery
			// timer. The exact-generation watchdog itself must keep its original
			// deadline, so the fifth event drives the mature rearm at 50 ms.
			for (let index = 0; index < 5; index++) {
				await clock.tickAsync(10);
				log.events.dispatchEvent(
					new CustomEvent("persisted-receipt:readiness", {
						detail: { peerHash: receiverHash },
					}),
				);
				await clock.tickAsync(0);
				if (index < 4) {
					expect(diagnoseSender.notCalled).to.equal(true);
					expect(diagnoseReceiver.notCalled).to.equal(true);
				}
			}

			const ready = await wait;
			expect(ready.status).to.equal("ready");
			expect(ready.diagnostic).to.exist;
			expect(diagnoseSender.calledOnce).to.equal(true);
			expect(diagnoseReceiver.calledOnce).to.equal(true);
			expect(confirm.callCount).to.be.greaterThan(1);
			expect(rearmTimes).to.deep.equal([startedAt + 50]);
			expect(hasCurrent.called).to.equal(true);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		} finally {
			clock.restore();
			diagnoseReceiver.restore();
			diagnoseSender.restore();
			rearm.restore();
			confirm.restore();
			latest.restore();
			hasCurrent.restore();
		}
	});

	it("keeps the readiness watchdog and deadline through unchanged Fulls without an Applied reply", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const key = receiver.node.identity.publicKey;
		const hash = key.hashcode();
		log.waitForReplicatorRequestIntervalMs = 50;
		await log._v2Send.drain();
		const state = log._v2Send._sendStates.get(hash);
		const applied = state.appliedRevision;
		state.appliedRevision = undefined;
		// Leave the real confirmation waiter pending without any wire progress.
		const nudge = sinon.stub(log._v2Send, "nudgeConfirmations");
		const confirm = sinon.spy(log._v2Send, "confirmLatestForPeer");
		const rearm = sinon
			.stub(log._v2Receive, "reAdvertiseLocalCapabilityForRemoteFull")
			.returns(true);
		const clock = sinon.useFakeTimers({
			now: Date.now(),
			shouldClearNativeTimers: true,
		});
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(key, {
				timeout: 125,
			});
			const rejected = expect(wait).to.be.rejectedWith(TimeoutError);
			await clock.tickAsync(0);
			const signal = confirm.firstCall.args[1].signal as AbortSignal;
			for (let ms = 10; ms <= 120; ms += 10) {
				await clock.tickAsync(10);
				log.dispatchPersistedReceiptReadinessChange(hash, true);
				expect(signal.aborted).to.be.false;
				expect(rearm.callCount).to.equal(Math.floor(ms / 50));
			}
			await clock.tickAsync(5);
			await rejected;
			expect(signal.aborted).to.be.true;
			expect(log._v2Send._confirmations.size).to.equal(0);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
			log.dispatchPersistedReceiptReadinessChange(hash, true);
			await clock.tickAsync(500);
			expect(confirm.calledOnce).to.be.true;
			expect(rearm.callCount).to.equal(2);
		} finally {
			clock.restore();
			rearm.restore();
			confirm.restore();
			nudge.restore();
			state.appliedRevision = applied;
		}
	});

	it("keeps simultaneous readiness queries live across repeated unchanged Fulls", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const pairs = [
			[writer, receiver],
			[receiver, writer],
		] as const;
		// Finish the initial handshake before exercising the steady generation.
		for (const [from, to] of pairs) {
			await from.log.waitForPersistedReceiptPeerReadiness(
				to.node.identity.publicKey,
				{ timeout: 15_000 },
			);
		}

		const directions = pairs.map(([from, to]) => {
			const log = from.log as any;
			const remote = to.log as any;
			const key = to.node.identity.publicKey;
			const hash = from.node.identity.publicKey.hashcode();
			const sender = log._v2Send;
			const state = sender._sendStates.get(key.hashcode());
			state.appliedRevision = undefined;
			// A watchdog rearm would replace the stream under test.
			sinon.stub(log._v2Receive, "reAdvertiseLocalCapabilityForRemoteFull");

			// Delay only the first real Applied reply and discard duplicates.
			// Return immediately so neither peer's receive lane waits on the test.
			const send = remote.rpc.send.bind(remote.rpc);
			let first: ReplicationInfoV2AppliedMessage | undefined;
			let release: (() => Promise<unknown>) | undefined;
			sinon.stub(remote.rpc, "send").callsFake(async (...args: any[]) => {
				if (!(args[0] instanceof ReplicationInfoV2AppliedMessage)) {
					return send(...args);
				}
				if (!first) {
					first = args[0];
					release = () => send(...args);
				}
				return [];
			});
			return {
				wait: (signal: AbortSignal) =>
					from.log.waitForPersistedReceiptPeerReadiness(key, {
						signal,
						timeout: 15_000,
					}),
				hasReply: () => !!first,
				reassert: async () => {
					const sequence = state.nextSequence;
					sender.enqueueState(state, {
						kind: "snapshot",
						revision: sender._revision,
					});
					await waitForResolved(() => {
						const received = remote._v2Receive._receiveStates.get(hash);
						expect(received.lastSequence >= sequence).to.equal(true);
					});
					// Commit precedes the readiness wake. Drain the apply lane before
					// checking whether that wake discarded the opposite query.
					await remote.withReplicationInfoApplyQueue(hash, async () => {});
					expect(state.applicationConfirmationRequest?.sequence).to.equal(
						first!.sequence,
					);
				},
				release: () => release!(),
			};
		});
		const stop = new AbortController();
		const waits = directions.map((direction) => direction.wait(stop.signal));
		const done = Promise.allSettled(waits);
		try {
			await waitForResolved(() =>
				expect(directions.every((direction) => direction.hasReply())).to.be.true,
			);
			for (let round = 0; round < 2; round++) {
				await Promise.all(directions.map((direction) => direction.reassert()));
			}
			await Promise.all(directions.map((direction) => direction.release()));
			for (const result of await Promise.all(waits)) {
				expect(result.status).to.equal("ready");
			}
		} finally {
			stop.abort();
			await done;
		}
	});

	it("rebuilds a current but unconfirmed sender through the exact V2 wire path", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("quiet-log-stale-confirmation", {
			target: "none",
		});
		const writerLog = writer.log as any;
		const receiverLog = receiver.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const peerSession = writerLog._peerSessions.current(receiverHash);
		const capabilitySession =
			writerLog._peerSyncCapabilitySessions.get(receiverHash);
		const initialState = writerLog._v2Send._sendStates.get(receiverHash);
		expect(peerSession).to.exist;
		expect(capabilitySession).to.be.a("bigint");
		expect(initialState).to.exist;
		expect(initialState.peerSession).to.equal(peerSession);
		expect(
			writerLog._v2Send.hasCurrentStateForPeer({
				peerHash: receiverHash,
				peerSession,
				receiverTransportSession: capabilitySession,
			}),
		).to.equal(true);
		writerLog.waitForReplicatorRequestIntervalMs = 50;

		// Keep the exact current sender state but remove its observed application
		// frontier. Its normal confirmation worker remains live; only responses for
		// this old binding are withheld so the watchdog must perform the wire rearm.
		initialState.appliedRevision = undefined;
		const originalAcceptApplied = writerLog._v2Send.acceptApplied.bind(
			writerLog._v2Send,
		);
		let withheldOldApplied = 0;
		const acceptApplied = sinon
			.stub(writerLog._v2Send, "acceptApplied")
			.callsFake((message: any, properties: any) => {
				if (writerLog._v2Send._sendStates.get(receiverHash) === initialState) {
					withheldOldApplied++;
					return false;
				}
				return originalAcceptApplied(message, properties);
			});
		const writerSend = sinon.spy(writerLog.rpc, "send");
		const receiverSend = sinon.spy(receiverLog.rpc, "send");
		const advanceRecovery = sinon.spy(
			receiverLog._v2Receive,
			"advanceRecovery",
		);
		const acceptRequest = sinon.spy(writerLog._v2Send, "acceptRequest");
		try {
			expect(
				await writer.log.getPersistedReceiptPeerReadiness(receiverKey, {
					entries: [entry],
					replicas: 2,
				}),
			).to.deep.include({
				status: "pending",
				reason: "replication-confirmation-pending",
			});

			const ready = await writer.log.waitForPersistedReceiptPeerReadiness(
				receiverKey,
				{ entries: [entry], replicas: 2, timeout: 15_000 },
			);
			const replacementState = writerLog._v2Send._sendStates.get(receiverHash);
			expect(ready.status).to.equal("ready");
			expect(withheldOldApplied).to.be.greaterThan(0);
			expect(advanceRecovery.called).to.equal(true);
			expect(acceptRequest.called).to.equal(true);
			expect(replacementState).to.exist.and.not.equal(initialState);
			expect(initialState.controller.signal.aborted).to.equal(true);
			expect(
				writerSend.getCalls().some((call) => {
					const message = call.args[0];
					return (
						message instanceof SyncCapabilitiesMessage &&
						(message.capabilities &
							SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM) !==
							0
					);
				}),
			).to.equal(true);
			expect(
				writerSend
					.getCalls()
					.some((call) => call.args[0] instanceof FullReplicationInfoV2Message),
			).to.equal(true);
			expect(
				writerSend
					.getCalls()
					.some(
						(call) =>
							call.args[0] instanceof RequestReplicationInfoV2AppliedMessage,
					),
			).to.equal(true);
			expect(
				receiverSend
					.getCalls()
					.some(
						(call) => call.args[0] instanceof ReplicationInfoV2AppliedMessage,
					),
			).to.equal(true);

			await writer.log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
				},
			});
			expect(await receiver.log.log.has(entry.hash)).to.equal(true);
		} finally {
			acceptRequest.restore();
			advanceRecovery.restore();
			receiverSend.restore();
			writerSend.restore();
			acceptApplied.restore();
		}
	});

	it("recovers a failed opening barrier through a fresh subscriber snapshot", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = writer.log as any;
		const remote = (await Ed25519Keypair.create()).publicKey;
		const remoteHash = remote.hashcode();
		const firstTransportSession = 41n;
		const replacementTransportSession = 42n;
		const subscribeEvent = (transportSession: bigint) =>
			({
				detail: {
					from: remote,
					topics: [log.topic],
					session: transportSession,
				},
			}) as any;
		const drain = sinon.stub(log, "drainPeerReceiveHandlers");
		drain.onFirstCall().rejects(new Error("forced opening-barrier failure"));
		drain.onSecondCall().resolves();
		const send = sinon.stub(log.rpc, "send").resolves([] as any);

		await expect(
			log._onSubscription(subscribeEvent(firstTransportSession)),
		).to.be.rejectedWith("forced opening-barrier failure");
		const failedSession = log._peerSessions.current(remoteHash);
		expect(failedSession?.phase).to.equal("opening");
		expect(failedSession?.openingBarrierActive).to.equal(false);
		expect(log._peerSessions.isReplicationInfoBlocked(remoteHash)).to.equal(
			true,
		);

		log.uniqueReplicators.add(remoteHash);
		const active = sinon.stub(log._v2Receive, "isCurrentActive").returns(true);
		const confirmed = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.returns(true);
		let replacementSession: any;
		const requestSubscribers = sinon
			.stub(log.node.services.pubsub, "requestSubscribers")
			.callsFake(async () => {
				await log._onSubscription(subscribeEvent(replacementTransportSession));
				replacementSession = log._peerSessions.current(remoteHash);
				log._peerSyncCapabilities.set(
					remoteHash,
					SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS |
						SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM,
				);
				log._peerSyncCapabilitySessions.set(
					remoteHash,
					replacementTransportSession,
				);
				log._peerSyncCapabilityTimestamps.set(remoteHash, 1n);
				log.dispatchPersistedReceiptReadinessChange(remoteHash);
			});
		try {
			const ready = await log.waitForPersistedReceiptPeerReadiness(remote, {
				timeout: 2_000,
			});
			expect(ready.status).to.equal("ready");
			expect(requestSubscribers.calledOnceWith(log.topic, remote)).to.equal(
				true,
			);
			expect(replacementSession).not.to.equal(failedSession);
			expect(replacementSession?.phase).to.equal("open");
			expect(log._peerSessions.isReplicationInfoBlocked(remoteHash)).to.equal(
				false,
			);
		} finally {
			requestSubscribers.restore();
			confirmed.restore();
			active.restore();
			send.restore();
			drain.restore();
		}
	});

	it("rechecks a fresh per-entry leader plan after a coalesced role change", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("readiness-leader-replacement", {
			target: "none",
		});
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const firstPlanEntered = pDefer<void>();
		const releaseFirstPlan = pDefer<void>();
		let planningCalls = 0;
		const leaders = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake(async () => {
				planningCalls++;
				if (planningCalls === 1) {
					firstPlanEntered.resolve();
					await releaseFirstPlan.promise;
					return new Map([[receiverHash, {}]]);
				}
				return new Map([[receiverHash, {}]]);
			});
		const confirmed = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.returns(true);
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				entries: [entry],
				replicas: 1,
				timeout: 5_000,
			});
			await firstPlanEntered.promise;
			log.events.dispatchEvent(
				new CustomEvent("replication:change", {
					detail: { publicKey: receiverKey },
				}),
			);
			releaseFirstPlan.resolve();

			const ready = await wait;
			expect(ready.status).to.equal("ready");
			expect(leaders.callCount).to.be.greaterThanOrEqual(2);
			expect(
				leaders
					.getCalls()
					.every((call) => call.args[2]?.freshLeaderPlan === true),
			).to.equal(true);
		} finally {
			confirmed.restore();
			leaders.restore();
		}
	});

	it("skips stale confirmation work after a wake during inspection", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("readiness-confirmation-recheck", {
			target: "none",
		});
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const firstPlanEntered = pDefer<void>();
		const releaseFirstPlan = pDefer<void>();
		let planningCalls = 0;
		const leaders = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake(async () => {
				planningCalls++;
				if (planningCalls === 1) {
					firstPlanEntered.resolve();
					await releaseFirstPlan.promise;
				}
				return new Map([[receiverHash, {}]]);
			});
		const confirmed = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.callsFake(() => planningCalls >= 2);
		const confirm = sinon.stub(log._v2Send, "confirmLatestForPeer").resolves();
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				entries: [entry],
				replicas: 1,
				timeout: 5_000,
			});
			await firstPlanEntered.promise;
			log.dispatchPersistedReceiptReadinessChange(receiverHash);
			releaseFirstPlan.resolve();

			const ready = await wait;
			expect(ready.status).to.equal("ready");
			expect(leaders.callCount).to.equal(2);
			expect(confirm.called).to.equal(false);
		} finally {
			releaseFirstPlan.resolve();
			confirm.restore();
			confirmed.restore();
			leaders.restore();
		}
	});

	it("stops an in-flight readiness inspection after caller cancellation", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("cancel-readiness-planner", {
			target: "none",
		});
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const plannerEntered = pDefer<void>();
		const releasePlanner = pDefer<void>();
		const leaders = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake(async () => {
				plannerEntered.resolve();
				await releasePlanner.promise;
				return new Map([[receiverHash, {}]]);
			});
		const nudge = sinon.stub(log, "nudgePersistedReceiptPeerReadiness");
		const controller = new AbortController();
		try {
			const wait = log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				entries: [entry, entry],
				replicas: 1,
				signal: controller.signal,
				timeout: 5_000,
			});
			await plannerEntered.promise;
			controller.abort(new Error("cancel in-flight readiness"));
			await expect(wait).to.be.rejectedWith("cancel in-flight readiness");
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);

			releasePlanner.resolve();
			await new Promise((resolve) => setTimeout(resolve, 0));
			expect(leaders.callCount).to.equal(1);
			expect(nudge.called).to.equal(false);
		} finally {
			releasePlanner.resolve();
			nudge.restore();
			leaders.restore();
		}
	});

	it("does not publish readiness after the deadline elapses inside planning", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("deadline-readiness-planner", {
			target: "none",
		});
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const baseNow = Date.now();
		let now = baseNow;
		const dateNow = sinon.stub(Date, "now").callsFake(() => now);
		const leaders = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake(async () => {
				now = baseNow + 10;
				return new Map([[receiverHash, {}]]);
			});
		const confirmed = sinon
			.stub(log._v2Send, "isLatestConfirmedForPeer")
			.returns(true);
		try {
			await expect(
				log.waitForPersistedReceiptPeerReadiness(receiverKey, {
					entries: [entry],
					replicas: 1,
					timeout: 5,
				}),
			).to.be.rejectedWith(
				TimeoutError,
				"Timeout waiting for persisted-receipt readiness",
			);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		} finally {
			confirmed.restore();
			leaders.restore();
			dateNow.restore();
		}
	});

	it("validates replica bounds before consulting an absent peer", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const unknownKey = (await Ed25519Keypair.create()).publicKey;
		const candidate = sinon.spy(log, "persistedReceiptReadinessCandidate");
		const nudge = sinon.stub(log, "nudgePersistedReceiptPeerReadiness");
		try {
			await expect(
				log.getPersistedReceiptPeerReadiness(unknownKey, { replicas: 101 }),
			).to.be.rejectedWith("Higher replication degree than 100");
			expect(candidate.called).to.equal(false);

			await expect(
				log.waitForPersistedReceiptPeerReadiness(unknownKey, {
					replicas: 101,
					timeout: 1_000,
				}),
			).to.be.rejectedWith("Higher replication degree than 100");
			expect(candidate.called).to.equal(false);
			expect(nudge.called).to.equal(false);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		} finally {
			nudge.restore();
			candidate.restore();
		}
	});

	it("makes a quiet one-entry log receipt-ready before persisted delivery", async () => {
		const { writer, receiver } = await openPair(true);
		const receiverKey = receiver.node.identity.publicKey;
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 15_000,
		});
		const { entry } = await writer.add("quiet-log-entry", { target: "none" });
		const ready = await writer.log.waitForPersistedReceiptPeerReadiness(
			receiverKey,
			{ entries: [entry], replicas: 2, timeout: 15_000 },
		);
		expect(ready.status).to.equal("ready");

		await writer.log.deliverPersistedEntries([entry], {
			target: "replicators",
			delivery: {
				reliability: "persisted",
				minAcks: 1,
				timeout: 15_000,
			},
		});
		expect(await receiver.log.log.has(entry.hash)).to.equal(true);
	});

	it("ACKs steady capability grants but sends transient rearm hints silently", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const peerSession = log._peerSessions.current(receiverHash);
		const receiveEpoch = log._peerSessions.receiveEpoch(receiverHash);
		expect(peerSession).to.exist;

		const send = sinon.stub(log.rpc, "send").resolves();
		const signal = new AbortController().signal;
		try {
			await log.advertiseReplicationInfoV2ReceiveCapability({
				target: receiverKey,
				peerSession,
				receiveEpoch,
				signal,
			});
			await log.advertiseReplicationInfoV2ReceiveCapability({
				target: receiverKey,
				peerSession,
				receiveEpoch,
				signal,
				requestRemoteFullRearm: true,
			});

			expect(send.callCount).to.equal(2);
			expect(send.firstCall.args[1].mode).to.be.instanceOf(AcknowledgeDelivery);
			expect(send.secondCall.args[1].mode).to.be.instanceOf(SilentDelivery);
			expect(
				(send.firstCall.args[0] as SyncCapabilitiesMessage).capabilities &
					SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM,
			).to.equal(0);
			expect(
				(send.secondCall.args[0] as SyncCapabilitiesMessage).capabilities &
					SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM,
			).to.equal(SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM);
		} finally {
			send.restore();
		}
	});

	it("repairs missing outbound state after preflight before persisted delivery", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 5_000,
		});
		const { entry } = await writer.add("sender-disappeared-after-preflight", {
			target: "none",
		});
		const log = writer.log as any;
		await log._v2Send.drain();
		log._v2Send.clearPeer(receiverHash);
		expect(log.persistedReceiptPeerSession(receiverHash)).to.exist;
		expect(log._v2Send._sendStates.has(receiverHash)).to.be.false;

		await writer.log.deliverPersistedEntries([entry], {
			target: "replicators",
			delivery: { reliability: "persisted", minAcks: 1, timeout: 5_000 },
		});
		expect(await receiver.log.log.has(entry.hash)).to.be.true;
		expect(log._v2Send._sendStates.has(receiverHash)).to.be.true;
	});

	it("recovers an absent receive state during persisted delivery without another preflight", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 5_000,
		});
		const { entry } = await writer.add("receipt-recover-absent-receive", {
			target: "none",
		});
		const log = writer.log as any;
		await log._v2Send.drain();
		await (receiver.log as any)._v2Send.drain();
		const oldReceive = log._v2Receive._receiveStates.get(receiverHash);
		expect(oldReceive.phase).to.equal("active");
		// Retain the signed capability, exact open session and local grant. Only
		// the receive coordinator state is absent; recovery uses the real V2 wire.
		log._v2Receive.clearState(oldReceive);
		expect(log.persistedReceiptPeerSession(receiverHash)).to.be.undefined;
		expect(
			await writer.log.getPersistedReceiptPeerReadiness(receiverKey),
		).to.deep.include({
			status: "pending",
			reason: "replication-state-pending",
		});
		const nudge = sinon.spy(log, "nudgePersistedReceiptPeerReadiness");
		const disabledRecovery = sinon
			.stub(log, "waitForPersistedReceiptPeerReadiness")
			.rejects(new AbortError("negative control: delivery recovery disabled"));
		try {
			await expect(
				writer.log.deliverPersistedEntries([entry], {
					target: "replicators",
					delivery: { reliability: "persisted", minAcks: 1, timeout: 150 },
				}),
			).to.be.rejectedWith(PersistedDeliveryError);
			expect(nudge.called).to.be.false;
		} finally {
			disabledRecovery.restore();
		}
		await writer.log.deliverPersistedEntries([entry], {
			target: "replicators",
			delivery: { reliability: "persisted", minAcks: 1, timeout: 5_000 },
		});
		expect(nudge.called).to.be.true;
		expect(log._v2Receive._receiveStates.get(receiverHash)).not.to.equal(
			oldReceive,
		);
		expect(log.persistedReceiptPeerSession(receiverHash)).to.exist;
		expect(await receiver.log.log.has(entry.hash)).to.be.true;
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		expect(log._v2Send._confirmations.size).to.equal(0);
	});

	it("rearms a current unconfirmed sender during persisted delivery", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		log.waitForReplicatorRequestIntervalMs = 50;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 5_000,
		});
		const { entry } = await writer.add("receipt-recover-current-unconfirmed", {
			target: "none",
		});
		await log._v2Send.drain();
		const oldSender = log._v2Send._sendStates.get(receiverHash);
		oldSender.appliedRevision = undefined;
		const originalAccept = log._v2Send.acceptApplied.bind(log._v2Send);
		let withheld = 0;
		const accept = sinon
			.stub(log._v2Send, "acceptApplied")
			.callsFake((message: any, properties: any) => {
				if (log._v2Send._sendStates.get(receiverHash) === oldSender) {
					withheld++;
					return false;
				}
				return originalAccept(message, properties);
			});
		const rearm = sinon.spy(
			log._v2Receive,
			"reAdvertiseLocalCapabilityForRemoteFull",
		);
		try {
			const disabledRecovery = sinon
				.stub(log, "waitForPersistedReceiptPeerReadiness")
				.rejects(
					new AbortError("negative control: delivery recovery disabled"),
				);
			try {
				await expect(
					writer.log.deliverPersistedEntries([entry], {
						target: "replicators",
						delivery: { reliability: "persisted", minAcks: 1, timeout: 150 },
					}),
				).to.be.rejectedWith(PersistedDeliveryError);
				expect(rearm.called).to.be.false;
			} finally {
				disabledRecovery.restore();
			}
			await writer.log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1, timeout: 5_000 },
			});
			expect(withheld).to.be.greaterThan(0);
			expect(rearm.called).to.be.true;
			expect(log._v2Send._sendStates.get(receiverHash)).not.to.equal(oldSender);
			expect(oldSender.controller.signal.aborted).to.be.true;
			expect(await receiver.log.log.has(entry.hash)).to.be.true;
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
			expect(log._v2Send._confirmations.size).to.equal(0);
		} finally {
			accept.restore();
		}
	});

	it("does no recovery lookup or preflight work for a confirmed receipt peer", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const receiverKey = receiver.node.identity.publicKey;
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 5_000,
		});
		const { entry } = await writer.add("receipt-recovery-hot-path", {
			target: "none",
		});
		const log = writer.log as any;
		await log._v2Send.drain();
		const lookup = sinon.spy(log, "_resolvePublicKeyFromHash");
		const readiness = sinon.spy(log, "waitForPersistedReceiptPeerReadiness");
		await writer.log.deliverPersistedEntries([entry], {
			target: "replicators",
			delivery: { reliability: "persisted", minAcks: 1, timeout: 5_000 },
		});
		expect(lookup.called).to.be.false;
		expect(readiness.called).to.be.false;
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
	});

	it("cancels persisted delivery behind an active recovery waiter", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 5_000,
		});
		const { entry } = await writer.add("receipt-recovery-cancel-active", {
			target: "none",
		});
		const log = writer.log as any;
		await log._v2Send.drain();
		log._v2Receive.clearState(log._v2Receive._receiveStates.get(receiverHash));
		const entered = pDefer<void>();
		const originalReadiness =
			log.waitForPersistedReceiptPeerReadiness.bind(log);
		const readiness = sinon
			.stub(log, "waitForPersistedReceiptPeerReadiness")
			.callsFake((key: any, options: any) => {
				const result = originalReadiness(key, options);
				entered.resolve();
				return result;
			});
		const controller = new AbortController();
		const cancellation = new Error("cancel active receipt recovery");
		const outcome = writer.log
			.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
					signal: controller.signal,
				},
			})
			.catch((error: unknown) => error);
		await entered.promise;
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(1);
		controller.abort(cancellation);
		const failure = await outcome;
		expect(failure).to.be.instanceOf(PersistedDeliveryError);
		expect((failure as PersistedDeliveryError).cause).to.equal(cancellation);
		expect(readiness.callCount).to.equal(1);
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		expect(log._v2Send._confirmations.size).to.equal(0);
	});

	it("follows a real replacement session during persisted delivery recovery", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const log = writer.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
			timeout: 5_000,
		});
		const { entry } = await writer.add("receipt-recover-replacement", {
			target: "none",
		});
		await log._v2Send.drain();
		const oldSession = log._peerSessions.current(receiverHash);
		const oldSender = log._v2Send._sendStates.get(receiverHash);
		oldSender.appliedRevision = undefined;
		const entered = pDefer<void>();
		const originalAccept = log._v2Send.acceptApplied.bind(log._v2Send);
		const accept = sinon
			.stub(log._v2Send, "acceptApplied")
			.callsFake((message: any, properties: any) => {
				if (log._peerSessions.current(receiverHash) === oldSession) {
					entered.resolve();
					return false;
				}
				return originalAccept(message, properties);
			});
		const controller = new AbortController();
		const delivery = writer.log.deliverPersistedEntries([entry], {
			target: "replicators",
			delivery: {
				reliability: "persisted",
				minAcks: 1,
				timeout: 15_000,
				signal: controller.signal,
			},
		});
		// Observe immediately so a failure cannot become an unhandled rejection
		// while the real same-identity restart is being driven.
		const outcome = delivery.then(
			() => undefined,
			(error: unknown) => error,
		);
		try {
			await entered.promise;
			await session!.peers[1].stop();
			await session!.peers[1].start();
			const replacement = await EventStore.open<EventStore<string, any>>(
				writer.address!,
				session!.peers[1],
				{
					args: {
						replicas: { min: 2 },
						replicate: { offset: 0, factor: 1 },
						timeUntilRoleMaturity: 0,
					},
				},
			);
			await Promise.all([
				writer.waitFor(session!.peers[1].peerId),
				replacement.waitFor(session!.peers[0].peerId),
			]);
			expect(await outcome).to.equal(undefined);
			expect(log._peerSessions.current(receiverHash)).not.to.equal(oldSession);
			expect(replacement.node.identity.publicKey.equals(receiverKey)).to.be
				.true;
			expect(await replacement.log.log.has(entry.hash)).to.be.true;
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
			expect(log._v2Send._confirmations.size).to.equal(0);
		} finally {
			controller.abort();
			await outcome;
			accept.restore();
		}
	});

	for (const reason of [
		"missing-key",
		"wrong-key",
		"unsupported",
		"stale",
	] as const) {
		it(`keeps persisted delivery recovery fail closed for ${reason}`, async () => {
			const { writer, receiver } = await openPair(true);
			await waitForPersistedCapability(writer, receiver);
			const log = writer.log as any;
			const receiverKey = receiver.node.identity.publicKey;
			const receiverHash = receiverKey.hashcode();
			await writer.log.waitForPersistedReceiptPeerReadiness(receiverKey, {
				timeout: 5_000,
			});
			const { entry } = await writer.add(`receipt-recover-${reason}`, {
				target: "none",
			});
			await log._v2Send.drain();
			await (receiver.log as any)._v2Send.drain();
			const capabilities = log._peerSyncCapabilities.get(receiverHash);
			const capabilitySession =
				log._peerSyncCapabilitySessions.get(receiverHash);
			const receiveState = log._v2Receive._receiveStates.get(receiverHash);
			const observed = sinon
				.stub(log, "observePeerSyncCapabilities")
				.returns(false);
			if (reason === "unsupported") {
				log._peerSyncCapabilities.set(
					receiverHash,
					capabilities & ~SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
				);
			} else if (reason === "stale") {
				log._peerSyncCapabilitySessions.set(
					receiverHash,
					capabilitySession + 1n,
				);
			} else {
				log._v2Receive.clearState(receiveState);
				sinon
					.stub(log, "_resolvePublicKeyFromHash")
					.resolves(
						reason === "missing-key"
							? undefined
							: (await Ed25519Keypair.create()).publicKey,
					);
			}
			const request = sinon.spy(log.rpc, "request");
			const readiness = sinon.spy(log, "waitForPersistedReceiptPeerReadiness");
			try {
				expect(log.persistedReceiptPeerSession(receiverHash)).to.be.undefined;
				await expect(
					writer.log.deliverPersistedEntries([entry], {
						target: "replicators",
						delivery: { reliability: "persisted", minAcks: 1, timeout: 150 },
					}),
				).to.be.rejectedWith(PersistedDeliveryError);
				expect(
					request
						.getCalls()
						.some((call) => call.args[0] instanceof RequestPersistedEntriesV1),
				).to.be.false;
				if (reason === "missing-key" || reason === "wrong-key") {
					expect(readiness.called).to.be.false;
				}
				expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
				expect(log._v2Send._confirmations.size).to.equal(0);
			} finally {
				observed.restore();
				log._peerSyncCapabilities.set(receiverHash, capabilities);
				log._peerSyncCapabilitySessions.set(receiverHash, capabilitySession);
			}
		});
	}

	for (const stop of ["cancel", "timeout"] as const) {
		it(`bounds pending key lookups and suppresses late recovery after ${stop}`, async () => {
			session = await TestSession.disconnected(1);
			const writer = await session.peers[0].open(new EventStore<string, any>());
			const { entry } = await writer.add("receipt-recovery-key-bound", {
				target: "none",
			});
			const log = writer.log as any;
			const keys = await Promise.all(
				Array.from({ length: 12 }, () => Ed25519Keypair.create()),
			);
			const leaders = new Map(
				keys.map((key) => [key.publicKey.hashcode(), {}]),
			);
			sinon.stub(log, "findLeadersFromEntry").resolves(leaders);
			sinon.stub(log, "persistedReceiptPeerSession").returns(undefined);
			const lookups = new Map<string, ReturnType<typeof pDefer<any>>>();
			const lookup = sinon
				.stub(log, "_resolvePublicKeyFromHash")
				.callsFake((peer: any) => {
					const pending = pDefer<any>();
					lookups.set(peer, pending);
					return pending.promise;
				});
			const readiness = sinon.spy(log, "waitForPersistedReceiptPeerReadiness");
			const controller = new AbortController();
			const cancellation = new Error("cancel receipt key lookup");
			const settlement = log.settlePersistedDelivery(
				planningRecords(log, [entry]),
				1,
				{
					reliability: "persisted",
					minAcks: 1,
					timeout: stop === "timeout" ? 150 : 5_000,
					signal: controller.signal,
				},
			);
			const outcome = settlement.catch((error: unknown) => error);
			await waitForResolved(() => expect(lookup.callCount).to.equal(8));
			if (stop === "cancel") controller.abort(cancellation);
			const failure = await outcome;
			expect(failure).to.be.instanceOf(PersistedDeliveryError);
			if (stop === "cancel") expect(failure.cause).to.equal(cancellation);
			expect(lookup.callCount).to.equal(8);
			expect(lookups.size).to.equal(8);
			for (const key of keys)
				lookups.get(key.publicKey.hashcode())?.resolve(key.publicKey);
			await Promise.all([...lookups.values()].map((lookup) => lookup.promise));
			await new Promise<void>((resolve) => setImmediate(resolve));
			expect(readiness.called).to.be.false;
			expect(lookup.callCount).to.equal(8);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
		});
	}

	it("rotates bounded persisted recovery past eight waiting candidates", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("receipt-recovery-ninth-peer", {
			target: "none",
		});
		const log = writer.log as any;
		const keys = await Promise.all(
			Array.from({ length: 9 }, () => Ed25519Keypair.create()),
		);
		const byHash = new Map(
			keys.map((key) => [key.publicKey.hashcode(), key.publicKey]),
		);
		const healthy = keys[8]!.publicKey.hashcode();
		const healthySession = {
			capabilitySession: 1n,
			peerSession: { peer: healthy },
		};
		let recovered = false;
		sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([...byHash.keys()].map((peer) => [peer, {}])));
		sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((peer: any) =>
				peer === healthy && recovered ? healthySession : undefined,
			);
		sinon
			.stub(log, "_resolvePublicKeyFromHash")
			.callsFake(async (peer: any) => byHash.get(peer));
		allowPersistedReceiptFreshness(log);
		let active = 0;
		let maximumActive = 0;
		const readiness = sinon
			.stub(log, "waitForPersistedReceiptPeerReadiness")
			.callsFake(async (key: any, options: any) => {
				active++;
				maximumActive = Math.max(maximumActive, active);
				try {
					if (key.hashcode() === healthy) {
						recovered = true;
						return { status: "ready", generation: "test-healthy" };
					}
					await new Promise<void>((resolve, reject) => {
						const onAbort = () =>
							reject(options.signal.reason ?? new AbortError());
						if (options.signal.aborted) onAbort();
						else
							options.signal.addEventListener("abort", onAbort, { once: true });
					});
				} finally {
					active--;
				}
			});
		sinon.stub(log.rpc, "request").callsFake(async (message: any) => [
			{
				response: new ConfirmEntriesMessage({ hashes: message.hashes }),
				from: keys[8]!.publicKey,
				message: { header: { session: 1n } },
			},
		]);
		await log.settlePersistedDelivery(planningRecords(log, [entry]), 1, {
			reliability: "persisted",
			minAcks: 1,
			timeout: 5_000,
		});
		expect(recovered).to.be.true;
		expect(maximumActive).to.equal(8);
		expect(
			readiness.getCalls().some((call) => call.args[0].hashcode() === healthy),
		).to.be.true;
		expect(active).to.equal(0);
	});

	it("cancels advisory recovery when a fresh plan removes its candidate", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("receipt-recovery-removed-candidate", {
			target: "none",
		});
		const log = writer.log as any;
		const oldKey = (await Ed25519Keypair.create()).publicKey;
		const newKey = (await Ed25519Keypair.create()).publicKey;
		let currentLeader = oldKey;
		const newSession = { capabilitySession: 1n, peerSession: {} };
		sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake(async () => new Map([[currentLeader.hashcode(), {}]]));
		sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((peer: any) =>
				peer === newKey.hashcode() ? newSession : undefined,
			);
		sinon
			.stub(log, "_resolvePublicKeyFromHash")
			.callsFake(async (peer: any) =>
				peer === oldKey.hashcode() ? oldKey : newKey,
			);
		allowPersistedReceiptFreshness(log);
		const entered = pDefer<AbortSignal>();
		sinon
			.stub(log, "waitForPersistedReceiptPeerReadiness")
			.callsFake(async (key: any, options: any) => {
				if (key.equals(newKey))
					return { status: "ready", generation: "test-new" };
				entered.resolve(options.signal);
				await new Promise<void>((resolve, reject) => {
					const onAbort = () =>
						reject(options.signal.reason ?? new AbortError());
					if (options.signal.aborted) onAbort();
					else
						options.signal.addEventListener("abort", onAbort, { once: true });
				});
			});
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (message: any) => [
				{
					response: new ConfirmEntriesMessage({ hashes: message.hashes }),
					from: newKey,
					message: { header: { session: 1n } },
				},
			]);
		const settlement = log.settlePersistedDelivery(
			planningRecords(log, [entry]),
			1,
			{
				reliability: "persisted",
				minAcks: 1,
				timeout: 5_000,
			},
		);
		const oldSignal = await entered.promise;
		currentLeader = newKey;
		log.invalidateLeaderSelectionContextCache();
		await settlement;
		expect(oldSignal.aborted).to.be.true;
		expect(request.called).to.be.true;
		expect(
			request
				.getCalls()
				.every((call) => call.args[1].mode.to[0] === newKey.hashcode()),
		).to.be.true;
	});

	it("rebuilds missing outbound confirmation state from an active quiet peer", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("quiet-log-missing-sender-state", {
			target: "none",
		});
		const writerLog = writer.log as any;
		const receiverLog = receiver.log as any;
		const receiverKey = receiver.node.identity.publicKey;
		const receiverHash = receiverKey.hashcode();
		const writerHash = writer.node.identity.publicKey.hashcode();
		const peerSession = writerLog._peerSessions.current(receiverHash);
		const capabilitySession =
			writerLog._peerSyncCapabilitySessions.get(receiverHash);
		const writerReceiveState =
			writerLog._v2Receive._receiveStates.get(receiverHash);
		const receiverReceiveState =
			receiverLog._v2Receive._receiveStates.get(writerHash);
		expect(peerSession).to.exist;
		expect(capabilitySession).to.be.a("bigint");
		expect(writerReceiveState?.phase).to.equal("active");
		expect(receiverReceiveState?.phase).to.equal("active");
		const initialReceiveEpoch =
			writerLog._peerSessions.receiveEpoch(receiverHash);
		writerLog.advanceReplicationInfoRecoveryEpoch(receiverHash);
		await waitForResolved(
			async () => {
				const receiveState =
					writerLog._v2Receive._receiveStates.get(receiverHash);
				expect(receiveState).to.equal(writerReceiveState);
				expect(receiveState?.phase).to.equal("active");
			},
			{ timeout: 15_000 },
		);
		expect(writerLog._peerSessions.receiveEpoch(receiverHash)).not.to.equal(
			initialReceiveEpoch,
		);

		await writerLog._v2Send.drain();
		writerLog._v2Send.clearPeer(receiverHash, peerSession);
		expect(
			writerLog._v2Send.hasCurrentStateForPeer({
				peerHash: receiverHash,
				peerSession,
				receiverTransportSession: capabilitySession,
			}),
		).to.equal(false);
		expect(
			await writer.log.getPersistedReceiptPeerReadiness(receiverKey, {
				entries: [entry],
				replicas: 2,
			}),
		).to.deep.include({
			status: "pending",
			reason: "replication-confirmation-pending",
		});

		const writerSend = sinon.spy(writerLog.rpc, "send");
		const acceptRequest = sinon.spy(writerLog._v2Send, "acceptRequest");
		try {
			const ready = await writer.log.waitForPersistedReceiptPeerReadiness(
				receiverKey,
				{ entries: [entry], replicas: 2, timeout: 15_000 },
			);
			expect(ready.status).to.equal("ready");
			expect(
				writerSend.getCalls().some((call) => {
					const message = call.args[0];
					return (
						message instanceof SyncCapabilitiesMessage &&
						(message.capabilities &
							SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM) !==
							0
					);
				}),
			).to.equal(true);
			expect(acceptRequest.called).to.equal(true);
			expect(
				receiverLog._peerSyncCapabilities.get(writerHash) &
					SYNC_CAPABILITY_REPLICATION_INFO_V2_REARM,
			).to.equal(0);
			expect(
				writerLog._v2Send.hasCurrentStateForPeer({
					peerHash: receiverHash,
					peerSession,
					receiverTransportSession: capabilitySession,
				}),
			).to.equal(true);
			expect(
				writerLog._v2Send.isLatestConfirmedForPeer({
					peerHash: receiverHash,
					peerSession,
					receiverTransportSession: capabilitySession,
				}),
			).to.equal(true);
			expect(writerLog._v2Receive._receiveStates.get(receiverHash)).to.equal(
				writerReceiveState,
			);
			expect(receiverLog._v2Receive._receiveStates.get(writerHash)).to.equal(
				receiverReceiveState,
			);
			expect(writerReceiveState.phase).to.equal("active");
			expect(receiverReceiveState.phase).to.equal("active");
			expect(writerLog._persistedReceiptReadinessWaiters.size).to.equal(0);

			await writer.log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
				},
			});
			expect(await receiver.log.log.has(entry.hash)).to.equal(true);
		} finally {
			acceptRequest.restore();
			writerSend.restore();
		}
	});

	it("cleans readiness waiters on cancellation, timeout, and close", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const unknownKey = (await Ed25519Keypair.create()).publicKey;

		const controller = new AbortController();
		const cancelled = log.waitForPersistedReceiptPeerReadiness(unknownKey, {
			signal: controller.signal,
			timeout: 5_000,
		});
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(1);
		controller.abort(new Error("cancel receipt readiness"));
		await expect(cancelled).to.be.rejectedWith("cancel receipt readiness");
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);

		await expect(
			log.waitForPersistedReceiptPeerReadiness(unknownKey, { timeout: 5 }),
		).to.be.rejectedWith(
			TimeoutError,
			"Timeout waiting for persisted-receipt readiness",
		);
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);

		const closed = log.waitForPersistedReceiptPeerReadiness(unknownKey, {
			timeout: 5_000,
		});
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(1);
		const rejectedOnClose = expect(closed).to.be.rejectedWith(ClosedError);
		await writer.close();
		await rejectedOnClose;
		expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
	});

	it("rejects a non-positive minAcks before committing", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());

		await expect(
			writer.add("invalid-quorum", {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 0 },
			}),
		).to.be.rejectedWith(
			'persisted delivery requires a positive explicit "minAcks"',
		);
		expect(writer.log.log.length).to.equal(0);
	});

	it("rejects an unknown persisted target before committing", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());

		await expect(
			writer.add("invalid-target", {
				target: "future-target",
				delivery: { reliability: "persisted", minAcks: 1 },
			} as any),
		).to.be.rejectedWith(
			'persisted delivery requires target="replicators" (or an omitted target)',
		);
		expect(writer.log.log.length).to.equal(0);
	});

	it("rejects persisted delivery on trusted local commit seams", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const options = {
			target: "replicators",
			delivery: { reliability: "persisted", minAcks: 1 },
		};
		const expected =
			"trusted local append paths require delivery=false; call deliverPersistedEntries after the local commit";

		await expect(
			log.appendLocallyValidated({ op: "ADD", value: "validated" }, options),
		).to.be.rejectedWith(expected);
		await expect(
			log.appendLocallyPrepared({ op: "ADD", value: "prepared" }, options),
		).to.be.rejectedWith(expected);
		await expect(
			log.appendLocallyPreparedManyIndependent(
				[{ op: "ADD", value: "batch" }],
				options,
			),
		).to.be.rejectedWith(expected);
		expect(() =>
			log.appendLocallyPreparedPayloadCommitOnly(new Uint8Array([1]), options),
		).to.throw(expected);
		expect(writer.log.log.length).to.equal(0);
	});

	it("rejects a single oversized receipt hash before encoding it", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const encode = sinon.spy(TextEncoder.prototype, "encode");
		try {
			expect(() => {
				(writer.log as any).validatePersistedReceiptRequestShape(
					new RequestPersistedEntriesV1({
						expectedReceiverSession: 1n,
						hashes: ["x".repeat(128 * 1_024 + 1)],
					}),
				);
			}).to.throw("Invalid persisted receipt hash batch");
			expect(encode.called).to.equal(false);
		} finally {
			encode.restore();
		}
	});

	it("rate limits persisted receipt work per peer transport session", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const now = 1_000_000;

		for (let request = 0; request < 16; request++) {
			expect(log.admitPersistedReceiptIngress("peer-a", 1n, 512, now)).to.equal(
				true,
			);
		}
		expect(log.admitPersistedReceiptIngress("peer-a", 1n, 512, now)).to.equal(
			false,
		);
		expect(
			log.admitPersistedReceiptIngress("peer-a", 1n, 512, now - 1_000),
		).to.equal(false);
		expect(log.admitPersistedReceiptIngress("peer-a", 1n, 512, now)).to.equal(
			false,
		);
		expect(
			log.admitPersistedReceiptIngress("peer-a", 1n, 512, now + 125),
		).to.equal(true);
		expect(
			log.admitPersistedReceiptIngress("peer-a", 2n, 512, now + 125),
		).to.equal(true);
	});

	it("does no parsing or storage work after receipt ingress is exhausted", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const now = 1_250_000;
		const hash = (await calculateRawCid(randomBytes(32))).cid;
		sinon.stub(log, "isPersistedReceiptRequestSessionCurrent").returns(true);
		sinon.stub(Date, "now").returns(now);
		const shape = sinon.spy(log, "validatePersistedReceiptRequestShape");
		const hashes = sinon.spy(log, "hasValidPersistedReceiptHashes");
		const blocks = sinon.spy(log.remoteBlocks.localStore, "hasMany");
		const mutation = sinon.spy(log, "withReplicationRangeMutationQueue");
		for (let index = 0; index < 16; index++) {
			expect(
				log.admitPersistedReceiptIngress("busy-peer", 1n, 1, now),
			).to.equal(true);
		}
		const request = new RequestPersistedEntriesV1({
			expectedReceiverSession: 1n,
			hashes: [hash],
		});
		const context = { message: { header: { session: 1n } } };
		const lane = { fromHash: "busy-peer" };
		for (let index = 0; index < 32; index++) {
			expect(
				await log.handleRequestPersistedEntriesV1(request, context, lane),
			).to.equal(undefined);
		}
		expect(
			shape.called || hashes.called || blocks.called || mutation.called,
		).to.equal(false);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	it("charges malformed receipt hashes against the ingress budget before parsing", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const now = 1_500_000;
		const sessionCurrent = sinon
			.stub(log, "isPersistedReceiptRequestSessionCurrent")
			.returns(true);
		const clock = sinon.stub(Date, "now").returns(now);
		const request = new RequestPersistedEntriesV1({
			expectedReceiverSession: 1n,
			hashes: ["not-a-cid"],
		});
		const context = { message: { header: { session: 1n } } };
		const lane = { fromHash: "malformed-peer" };

		try {
			for (let attempt = 0; attempt < 16; attempt++) {
				expect(
					await log.handleRequestPersistedEntriesV1(request, context, lane),
				).to.equal(undefined);
			}
			expect(
				log.admitPersistedReceiptIngress("malformed-peer", 1n, 1, now),
			).to.equal(false);
		} finally {
			clock.restore();
			sessionCurrent.restore();
		}
	});

	it("charges invalid receipt shapes before rejecting them", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const now = 1_750_000;
		const sessionCurrent = sinon
			.stub(log, "isPersistedReceiptRequestSessionCurrent")
			.returns(true);
		const clock = sinon.stub(Date, "now").returns(now);
		const oversized = new RequestPersistedEntriesV1({
			expectedReceiverSession: 1n,
			hashes: Array.from({ length: 1_025 }, () => "not-a-cid"),
		});
		const context = { message: { header: { session: 1n } } };
		const lane = { fromHash: "invalid-shape-peer" };

		try {
			for (let attempt = 0; attempt < 8; attempt++) {
				expect(
					await log.handleRequestPersistedEntriesV1(oversized, context, lane),
				).to.equal(undefined);
			}
			expect(
				log.admitPersistedReceiptIngress("invalid-shape-peer", 1n, 1, now),
			).to.equal(false);
		} finally {
			clock.restore();
			sessionCurrent.restore();
		}
	});

	it("shares the persisted receipt ingress budget across peers on one node", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const now = 2_000_000;

		for (let peer = 0; peer < 4; peer++) {
			for (let request = 0; request < 8; request++) {
				expect(
					log.admitPersistedReceiptIngress(
						`peer-${peer}`,
						BigInt(peer + 1),
						512,
						now,
					),
				).to.equal(true);
			}
		}
		expect(
			log.admitPersistedReceiptIngress("peer-extra", 9n, 512, now),
		).to.equal(false);
		expect(
			log.admitPersistedReceiptIngress("peer-extra", 9n, 512, now + 125),
		).to.equal(true);
	});

	it("shares one node ingress budget across separate SharedLog programs", async () => {
		session = await TestSession.disconnected(1);
		const first = await session.peers[0].open(new EventStore<string, any>());
		const second = await session.peers[0].open(new EventStore<string, any>());
		const firstLog = first.log as any;
		const secondLog = second.log as any;
		const now = 2_500_000;

		for (let request = 0; request < 16; request++) {
			expect(
				firstLog.admitPersistedReceiptIngress("peer-a", 1n, 512, now),
			).to.equal(true);
			expect(
				secondLog.admitPersistedReceiptIngress("peer-b", 1n, 512, now),
			).to.equal(true);
		}
		expect(
			secondLog.admitPersistedReceiptIngress("peer-extra", 1n, 1, now),
		).to.equal(false);
	});

	it("leaves receipt ingress headroom when the initial burst arrives late", async () => {
		session = await TestSession.disconnected(2);
		const [sender, receiver] = await Promise.all(
			session.peers.map((peer) => peer.open(new EventStore<string, any>())),
		);
		let now = 3_000_000;
		for (let i = 0; i < 38; i++) {
			const reserve = () =>
				(sender.log as any).reservePersistedReceiptEgress("peer", 1n, 512, now);
			const wait = reserve();
			if (wait > 0) {
				now += wait;
				expect(reserve()).to.equal(0);
			}
			// A short queue can delay the start of the receiver's refill clock.
			const arrival = Math.max(3_000_005, now);
			expect(
				(receiver.log as any).admitPersistedReceiptIngress(
					"peer",
					1n,
					512,
					arrival,
				),
				`request ${i + 1}`,
			).to.equal(true);
		}
	});

	it("paces receipt egress across programs and sizes the omitted deadline", async () => {
		session = await TestSession.disconnected(1);
		const first = await session.peers[0].open(new EventStore<string, any>());
		const second = await session.peers[0].open(new EventStore<string, any>());
		const firstLog = first.log as any;
		const secondLog = second.log as any;
		const now = 3_000_000;

		for (let request = 0; request < 15; request++) {
			const log = request % 2 === 0 ? firstLog : secondLog;
			expect(
				log.reservePersistedReceiptEgress("durable-peer", 1n, 512, now),
			).to.equal(0);
		}
		for (const [offset, delay] of [
			[-1, 125],
			[50, 75],
			[125, 0],
		] as const) {
			expect(
				firstLog.persistedReceiptRequestDelay("durable-peer", 1n, now + offset),
			).to.equal(delay);
		}
		expect(
			firstLog.persistedReceiptRequestDelay("durable-peer", 2n, now),
		).to.equal(0);
		expect(firstLog.persistedReceiptRequestDelay("other", 1n, now)).to.equal(0);
		// Looking ahead must not refill the other program's budget.
		expect(
			secondLog.reservePersistedReceiptEgress("durable-peer", 1n, 512, now),
		).to.equal(125);
		expect(
			secondLog.reservePersistedReceiptEgress(
				"durable-peer",
				1n,
				512,
				now + 125,
			),
		).to.equal(0);
		expect(
			secondLog.reservePersistedReceiptEgress("durable-peer", 2n, 512, now),
		).to.equal(0);

		const delivery = { reliability: "persisted", minAcks: 1 };
		expect(firstLog.persistedDeliveryTimeoutMs(delivery, 6_200)).to.equal(
			60_000,
		);
		expect(firstLog.persistedDeliveryTimeoutMs(delivery, 8_193)).to.equal(
			76_250,
		);
		expect(firstLog.persistedDeliveryTimeoutMs(delivery, 100_000)).to.equal(
			814_625,
		);
		expect(firstLog.persistedDeliveryTimeoutMs(delivery, 1_000_000)).to.equal(
			8_066_375,
		);
		expect(
			firstLog.persistedDeliveryTimeoutMs({ ...delivery, timeout: 7 }, 100_000),
		).to.equal(7);

		const clock = sinon.stub(Date, "now").returns(now);
		const abortController = new AbortController();
		const cancellation = new Error("cancel receipt pacing");
		try {
			for (let request = 0; request < 15; request++) {
				expect(
					firstLog.reservePersistedReceiptEgress("abort-peer", 1n, 512, now),
				).to.equal(0);
			}
			setTimeout(() => abortController.abort(cancellation), 5);
			await expect(
				firstLog.waitForPersistedReceiptEgressAdmission(
					"abort-peer",
					1n,
					512,
					abortController.signal,
				),
			).to.be.rejectedWith("cancel receipt pacing");
		} finally {
			clock.restore();
		}
	});

	it("rejects non-integral persisted quorum and invalid deadlines before committing", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const attempt = (delivery: Record<string, unknown>) =>
			writer.add("invalid-options", {
				target: "replicators",
				delivery: {
					reliability: "persisted" as const,
					...delivery,
				} as any,
			});

		await expect(attempt({ minAcks: 1.5 })).to.be.rejectedWith(
			'persisted delivery requires a positive explicit "minAcks"',
		);
		await expect(
			attempt({ minAcks: Number.MAX_SAFE_INTEGER + 1 }),
		).to.be.rejectedWith(
			'persisted delivery requires a positive explicit "minAcks"',
		);
		await expect(
			attempt({ minAcks: 1, timeout: 2_147_483_648 }),
		).to.be.rejectedWith(
			"persisted delivery timeout must be a positive number no greater than 2147483647",
		);
		const cancellation = new Error("cancelled before append");
		const abortController = new AbortController();
		abortController.abort(cancellation);
		let abortedFailure: unknown;
		try {
			await attempt({ minAcks: 1, signal: abortController.signal });
		} catch (error) {
			abortedFailure = error;
		}
		expect(abortedFailure).equal(cancellation);
		expect(writer.log.log.length).to.equal(0);
	});

	it("snapshots persisted options before asynchronous append work", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const process = sinon.stub(log, "processLocalAppend").resolves();
		const settle = sinon.stub(log, "settlePersistedDelivery").resolves();
		const originalAbort = new AbortController();
		const replacementAbort = new AbortController();
		const delivery: any = {
			reliability: "persisted",
			minAcks: 2,
			requireRecipients: true,
			priority: 7,
			timeout: 5_000,
			signal: originalAbort.signal,
		};
		const options: any = {
			target: "replicators",
			replicate: false,
			replicas: 2,
			delivery,
		};

		try {
			const pending = writer.add("snapshot-options", options);
			delivery.reliability = "ack";
			delivery.minAcks = 0;
			delivery.requireRecipients = false;
			delivery.priority = -1;
			delivery.timeout = 1;
			delivery.signal = replacementAbort.signal;
			options.target = "none";
			options.replicate = true;
			options.replicas = 1;
			await pending;

			expect(process.callCount).to.equal(1);
			expect(process.firstCall.args[2]).to.include({
				target: "replicators",
				replicate: false,
				replicas: 2,
			});
			expect(process.firstCall.args[3].minReplicasValue).to.equal(2);
			expect(settle.callCount).to.equal(1);
			const captured = settle.firstCall.args[2];
			expect(captured).to.include({
				reliability: "persisted",
				minAcks: 2,
				requireRecipients: true,
				priority: 7,
				timeout: 5_000,
			});
			expect(captured.signal).to.equal(originalAbort.signal);
			originalAbort.abort();
			expect(captured.signal.aborted).to.equal(true);
		} finally {
			settle.restore();
			process.restore();
		}
	});

	it("reads hostile persisted option getters exactly once", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const process = sinon.stub(log, "processLocalAppend").resolves();
		const settle = sinon.stub(log, "settlePersistedDelivery").resolves();
		const deliveryReads = new Map<PropertyKey, number>();
		const optionReads = new Map<PropertyKey, number>();
		const deliveryTarget = {
			reliability: "persisted",
			minAcks: 1,
			requireRecipients: true,
			priority: 3,
			timeout: 5_000,
			signal: new AbortController().signal,
		};
		const delivery = new Proxy(deliveryTarget, {
			get(target, property, receiver) {
				const reads = (deliveryReads.get(property) ?? 0) + 1;
				deliveryReads.set(property, reads);
				if (reads > 1) throw new Error(`delivery.${String(property)} reread`);
				return Reflect.get(target, property, receiver);
			},
		});
		const optionTarget = {
			target: "replicators" as const,
			replicate: false,
			replicas: 1,
			delivery,
		};
		Object.defineProperty(optionTarget, "unrelated", {
			enumerable: true,
			get() {
				throw new Error("unrelated option getter was evaluated");
			},
		});
		const options = new Proxy(optionTarget, {
			get(target, property, receiver) {
				const reads = (optionReads.get(property) ?? 0) + 1;
				optionReads.set(property, reads);
				if (reads > 1) throw new Error(`options.${String(property)} reread`);
				return Reflect.get(target, property, receiver);
			},
		});

		try {
			await writer.add("proxy-options", options as any);
			expect(optionReads.get("delivery")).to.equal(1);
			for (const property of Reflect.ownKeys(deliveryTarget)) {
				expect(deliveryReads.get(property), String(property)).to.equal(1);
			}
			expect(settle.firstCall.args[2].minAcks).to.equal(1);
		} finally {
			settle.restore();
			process.restore();
		}
	});

	it("deep-snapshots finite nested append option containers", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const canTrim = () => true;
		const cacheId = () => "trim-cache";
		const trim: any = {
			type: "length",
			to: 7,
			from: 9,
			filter: { canTrim, cacheId },
		};
		const keypair = await X25519Keypair.create();
		const metaRecipient = (await Ed25519Keypair.create()).publicKey;
		const payloadRecipient = await X25519PublicKey.create();
		const signatureRecipient = await X25519PublicKey.create();
		const keypairPublicBytes = Uint8Array.from(keypair.publicKey.publicKey);
		const keypairSecretBytes = Uint8Array.from(keypair.secretKey.secretKey);
		const metaRecipientBytes = Uint8Array.from(metaRecipient.publicKey);
		const payloadRecipientBytes = Uint8Array.from(payloadRecipient.publicKey);
		const signatureRecipientBytes = Uint8Array.from(
			signatureRecipient.publicKey,
		);
		const signatureRecipients = { signer: [signatureRecipient] };
		const receiver: any = {
			meta: [metaRecipient],
			payload: [payloadRecipient],
			signatures: signatureRecipients,
		};
		const next = new ShallowEntry({
			hash: "original-parent",
			payloadSize: 17,
			head: false,
			meta: new ShallowMeta({
				gid: "original-gid",
				next: ["grandparent"],
				type: EntryType.APPEND,
				data: new Uint8Array([4, 5]),
				clock: new LamportClock({
					id: new Uint8Array([1, 2]),
					timestamp: new Timestamp({ wallTime: 11n, logical: 3 }),
				}),
			}),
		});
		const options: any = {
			delivery: false,
			trim,
			encryption: { keypair, receiver },
			meta: { next: [next] },
		};

		const captured = (writer.log as any).snapshotDocumentAppendOptions(options);
		trim.type = "time";
		trim.to = 1;
		trim.from = 1;
		trim.filter.canTrim = () => false;
		receiver.meta.push(await X25519PublicKey.create());
		receiver.payload[0] = await X25519PublicKey.create();
		signatureRecipients.signer.push(await X25519PublicKey.create());
		keypair.publicKey.publicKey.fill(99);
		keypair.secretKey.secretKey.fill(99);
		metaRecipient.publicKey.fill(99);
		payloadRecipient.publicKey.fill(99);
		signatureRecipient.publicKey.fill(99);
		next.hash = "mutated-parent";
		next.payloadSize = 1;
		next.head = true;
		next.meta.gid = "mutated-gid";
		next.meta.next[0] = "mutated-grandparent";
		next.meta.data![0] = 99;
		next.meta.clock.id[0] = 99;
		next.meta.clock.timestamp.wallTime = 99n;
		next.meta.clock.timestamp.logical = 99;

		expect(captured.trim).to.deep.include({
			type: "length",
			to: 7,
			from: 9,
		});
		expect(captured.trim.filter.canTrim).equal(canTrim);
		expect(captured.trim.filter.cacheId).equal(cacheId);
		expect(Object.isFrozen(captured.trim)).equal(true);
		expect(Object.isFrozen(captured.trim.filter)).equal(true);
		expect(captured.encryption.keypair).to.not.equal(keypair);
		expect(captured.encryption.keypair.publicKey.publicKey).to.deep.equal(
			keypairPublicBytes,
		);
		expect(captured.encryption.keypair.secretKey.secretKey).to.deep.equal(
			keypairSecretBytes,
		);
		expect(captured.encryption.receiver.meta[0]).to.not.equal(metaRecipient);
		expect(captured.encryption.receiver.meta[0].publicKey).to.deep.equal(
			metaRecipientBytes,
		);
		expect(captured.encryption.receiver.payload[0]).to.not.equal(
			payloadRecipient,
		);
		expect(captured.encryption.receiver.payload[0].publicKey).to.deep.equal(
			payloadRecipientBytes,
		);
		expect(captured.encryption.receiver.signatures.signer[0]).to.not.equal(
			signatureRecipient,
		);
		expect(
			captured.encryption.receiver.signatures.signer[0].publicKey,
		).to.deep.equal(signatureRecipientBytes);
		expect(captured.encryption.receiver.meta).to.have.length(1);
		expect(captured.encryption.receiver.payload).to.have.length(1);
		expect(captured.encryption.receiver.signatures.signer).to.have.length(1);
		expect(Object.isFrozen(captured.encryption)).equal(true);
		expect(Object.isFrozen(captured.encryption.receiver)).equal(true);
		expect(Object.isFrozen(captured.encryption.receiver.meta)).equal(true);
		expect(
			Object.isFrozen(captured.encryption.receiver.signatures.signer),
		).equal(true);
		const capturedNext = captured.meta.next[0] as ShallowEntry;
		expect(capturedNext).to.not.equal(next);
		expect(capturedNext.hash).equal("original-parent");
		expect(capturedNext.payloadSize).equal(17);
		expect(capturedNext.head).equal(false);
		expect(capturedNext.meta.gid).equal("original-gid");
		expect(capturedNext.meta.next).to.deep.equal(["grandparent"]);
		expect(capturedNext.meta.data).to.deep.equal(new Uint8Array([4, 5]));
		expect(capturedNext.meta.clock.id).to.deep.equal(new Uint8Array([1, 2]));
		expect(capturedNext.meta.clock.timestamp.wallTime).equal(11n);
		expect(capturedNext.meta.clock.timestamp.logical).equal(3);
		expect(Object.isFrozen(capturedNext)).equal(true);
		expect(Object.isFrozen(capturedNext.meta)).equal(true);
	});

	it("normalizes split-module crypto shapes in the lower Log", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const sender = await X25519Keypair.create();
		const xRecipient = await X25519PublicKey.create();
		const edRecipient = (await Ed25519Keypair.create()).publicKey;
		class ForeignXPublicKey {
			constructor(readonly publicKey: Uint8Array) {}
			equals() {
				return false;
			}
			hashcode() {
				return "foreign-x";
			}
			toString() {
				return "foreign-x";
			}
		}
		class ForeignEdPublicKey extends ForeignXPublicKey {
			toPeerId() {
				throw new Error("classification must not invoke provider methods");
			}
		}
		let signaturePublicKeyReads = 0;
		const signatureRecipients: Record<string, unknown> = {
			signer: [new ForeignXPublicKey(xRecipient.publicKey)],
		};
		Object.defineProperty(signatureRecipients, "publicKey", {
			enumerable: true,
			get() {
				signaturePublicKeyReads++;
				if (signaturePublicKeyReads > 1) {
					throw new Error("signature recipient map key reread");
				}
				return [new ForeignXPublicKey(xRecipient.publicKey)];
			},
		});
		const encryption: any = {
			keypair: {
				publicKey: new ForeignXPublicKey(sender.publicKey.publicKey),
				secretKey: { secretKey: sender.secretKey.secretKey },
			},
			receiver: {
				meta: [new ForeignEdPublicKey(edRecipient.publicKey)],
				payload: new ForeignXPublicKey(xRecipient.publicKey),
				signatures: signatureRecipients,
			},
		};
		const lowerLog = writer.log.log as any;
		const sharedLog = writer.log as any;
		const snapshot = sinon.spy(
			lowerLog,
			"snapshotAppendEncryptionForTrustedCaller",
		);
		const process = sinon.stub(sharedLog, "processLocalAppend").resolves();
		const settle = sinon.stub(sharedLog, "settlePersistedDelivery").resolves();

		try {
			await writer.add("split-module-encryption", {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1 },
				encryption,
			});
			const captured = snapshot.firstCall.returnValue;
			expect(captured.keypair).to.be.instanceOf(X25519Keypair);
			expect(captured.keypair.publicKey).to.be.instanceOf(X25519PublicKey);
			expect(captured.keypair.secretKey).to.be.instanceOf(X25519SecretKey);
			expect(captured.receiver.meta[0]).to.be.instanceOf(Ed25519PublicKey);
			expect(captured.receiver.payload).to.be.instanceOf(X25519PublicKey);
			expect(captured.receiver.signatures.signer[0]).to.be.instanceOf(
				X25519PublicKey,
			);
			expect(captured.receiver.signatures.publicKey[0]).to.be.instanceOf(
				X25519PublicKey,
			);
			expect(signaturePublicKeyReads).to.equal(1);
			expect(process.callCount).to.equal(1);
			expect(settle.callCount).to.equal(1);
		} finally {
			settle.restore();
			process.restore();
			snapshot.restore();
		}
	});

	it("reads explicit shallow-parent getters once", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const reads = new Map<string, number>();
		const once = <T extends object>(name: string, value: T): T =>
			new Proxy(value, {
				get(target, property, receiver) {
					const key = `${name}.${String(property)}`;
					const count = (reads.get(key) ?? 0) + 1;
					reads.set(key, count);
					if (count > 1) throw new Error(`${key} reread`);
					return Reflect.get(target, property, receiver);
				},
			});
		const timestamp = once(
			"timestamp",
			new Timestamp({ wallTime: 17n, logical: 2 }),
		);
		const clock = once(
			"clock",
			new LamportClock({ id: new Uint8Array([7]), timestamp }),
		);
		const meta = once(
			"meta",
			new ShallowMeta({
				gid: "getter-gid",
				next: ["getter-grandparent"],
				type: EntryType.APPEND,
				data: new Uint8Array([8]),
				clock,
			}),
		);
		const next = once(
			"next",
			new ShallowEntry({
				hash: "getter-parent",
				payloadSize: 23,
				head: false,
				meta,
			}),
		);

		const captured = (writer.log as any).snapshotDocumentAppendOptions({
			delivery: false,
			meta: { next: [next] },
		});
		expect(captured.meta.next[0].hash).to.equal("getter-parent");
		for (const [property, count] of reads) {
			expect(count, property).to.equal(1);
		}
	});

	it("captures a hollow full parent hash once through an actual append", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const seed = (
			await writer.add("hollow-parent-seed", {
				target: "none",
				meta: { next: [] },
			})
		).entry;
		const canonicalHash = seed.hash;
		let hashReads = 0;
		const hollowParent = {
			get hash() {
				hashReads++;
				if (hashReads > 1) throw new Error("hollow parent hash reread");
				return canonicalHash;
			},
			meta: seed.meta,
			payloadSize: seed.toShallow(true).payloadSize,
			head: true,
			size: seed.size,
			createdLocally: seed.createdLocally,
			init() {
				return this;
			},
			getNext() {
				return this.meta.next;
			},
			getClock() {
				return this.meta.clock;
			},
			getStorageBytes(): Uint8Array {
				throw new Error("hollow parent has no JS storage bytes");
			},
			verifySignatures() {
				return true;
			},
		};
		const sharedLog = writer.log as any;
		const process = sinon.stub(sharedLog, "processLocalAppend").resolves();
		const settle = sinon.stub(sharedLog, "settlePersistedDelivery").resolves();

		try {
			const child = await writer.add("hollow-parent-child", {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1 },
				meta: { next: [hollowParent as any] },
			});

			expect(hashReads).to.equal(1);
			expect(child.entry.meta.next).to.deep.equal([canonicalHash]);
		} finally {
			process.restore();
			settle.restore();
		}
	});

	it("keeps a detached full explicit parent available for missing-parent join", async () => {
		session = await TestSession.disconnected(2);
		const source = await session.peers[0].open(new EventStore<string, any>());
		const target = await session.peers[1].open(new EventStore<string, any>());
		const parent = (
			await source.add("detached-full-parent", {
				target: "none",
				meta: { next: [] },
			})
		).entry;
		const parentHash = parent.hash;
		const parentGid = parent.meta.gid;
		const lowerLog = target.log.log as any;
		const sharedLog = target.log as any;
		let entered!: () => void;
		let release!: () => void;
		const enteredPromise = new Promise<void>((resolve) => (entered = resolve));
		const releasePromise = new Promise<void>((resolve) => (release = resolve));
		const originalGetNexts = lowerLog.getNextsForAppend.bind(lowerLog);
		const nextGate = sinon
			.stub(lowerLog, "getNextsForAppend")
			.callsFake(async (...args: unknown[]) => {
				entered();
				await releasePromise;
				return originalGetNexts(...args);
			});
		const process = sinon.stub(sharedLog, "processLocalAppend").resolves();
		const settle = sinon.stub(sharedLog, "settlePersistedDelivery").resolves();

		try {
			const pending = target.add("detached-full-child", {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1 },
				meta: { next: [parent] },
			});
			await enteredPromise;
			parent.hash = "caller-mutated-parent";
			parent.meta.gid = "caller-mutated-gid";
			parent.meta.next.push("caller-mutated-next");
			parent.meta.clock.timestamp.wallTime = 999n;
			release();
			const child = await pending;

			expect(child.entry.meta.next).to.deep.equal([parentHash]);
			expect(child.entry.meta.gid).equal(parentGid);
			expect(await target.log.log.has(parentHash)).equal(true);
			expect(target.log.log.length).equal(2);
			expect(process.callCount).equal(1);
			expect(settle.callCount).equal(1);
		} finally {
			release();
			nextGate.restore();
			process.restore();
			settle.restore();
		}
	});

	for (const nativeGraph of [false, true]) {
		it(`binds ${nativeGraph ? "native" : "generic"} callback-mutated entries to the committed CID`, async () => {
			session = await TestSession.disconnected(1);
			const writer = await session.peers[0].open(
				new EventStore<string, any>(),
				{ args: { nativeGraph } },
			);
			const log = writer.log as any;
			const process = sinon.stub(log, "processLocalAppend").resolves();
			const settle = sinon.stub(log, "settlePersistedDelivery").resolves();
			let committed:
				| { hash: string; gid: string; next: string[]; wallTime: bigint }
				| undefined;

			try {
				await writer.add(`callback-decoy-${nativeGraph}`, {
					target: "replicators",
					delivery: {
						reliability: "persisted",
						minAcks: 1,
						timeout: 5_000,
					},
					onChange: (change) => {
						const entry = change.added[0]!.entry;
						committed = {
							hash: entry.hash,
							gid: entry.meta.gid,
							next: [...entry.meta.next],
							wallTime: entry.meta.clock.timestamp.wallTime,
						};
						entry.hash = "decoy-cid";
						entry.meta.gid = "decoy-gid";
						entry.meta.next.push("decoy-parent");
						entry.meta.clock.timestamp.wallTime = 0n;
					},
				});

				expect(committed).to.exist;
				const record = settle.firstCall.args[0][0];
				expect(record.canonicalHash).to.equal(committed!.hash);
				const shallow = record.createDefaultPlanningSource();
				expect(shallow.hash).to.equal(committed!.hash);
				expect(shallow.meta.gid).to.equal(committed!.gid);
				expect(shallow.meta.next).to.deep.equal(committed!.next);
				expect(shallow.meta.clock.timestamp.wallTime).to.equal(
					committed!.wallTime,
				);
				const full = record.createFullPlanningSource();
				expect(full.hash).to.equal(committed!.hash);
				expect(full.meta.gid).to.equal(committed!.gid);
			} finally {
				settle.restore();
				process.restore();
			}
		});
	}

	it("does no committed-entry snapshot work for non-persisted appends", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const capture = sinon.spy(log, "capturePersistedLocalAppendCommit");
		try {
			await writer.add("ordinary-ack", {
				target: "none",
				delivery: { reliability: "ack", minAcks: 1 },
			});
			expect(capture.callCount).to.equal(0);
		} finally {
			capture.restore();
		}
	});

	it("classifies a callback failure after the local commit as retry-unsafe", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const callbackFailure = new Error("change callback failed");
		let failure: unknown;

		try {
			await writer.add("callback-failure", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 250,
				},
				onChange: () => {
					throw callbackFailure;
				},
			});
		} catch (error) {
			failure = error;
		}

		expect(failure).to.be.instanceOf(PersistedDeliveryError);
		expect((failure as PersistedDeliveryError).cause).to.equal(callbackFailure);
		expect((failure as PersistedDeliveryError).committedHashes).to.have.length(
			1,
		);
		expect(writer.log.log.length).to.equal(1);
	});

	it("classifies a lower post-write failure before onChange with exact hashes", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const postWriteFailure = new Error("injected lower post-write failure");
		const trim = sinon
			.stub(writer.log.log as any, "trimIfConfigured")
			.rejects(postWriteFailure);
		let failure: unknown;

		try {
			await writer.add("lower-post-write-failure", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 250,
				},
			});
		} catch (error) {
			failure = error;
		}

		expect(trim.callCount).to.equal(1);
		expect(failure).to.be.instanceOf(PersistedDeliveryError);
		const persistedFailure = failure as PersistedDeliveryError;
		expect(persistedFailure.cause).to.equal(postWriteFailure);
		expect(persistedFailure.committedHashes).to.have.length(1);
		expect(
			await writer.log.log.has(persistedFailure.committedHashes[0]!),
		).to.equal(true);
	});

	it("keeps a generic index failure before row admission retry-safe", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const preCommitFailure = new Error("injected pre-admission failure");
		const entryIndex = (writer.log.log as any).entryIndex;
		const nativeGraph = entryIndex.properties.nativeGraph;
		entryIndex.properties.nativeGraph = undefined;
		const indexPut = sinon
			.stub(entryIndex.properties.index, "put")
			.rejects(preCommitFailure);
		let failure: unknown;

		try {
			await writer.add("pre-admission-failure", {
				target: "replicators",
				durability: "strict",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 250,
				},
			});
		} catch (error) {
			failure = error;
		} finally {
			indexPut.restore();
			entryIndex.properties.nativeGraph = nativeGraph;
		}

		expect(failure).to.equal(preCommitFailure);
		expect(failure).not.to.be.instanceOf(PersistedDeliveryError);
		expect(indexPut.callCount).to.equal(1);
	});

	it("classifies a generic failure after row admission with the exact hash", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const postCommitFailure = new Error("injected post-admission failure");
		const entryIndex = (writer.log.log as any).entryIndex;
		const nativeGraph = entryIndex.properties.nativeGraph;
		entryIndex.properties.nativeGraph = undefined;
		const prepareShadowedGidNotification = sinon
			.stub(entryIndex, "prepareShadowedGidNotification")
			.rejects(postCommitFailure);
		let failure: unknown;

		try {
			await writer.add("post-admission-failure", {
				target: "replicators",
				durability: "strict",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 250,
				},
			});
		} catch (error) {
			failure = error;
		} finally {
			prepareShadowedGidNotification.restore();
			entryIndex.properties.nativeGraph = nativeGraph;
		}

		expect(failure).to.be.instanceOf(PersistedDeliveryError);
		const persistedFailure = failure as PersistedDeliveryError;
		expect(persistedFailure.cause).to.equal(postCommitFailure);
		expect(persistedFailure.retrySafe).to.equal(false);
		expect(persistedFailure.committedHashes).to.have.length(1);
		expect(
			await entryIndex.properties.index.get(
				toId(persistedFailure.committedHashes[0]!),
			),
		).not.to.equal(undefined);
		expect(entryIndex.insertionPromises.size).to.equal(0);
	});

	it("returns a persisted receipt from a default directory-backed peer", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);

		const log = writer.log as any;
		const originalConfirm = log._v2Send.confirmLatestForPeer.bind(log._v2Send);
		let freshnessConfirmed = false;
		const confirmation = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.callsFake(async (...args: any[]) => {
				await originalConfirm(...args);
				freshnessConfirmed = true;
			});
		const originalPush = log.pushEntryHashes.bind(log);
		const transferAttempts: Array<{
			hashes: string[];
			freshnessConfirmed: boolean;
		}> = [];
		const push = sinon
			.stub(log, "pushEntryHashes")
			.callsFake(async (...args: any[]) => {
				transferAttempts.push({
					hashes: [...args[1]],
					freshnessConfirmed,
				});
				return originalPush(...args);
			});
		const optimisticDelivery = sinon.spy(log, "_appendDeliverToReplicators");
		const backfill = sinon.spy(log, "queueAppendBackfill");
		const request = sinon.spy(writer.log.rpc, "request");
		try {
			const { entry } = await writer.add("durable", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
				},
			});

			expect(await receiver.log.log.has(entry.hash)).to.equal(true);
			expect(optimisticDelivery.notCalled).to.equal(true);
			expect(confirmation.called).to.equal(true);
			const entryTransfers = transferAttempts.filter(({ hashes }) =>
				hashes.includes(entry.hash),
			);
			expect(entryTransfers).not.to.be.empty;
			expect(
				entryTransfers.every(({ freshnessConfirmed }) => freshnessConfirmed),
			).to.equal(true);
			expect(
				backfill
					.getCalls()
					.some(
						(call) =>
							call.args[0] === receiver.node.identity.publicKey.hashcode() &&
							call.args[1].hash === entry.hash,
					),
			).to.equal(true);
			expect(
				request
					.getCalls()
					.some((call) => call.args[0] instanceof RequestPersistedEntriesV1),
			).to.equal(true);
		} finally {
			request.restore();
			backfill.restore();
			optimisticDelivery.restore();
			push.restore();
			confirmation.restore();
		}
	});

	it("requires an exact active V2 generation for receipt candidates and ingress", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const writerLog = writer.log as any;
		const receiverLog = receiver.log as any;
		const writerHash = writer.node.identity.publicKey.hashcode();
		const receiverHash = receiver.node.identity.publicKey.hashcode();

		expect(writerLog.persistedReceiptPeerSession(receiverHash)).to.exist;
		const capabilities = writerLog._peerSyncCapabilities.get(receiverHash);
		writerLog._peerSyncCapabilities.set(
			receiverHash,
			capabilities & ~SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM,
		);
		expect(writerLog.persistedReceiptPeerSession(receiverHash)).to.equal(
			undefined,
		);
		writerLog._peerSyncCapabilities.set(receiverHash, capabilities);
		expect(writerLog.persistedReceiptPeerSession(receiverHash)).to.exist;
		const candidateActive = sinon
			.stub(writerLog._v2Receive, "isCurrentActive")
			.returns(false);
		expect(writerLog.persistedReceiptPeerSession(receiverHash)).to.equal(
			undefined,
		);
		expect(candidateActive.calledOnce).to.equal(true);
		candidateActive.restore();

		const writerSession = receiverLog._peerSessions.current(writerHash);
		const senderTransportSession = writerLog.ownTransportSession();
		const missingHash = (await calculateRawCid(randomBytes(32))).cid;
		const request = new RequestPersistedEntriesV1({
			expectedReceiverSession: receiverLog.ownTransportSession(),
			hashes: [missingHash],
		});
		const context = {
			from: writer.node.identity.publicKey,
			message: { header: { session: senderTransportSession } },
		};
		const lane = {
			fromHash: writerHash,
			session: writerSession,
			receiveEpoch: receiverLog._peerSessions.receiveEpoch(writerHash),
			ownershipLifecycleController:
				receiverLog.captureReplicationOwnershipLifecycle(),
		};
		expect(
			receiverLog.isPersistedReceiptRequestSessionCurrent(
				request,
				context,
				lane,
			),
		).to.equal(true);
		const ingressActive = sinon
			.stub(receiverLog._v2Receive, "isCurrentActive")
			.returns(false);
		expect(
			receiverLog.isPersistedReceiptRequestSessionCurrent(
				request,
				context,
				lane,
			),
		).to.equal(false);
		expect(ingressActive.calledOnce).to.equal(true);
		const ingressAdmission = sinon.spy(
			receiverLog,
			"admitPersistedReceiptIngress",
		);
		expect(
			await receiverLog.handleRequestPersistedEntriesV1(request, context, lane),
		).to.equal(undefined);
		expect(ingressAdmission.notCalled).to.equal(true);
		expect(ingressActive.callCount).to.equal(2);
	});

	it("backfills every freshly planned leader after a smaller persisted quorum", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const selfHash = writer.node.identity.publicKey.hashcode();
		const initiallyPlannedLeaders = ["planned-leader-a", "stale-leader-b"];
		const freshlyPlannedLeaders = ["planned-leader-a", "fresh-leader-c"];
		const fullReplicaExtra = "full-replica-d";
		const crossGidExtra = "cross-gid-leader-e";
		const initialLeaders = new Map([
			[selfHash, { intersecting: true }],
			...initiallyPlannedLeaders.map(
				(peer) => [peer, { intersecting: true }] as const,
			),
		]);
		const freshLeaders = new Map([
			[selfHash, { intersecting: true }],
			...freshlyPlannedLeaders.map(
				(peer) => [peer, { intersecting: true }] as const,
			),
		]);
		const nativePlan = sinon
			.stub(log, "planNativeAppendFacts")
			.resolves(undefined);
		const planAppendEntries = log.planAppendEntries.bind(log);
		const plan = sinon
			.stub(log, "planAppendEntries")
			.callsFake(async (...args: any[]) =>
				(await planAppendEntries(...args)).map((plan: object) => ({
					...plan,
					leaders: initialLeaders,
				})),
			);
		const extras = sinon
			.stub(log, "collectDeferredAppendBackfillExtras")
			.callsFake(async () => ({
				extraTargets: new Set([fullReplicaExtra, crossGidExtra]),
				extrasOwnershipRevision:
					log._instanceLifecycle._receiveOwnershipRevision,
			}));
		const settle = sinon
			.stub(log, "settlePersistedDelivery")
			.callsFake(async (...args: any[]) => {
				args[6]?.(
					[freshLeaders],
					log._instanceLifecycle._receiveOwnershipRevision,
				);
			});
		const optimisticDelivery = sinon.spy(log, "_appendDeliverToReplicators");
		const backfill = sinon.stub(log, "queueAppendBackfill");
		const lifecycle = log.captureReplicationOwnershipLifecycle();

		try {
			const { entry } = await writer.add("preserve-replication-degree", {
				target: "replicators",
				replicas: 3,
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 1_000,
				},
			});

			expect(optimisticDelivery.notCalled).to.equal(true);
			expect(settle.calledOnce).to.equal(true);
			expect(settle.firstCall.args[5]).to.equal(true);
			expect(plan.calledOnce).to.equal(true);
			expect(extras.calledOnce).to.equal(true);
			expect(backfill.callCount).to.equal(4);
			expect(backfill.getCalls().map((call) => call.args[0])).to.have.members([
				...freshlyPlannedLeaders,
				fullReplicaExtra,
				crossGidExtra,
			]);
			expect(
				backfill
					.getCalls()
					.every(
						(call) =>
							call.args[1].hash === entry.hash && call.args[2] === lifecycle,
					),
			).to.equal(true);
			expect(
				backfill.getCalls().some((call) => call.args[0] === "stale-leader-b"),
			).to.equal(false);
		} finally {
			backfill.restore();
			optimisticDelivery.restore();
			settle.restore();
			extras.restore();
			plan.restore();
			nativePlan.restore();
		}
	});

	it("keeps full replicas and cross-GID owners in deferred dissemination", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("deferred-dissemination", {
			target: "none",
		});
		const log = writer.log as any;
		const selfHash = writer.node.identity.publicKey.hashcode();
		const lifecycle = log.captureReplicationOwnershipLifecycle();
		const fullReplicas = sinon
			.stub(log, "getFullReplicaCandidates")
			.resolves(new Set([selfHash, "full-replica"]));
		const references = sinon
			.stub(log, "_mergeLeadersFromGidReferences")
			.callsFake(async (...args: any[]) => {
				(args[2] as Map<string, { intersecting: boolean }>).set(
					"cross-gid-leader",
					{ intersecting: true },
				);
			});

		const extras = await log.collectDeferredAppendBackfillExtras(
			entry,
			2,
			new Map([[selfHash, { intersecting: true }]]),
			undefined,
			lifecycle,
		);

		extras.extraTargets.delete(selfHash);
		expect([...extras.extraTargets]).to.deep.equal([
			"full-replica",
			"cross-gid-leader",
		]);
		expect(extras.extrasOwnershipRevision).to.equal(
			log._instanceLifecycle._receiveOwnershipRevision,
		);
		expect(fullReplicas.calledOnceWithExactly(2)).to.equal(true);
		expect(references.called).to.equal(true);
		expect(references.lastCall.args[4]).to.deep.equal({
			freshLeaderPlan: true,
		});
	});

	it("does not let best-effort backfill mask the persisted-delivery failure", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const selfHash = writer.node.identity.publicKey.hashcode();
		const primaryFailure = new Error("receipt settlement failed");
		const settle = sinon
			.stub(log, "settlePersistedDelivery")
			.callsFake(async (...args: any[]) => {
				args[6]?.(
					[
						new Map([
							[selfHash, { intersecting: true }],
							["planned-repair-target", { intersecting: true }],
						]),
					],
					log._instanceLifecycle._receiveOwnershipRevision,
				);
				throw primaryFailure;
			});
		const backfill = sinon
			.stub(log, "queuePersistedAppendBackfill")
			.throws(new Error("secondary best-effort failure"));
		let failure: unknown;

		try {
			await writer.add("preserve-primary-failure", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 1_000,
				},
			});
		} catch (error) {
			failure = error;
		}

		expect(failure).to.be.instanceOf(PersistedDeliveryError);
		expect((failure as PersistedDeliveryError).cause).to.equal(primaryFailure);
		expect(settle.calledOnce).to.equal(true);
		expect(backfill.calledOnce).to.equal(true);
	});

	it("rejects append backfill captured by stale lifecycle or ownership state", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const { entry } = await writer.add("backfill-generation", {
			target: "none",
		});
		const staleLifecycle = log.captureReplicationOwnershipLifecycle();

		log.startRepairLifecycle();
		log.queueAppendBackfill("stale-target", entry, staleLifecycle);
		expect(log._repair.peers.size).to.equal(0);

		const currentLifecycle = log.captureReplicationOwnershipLifecycle();
		const staleOwnershipRevision =
			log._instanceLifecycle._receiveOwnershipRevision;
		log._instanceLifecycle._receiveOwnershipRevision++;
		const currentOwnershipRevision =
			log._instanceLifecycle._receiveOwnershipRevision;
		const backfill = sinon.stub(log, "queueAppendBackfill");
		log.queuePersistedAppendBackfill(
			{
				entry,
				extraTargets: new Set(["stale-extra"]),
				extrasOwnershipRevision: staleOwnershipRevision,
			},
			new Map([
				[writer.node.identity.publicKey.hashcode(), { intersecting: true }],
				["fresh-base-leader", { intersecting: true }],
			]),
			currentLifecycle,
			currentOwnershipRevision,
		);

		expect(backfill.calledOnceWith("fresh-base-leader")).to.equal(true);
	});

	it("receipts a durable native receiver from its authoritative resident coordinates", async () => {
		directory = await fs.mkdtemp(
			path.join(os.tmpdir(), "peerbit-persisted-delivery-native-"),
		);
		const writerDirectory = path.join(directory, "writer");
		const receiverDirectory = path.join(directory, "receiver");
		session = await TestSession.connected(2, [
			crashSafeDirectoryOptions(writerDirectory),
			crashSafeDirectoryOptions(receiverDirectory),
		]);
		const writerArgs = {
			replicas: { min: 2 },
			replicate: { offset: 0, factor: 1 },
			timeUntilRoleMaturity: 0,
			sync: { rawExchangeHeads: true },
		};
		const receiverArgs = {
			...writerArgs,
			nativeGraph: true,
			nativeBackbone: { optional: false },
		};
		const writer = await session.peers[0].open(new EventStore<string, any>(), {
			args: writerArgs,
		});
		const receiver = await EventStore.open<EventStore<string, any>>(
			writer.address!,
			session.peers[1],
			{ args: receiverArgs },
		);
		const receiverClone = receiver.clone();
		await writer.log.waitForReplicators({
			coverageThreshold: 1,
			roleAge: 0,
			timeout: 15_000,
		});
		await writer.log.waitForReplicator(receiver.node.identity.publicKey, {
			roleAge: 0,
			timeout: 15_000,
		});
		await waitForPersistedCapability(writer, receiver);

		const receiverLog = receiver.log as any;
		expect(receiverLog._nativeBackbone).to.exist;
		expect(
			receiverLog._coordinates.canUseBackboneOnlyCoordinatePersistence(),
		).to.equal(true);

		const { entry } = await writer.add("native-durable", {
			target: "replicators",
			delivery: {
				reliability: "persisted",
				minAcks: 1,
				timeout: 15_000,
			},
		});

		// The native receive fast path intentionally avoids the duplicate generic
		// coordinate write. A positive receipt must therefore be based on the
		// resident/native coordinate, not an accidentally populated generic row.
		expect(
			await receiverLog.entryCoordinatesIndex.get(toId(entry.hash)),
		).to.equal(undefined);
		expect(receiverLog._residentEntryCoordinatesByHash.get(entry.hash)).to
			.exist;
		expect(
			await receiverLog._coordinates.getAuthoritativeCoordinateEntryForReceipt(
				entry.hash,
			),
		).to.exist;
		expect(await receiverLog.remoteBlocks.localStore.has(entry.hash)).to.equal(
			true,
		);
		expect(
			await receiverLog.log.entryIndex.properties.index.get(toId(entry.hash)),
		).to.exist;

		// Native absence is authoritative too: never revive a removed coordinate
		// from a stale generic-index row when deciding whether to receipt it.
		const residentCoordinate = receiverLog._residentEntryCoordinatesByHash.get(
			entry.hash,
		);
		const authoritativeCoordinate =
			await receiverLog._coordinates.getAuthoritativeCoordinateEntryForReceipt(
				entry.hash,
			);
		const genericGet = sinon
			.stub(receiverLog.entryCoordinatesIndex, "get")
			.resolves({ value: authoritativeCoordinate });
		receiverLog._residentEntryCoordinatesByHash.delete(entry.hash);
		try {
			expect(
				await receiverLog._coordinates.getAuthoritativeCoordinateEntryForReceipt(
					entry.hash,
				),
			).to.equal(undefined);
			expect(genericGet.callCount).to.equal(0);
		} finally {
			receiverLog._residentEntryCoordinatesByHash.set(
				entry.hash,
				residentCoordinate,
			);
			genericGet.restore();
		}

		// Reopen the same on-disk native receiver without the writer. This is a
		// fresh-process-shaped hydration check; dedicated SIGKILL tests cover the
		// physical block/index/native-journal primitives separately.
		await session.stop();
		session = undefined;
		session = await TestSession.disconnected(1, [
			crashSafeDirectoryOptions(receiverDirectory),
		]);
		const reopened = await session.peers[0].open(receiverClone, {
			args: { ...receiverArgs, replicate: false },
		});
		const reopenedLog = reopened.log as any;
		expect(await reopenedLog.log.has(entry.hash)).to.equal(true);
		expect(
			await reopenedLog.entryCoordinatesIndex.get(toId(entry.hash)),
		).to.equal(undefined);
		expect(reopenedLog._residentEntryCoordinatesByHash.get(entry.hash)).to
			.exist;
		// A restored hash alone is not enough. Receipt validation and leader
		// planning need the retained coordinate's original shallow metadata.
		const rows = await reopenedLog.readPersistedReceiptRows([entry.hash]);
		expect(rows).to.have.length(1);
		const { coordinate } = rows[0];
		expect(coordinate.meta.gid).to.equal(entry.meta.gid);
		expect(coordinate.meta.next).to.deep.equal(entry.meta.next);
		expect(coordinate.meta.data).to.deep.equal(entry.meta.data);
		expect(coordinate.wallTime).to.equal(entry.meta.clock.timestamp.wallTime);
		expect(coordinate.getMetaBytes()).to.deep.equal(
			authoritativeCoordinate.getMetaBytes(),
		);
	});

	it("does not count a receipt signed by a peer other than the requested leader", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("forged-receipt", { target: "none" });
		const log = writer.log as any;
		const leader = "durable-leader";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer: leader },
		};
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[leader, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const request = sinon.stub(log.rpc, "request").callsFake(async () => [
			{
				response: new ConfirmEntriesMessage({ hashes: [entry.hash] }),
				from: { hashcode: () => "forged-peer" },
				message: { header: { session: 1n } },
			},
		]);

		try {
			await expect(
				log.settlePersistedDelivery(planningRecords(log, [entry]), 1, {
					reliability: "persisted",
					minAcks: 1,
					timeout: 150,
				}),
			).to.be.rejectedWith(
				"Timed out waiting for 1 persisted remote replicas.",
			);
			expect(request.callCount).to.be.greaterThan(0);
			expect(request.firstCall.args[1].mode.to).to.deep.equal([leader]);
		} finally {
			request.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("waits for exact receiver freshness before the first transfer", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("receiver-freshness", {
			target: "none",
		});
		const log = writer.log as any;
		const peer = "fresh-receiver";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const events: string[] = [];
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const retry = sinon.stub(log, "waitPersistedReceiptRetry").resolves();
		const confirmation = sinon
			.stub(log._v2Send, "confirmLatestForPeer")
			.onFirstCall()
			.callsFake(async () => {
				events.push("freshness:blocked");
				throw new Error("receiver has not applied the role state");
			});
		confirmation.onSecondCall().callsFake(async () => {
			events.push("freshness:applied");
		});
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.resolves(true);
		const push = sinon
			.stub(log, "pushEntryHashes")
			.callsFake(async (...args: unknown[]) => {
				const hashes = args[1] as string[];
				const options = args[2] as any;
				events.push("transfer");
				options.onChunkAttempted(hashes);
				await options.onChunkSent(hashes);
			});
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				events.push("receipt");
				const message = args[0] as RequestPersistedEntriesV1;
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: { header: { session: 1n } },
					},
				];
			});

		try {
			await log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 1_000,
				},
			});
			expect(events).to.deep.equal([
				"freshness:blocked",
				"freshness:applied",
				"transfer",
				"receipt",
			]);
			expect(confirmation.callCount).to.equal(2);
			expect(push.calledOnce).to.be.true;
			expect(request.calledOnce).to.be.true;
		} finally {
			request.restore();
			push.restore();
			waitForAdmission.restore();
			confirmation.restore();
			retry.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("rejects a receipt request retargeted to the wrong receiver session", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const { entry } = await writer.add("wrong-receiver-session", {
			target: "replicators",
		});
		await waitForResolved(
			async () => expect(await receiver.log.log.has(entry.hash)).to.equal(true),
			{ timeout: 15_000 },
		);

		const receiverHash = receiver.node.identity.publicKey.hashcode();
		const current = (writer.log as any).persistedReceiptPeerSession(
			receiverHash,
		);
		expect(current).to.exist;
		const responses = await writer.log.rpc.request(
			new RequestPersistedEntriesV1({
				expectedReceiverSession: current.capabilitySession + 1n,
				hashes: [entry.hash],
			}),
			{
				mode: new SilentDelivery({ to: [receiverHash], redundancy: 1 }),
				amount: 1,
				timeout: 250,
			},
		);
		expect(responses).to.deep.equal([]);
	});

	for (const nativeCoordinates of [false, true]) {
		it(`receipts a committed receive after live generation cancellation and disk barriers (${nativeCoordinates ? "native coordinates" : "SQLite"})`, async () => {
			const { writer, receiver } = await openPair(
				true,
				undefined,
				nativeCoordinates,
			);
			await waitForPersistedCapability(writer, receiver);
			const receiverLog = receiver.log as any;
			expect(
				receiverLog._coordinates.canUseBackboneOnlyCoordinatePersistence(),
			).to.equal(nativeCoordinates);
			if (nativeCoordinates) expect(receiverLog._nativeBackbone).to.exist;
			else expect(receiverLog._nativeBackbone).to.equal(undefined);
			const oldOnChange = receiverLog._logProperties.onChange;
			const gate = pDefer<void>();
			const barrierGate = pDefer<void>();
			let receivedHash: string | undefined;
			const pending: Promise<unknown>[] = [];
			const track = <T>(promise: Promise<T>) => {
				void promise.catch(() => {});
				pending.push(promise);
				return promise;
			};
			receiverLog._logProperties.onChange = async (change: {
				added: Array<{ entry: { hash: string } }>;
			}) => {
				if (receivedHash === undefined && change.added.length > 0) {
					receivedHash = change.added[0]!.entry.hash;
					await gate.promise;
				}
			};
			const lowerJoin = sinon.spy(receiver.log.log, "join");
			try {
				const append = track(
					writer.add("cancelled-but-committed", {
						target: "replicators",
						meta: { next: [] },
					}),
				);
				await waitForResolved(() => expect(receivedHash).to.be.a("string"), {
					timeout: 5_000,
				});
				expect(await receiver.log.log.has(receivedHash!)).to.equal(true);
				const receiveSignal = lowerJoin.firstCall.args[1]?.signal;
				expect(receiveSignal).to.be.instanceOf(AbortSignal);
				const lowerOutcome = track(
					Promise.resolve(lowerJoin.firstCall.returnValue).then(
						() => undefined,
						(error: unknown) => error,
					),
				);
				const draining = track(
					receiverLog.drainPeerReceiveHandlers(
						writer.node.identity.publicKey.hashcode(),
					),
				);
				expect(receiveSignal!.aborted).to.equal(true);
				gate.resolve();
				const [{ entry }] = await Promise.all([append, draining]);
				expect(await lowerOutcome).to.equal(receiveSignal!.reason);
				expect(entry.hash).to.equal(receivedHash);
				expect(await receiver.log.log.has(entry.hash)).to.equal(true);
				expect(await receiver.log.log.blocks.has(entry.hash)).to.equal(true);
				expect(
					(
						await receiverLog._coordinates.getAuthoritativeCoordinateEntryForReceipt(
							entry.hash,
						)
					)?.hash,
				).to.equal(entry.hash);
				expect(
					(await receiver.log.entryCoordinatesIndex.get(toId(entry.hash)))
						?.value.hash,
				).to.equal(nativeCoordinates ? undefined : entry.hash);
				const storage = receiverLog.resolvePersistedReceiptStorage();
				expect(storage).to.exist;
				sinon
					.stub(receiverLog, "resolvePersistedReceiptStorage")
					.returns(storage);
				const barrierEntered = pDefer<void>();
				const realBarrier = storage.coordinate.barrier.bind(storage.coordinate);
				const coordinateBarrier = sinon
					.stub(storage.coordinate, "barrier")
					.callsFake(async () => {
						await realBarrier();
						barrierEntered.resolve();
						await barrierGate.promise;
					});
				const otherBarriers = [...new Set([storage.block, storage.lower])]
					.filter((store) => store !== storage.coordinate)
					.map((store) => sinon.spy(store, "barrier"));
				const receiverHash = receiver.node.identity.publicKey.hashcode();
				const current = (writer.log as any).persistedReceiptPeerSession(
					receiverHash,
				);
				expect(current).to.exist;
				let settled = false;
				const receipt = track(
					writer.log.rpc
						.request(
							new RequestPersistedEntriesV1({
								expectedReceiverSession: current.capabilitySession,
								hashes: [entry.hash],
							}),
							{
								mode: new SilentDelivery({ to: [receiverHash], redundancy: 1 }),
								amount: 1,
								timeout: 5_000,
							},
						)
						.then((responses) => {
							settled = true;
							return responses;
						}),
				);
				await Promise.race([
					barrierEntered.promise,
					receipt.then(() => {
						throw new Error("receipt settled before its disk barrier");
					}),
				]);
				expect(settled).to.equal(false);
				barrierGate.resolve();
				const responses = await receipt;
				expect(coordinateBarrier.calledOnce).to.equal(true);
				for (const barrier of otherBarriers)
					expect(barrier.calledOnce).to.equal(true);
				expect(responses).to.have.length(1);
				expect(responses[0]!.response).to.be.instanceOf(ConfirmEntriesMessage);
				expect(
					(responses[0]!.response as ConfirmEntriesMessage).hashes,
				).to.deep.equal([entry.hash]);
			} finally {
				gate.resolve();
				barrierGate.resolve();
				await Promise.allSettled(pending);
				receiverLog._logProperties.onChange = oldOnChange;
				lowerJoin.restore();
			}
		});
	}

	for (const kind of ["block", "coordinate", "rollback", "untracked put"]) {
		it(`excludes a pending ${kind} from an earlier durable receipt`, async () => {
			const { writer, receiver } = await openPair(true, undefined, true);
			await waitForPersistedCapability(writer, receiver);
			const addHead = async (value: string) => {
				const { entry } = await writer.add(value, {
					target: "replicators",
					meta: { next: [] },
					delivery: { reliability: "persisted", minAcks: 1 },
				});
				return entry.hash;
			};
			const a = await addHead("unchanged");
			const b = await addHead("reinserted");
			const log = receiver.log as any;
			const blocks = receiver.log.log.blocks;
			const bytes = await blocks.get(b);
			const local = log.remoteBlocks.localStore;
			const durable = local.durable;
			const storage = log.resolvePersistedReceiptStorage();
			sinon.stub(log, "resolvePersistedReceiptStorage").returns(storage);
			const barrier = storage.block.barrier.bind(storage.block);
			const fenced = pDefer<void>();
			const resume = pDefer<void>();
			if (kind === "block") {
				// Pause after the last read has already observed both hashes.
				const read = log.readPersistedReceiptRows.bind(log);
				let reads = 0;
				sinon
					.stub(log, "readPersistedReceiptRows")
					.callsFake(async (...args: any[]) => {
						const rows = await read(...args);
						if (++reads === 3) {
							fenced.resolve();
							await resume.promise;
						}
						return rows;
					});
			} else if (kind !== "untracked put") {
				sinon.stub(storage.block, "barrier").callsFake(async () => {
					await barrier();
					fenced.resolve();
					await resume.promise;
				});
			}
			const request = (): Promise<ConfirmEntriesMessage | undefined> =>
				log.enqueuePersistedReceipt(
					{ hashes: [a, b], current: () => true },
					log.captureReplicationOwnershipLifecycle(),
				);
			const writing = pDefer<void>();
			const release = pDefer<void>();
			if (kind === "untracked put") {
				await blocks.rm(b);
				await barrier();
				// Generic put has installed hot bytes but is still waiting on
				// an older cleanup before registering its durable mirror.
				sinon.stub(local, "waitForNativeDeleteCleanup").callsFake(async () => {
					writing.resolve();
					await release.promise;
				});
				const put = local.put({ cid: b, block: { bytes } });
				try {
					await Promise.race([writing.promise, put]);
					expect(await blocks.has(b)).to.equal(true);
					expect(await durable.has(b)).to.equal(false);
					expect((await request())?.hashes).to.deep.equal([a]);
				} finally {
					release.resolve();
					await put;
				}
				expect((await request())?.hashes).to.deep.equal([a, b]);
				return;
			}
			const receipt = request();
			let replacement: Promise<unknown> | undefined;
			try {
				await Promise.race([
					fenced.promise,
					receipt.then(() => {
						throw new Error("receipt settled before its block barrier");
					}),
				]);
				if (kind === "rollback") {
					const coords = log._coordinates;
					const index = log.log.entryIndex;
					const owner = await index.acquireHashMutationLocks([b]);
					const snapshot = coords.snapshotResidentCoordinateEntries([b], owner);
					replacement = (async () => {
						try {
							await coords.deleteCoordinatesForHashes([b], undefined, owner);
							await coords.flushNativeBackboneCoordinateJournal();
							coords.rollbackNativeBackboneCoordinateAppend(b, snapshot);
							writing.resolve();
							await release.promise;
							await coords.flushNativeBackboneCoordinateJournal();
						} finally {
							coords.settleResidentCoordinateSnapshot(snapshot);
							index.releaseHashMutationLocks(owner);
						}
					})();
					await Promise.race([writing.promise, replacement]);
					expect(
						log._nativeBackbone.coordinatePendingJournalLength,
					).to.be.greaterThan(0);
				} else if (kind === "coordinate") {
					const coords = log._coordinates;
					const entry =
						await coords.getAuthoritativeCoordinateEntryForReceipt(b);
					await coords.deleteCoordinatesForHashes([b]);
					await coords.flushNativeBackboneCoordinateJournal();
					const flush =
						coords.flushNativeBackboneCoordinateJournalOnAppend.bind(coords);
					sinon
						.stub(coords, "flushNativeBackboneCoordinateJournalOnAppend")
						.callsFake(async (...args: any[]) => {
							writing.resolve();
							await release.promise;
							return flush(...args);
						});
					replacement = coords.persistHeads([
						{
							entry,
							coordinates: entry.coordinates,
							replicas: entry.coordinates.length,
							leaders: false,
							assignedToRangeBoundary: entry.assignedToRangeBoundary,
						},
					]);
					await Promise.race([writing.promise, replacement!]);
					expect(
						(await coords.getAuthoritativeCoordinateEntryForReceipt(b))?.hash,
					).to.equal(b);
					expect(
						log._nativeBackbone.coordinatePendingJournalLength,
					).to.be.greaterThan(0);
				} else {
					await blocks.rm(b);
					await barrier();
					const put = durable.putKnown.bind(durable);
					sinon.stub(durable, "putKnown").callsFake(async (...args: any[]) => {
						if (args[0] === b) {
							writing.resolve();
							await release.promise;
						}
						return put(...args);
					});
					replacement = Promise.resolve(blocks.putKnown!(b, bytes!));
					await Promise.race([writing.promise, replacement]);
					expect(await blocks.has(b)).to.equal(true);
					expect(await durable.has(b)).to.equal(false);
				}
				resume.resolve();
				expect((await receipt)?.hashes).to.deep.equal([a]);
			} finally {
				resume.resolve();
				release.resolve();
				await Promise.allSettled([receipt, replacement]);
			}
			await replacement;
			expect((await request())?.hashes).to.deep.equal([a, b]);
		});
	}

	it("reissues an idempotent receipt after the first durable response is lost", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const rpc = writer.log.rpc as any;
		const originalRequest = rpc.request.bind(rpc);
		let droppedResponseHashes: string[] | undefined;
		let receiptRequests = 0;
		const request = sinon
			.stub(rpc, "request")
			.callsFake(async (...args: any[]) => {
				const responses = await originalRequest(...args);
				if (args[0] instanceof RequestPersistedEntriesV1) {
					receiptRequests++;
					const confirmedHashes = responses.flatMap(
						(response: any) => response.response.hashes,
					);
					if (!droppedResponseHashes && confirmedHashes.length > 0) {
						droppedResponseHashes = confirmedHashes;
						throw new Error("dropped persisted receipt response");
					}
				}
				return responses;
			});

		try {
			const { entry } = await writer.add("retry-after-durable-response", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
				},
			});
			expect(droppedResponseHashes).to.deep.equal([entry.hash]);
			expect(receiptRequests).to.be.greaterThanOrEqual(2);
			expect(await receiver.log.log.has(entry.hash)).to.equal(true);
		} finally {
			request.restore();
		}
	});

	it("requests a receipt repair after a dropped initial entry", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const sharedLog = writer.log as any;
		let droppedInitialEntry = false;
		const originalPushEntryHashes = sharedLog.pushEntryHashes.bind(sharedLog);
		const attemptedReceiptRepair = new Set<string>();
		const presentAfterReceiptRepair = new Set<string>();
		const pushEntryHashes = sinon
			.stub(sharedLog, "pushEntryHashes")
			.callsFake(async (...args: any[]) => {
				const hashes = [...args[1]] as string[];
				if (args[2]?.repairHint !== true && !droppedInitialEntry) {
					droppedInitialEntry = true;
					// Model a transport attempt whose entry never arrives. Settlement must
					// probe it, observe the empty receipt, and schedule the repair round.
					args[2]?.onChunkAttempted?.(hashes);
					return;
				}
				const receiptRepairHashes =
					args[2]?.repairHint === true && args[2]?.operationQueue ? hashes : [];
				for (const hash of receiptRepairHashes) {
					// Background convergence can fill the entry after the missing
					// receipt response but before this repair dispatch. The invariant
					// is that settlement attempts the repair and the receiver has the
					// entry after it, not that absence remains observable at dispatch.
					attemptedReceiptRepair.add(hash);
				}
				const result = await originalPushEntryHashes(...args);
				for (const hash of receiptRepairHashes) {
					if (await receiver.log.log.has(hash)) {
						presentAfterReceiptRepair.add(hash);
					}
				}
				return result;
			});

		try {
			const { entry } = await writer.add("repair-before-receipt", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
				},
			});

			expect(droppedInitialEntry).to.equal(true);
			expect(attemptedReceiptRepair.has(entry.hash)).to.equal(true);
			expect(presentAfterReceiptRepair.has(entry.hash)).to.equal(true);
			expect(await receiver.log.log.has(entry.hash)).to.equal(true);
		} finally {
			pushEntryHashes.restore();
		}
	});

	it("lets a durable receipt rescue a lost post-admission confirmation", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const result = await writer.addMany(
			Array.from({ length: 257 }, (_, index) => `confirm-loss-${index}`),
			{ target: "none" },
		);
		const log = writer.log as any;
		const peer = "durable-peer";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const firstChunk = result.entries.slice(0, 256).map((entry) => entry.hash);
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const waitForAdmission = sinon.stub(
			log,
			"waitForPersistedTransferAdmission",
		);
		waitForAdmission.resolves(true);
		waitForAdmission.onFirstCall().resolves(false);
		const send = sinon.stub(log.rpc, "send").resolves();
		let requestCalls = 0;
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				requestCalls++;
				const message = args[0] as RequestPersistedEntriesV1;
				return [
					{
						response: new ConfirmEntriesMessage({
							hashes: requestCalls === 1 ? firstChunk : message.hashes,
						}),
						from: { hashcode: () => peer },
						message: { header: { session: 1n } },
					},
				];
			});

		try {
			await log.deliverPersistedEntries(result.entries, {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
				},
			});

			const transfers = send
				.getCalls()
				.map((call) => call.args[0])
				.filter(
					(message): message is ExchangeHeadsMessage<any> =>
						message instanceof ExchangeHeadsMessage,
				);
			const initialHashes = transfers
				.filter(
					(message) => (message.reserved[0] & EXCHANGE_HEADS_REPAIR_HINT) === 0,
				)
				.flatMap((message) =>
					message.heads.map((head: any) => head.entry.hash),
				);
			const repairHashes = transfers
				.filter(
					(message) => (message.reserved[0] & EXCHANGE_HEADS_REPAIR_HINT) !== 0,
				)
				.flatMap((message) =>
					message.heads.map((head: any) => head.entry.hash),
				);
			expect(initialHashes).to.deep.equal(firstChunk);
			expect(repairHashes).to.deep.equal([result.entries[256]!.hash]);
			expect(
				waitForAdmission
					.getCalls()
					.map((call) => [...(call.args[1] as ExpectedConfirmation).missing]),
			).to.deep.equal([firstChunk, [result.entries[256]!.hash]]);
			expect(log._expectedConfirmations.size).to.equal(0);
			expect(
				request.getCalls().map((call) => call.args[0].hashes),
			).to.deep.equal([firstChunk, [result.entries[256]!.hash]]);
		} finally {
			request.restore();
			send.restore();
			waitForAdmission.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("reaches a healthy ninth leader past eight unconfirmed leaders", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("healthy-quorum", { target: "none" });
		const log = writer.log as any;
		const healthy = "healthy-leader";
		const rejecting = Array.from(
			{ length: 8 },
			(_, index) => `rejecting-leader-${index}`,
		);
		const peers = [...rejecting, healthy];
		const sessions = new Map(
			peers.map((peer, index) => [
				peer,
				{
					capabilitySession: BigInt(index + 1),
					peerSession: { peer },
				},
			]),
		);
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map(peers.map((peer) => [peer, {}])));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((...args: unknown[]) => sessions.get(args[0] as string));
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.callsFake((...args: unknown[]) => {
				if (args[0] === healthy) return Promise.resolve(true);
				const signal = args[3] as AbortSignal;
				return new Promise<boolean>((resolve) => {
					const timeout = setTimeout(() => resolve(false), 1_500);
					const aborted = () => {
						clearTimeout(timeout);
						resolve(false);
					};
					if (signal.aborted) aborted();
					else signal.addEventListener("abort", aborted, { once: true });
				});
			});
		const send = sinon.stub(log.rpc, "send").callsFake((...args: unknown[]) => {
			const options = args[1] as any;
			const peer = options.mode.to[0] as string;
			if (peer === healthy) return Promise.resolve();
			const signal = options.signal as AbortSignal;
			return new Promise<void>((_resolve, reject) => {
				const aborted = () =>
					reject(signal.reason ?? new Error("chunk send aborted"));
				if (signal.aborted) aborted();
				else signal.addEventListener("abort", aborted, { once: true });
			});
		});
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const peer = (args[1] as any).mode.to[0] as string;
				if (peer !== healthy) return [];
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => healthy },
						message: {
							header: {
								session: sessions.get(healthy)!.capabilitySession,
							},
						},
					},
				];
			});

		try {
			const started = Date.now();
			await log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 2_000,
				},
			});
			expect(Date.now() - started).to.be.lessThan(1_800);
			expect(
				request.getCalls().some((call) => call.args[1].mode.to[0] === healthy),
			).to.equal(true);
			expect(
				send
					.getCalls()
					.filter((call) => call.args[0] instanceof ExchangeHeadsMessage)
					.every((call) => call.args[1].mode instanceof SilentDelivery),
			).to.equal(true);
		} finally {
			request.restore();
			send.restore();
			waitForAdmission.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("waits for slow block and coordinate durability barriers across receipt retries", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const receiverLog = receiver.log as any;
		const receiptStorage = receiverLog.resolvePersistedReceiptStorage();
		const resolveReceiptStorage = sinon
			.stub(receiverLog, "resolvePersistedReceiptStorage")
			.returns(receiptStorage);
		const blockDurability = receiptStorage.block;
		const coordinateDurability = receiptStorage.coordinate;
		expect(blockDurability).not.equal(coordinateDurability);

		let releaseBlock!: () => void;
		let releaseCoordinate!: () => void;
		const blockGate = new Promise<void>((resolve) => {
			releaseBlock = resolve;
		});
		const coordinateGate = new Promise<void>((resolve) => {
			releaseCoordinate = resolve;
		});
		const blockBarrier = sinon
			.stub(blockDurability, "barrier")
			.callsFake(() => blockGate);
		const coordinateBarrier = sinon
			.stub(coordinateDurability, "barrier")
			.callsFake(() => coordinateGate);
		const receiptRequests = sinon.spy(writer.log.rpc, "request");
		let settled = false;
		try {
			const write = writer
				.add("barrier-gated", {
					target: "replicators",
					delivery: {
						reliability: "persisted",
						minAcks: 1,
						timeout: 15_000,
					},
				})
				.then((result) => {
					settled = true;
					return result;
				});
			await waitForResolved(() => {
				expect(blockBarrier.calledOnce).to.equal(true);
				expect(coordinateBarrier.calledOnce).to.equal(true);
			});
			expect(settled).to.equal(false);
			// A durability barrier may outlast one bounded response wait. Retrying
			// must not turn its still-pending work into a positive receipt.
			await waitForResolved(
				() => {
					expect(
						receiptRequests
							.getCalls()
							.filter(
								(call) => call.args[0] instanceof RequestPersistedEntriesV1,
							).length,
					).to.be.at.least(2);
				},
				{ timeout: 5_000 },
			);
			expect(settled).to.equal(false);
			releaseBlock();
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(settled).to.equal(false);
			releaseCoordinate();
			await write;
			expect(settled).to.equal(true);
		} finally {
			releaseBlock();
			releaseCoordinate();
			blockBarrier.restore();
			coordinateBarrier.restore();
			resolveReceiptStorage.restore();
			receiptRequests.restore();
		}
	});

	const openReceiptReceiver = async () => {
		session = await TestSession.disconnected(1);
		const receiver = await session.peers[0].open(
			new EventStore<string, any>(),
			{
				args: {
					replicate: { offset: 0, factor: 1 },
					timeUntilRoleMaturity: 0,
					nativeGraph: false,
					nativeRangePlanner: false,
					nativeBackbone: false,
				},
			},
		);
		const log = receiver.log as any;
		// Independent heads retain their real lower rows and coordinates.
		const addHead = async (value: string) => {
			const { entry } = await receiver.add(value, {
				target: "none",
				meta: { next: [] },
			});
			return entry.hash;
		};
		const a = await addHead("a");
		const b = await addHead("b");
		const c = await addHead("c");
		const block = { barrier: sinon.stub().resolves() };
		const index = { barrier: sinon.stub().resolves() };
		sinon.stub(log, "resolvePersistedReceiptStorage").returns({
			block,
			lower: index,
			coordinate: index,
		});
		const stale = new Set<string>();
		sinon
			.stub(log, "isPersistedReceiptRequestSessionCurrent")
			.callsFake((...args: any[]) => !stale.has(args[2].fromHash));
		const enqueue = sinon.spy(log, "enqueuePersistedReceipt");
		const request = (
			fromHash: string,
			hashes: string[],
		): Promise<ConfirmEntriesMessage | undefined> =>
			log.handleRequestPersistedEntriesV1(
				new RequestPersistedEntriesV1({ expectedReceiverSession: 1n, hashes }),
				{ message: { header: { session: 1n } } },
				{
					fromHash,
					ownershipLifecycleController:
						log.captureReplicationOwnershipLifecycle(),
				},
			);
		const waitQueued = (count: number) =>
			waitForResolved(() => expect(enqueue.callCount).to.equal(count));
		// Keep the mutation lane occupied across asynchronous block preflights.
		const hold = pDefer<void>();
		const predecessor = log.withReplicationRangeMutationQueue(
			() => hold.promise,
		);
		const release = async () => {
			hold.resolve();
			await predecessor;
		};
		return { log, a, b, c, block, index, stale, request, waitQueued, release };
	};

	for (const [phase, label] of [
		"before the journal cut",
		"after the barriers",
		"after leader selection",
	].entries()) {
		it(`excludes mismatched receipt rows ${label}`, async () => {
			const { log, a, b, c, request, waitQueued, release } =
				await openReceiptReceiver();
			const lower = log.log.entryIndex.properties.index;
			const coordinates = log._coordinates;
			// Substitute a valid sibling in exactly one pass for each index.
			const read = lower.get.bind(lower);
			const locate =
				coordinates.getAuthoritativeCoordinateEntryForReceipt.bind(coordinates);
			let entries = 0;
			let positions = 0;
			sinon.stub(lower, "get").callsFake(async (...args: any[]) => {
				const row = await read(...args);
				return row?.value.hash === b && entries++ === phase
					? read(toId(a), args[1])
					: row;
			});
			sinon
				.stub(coordinates, "getAuthoritativeCoordinateEntryForReceipt")
				.callsFake(async (...args: any[]) =>
					locate(args[0] === c && positions++ === phase ? a : args[0]),
				);
			const receipt = request("first", [a, b, c]);
			try {
				await waitQueued(1);
			} finally {
				await release();
			}
			expect((await receipt)?.hashes).to.deep.equal([a]);
			expect((await request("second", [b, c]))?.hashes).to.deep.equal([b, c]);
		});
	}

	it("does not certify a coordinate first published during the group's journal cut", async () => {
		const { log, a, b, request, waitQueued, release } =
			await openReceiptReceiver();
		const coordinates = log._coordinates;
		const read =
			coordinates.getAuthoritativeCoordinateEntryForReceipt.bind(coordinates);
		let published = false;
		sinon
			.stub(coordinates, "getAuthoritativeCoordinateEntryForReceipt")
			.callsFake(async (...args: any[]) =>
				args[0] === b && !published ? undefined : read(args[0]),
			);
		sinon
			.stub(coordinates, "flushNativeBackboneCoordinateJournal")
			.callsFake(async () => {
				published = true;
			});
		const receipt = request("first", [a, b]);
		try {
			await waitQueued(1);
		} finally {
			await release();
		}
		expect((await receipt)?.hashes).to.deep.equal([a]);
		expect((await request("second", [b]))?.hashes).to.deep.equal([b]);
	});

	it("shares one durability turn across adjacent receipts but projects each ordered subset", async () => {
		const { log, a, b, c, block, index, request, waitQueued, release } =
			await openReceiptReceiver();
		const flush = sinon.spy(log.log.entryIndex, "flushPendingWrites");
		const journal = sinon.spy(
			log._coordinates,
			"flushNativeBackboneCoordinateJournal",
		);
		const first = request("first", [c, b]);
		const second = request("second", [b, a, c]);
		try {
			await waitQueued(2);
			expect(block.barrier.called).to.equal(false);
		} finally {
			await release();
		}
		const replies = await Promise.all([first, second]);
		expect(replies.map((reply) => reply?.hashes)).to.deep.equal([
			[c, b],
			[b, a, c],
		]);
		expect(flush.calledOnce).to.equal(true);
		expect(flush.firstCall.args[0]).to.have.members([a, b, c]);
		expect(journal.calledOnce).to.equal(true);
		expect(block.barrier.calledOnce).to.equal(true);
		expect(index.barrier.calledOnce).to.equal(true);
	});

	it("does not group receipts across an intervening range mutation", async () => {
		const { log, a, block, request, waitQueued, release } =
			await openReceiptReceiver();
		const first = request("first", [a]);
		try {
			await waitQueued(1);
			const mutation = log.withReplicationRangeMutationQueue(async () => {
				expect(block.barrier.callCount).to.equal(1);
				await log.remoteBlocks.localStore.rm(a);
			});
			const second = request("second", [a]);
			await waitQueued(2);
			await release();
			const [before, , after] = await Promise.all([first, mutation, second]);
			expect(before?.hashes).to.deep.equal([a]);
			expect(after?.hashes).to.deep.equal([]);
		} finally {
			await release();
		}
	});

	it("drops only the stale sender and fences late requests behind a new barrier", async () => {
		const { a, block, stale, request, waitQueued, release } =
			await openReceiptReceiver();
		const gate = pDefer<void>();
		block.barrier.onFirstCall().returns(gate.promise);
		const first = request("first", [a]);
		const second = request("second", [a]);
		try {
			await waitQueued(2);
			await release();
			await waitForResolved(() =>
				expect(block.barrier.calledOnce).to.equal(true),
			);
			stale.add("first");
			const late = request("late", [a]);
			await waitQueued(3);
			expect(block.barrier.callCount).to.equal(1);
			gate.resolve();
			const replies = await Promise.all([first, second, late]);
			expect(replies.map((reply) => reply?.hashes)).to.deep.equal([
				undefined,
				[a],
				[a],
			]);
			expect(block.barrier.callCount).to.equal(2);
		} finally {
			gate.resolve();
			await release();
		}
	});

	it("discards the whole receipt proof when ownership changes during final reads", async () => {
		const { log, a, b, request, waitQueued, release } =
			await openReceiptReceiver();
		const read = log.readPersistedReceiptRows.bind(log);
		let calls = 0;
		sinon
			.stub(log, "readPersistedReceiptRows")
			.callsFake(async (...args: any[]) => {
				const rows = await read(...args);
				if (++calls === 3) log._instanceLifecycle._receiveOwnershipRevision++;
				return rows;
			});
		const first = request("first", [a]);
		const second = request("second", [b]);
		try {
			await waitQueued(2);
		} finally {
			await release();
		}
		expect((await first)?.hashes).to.deep.equal([]);
		expect((await second)?.hashes).to.deep.equal([]);
		expect(calls).to.equal(3);
	});

	for (const failingRead of [
		"same row",
		"other row",
		"blocks",
		"lower",
	] as const) {
		it(`drains outstanding receipt reads before releasing a failed turn (${failingRead})`, async () => {
			const { log, a, b, block, request, waitQueued, release } =
				await openReceiptReceiver();
			const failure = new Error("failed receipt read");
			const slow = pDefer<void>();
			const started = pDefer<void>();
			const lower = log.log.entryIndex.properties.index;
			const hold = async () => {
				started.resolve();
				await slow.promise;
			};
			const get = sinon.stub(lower, "get").callThrough();
			if (failingRead === "lower") get.onFirstCall().rejects(failure);
			else get.onFirstCall().callsFake(hold);
			if (failingRead === "blocks" || failingRead === "lower") {
				// The first call is the admission preflight, outside the queue.
				const store = log.remoteBlocks.localStore;
				const probe = sinon.stub(store, "hasMany").callThrough().onSecondCall();
				if (failingRead === "blocks") probe.rejects(failure);
				else probe.callsFake(hold);
			} else {
				const read = sinon
					.stub(log._coordinates, "getAuthoritativeCoordinateEntryForReceipt")
					.callThrough();
				if (failingRead === "same row") read.onFirstCall().throws(failure);
				else read.onSecondCall().rejects(failure);
			}
			const result = Promise.allSettled([request("first", [a, b])]);
			const next = sinon.spy(async () => {});
			try {
				await waitQueued(1);
				await release();
				await started.promise;
				const follower = log.withReplicationRangeMutationQueue(next);
				const drained = sinon.spy();
				const fence = log.drainReplicationRangeMutationQueue().then(drained);
				await new Promise<void>((resolve) => setImmediate(resolve));
				expect(next.called).to.equal(false);
				expect(drained.called).to.equal(false);
				expect(log._persistedReceiptRequestsInFlightTotal).to.equal(1);
				slow.resolve();
				expect(await result).to.deep.equal([
					{ status: "rejected", reason: failure },
				]);
				await Promise.all([follower, fence]);
				expect(next.calledOnce).to.equal(true);
				expect(block.barrier.called).to.equal(false);
				expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
			} finally {
				slow.resolve();
				await release();
				await result;
			}
		});
	}

	it("rejects every grouped receipt on barrier failure and frees its ingress slots", async () => {
		const { log, a, b, block, request, waitQueued, release } =
			await openReceiptReceiver();
		const failure = new Error("failed block barrier");
		block.barrier.onFirstCall().rejects(failure);
		const pending = Promise.allSettled([
			request("first", [a]),
			request("second", [b]),
		]);
		try {
			await waitQueued(2);
		} finally {
			await release();
		}
		for (const result of await pending) {
			expect(result).to.deep.equal({ status: "rejected", reason: failure });
		}
		expect(block.barrier.calledOnce).to.equal(true);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
		expect(log._persistedReceiptRequestsInFlight.size).to.equal(0);
		expect((await request("first", [a]))?.hashes).to.deep.equal([a]);
		expect(block.barrier.callCount).to.equal(2);
	});

	it("caps a receiver group by submitted present hashes before deduplication", async () => {
		const { log, a, block, request, waitQueued, release } =
			await openReceiptReceiver();
		try {
			// Blocks alone count towards work but must not earn receipts.
			const blocks = await log.remoteBlocks.localStore.putMany(
				Array.from({ length: 512 }, (_, i) => Uint8Array.of(i >> 8, i & 255)),
			);
			const hashes = [a, ...blocks];
			const first = request("first", hashes);
			const second = request("second", hashes);
			await waitQueued(2);
			await release();
			const replies = await Promise.all([first, second]);
			expect(replies.map((reply) => reply?.hashes)).to.deep.equal([[a], [a]]);
			expect(block.barrier.callCount).to.equal(2);
		} finally {
			await release();
		}
	});

	it("does not force durability barriers for absent receipt candidates", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);
		const receiverLog = receiver.log as any;
		const storage = receiverLog.resolvePersistedReceiptStorage();
		const barrierSpies = [...new Set(Object.values(storage))].map((store) =>
			sinon.spy(store as { barrier(): unknown }, "barrier"),
		);
		const lowerFlush = sinon.spy(
			receiverLog.log.entryIndex,
			"flushPendingWrites",
		);
		const coordinateFlush = sinon.spy(
			receiverLog._coordinates,
			"flushNativeBackboneCoordinateJournal",
		);
		const leaderPlan = sinon.spy(receiverLog, "findLeadersFromEntry");
		const missingHash = (await calculateRawCid(randomBytes(32))).cid;
		const receiverHash = receiver.node.identity.publicKey.hashcode();

		try {
			const responses = await (writer.log.rpc as any).request(
				new RequestPersistedEntriesV1({
					expectedReceiverSession: receiverLog.ownTransportSession(),
					hashes: [missingHash],
				}),
				{
					mode: new SilentDelivery({ to: [receiverHash], redundancy: 1 }),
					amount: 1,
					timeout: 5_000,
				},
			);
			expect(responses).to.have.length(1);
			expect(responses[0]!.response).to.be.instanceOf(ConfirmEntriesMessage);
			expect(responses[0]!.response.hashes).to.deep.equal([]);
			expect(lowerFlush.callCount).to.equal(0);
			expect(coordinateFlush.callCount).to.equal(0);
			expect(barrierSpies.every((spy) => spy.callCount === 0)).to.equal(true);
			expect(leaderPlan.callCount).to.equal(0);
		} finally {
			leaderPlan.restore();
			coordinateFlush.restore();
			lowerFlush.restore();
			for (const spy of barrierSpies) spy.restore();
		}
	});

	it("lets a memory non-replicator retire after a directory-backed receiver acknowledges", async () => {
		directory = await fs.mkdtemp(
			path.join(os.tmpdir(), "peerbit-persisted-delivery-receiver-"),
		);
		session = await TestSession.connected(2, [
			{},
			crashSafeDirectoryOptions(path.join(directory, "receiver")),
		]);
		const writer = await session.peers[0].open(new EventStore<string, any>(), {
			args: {
				replicas: { min: 1 },
				replicate: false,
				timeUntilRoleMaturity: 0,
			},
		});
		const receiver = await EventStore.open<EventStore<string, any>>(
			writer.address!,
			session.peers[1],
			{
				args: {
					replicas: { min: 1 },
					replicate: { offset: 0, factor: 1 },
					timeUntilRoleMaturity: 0,
				},
			},
		);
		await writer.log.waitForReplicator(receiver.node.identity.publicKey, {
			roleAge: 0,
			timeout: 15_000,
		});
		await waitForPersistedCapability(writer, receiver);

		const { entry } = await writer.add("retire-writer", {
			target: "replicators",
			delivery: {
				reliability: "persisted",
				minAcks: 1,
				timeout: 15_000,
			},
		});
		const leaders = await writer.log.findLeadersFromEntry(entry, 1, {
			roleAge: 0,
		});
		expect(leaders.has(writer.node.identity.publicKey.hashcode())).to.equal(
			false,
		);
		expect(leaders.has(receiver.node.identity.publicKey.hashcode())).to.equal(
			true,
		);
		expect(await receiver.log.log.has(entry.hash)).to.equal(true);
	});

	for (const initialPlan of ["empty", "self-only"] as const) {
		it(`reports an ${initialPlan} initial persisted leader plan despite a capable connected peer`, async () => {
			const { writer, receiver } = await openPair(true);
			await waitForPersistedCapability(writer, receiver);
			const receiverKey = receiver.node.identity.publicKey;
			const ready = await writer.log.waitForPersistedReceiptPeerReadiness(
				receiverKey,
				{ timeout: 15_000 },
			);
			expect(ready.status).to.equal("ready");
			const log = writer.log as any;
			// Isolate the already-existing first-plan rejection, not a transport,
			// capability, or maturity-policy failure. Do not manufacture a receipt.
			const leaders = new Map(
				initialPlan === "self-only"
					? [
							[
								writer.node.identity.publicKey.hashcode(),
								{ intersecting: true },
							],
						]
					: [],
			);
			const plan = sinon
				.stub(log, "planPersistedDeliveryLeaders")
				.resolves([leaders]);
			const append = sinon.spy(writer.log.log, "append");
			const recovery = sinon.spy(log, "waitForPersistedReceiptPeerReadiness");
			const request = sinon.spy(writer.log.rpc, "request");
			let failure: unknown;
			try {
				await writer.add(`ineligible-${initialPlan}`, {
					target: "replicators",
					delivery: { reliability: "persisted", minAcks: 1 },
				});
			} catch (error) {
				failure = error;
			}
			expect(failure).to.be.instanceOf(PersistedDeliveryError);
			const persistedFailure = failure as PersistedDeliveryError;
			expect(persistedFailure.cause).to.be.instanceOf(NoPeersError);
			expect((persistedFailure.cause as Error).message).to.equal(
				`No currently eligible remote entry leaders for persisted delivery on topic ${writer.log.rpc.topic}. Transport connectivity and receipt capability alone do not establish entry-leader eligibility.`,
			);
			expect(persistedFailure.localCommitSucceeded).to.equal(true);
			expect(persistedFailure.retrySafe).to.equal(false);
			expect(append.calledOnce).to.equal(true);
			const committed = await append.firstCall.returnValue;
			expect(persistedFailure.committedHashes).to.deep.equal([
				committed.entry.hash,
			]);
			expect(await writer.log.log.has(committed.entry.hash)).to.equal(true);
			expect(writer.log.log.length).to.equal(1);
			expect(plan.calledOnce).to.equal(true);
			expect(recovery.called).to.equal(false);
			expect(
				request
					.getCalls()
					.some((call) => call.args[0] instanceof RequestPersistedEntriesV1),
			).to.equal(false);
		});
	}

	it("times out after committing when no remote can issue receipts", async () => {
		const { writer, receiver } = await openPair(false);
		const receiverHash = receiver.node.identity.publicKey.hashcode();
		expect(
			((writer.log as any)._peerSyncCapabilities.get(receiverHash) ?? 0) &
				SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS,
		).to.equal(0);

		await expect(
			writer.add("non-capable", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 250,
				},
			}),
		).to.be.rejectedWith("Timed out waiting for 1 persisted remote replicas.");
		expect(writer.log.log.length).to.equal(1);
	});

	it("does not count legacy confirms as persisted receipts", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);

		const rpc = writer.log.rpc as any;
		const originalRequest = rpc.request.bind(rpc);
		const abortController = new AbortController();
		const cancellation = new Error("legacy confirm was ignored");
		let legacyConfirmInjected = false;
		let persistedRequestCount = 0;
		const request = sinon
			.stub(rpc, "request")
			.callsFake(async (...args: any[]) => {
				if (args[0] instanceof RequestPersistedEntriesV1) {
					persistedRequestCount++;
					if (!legacyConfirmInjected) {
						legacyConfirmInjected = true;
						await writer.log.onMessage(
							new ConfirmEntriesMessage({ hashes: args[0].hashes }),
							{ from: receiver.node.identity.publicKey } as any,
						);
					} else {
						abortController.abort(cancellation);
					}
					return [];
				}
				return originalRequest(...args);
			});

		try {
			await expect(
				writer.add("legacy-confirm", {
					target: "replicators",
					delivery: {
						reliability: "persisted",
						minAcks: 1,
						signal: abortController.signal,
					},
				}),
			).to.be.rejectedWith(cancellation.message);
			expect(
				request
					.getCalls()
					.some((call) => call.args[0] instanceof RequestPersistedEntriesV1),
			).to.equal(true);
			expect(legacyConfirmInjected).to.equal(true);
			expect(persistedRequestCount).to.be.greaterThan(1);
			expect(writer.log.log.length).to.equal(1);
		} finally {
			request.restore();
		}
	});

	it("does not count a stale persisted response session", async () => {
		const { writer, receiver } = await openPair(true);
		await waitForPersistedCapability(writer, receiver);

		const rpc = writer.log.rpc as any;
		const originalRequest = rpc.request.bind(rpc);
		const abortController = new AbortController();
		const cancellation = new Error("stale persisted response was ignored");
		let staleResponseInjected = false;
		let persistedRequestCount = 0;
		const request = sinon
			.stub(rpc, "request")
			.callsFake(async (...args: any[]) => {
				if (
					args[0] instanceof RequestPersistedEntriesV1 &&
					staleResponseInjected
				) {
					persistedRequestCount++;
					abortController.abort(cancellation);
					return [];
				}
				const responses = await originalRequest(...args);
				if (args[0] instanceof RequestPersistedEntriesV1) {
					persistedRequestCount++;
					for (const response of responses) {
						const wasCurrentSession =
							response.message.header.session ===
							args[0].expectedReceiverSession;
						response.message.header.session += 1n;
						if (
							wasCurrentSession &&
							response.response instanceof ConfirmEntriesMessage &&
							response.response.hashes.some((hash: string) =>
								args[0].hashes.includes(hash),
							)
						) {
							staleResponseInjected = true;
						}
					}
				}
				return responses;
			});

		try {
			await expect(
				writer.add("stale-session", {
					target: "replicators",
					delivery: {
						reliability: "persisted",
						minAcks: 1,
						signal: abortController.signal,
					},
				}),
			).to.be.rejectedWith(cancellation.message);
			expect(
				request
					.getCalls()
					.some((call) => call.args[0] instanceof RequestPersistedEntriesV1),
			).to.equal(true);
			expect(staleResponseInjected).to.equal(true);
			expect(persistedRequestCount).to.be.greaterThan(1);
			expect(writer.log.log.length).to.equal(1);
		} finally {
			request.restore();
		}
	});

	it("settles behind eight stale candidates without waiting for an extra peer", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("coordinator", { target: "none" });
		const log = writer.log as any;
		const peers = Array.from({ length: 10 }, (_, index) => `peer-${index}`);
		const sessions = new Map(
			peers.map((peer, index) => [
				peer,
				{
					capabilitySession: BigInt(index + 1),
					peerSession: { peer },
				},
			]),
		);
		const leaderPlan = new Map(peers.map((peer) => [peer, {}]));
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(leaderPlan);
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((...args: unknown[]) => sessions.get(args[0] as string));
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const options = args[1] as any;
				const peer = options.mode.to[0] as string;
				const index = peers.indexOf(peer);
				if (index < 8) {
					await new Promise((resolve) => setTimeout(resolve, 10));
					return [];
				}
				if (index === 9) {
					return new Promise((_resolve, reject) => {
						const rejectOnAbort = () =>
							reject(options.signal.reason ?? new Error("aborted"));
						if (options.signal.aborted) {
							rejectOnAbort();
							return;
						}
						options.signal.addEventListener("abort", rejectOnAbort, {
							once: true,
						});
					});
				}
				const receiptSession = sessions.get(peer)!;
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: {
							header: { session: receiptSession.capabilitySession },
						},
					},
				];
			});

		try {
			const started = Date.now();
			await log.settlePersistedDelivery(planningRecords(log, [entry]), 1, {
				reliability: "persisted",
				minAcks: 1,
				timeout: 1_000,
			});
			expect(Date.now() - started).to.be.lessThan(500);
			expect(
				request.getCalls().some((call) => call.args[1].mode.to[0] === "peer-8"),
			).to.equal(true);
		} finally {
			request.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("requires two distinct receipt signers for minAcks two", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("two-signers", { target: "none" });
		const log = writer.log as any;
		const peers = ["first-durable-peer", "second-durable-peer"];
		const sessions = new Map(
			peers.map((peer, index) => [
				peer,
				{
					capabilitySession: BigInt(index + 1),
					peerSession: { peer },
				},
			]),
		);
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map(peers.map((peer) => [peer, {}])));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((...args: unknown[]) => sessions.get(args[0] as string));
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		let releaseSecond!: () => void;
		const secondReceiptGate = new Promise<void>((resolve) => {
			releaseSecond = resolve;
		});
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const options = args[1] as any;
				const peer = options.mode.to[0] as string;
				if (peer === peers[1]) {
					await secondReceiptGate;
				}
				const receiptSession = sessions.get(peer)!;
				const receipt = {
					response: new ConfirmEntriesMessage({ hashes: message.hashes }),
					from: { hashcode: () => peer },
					message: {
						header: { session: receiptSession.capabilitySession },
					},
				};
				return peer === peers[0] ? [receipt, receipt] : [receipt];
			});

		let settled = false;
		try {
			const settlement = log
				.settlePersistedDelivery(planningRecords(log, [entry]), 2, {
					reliability: "persisted",
					minAcks: 2,
					timeout: 1_000,
				})
				.then(() => {
					settled = true;
				});
			await waitForResolved(() => expect(request.callCount).to.equal(2));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(settled).to.equal(false);
			releaseSecond();
			await settlement;
			expect(settled).to.equal(true);
		} finally {
			releaseSecond();
			request.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("requires an independent quorum for every hash in a batch", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const first = await writer.add("first", { target: "none" });
		const second = await writer.add("second", { target: "none" });
		const log = writer.log as any;
		const peerByHash = new Map([
			[first.entry.hash, "first-peer"],
			[second.entry.hash, "second-peer"],
		]);
		const sessions = new Map(
			[...peerByHash.values()].map((peer, index) => [
				peer,
				{
					capabilitySession: BigInt(index + 1),
					peerSession: { peer },
				},
			]),
		);
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake((...args: unknown[]) => {
				const entry = args[0] as { hash: string };
				return Promise.resolve(
					new Map([[peerByHash.get(entry.hash) as string, {}]]),
				);
			});
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((...args: unknown[]) => sessions.get(args[0] as string));
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		let releaseSecond!: () => void;
		const secondReceiptGate = new Promise<void>((resolve) => {
			releaseSecond = resolve;
		});
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const peer = (args[1] as any).mode.to[0] as string;
				if (peer === "second-peer") {
					await secondReceiptGate;
				}
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: {
							header: { session: sessions.get(peer)!.capabilitySession },
						},
					},
				];
			});

		let settled = false;
		try {
			const settlement = log
				.settlePersistedDelivery(
					planningRecords(log, [first.entry, second.entry]),
					1,
					{
						reliability: "persisted",
						minAcks: 1,
						timeout: 1_000,
					},
				)
				.then(() => {
					settled = true;
				});
			await waitForResolved(() => expect(request.callCount).to.equal(2));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(settled).to.equal(false);
			releaseSecond();
			await settlement;
			expect(settled).to.equal(true);
			expect(
				request
					.getCalls()
					.map((call) => [call.args[1].mode.to[0], call.args[0].hashes]),
			).to.have.deep.members([
				["first-peer", [first.entry.hash]],
				["second-peer", [second.entry.hash]],
			]);
		} finally {
			releaseSecond();
			request.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	const openScriptedReceiptDelivery = async (pair = false) => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("bounded-receipt-retry", {
			target: "none",
		});
		const second = pair
			? (await writer.add("concurrent-receipt", { target: "none" })).entry
			: undefined;
		const log = writer.log as any;
		const peer = "durable-peer";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		sinon.stub(log, "findLeadersFromEntry").resolves(new Map([[peer, {}]]));
		sinon.stub(log, "persistedReceiptPeerSession").returns(receiptSession);
		sinon.stub(log, "isReceiveOwnershipSnapshotStable").returns(true);
		sinon.stub(log._v2Send, "hasCurrentStateForPeer").returns(true);
		sinon.stub(log._v2Send, "isLatestConfirmedForPeer").returns(true);
		allowPersistedReceiptFreshness(log);
		const push = sinon
			.stub(log, "pushEntryHashes")
			.callsFake(async (...args: unknown[]) => {
				const hashes = args[1] as string[];
				const options = args[2] as {
					onChunkAttempted?: (hashes: string[]) => void;
				};
				options.onChunkAttempted?.(hashes);
			});
		const response = (hashes: string[], from = peer) => [
			{
				response: new ConfirmEntriesMessage({ hashes }),
				from: { hashcode: () => from },
				message: { header: { session: receiptSession.capabilitySession } },
			},
		];
		return { writer, log, entry, second, response, push };
	};

	const markedTransfer = (hash: string) =>
		new RawExchangeHeadsMessage({
			heads: [{ hash, bytes: new Uint8Array(), gidRefrences: [] }],
			reserved: new Uint8Array([PERSISTED_TRANSFER_FRAME, 0, 0, 0]),
		});

	it("waits only for matching pipelined frames already active in the exact session", async () => {
		const receives = new PersistedTransferReceives();
		const peer = { peerHash: "peer" } as any;
		const { signal } = new AbortController();
		const wait = () => receives.wait(peer, 1n, ["a", "b"], signal);
		const frame = markedTransfer("a");
		frame.reserved[0] = 0;
		expect(receives.begin(frame, peer, 1n)).to.equal(undefined);
		expect(wait()).to.equal(undefined);
		const first = receives.begin(markedTransfer("a"), peer, 1n)!;
		const second = receives.begin(markedTransfer("b"), peer, 1n)!;
		expect(receives.wait({ ...peer }, 1n, ["a"], signal)).to.equal(undefined);
		expect(receives.wait(peer, 2n, ["a"], signal)).to.equal(undefined);
		expect(receives.wait(peer, 1n, ["c"], signal)).to.equal(undefined);
		let settled = false;
		const pending = wait()!.then(() => {
			settled = true;
		});
		const later = receives.begin(markedTransfer("a"), peer, 1n)!;
		first();
		first();
		await Promise.resolve();
		expect(settled).to.equal(false);
		second();
		await Promise.resolve();
		expect(settled).to.equal(true);
		later();
		await pending;
		expect(wait()).to.equal(undefined);
	});

	it("bounds pipelined frame waits and frees slots on abort and expiry", async () => {
		// Only frame expiry needs virtual time. Yielding to the event loop
		// during a tick can also capture unrelated peers' background timers.
		const clock = sinon.useFakeTimers({
			toFake: ["setTimeout", "clearTimeout"],
		});
		const receives = new PersistedTransferReceives();
		const peer = { peerHash: "peer" } as any;
		const controller = new AbortController();
		const frame = markedTransfer("a");
		const oversized = markedTransfer("a");
		oversized.heads = Array(257).fill(oversized.heads[0]);
		expect(receives.begin(oversized, peer, 1n)).to.equal(undefined);
		for (let i = 0; i < 32; i++)
			expect(receives.begin(frame, peer, 1n)).to.exist;
		expect(receives.begin(frame, peer, 1n)).to.equal(undefined);
		expect(clock.countTimers()).to.equal(32);
		const waits = Array.from({ length: 8 }, () =>
			receives.wait(peer, 1n, ["a"], controller.signal),
		);
		expect(waits.every(Boolean)).to.equal(true);
		const { signal } = new AbortController();
		const wait = () => receives.wait(peer, 1n, ["a"], signal);
		expect(wait()).to.equal(undefined);
		controller.abort();
		await Promise.all(waits);
		let settled = false;
		const pending = wait()!.then(() => {
			settled = true;
		});
		clock.tick(249);
		await Promise.resolve();
		expect(settled).to.equal(false);
		clock.tick(1);
		await Promise.resolve();
		expect(settled).to.equal(true);
		await pending;
		expect(wait()).to.equal(undefined);
		receives.begin(frame, peer, 1n)!();
		expect(clock.countTimers()).to.equal(0);
	});

	it("never counts a finished transfer as receipt evidence or carries it across a reset", async () => {
		const { log } = await openScriptedReceiptDelivery();
		const receives = new PersistedTransferReceives();
		log._persistedTransferReceives = receives;
		const current = sinon
			.stub(log, "isPersistedReceiptRequestSessionCurrent")
			.returns(true);
		const blocks = sinon.spy(log.remoteBlocks.localStore, "hasMany");
		const mutation = sinon.spy(log, "withReplicationRangeMutationQueue");
		const hash = (await calculateRawCid(randomBytes(32))).cid;
		const peer = { peerHash: "peer" } as any;
		const request = () =>
			log.handleRequestPersistedEntriesV1(
				new RequestPersistedEntriesV1({
					expectedReceiverSession: 1n,
					hashes: [hash],
				}),
				{ message: { header: { session: 1n } } },
				{
					fromHash: "peer",
					session: peer,
					lease: new AbortController(),
					ownershipLifecycleController: new AbortController(),
				},
			);
		const finish = receives.begin(markedTransfer(hash), peer, 1n)!;
		const pending = request();
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(1);
		expect(blocks.notCalled).to.equal(true);
		finish();
		expect((await pending).hashes).to.deep.equal([]);
		expect(blocks.calledOnce).to.equal(true);
		const reset = receives.begin(markedTransfer(hash), peer, 1n)!;
		const stale = request();
		current.returns(false);
		reset();
		expect(await stale).to.equal(undefined);
		expect(blocks.calledOnce).to.equal(true);
		expect(mutation.notCalled).to.equal(true);
		expect(log._persistedReceiptRequestsInFlightTotal).to.equal(0);
	});

	const rootLane = (): RootTransferLane => ({
		peer: "one",
		peerSession: {} as RootTransferLane["peerSession"],
		receiveEpoch: {},
		capabilitySession: 1n,
		ownershipRevision: 1,
	});

	it("groups live roots only within one peer, session, epoch, revision and priority", async () => {
		const sent: string[][] = [];
		const queue = new PersistedRootTransfers(async (_, hashes) => {
			sent.push(hashes);
			return true;
		});
		const lane = rootLane();
		const push = (
			hash: string,
			change: Partial<RootTransferLane> = {},
			signal = new AbortController().signal,
			current = () => true,
		) => queue.push({ ...lane, ...change }, hash, 10, signal, current);
		let live = true;
		const stop = new AbortController();
		const pending = [
			push("first"),
			push("stale", {}, undefined, () => live),
			push("cancelled", {}, stop.signal),
			push("second"),
		];
		live = false;
		stop.abort();
		expect(await Promise.all(pending)).to.deep.equal([
			true,
			false,
			false,
			true,
		]);
		expect(sent).to.deep.equal([["first", "second"]]);
		for (const change of [
			{ peer: "two" },
			{ peerSession: rootLane().peerSession },
			{ receiveEpoch: {} },
			{ capabilitySession: 2n },
			{ ownershipRevision: 2 },
			{ plainSingletons: true },
			{ priority: 1 },
		]) {
			sent.length = 0;
			await Promise.all([push("a"), push("b", change)]);
			expect(sent).to.deep.equal([["a"], ["b"]]);
		}
	});

	it("bounds root frames by count and signed bytes and splits duplicate hashes", async () => {
		const sent: string[][] = [];
		const queue = new PersistedRootTransfers(async (_, hashes) => {
			sent.push(hashes);
			return true;
		});
		const lane = rootLane();
		const push = (hash: string, bytes = 100) =>
			queue.push(lane, hash, bytes, new AbortController().signal, () => true);
		const roots = Array.from({ length: 49 }, (_, i) => String(i));
		await Promise.all(roots.map((hash) => push(hash)));
		expect(sent).to.deep.equal([roots.slice(0, 48), ["48"]]);
		sent.length = 0;
		await Promise.all(roots.slice(0, 7).map((hash) => push(hash, 15 * 1024)));
		expect(sent).to.deep.equal([roots.slice(0, 6), ["6"]]);
		sent.length = 0;
		await Promise.all([push("a"), push("b"), push("a")]);
		expect(sent).to.deep.equal([["a", "b"], ["a"]]);
	});

	for (const cancelAll of [false, true]) {
		it(`isolates in-flight root cancellation and holds the last slot (cancel all: ${cancelAll})`, async () => {
			const started = pDefer<{
				hashes: string[];
				signal: AbortSignal;
				current: () => boolean;
			}>();
			const hold = pDefer<boolean>();
			const queue = new PersistedRootTransfers(
				async (_, hashes, signal, current) => {
					started.resolve({ hashes, signal, current });
					return hold.promise;
				},
			);
			const lane = rootLane();
			const a = new AbortController();
			const b = new AbortController();
			const results: boolean[] = [];
			const pending = Promise.all(
				[a, b].map((controller, i) =>
					queue
						.push(lane, i ? "b" : "a", 100, controller.signal, () => true)
						.then((sent) => results.push(sent)),
				),
			);
			const { hashes, signal, current } = await started.promise;
			try {
				expect(hashes).to.deep.equal(["a", "b"]);
				a.abort();
				await Promise.resolve();
				expect(results).to.deep.equal([false]);
				expect(signal.aborted).to.equal(false);
				expect(current()).to.equal(true);
				if (cancelAll) {
					b.abort();
					await Promise.resolve();
					expect(signal.aborted).to.equal(true);
					expect(current()).to.equal(false);
					expect(results).to.deep.equal([false]);
				}
			} finally {
				hold.resolve(true);
				await pending;
			}
			expect(results).to.deep.equal([false, !cancelAll]);
		});
	}

	it("propagates a failed root publish to every member and releases the lane", async () => {
		const failure = new Error("failed publish");
		const send = sinon.stub().resolves(true);
		send.onFirstCall().rejects(failure);
		const queue = new PersistedRootTransfers(send);
		const lane = rootLane();
		const push = (hash: string) =>
			queue.push(lane, hash, 10, new AbortController().signal, () => true);
		expect(await Promise.allSettled([push("a"), push("b")])).to.deep.equal([
			{ status: "rejected", reason: failure },
			{ status: "rejected", reason: failure },
		]);
		expect(await push("a")).to.equal(true);
		expect(send.callCount).to.equal(2);
	});

	const openPipelinedSender = async (capable = true) => {
		const fixture = await openScriptedReceiptDelivery(true);
		const { log, push } = fixture;
		push.restore(); // Exercise real chunk sends and admission callbacks.
		log._peerSyncCapabilities.set(
			"durable-peer",
			SYNC_CAPABILITY_PERSISTED_ENTRY_RECEIPTS |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_CONFIRM |
				(capable ? SYNC_CAPABILITY_PIPELINED_PERSISTED_RECEIPTS : 0),
		);
		const events: string[] = [];
		const flags: number[] = [];
		const transfers: string[][] = [];
		log._v2Send.confirmLatestForPeer.callsFake(async () => {
			events.push("fresh");
		});
		sinon.stub(log.rpc, "send").callsFake(async (...args: unknown[]) => {
			const message = args[0] as ExchangeHeadsMessage<any>;
			flags.push(message.reserved[0]!);
			transfers.push(message.heads.map(({ entry }) => entry.hash));
			events.push("send");
			await Promise.resolve();
			events.push("sent");
		});
		sinon.stub(log, "waitForPersistedTransferAdmission").callsFake(async () => {
			events.push("admission");
			return true;
		});
		return { ...fixture, flags, events, transfers };
	};

	for (const mode of ["negotiated", "older receiver", "explicit timeout"]) {
		it(`pipelines only a negotiated default-deadline transfer (${mode})`, async () => {
			const { writer, log, entry, response, flags, events } =
				await openPipelinedSender(mode !== "older receiver");
			sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
				events.push("receipt");
				return response((args[0] as RequestPersistedEntriesV1).hashes);
			});
			await writer.log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					...(mode === "explicit timeout" ? { timeout: 5_000 } : {}),
				},
			});
			const fast = mode === "negotiated";
			expect(flags).to.deep.equal([fast ? PERSISTED_TRANSFER_FRAME : 0]);
			expect(events).to.deep.equal([
				"fresh",
				"send",
				"sent",
				...(fast ? [] : ["admission"]),
				"receipt",
			]);
		});
	}

	it("rechecks a pipelined partial miss without replay, then repairs only still-missing hashes", async () => {
		const { writer, log, entry, second, response, flags, events, transfers } =
			await openPipelinedSender();
		const probes: string[][] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			events.push("receipt");
			probes.push([...hashes]);
			if (probes.length === 1) return response([entry.hash]);
			if (probes.length === 2) return response([]);
			return response(hashes);
		});
		await writer.log.deliverPersistedEntries([entry, second!], {
			target: "replicators",
			delivery: { reliability: "persisted", minAcks: 1 },
		});
		expect(probes).to.deep.equal([
			[entry.hash, second!.hash],
			[second!.hash],
			[second!.hash],
		]);
		expect(flags).to.deep.equal([
			PERSISTED_TRANSFER_FRAME,
			EXCHANGE_HEADS_REPAIR_HINT,
		]);
		expect(transfers).to.deep.equal([
			[entry.hash, second!.hash],
			[second!.hash],
		]);
		expect(events.filter((event) => event !== "fresh")).to.deep.equal([
			"send",
			"sent",
			"receipt",
			"receipt",
			"send",
			"sent",
			"admission",
			"receipt",
		]);
	});

	it("advertises the plain root pair budget only with eligible coordinates", async () => {
		const { log } = await openScriptedReceiptDelivery();
		const prior = log._logProperties.canGroupIndependentRoots;
		const backbone = log._nativeBackbone;
		const storage = log._persistedReceiptStorage;
		const coordinates = sinon.stub(
			log._coordinates,
			"canUseBackboneOnlyCoordinatePersistence",
		);
		const advertised = () => {
			const capabilities = log.replicationInfoV2ReceiveCapabilities();
			const pairs = !!(capabilities & SYNC_CAPABILITY_PLAIN_ROOT_PAIRS);
			expect(!!(capabilities & SYNC_CAPABILITY_PLAIN_SINGLETONS)).to.equal(pairs);
			return pairs;
		};
		try {
			log._persistedReceiptStorage = {};
			log._nativeBackbone = {};
			log._logProperties.canGroupIndependentRoots = async () => true;
			coordinates.returns(false);
			expect(advertised()).to.be.false;
			coordinates.returns(true);
			expect(advertised()).to.be.true;
			log._logProperties.canGroupIndependentRoots = undefined;
			expect(advertised()).to.be.false;
		} finally {
			coordinates.restore();
			log._persistedReceiptStorage = storage;
			log._nativeBackbone = backbone;
			log._logProperties.canGroupIndependentRoots = prior;
		}
	});

	it("pairs only opted-in plain roots and repairs just the missing hash", async () => {
		const { writer, log, response, flags, transfers } =
			await openPipelinedSender();
		const roots: Array<Awaited<ReturnType<typeof writer.add>>["entry"]> = [];
		for (let i = 0; i < 4; i++) {
			const { entry } = await writer.add(i + "x".repeat(64 * 1024), {
				target: "none",
				meta: { next: [] },
			});
			roots.push(entry);
		}
		const hashes = roots.map((entry) => entry.hash);
		const missing = hashes[1]!;
		const prior = log._logProperties.canGroupIndependentRoots;
		const capabilities = log._peerSyncCapabilities.get("durable-peer");
		let partial = 0;
		let prefixOnly = false;
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const request = args[0] as RequestPersistedEntriesV1;
			if (partial > 0) {
				partial--;
				if (prefixOnly)
					return response(request.hashes.filter((hash) => hash === hashes[0]));
				return response(request.hashes.filter((hash) => hash !== missing));
			}
			return response(request.hashes);
		});
		const deliver = () =>
			writer.log.deliverPersistedEntries(roots, {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1 },
			});
		try {
			log._logProperties.canGroupIndependentRoots = async () => true;
			await deliver();
			expect(transfers.splice(0)).to.deep.equal([
				hashes.slice(0, 2),
				hashes.slice(2),
			]);
			log._peerSyncCapabilities.set(
				"durable-peer",
				capabilities | SYNC_CAPABILITY_PLAIN_ROOT_PAIRS,
			);
			log._logProperties.canGroupIndependentRoots = undefined;
			await deliver();
			expect(transfers.splice(0)).to.deep.equal([
				hashes.slice(0, 2),
				hashes.slice(2),
			]);
			log._logProperties.canGroupIndependentRoots = async () => true;
			const { entry: child } = await writer.add("y".repeat(64 * 1024), {
				target: "none",
				meta: { next: [roots[0]!] },
			});
			const parent = roots[3]!;
			roots[3] = child;
			await deliver();
			expect(transfers.splice(0)).to.deep.equal([
				hashes.slice(0, 2),
				[hashes[2], child.hash],
			]);
			roots[3] = parent;
			partial = 2;
			flags.length = 0;
			await deliver();
			expect(transfers).to.deep.equal([hashes, [missing]]);
			expect(flags).to.deep.equal([
				PERSISTED_TRANSFER_FRAME | GROUPED_ROOT_FRAME,
				EXCHANGE_HEADS_REPAIR_HINT,
			]);
			// A throwing second hook leaves a committed prefix. A partial
			// retry must not pair the third root with the failing second.
			transfers.length = flags.length = 0;
			prefixOnly = true;
			partial = 2;
			await deliver();
			expect(transfers).to.deep.equal([hashes, [missing], hashes.slice(2)]);
			expect(flags).to.deep.equal([
				PERSISTED_TRANSFER_FRAME | GROUPED_ROOT_FRAME,
				EXCHANGE_HEADS_REPAIR_HINT,
				EXCHANGE_HEADS_REPAIR_HINT,
			]);
		} finally {
			log._logProperties.canGroupIndependentRoots = prior;
			log._peerSyncCapabilities.set("durable-peer", capabilities);
		}
	});

	const exercisePlainSingletons = async (rawExchangeHeads: boolean) => {
		const { writer, log, entry, second, response, flags, transfers } =
			await openPipelinedSender();
		const roots = [entry];
		for (let i = 1; i < 4; i++) {
			roots.push(
				(
					await writer.add("plain-" + i, {
						target: "none",
						meta: { next: [] },
					})
				).entry,
			);
		}
		const hashes = roots.map((root) => root.hash);
		const missing = hashes[1]!;
		const peer = "durable-peer";
		const missingHash = (await calculateRawCid(randomBytes(32))).cid;
		const large = await writer.add("x".repeat(16 * 1024), {
			target: "none",
			meta: { next: [] },
		});
		const overBudget = [];
		for (let i = 0; i < 7; i++) {
			const result = await writer.add(i + "x".repeat(14 * 1024), {
				target: "none",
				meta: { next: [] },
			});
			overBudget.push(result.entry.hash);
		}
		const pairs =
			log._peerSyncCapabilities.get(peer) | SYNC_CAPABILITY_PLAIN_ROOT_PAIRS;
		const capable = pairs | SYNC_CAPABILITY_PLAIN_SINGLETONS;
		const originalBackbone = log._nativeBackbone;
		const originalProperties = log._logProperties;
		const probes: string[][] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			probes.push([...hashes]);
			return response(
				probes.length <= 2 ? hashes.filter((hash) => hash !== missing) : hashes,
			);
		});
		const deliver = (
			value: typeof entry,
			options?: { timeout?: number; signal?: AbortSignal },
		) =>
			writer.log.deliverPersistedEntries([value], {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1, ...options },
			});
		try {
			log._nativeBackbone ??= {};
			log._logProperties = {
				...originalProperties,
				sync: { rawExchangeHeads },
				canGroupIndependentRoots: async () => true,
			};
			// Exercise the real capability mask and signed session gate.
			log.persistedReceiptPeerSession.restore();
			log.uniqueReplicators.add(peer);
			log._peerSyncCapabilities.set(peer, capable);
			log._peerSyncCapabilitySessions.set(peer, 1n);
			log._peerSyncCapabilityTimestamps.set(peer, 1n);
			sinon
				.stub(log._peerSessions, "current")
				.withArgs(peer)
				.returns({
					phase: "open",
					isActive: () => true,
				});
			sinon.stub(log._v2Receive, "isCurrentActive").returns(true);
			const queue = log.persistedRootTransfers;
			const push = queue.push.bind(queue);
			let revokeAfter = 0;
			const queued = sinon.stub(queue, "push").callsFake((...args: any[]) => {
				const result = push(...args);
				if (revokeAfter && --revokeAfter === 0)
					log._peerSyncCapabilities.set(peer, pairs);
				return result;
			});
			await Promise.all(roots.map((root) => deliver(root)));
			expect(transfers[0]).to.have.members(hashes);
			expect(transfers.slice(1)).to.deep.equal([[missing]]);
			expect(flags).to.deep.equal([
				PERSISTED_TRANSFER_FRAME | PLAIN_SINGLETON_FRAME,
				EXCHANGE_HEADS_REPAIR_HINT,
			]);
			expect(probes[0]).to.have.members(hashes);
			expect(probes.slice(1)).to.deep.equal([[missing], [missing]]);

			// A deleted entry can disappear between enqueue and resolution.
			// Never publish a partial group as a complete initial transfer.
			for (const chunk of [
				[entry.hash, missingHash],
				[entry.hash, large.entry.hash],
				overBudget,
			]) {
				expect(
					await log.pushEntryHashChunk(
						peer,
						chunk,
						{ pipelineReceipt: true, plainSingletons: true },
						() => true,
					),
				).to.equal(false);
			}
			expect(transfers).to.have.length(2);

			expect(second!.meta.next).not.to.be.empty;
			await Promise.all([
				deliver(second!),
				deliver(entry, { timeout: 5000 }),
				deliver(roots[1]!, { signal: new AbortController().signal }),
			]);
			log._peerSyncCapabilities.set(peer, pairs);
			await Promise.all([deliver(entry), deliver(roots[1]!)]);
			expect(queued.callCount).to.equal(4);
			expect(transfers.slice(2).map((batch) => batch.length)).to.deep.equal([
				1, 1, 1, 1, 1,
			]);

			// The peer loses just the singleton bit between enqueue and dispatch.
			log._peerSyncCapabilities.set(peer, capable);
			revokeAfter = 2;
			flags.length = 0;
			await Promise.all([deliver(entry), deliver(roots[1]!)]);
			expect(queued.callCount).to.equal(6);
			expect(flags.every((flag) => !(flag & PLAIN_SINGLETON_FRAME))).to.equal(
				true,
			);

			if (rawExchangeHeads) {
				// Capability bits can grow within a live session. Discard an
				// in-progress plain frame if its lane switches to grouped raw.
				log._peerSyncCapabilities.set(peer, capable);
				const lane = queued.firstCall.args[0];
				expect(lane.plainSingletons).to.equal(true);
				const index = log.log.entryIndex;
				const get = index.getMany.bind(index);
				const upgrade = sinon.stub(index, "getMany").callsFake(async (...args) => {
					const rows = await get(...args);
					log._peerSyncCapabilities.set(
						peer,
						capable |
							SYNC_CAPABILITY_RAW_EXCHANGE_HEADS |
							SYNC_CAPABILITY_GROUPED_PERSISTED_ROOTS,
					);
					return rows;
				});
				const signal = new AbortController().signal;
				const before = transfers.length;
				const sent = await Promise.all(
					roots.map((root) => push(lane, root.hash, root.size, signal, () => true)),
				);
				expect(upgrade.calledOnce).to.equal(true);
				expect(sent).to.deep.equal([false, false, false, false]);
				expect(transfers).to.have.length(before);
			}
		} finally {
			log._nativeBackbone = originalBackbone;
			log._logProperties = originalProperties;
			log.uniqueReplicators.delete(peer);
			log._peerSyncCapabilitySessions.delete(peer);
			log._peerSyncCapabilityTimestamps.delete(peer);
			log._peerSyncCapabilities.delete(peer);
		}
	};

	it("groups negotiated plain singletons separately from pairs and repairs only the missing root", () =>
		exercisePlainSingletons(false));
	it("groups negotiated plain singletons on raw fallback and drops stale frames on upgrade", () =>
		exercisePlainSingletons(true));

	it("shares the initial raw root send but retries and repairs only the missing hash", async () => {
		const { writer, log, entry, second, response, flags, transfers } =
			await openPipelinedSender();
		const { entry: root } = await writer.add("other-root", {
			target: "none",
			meta: { next: [] },
		});
		const { entry: large } = await writer.add("x".repeat(16 * 1024), {
			target: "none",
			meta: { next: [] },
		});
		const capabilities = log._peerSyncCapabilities.get("durable-peer");
		const raw = capabilities | SYNC_CAPABILITY_RAW_EXCHANGE_HEADS;
		const originalBackbone = log._nativeBackbone;
		const originalSync = log._logProperties.sync;
		const probes: string[][] = [];
		sinon
			.stub(log, "trySendFusedRawExchangeHeads")
			.callsFake(async (...args: unknown[]) => {
				transfers.push(args[0] as string[]);
				flags.push((args[2] as { reserved?: Uint8Array }).reserved?.[0] ?? 0);
				return 1;
			});
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			probes.push([...hashes]);
			return response(
				probes.length <= 2
					? hashes.filter((hash) => hash !== root.hash)
					: hashes,
			);
		});
		const deliver = (
			value: typeof entry,
			options?: { timeout?: number; signal?: AbortSignal },
		) =>
			writer.log.deliverPersistedEntries([value], {
				target: "replicators",
				delivery: { reliability: "persisted", minAcks: 1, ...options },
			});
		try {
			log._nativeBackbone ??= {};
			log._logProperties.sync = { ...originalSync, rawExchangeHeads: true };
			log._peerSyncCapabilities.set(
				"durable-peer",
				raw | SYNC_CAPABILITY_GROUPED_PERSISTED_ROOTS,
			);
			const queued = sinon.spy(log.persistedRootTransfers, "push");
			await Promise.all([deliver(entry), deliver(root)]);
			expect(transfers[0]).to.have.members([entry.hash, root.hash]);
			expect(transfers.slice(1)).to.deep.equal([[root.hash]]);
			expect(flags).to.deep.equal([
				PERSISTED_TRANSFER_FRAME | GROUPED_ROOT_FRAME,
				EXCHANGE_HEADS_REPAIR_HINT,
			]);
			expect(probes[0]).to.have.members([entry.hash, root.hash]);
			expect(probes.slice(1)).to.deep.equal([[root.hash], [root.hash]]);
			expect(queued.callCount).to.equal(2);

			// A linked append, oversized root, explicit deadline or caller
			// cancellation must each bypass the shared data queue.
			expect(second!.meta.next).not.to.be.empty;
			await Promise.all([
				deliver(second!),
				deliver(large),
				deliver(entry, { timeout: 5000 }),
				deliver(root, { signal: new AbortController().signal }),
			]);
			// A pipelined raw peer may predate grouped root support.
			log._peerSyncCapabilities.set("durable-peer", raw);
			await Promise.all([deliver(entry), deliver(root)]);
			expect(flags.slice(-2)).to.deep.equal([
				PERSISTED_TRANSFER_FRAME,
				PERSISTED_TRANSFER_FRAME,
			]);
			log._peerSyncCapabilities.set("durable-peer", capabilities);
			await Promise.all([deliver(entry), deliver(root)]);
			expect(queued.callCount).to.equal(2);
			expect(transfers.slice(2)).to.have.length(8);
			expect(
				transfers.slice(2).every((hashes) => hashes.length === 1),
			).to.equal(true);
		} finally {
			log._nativeBackbone = originalBackbone;
			log._logProperties.sync = originalSync;
			log._peerSyncCapabilities.set("durable-peer", capabilities);
		}
	});

	const openConcurrentReceipts = async () => {
		const { writer, log, entry, second, response } =
			await openScriptedReceiptDelivery(true);
		const deliver = (
			value: typeof entry,
			signal?: AbortSignal,
			priority?: number,
			minAcks = 1,
			timeout?: number,
		) =>
			writer.log.deliverPersistedEntries([value], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks,
					signal,
					priority,
					timeout,
				},
			});
		return {
			writer,
			log,
			response,
			hashes: [entry.hash, second!.hash],
			deliver,
			entry,
			second: second!,
			start: (signal?: AbortSignal) =>
				[deliver(entry, signal), deliver(second!)] as const,
		};
	};

	it("shares initial explicit-deadline receipts but retries a missing hash directly", async () => {
		const { log, response, entry, second, hashes, deliver } =
			await openConcurrentReceipts();
		const requests: string[][] = [];
		const shared = sinon.spy(log.persistedReceiptBatcher, "query");
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const message = args[0] as RequestPersistedEntriesV1;
			requests.push([...message.hashes]);
			return response(requests.length === 1 ? [entry.hash] : message.hashes);
		});
		await Promise.all([
			deliver(entry, undefined, 1, 1, 5_000),
			deliver(second, undefined, 1, 1, 30_000),
		]);
		expect(requests[0]).to.have.members(hashes);
		expect(requests.slice(1)).to.deep.equal([[second.hash]]);
		expect(shared.callCount).to.equal(2);
	});

	it("does not extend an expired explicit deadline through a shared receipt", async () => {
		const { log, response, entry, second, hashes, deliver } =
			await openConcurrentReceipts();
		const clock = sinon.useFakeTimers();
		const release = pDefer<void>();
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				await release.promise;
				return response((args[0] as RequestPersistedEntriesV1).hashes);
			});
		const stop = new AbortController();
		const early = deliver(entry, stop.signal, 1, 1, 5_000).catch((e) => e);
		const late = deliver(second, stop.signal, 1, 1, 12_000);
		try {
			await clock.tickAsync(10);
			expect(request.callCount).to.equal(1);
			expect(request.firstCall.args[0].hashes).to.have.members(hashes);
			// A stalled RPC may outlive one caller's deadline.
			await clock.tickAsync(5_000);
			const error = await early;
			expect(error).to.be.instanceOf(PersistedDeliveryError);
			expect(error.cause).to.be.instanceOf(TimeoutError);
			expect(error.committedHashes).to.deep.equal([entry.hash]);
			expect(request.firstCall.args[1].signal.aborted).to.equal(false);
			release.resolve();
			await clock.tickAsync(10);
			await late;
			expect(request.callCount).to.equal(1);
		} finally {
			const done = Promise.allSettled([early, late]);
			stop.abort();
			release.resolve();
			await clock.tickAsync(0);
			await done;
			clock.restore();
		}
	});

	it("keeps short remaining deadlines out of a saturated receipt queue", async () => {
		const { log, response, entry, second, deliver } =
			await openConcurrentReceipts();
		const physical = pDefer<void>();
		const requests: number[] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { priority, onPhysicalSettlement } = args[1] as {
				priority: number;
				onPhysicalSettlement?: (settled: Promise<void>) => void;
			};
			requests.push(priority);
			onPhysicalSettlement?.(physical.promise);
			return response((args[0] as RequestPersistedEntriesV1).hashes);
		});
		const clock = sinon.useFakeTimers();
		const stop = new AbortController();
		const pending: Promise<void>[] = [];
		try {
			for (const priority of [1, 2, 3]) {
				pending.push(deliver(entry, stop.signal, priority, 1, 10_000));
			}
			await clock.tickAsync(10);
			expect(requests).to.deep.equal([1, 2]);
			// A 5s budget would qualify at the start, but the transfer
			// leaves too little time for both the queue and a full attempt.
			log.pushEntryHashes.callsFake(
				async (
					_peer: string,
					hashes: string[],
					options: { onChunkAttempted: (hashes: string[]) => void },
				) => {
					options.onChunkAttempted(hashes);
					await new Promise((resolve) => setTimeout(resolve, 1_100));
				},
			);
			const urgent = deliver(second, stop.signal, 4, 1, 5_000);
			pending.push(urgent);
			await clock.tickAsync(1_110);
			expect(requests).to.deep.equal([1, 2, 4]);
			await urgent;
			physical.resolve();
			await clock.tickAsync(10);
			expect(requests).to.deep.equal([1, 2, 4, 3]);
			await Promise.all(pending);
		} finally {
			const done = Promise.allSettled(pending);
			physical.resolve();
			stop.abort();
			await clock.tickAsync(0);
			await done;
			clock.restore();
		}
	});

	for (const reply of ["subset", "duplicate", "extra", "stale session"]) {
		it(`coalesces singleton receipts and retries only unconfirmed hashes (${reply})`, async () => {
			const { log, response, hashes, start } = await openConcurrentReceipts();
			const requests: string[][] = [];
			sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				requests.push([...message.hashes]);
				if (requests.length === 1) {
					if (reply === "subset") return response([hashes[0]!]);
					if (reply === "duplicate") return response([...hashes, hashes[0]!]);
					if (reply === "extra") return response([...hashes, "unexpected"]);
					// Even an identical transport session number cannot carry a
					// receipt across replacement of the peer session object.
					log.persistedReceiptPeerSession.returns({
						capabilitySession: 1n,
						peerSession: { peer: "durable-peer" },
					});
				}
				return response(message.hashes);
			});
			await Promise.all(start());
			expect(requests[0]).to.have.members(hashes);
			expect(requests.slice(1).flat()).to.have.members(
				reply === "subset" ? [hashes[1]!] : hashes,
			);
		});
	}

	it("reserves the shared receipt budget for bounded individual CIDs", async () => {
		const { log, entry } = await openScriptedReceiptDelivery();
		expect(log.canSharePersistedReceipt(entry.hash)).to.equal(true);
		for (const invalid of ["", "not a CID", "a".repeat(257), "é" + entry.hash])
			expect(log.canSharePersistedReceipt(invalid)).to.equal(false);
	});

	it("shares a receipt across batches and a singleton but repairs only the missing hash", async () => {
		const { writer, log, entry, response, push } =
			await openScriptedReceiptDelivery();
		const { entries } = await writer.addMany(["a", "b", "c", "d"], {
			target: "none",
		});
		const missing = entries[3]!.hash;
		const requests: string[][] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			requests.push([...hashes]);
			return response(
				requests.length === 1
					? hashes.filter((hash) => hash !== missing)
					: hashes,
			);
		});
		await Promise.all(
			[entries.slice(0, 2), [entry], entries.slice(2)].map((group) =>
				writer.log.deliverPersistedEntries(group, {
					target: "replicators",
					delivery: { reliability: "persisted", minAcks: 1 },
				}),
			),
		);
		expect(requests[0]).to.have.members(
			[...entries, entry].map(({ hash }) => hash),
		);
		expect(requests.slice(1)).to.deep.equal([[missing]]);
		expect(
			push
				.getCalls()
				.filter(({ args }) => args[2].repairHint)
				.map(({ args }) => args[1]),
		).to.deep.equal([[missing]]);
	});

	it("bounds shared receipt requests by hashes without splitting a caller's batch", async () => {
		const { writer, log, response } = await openScriptedReceiptDelivery();
		const { entries } = await writer.addMany(
			Array.from({ length: 513 }, (_, i) => `cohort-${i}`),
			{ target: "none" },
		);
		const groups = [0, 171, 342].map((start) =>
			entries.slice(start, start + 171),
		);
		const requests: string[][] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			requests.push([...hashes]);
			return response(hashes);
		});
		await Promise.all(
			groups.map((group) =>
				writer.log.deliverPersistedEntries(group, {
					target: "replicators",
					delivery: { reliability: "persisted", minAcks: 1 },
				}),
			),
		);
		expect(requests.map(({ length }) => length)).to.have.members([342, 171]);
		for (const group of groups) {
			expect(
				requests.some((hashes) =>
					group.every(({ hash }) => hashes.includes(hash)),
				),
			).to.equal(true);
		}
	});

	it("bounds pending work by submitted hashes and frees cancelled and stale groups", async () => {
		const clock = sinon.useFakeTimers();
		const hold = pDefer<void>();
		const sent: string[][] = [];
		const charged: number[] = [];
		const batcher = new PersistedReceiptBatcher(
			4,
			1,
			50,
			2_000,
			async (_, count) => {
				charged.push(count);
			},
			async (_, hashes) => {
				sent.push(hashes);
				await hold.promise;
				return new Set(hashes);
			},
		);
		const peerSession = {} as Parameters<
			typeof batcher.query
		>[0]["peerSession"];
		const query = (
			hashes: string[],
			signal = new AbortController().signal,
			isCurrent = () => true,
		) =>
			batcher.query({
				peer: "one",
				peerSession,
				capabilitySession: 1n,
				receiveEpoch: null,
				ownershipRevision: 1,
				attemptLimit: 2_000,
				hashes,
				signal,
				isCurrent,
				timeout: () => 1_000,
				onRequest: () => {},
			});
		const first = query(["a", "b"]);
		await clock.tickAsync(1);
		const stop = new AbortController();
		const cancelled = query(["c", "d"], stop.signal).catch((e) => e);
		const stale = query(["c", "e"], undefined, () => false);
		const full = query(["f"]);
		await clock.tickAsync(1);
		expect(await full).to.equal(undefined);
		stop.abort();
		expect(await cancelled).to.equal(stop.signal.reason);
		const hashes = ["f", "g"];
		const live = query(hashes);
		hashes.push("late");
		await clock.tickAsync(50);
		expect(await stale).to.equal(undefined);
		const overlap = query(["g", "h"]);
		hold.resolve();
		await clock.tickAsync(5);
		await Promise.all([first, live, overlap]);
		expect(sent).deep.equal([
			["a", "b"],
			["f", "g", "h"],
		]);
		expect(charged).deep.equal([2, 3]);
	});

	const openMultiLeaderReceipts = async (count = 2) => {
		const fixture = await openConcurrentReceipts();
		const peers = Array.from({ length: count }, (_, i) => `leader-${i}`);
		fixture.log.findLeadersFromEntry.resolves(
			new Map(peers.map((peer) => [peer, {}])),
		);
		for (const peer of peers) {
			fixture.log.persistedReceiptPeerSession.withArgs(peer).returns({
				capabilitySession: 1n,
				peerSession: { peer },
			});
		}
		return { ...fixture, peers };
	};

	it("coalesces singleton receipts per leader but counts distinct signers per hash", async () => {
		const { log, peers, hashes, entry, second, deliver, response } =
			await openMultiLeaderReceipts();
		const requests = new Map<string, string[][]>();
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const query = args[0] as RequestPersistedEntriesV1;
			const peer = (args[1] as { mode: { to: string[] } }).mode.to[0]!;
			const calls = requests.get(peer) ?? [];
			requests.set(peer, calls);
			calls.push([...query.hashes]);
			// Opposite subsets: neither hash has quorum yet, even if a
			// signer returns its partial receipt twice.
			if (calls.length === 1) {
				const partial = response([hashes[peers.indexOf(peer)]!], peer);
				return [...partial, ...partial];
			}
			return response(query.hashes, peer);
		});
		await Promise.all([
			deliver(entry, undefined, undefined, 2),
			deliver(second, undefined, undefined, 2),
		]);
		for (const [i, peer] of peers.entries()) {
			const calls = requests.get(peer)!;
			expect(calls[0]).to.have.members(hashes);
			expect(calls.slice(1)).to.deep.equal([[hashes[1 - i]]]);
		}
	});

	for (const minAcks of [1, 2]) {
		it(`cancels a losing leader probe only after all callers have quorum (second minAcks=${minAcks})`, async () => {
			const { log, peers, entry, second, hashes, deliver, response } =
				await openMultiLeaderReceipts();
			const fast = pDefer<void>();
			const slow = pDefer<void>();
			let slowSignal: AbortSignal | undefined;
			const request = sinon
				.stub(log.rpc, "request")
				.callsFake(async (...args: unknown[]) => {
					const query = args[0] as RequestPersistedEntriesV1;
					const { mode, signal } = args[1] as {
						mode: { to: string[] };
						signal: AbortSignal;
					};
					const peer = mode.to[0]!;
					if (peer === peers[0]) await fast.promise;
					else {
						slowSignal = signal;
						await slow.promise;
					}
					return response(query.hashes, peer);
				});
			const clock = sinon.useFakeTimers();
			const stop = new AbortController();
			const confirmed: string[] = [];
			const pending = [
				deliver(entry, stop.signal).then(() => confirmed.push(entry.hash)),
				deliver(second, stop.signal, undefined, minAcks).then(() =>
					confirmed.push(second.hash),
				),
			];
			try {
				await clock.tickAsync(10);
				expect(request.callCount).to.equal(2);
				for (const call of request.getCalls())
					expect(call.args[0].hashes).to.have.members(hashes);
				fast.resolve();
				await clock.tickAsync(10);
				expect(confirmed).to.have.members(
					minAcks === 1 ? hashes : [entry.hash],
				);
				expect(slowSignal?.aborted).to.equal(minAcks === 1);
				slow.resolve();
				await clock.tickAsync(10);
				expect(confirmed).to.have.members(hashes);
				expect(request.callCount).to.equal(2);
			} finally {
				const done = Promise.allSettled(pending);
				fast.resolve();
				slow.resolve();
				stop.abort();
				await clock.tickAsync(0);
				await done;
				clock.restore();
			}
		});
	}

	it("bounds singleton receipt work when leaders exceed one operation wave", async () => {
		const { log, entry, deliver, response } = await openMultiLeaderReceipts(9);
		const release = pDefer<void>();
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const peer = (args[1] as { mode: { to: string[] } }).mode.to[0]!;
				await release.promise;
				return response([entry.hash], peer);
			});
		const clock = sinon.useFakeTimers();
		const stop = new AbortController();
		const pending = deliver(entry, stop.signal, undefined, 9);
		try {
			await clock.tickAsync(10);
			expect(request.callCount).to.equal(8);
			release.resolve();
			await clock.tickAsync(10);
			expect(request.callCount).to.equal(9);
			await pending;
		} finally {
			const done = Promise.allSettled([pending]);
			release.resolve();
			stop.abort();
			await clock.tickAsync(0);
			await done;
			clock.restore();
		}
	});

	it("keeps interleaved priorities separate and charges egress once per unique receipt batch", async () => {
		const { log, response, entry, second, deliver } =
			await openConcurrentReceipts();
		const admission = sinon.spy(log, "waitForPersistedReceiptEgressAdmission");
		const requests = new Map<number, string[]>();
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			requests.set((args[1] as { priority: number }).priority, hashes);
			return response(hashes);
		});
		await Promise.all([
			deliver(entry, undefined, 1),
			deliver(second, undefined, 2),
			deliver(second, undefined, 1),
			deliver(entry, undefined, 1),
		]);
		expect(requests.get(1)).to.have.members([entry.hash, second.hash]);
		expect(requests.get(2)).to.deep.equal([second.hash]);
		expect(admission.getCalls().map((call) => call.args[2])).to.have.members([
			2, 1,
		]);
	});

	it("keeps staggered receipts joinable for one refill without reserving or starving them", async () => {
		const { writer, log, response, deliver, entry, second } =
			await openConcurrentReceipts();
		const other = (await session!.peers[0].open(new EventStore<string, any>()))
			.log as any;
		const { entry: cancelled } = await writer.add("cancel-before-refill", {
			target: "none",
		});
		const admission = sinon.spy(log, "waitForPersistedReceiptEgressAdmission");
		const requests: string[][] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			requests.push([...hashes]);
			return response(hashes);
		});
		const clock = sinon.useFakeTimers({ now: Date.now() });
		const spend = () =>
			other.reservePersistedReceiptEgress("durable-peer", 1n, 1);
		for (let i = 0; i < 15; i++) expect(spend()).to.equal(0);
		// A different program wins the refill while the first caller waits.
		const race = setTimeout(spend, 125);
		const first = deliver(entry, undefined, 1);
		await clock.tickAsync(24);
		const stop = new AbortController();
		const aborted = deliver(cancelled, stop.signal, 1).catch((e) => e);
		await clock.tickAsync(66);
		const next = deliver(second, undefined, 1);
		const separate = deliver(entry, undefined, 2);
		await clock.tickAsync(34);
		stop.abort();
		await clock.tickAsync(0);
		expect(await aborted).to.be.instanceOf(PersistedDeliveryError);
		expect(admission.callCount).to.equal(0);
		await clock.tickAsync(1);
		clearTimeout(race);
		expect(admission.callCount).to.equal(1);
		expect(requests).to.be.empty;
		await clock.tickAsync(125);
		expect(requests).to.have.length(1);
		expect(requests[0]).to.have.members([entry.hash, second.hash]);
		await clock.tickAsync(125);
		await Promise.all([first, next, separate]);
		expect(requests.slice(1)).to.deep.equal([[entry.hash]]);
		expect(admission.getCalls().map((call) => call.args[2])).to.deep.equal([
			2, 1,
		]);
	});

	it("regroups staggered probes behind two active receipts without charging a cancelled waiter", async () => {
		const { writer, log, response, deliver, entry, second } =
			await openConcurrentReceipts();
		const { entries } = await writer.addMany(
			Array.from({ length: 7 }, (_, i) => `staggered-${i}`),
			{ target: "none" },
		);
		const cancelled = entries[6]!;
		const live = [entry, second, ...entries.slice(0, 6)];
		const admission = sinon.spy(log, "waitForPersistedReceiptEgressAdmission");
		const release = pDefer<void>();
		const requests: string[][] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			requests.push([...hashes]);
			await release.promise;
			return response(hashes);
		});
		const clock = sinon.useFakeTimers();
		const stop = new AbortController();
		const abort = new AbortController();
		const pending: Promise<void>[] = [];
		const confirmed: string[] = [];
		try {
			// Each admission lands in its own timer turn, unlike a same-turn burst.
			for (const value of live) {
				pending.push(
					deliver(value, stop.signal).then(() => {
						confirmed.push(value.hash);
					}),
				);
				await clock.tickAsync(2);
			}
			let failure: PersistedDeliveryError | undefined;
			pending.push(
				deliver(cancelled, abort.signal).catch(
					(error: PersistedDeliveryError) => {
						failure = error;
					},
				),
			);
			await clock.tickAsync(2);
			const reason = new Error("cancel queued probe");
			abort.abort(reason);
			await clock.tickAsync(0);
			expect(failure).to.be.instanceOf(PersistedDeliveryError);
			expect(failure?.cause).to.equal(reason);
			expect(failure?.committedHashes).to.deep.equal([cancelled.hash]);
			expect(requests).to.deep.equal([[entry.hash], [second.hash]]);
			expect(admission.callCount).to.equal(2);
			expect(confirmed).to.be.empty;

			release.resolve();
			await clock.tickAsync(10);
			expect(confirmed).to.have.members(live.map((value) => value.hash));
			expect(requests).to.have.length(3);
			expect(requests[2]).to.have.members(
				live.slice(2).map((value) => value.hash),
			);
			expect(admission.getCalls().map((call) => call.args[2])).to.deep.equal([
				1, 1, 6,
			]);
		} finally {
			const done = Promise.allSettled(pending);
			release.resolve();
			stop.abort();
			abort.abort();
			await clock.tickAsync(0);
			await done;
			clock.restore();
		}
	});

	it("holds receipt slots across priorities until physical settlement without blocking another peer", async () => {
		const { log, response, entry, second, deliver } =
			await openConcurrentReceipts();
		log.findLeadersFromEntry.callsFake(
			async ({ hash }: { hash: string }) =>
				new Map([[hash === second.hash ? "other-peer" : "durable-peer", {}]]),
		);
		log.persistedReceiptPeerSession.withArgs("other-peer").returns({
			capabilitySession: 1n,
			peerSession: { peer: "other-peer" },
		});
		const physical = [pDefer<void>(), pDefer<void>()];
		const sent: number[] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { hashes } = args[0] as RequestPersistedEntriesV1;
			const { priority, mode, onPhysicalSettlement } = args[1] as {
				priority: number;
				mode: { to: string[] };
				onPhysicalSettlement: (settled: Promise<void>) => void;
			};
			sent.push(priority);
			onPhysicalSettlement(physical[priority]?.promise ?? Promise.resolve());
			return response(hashes, mode.to[0]);
		});
		const clock = sinon.useFakeTimers();
		const stop = new AbortController();
		const confirmed: number[] = [];
		const pending: Promise<void>[] = [];
		try {
			for (const priority of [0, 1, 2, 3]) {
				const value = priority === 3 ? second : entry;
				pending.push(
					deliver(value, stop.signal, priority).then(() => {
						confirmed.push(priority);
					}),
				);
				await clock.tickAsync(2);
			}
			expect(sent).to.deep.equal([0, 1, 3]);
			expect(confirmed).to.deep.equal([0, 1, 3]);
			physical[0]!.resolve();
			await clock.tickAsync(10);
			expect(sent).to.deep.equal([0, 1, 3, 2]);
			expect(confirmed).to.deep.equal(sent);
		} finally {
			const done = Promise.allSettled(pending);
			for (const gate of physical) gate.resolve();
			stop.abort();
			await clock.tickAsync(0);
			await done;
			clock.restore();
		}
	});

	it("replans queued receipts on a new session while both old publishes remain stalled", async () => {
		const { log, response, entry, deliver } = await openConcurrentReceipts();
		const physical = pDefer<void>();
		const sent: number[] = [];
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const { priority, onPhysicalSettlement } = args[1] as {
				priority: number;
				onPhysicalSettlement: (settled: Promise<void>) => void;
			};
			sent.push(priority);
			onPhysicalSettlement(physical.promise);
			return response([entry.hash]);
		});
		const clock = sinon.useFakeTimers();
		const stop = new AbortController();
		const confirmed: number[] = [];
		const pending = [1, 2, 3].map((priority) =>
			deliver(entry, stop.signal, priority).then(() =>
				confirmed.push(priority),
			),
		);
		try {
			await clock.tickAsync(10);
			expect(sent).to.deep.equal([1, 2]);
			log.persistedReceiptPeerSession.returns({
				capabilitySession: 1n,
				peerSession: { peer: "durable-peer" },
			});
			await clock.tickAsync(250);
			expect(sent).to.deep.equal([1, 2, 3]);
			expect(confirmed).to.have.members([1, 2, 3]);
		} finally {
			const done = Promise.allSettled(pending);
			physical.resolve();
			stop.abort();
			await clock.tickAsync(0);
			await done;
			clock.restore();
		}
	});

	it("keeps each caller's deadline through final leader validation of a shared receipt", async () => {
		const { log, response, entry, second, deliver } =
			await openConcurrentReceipts();
		const clock = sinon.useFakeTimers();
		const firstDeadline =
			Date.now() +
			log.persistedDeliveryTimeoutMs(
				{ reliability: "persisted", minAcks: 1 },
				1,
			);
		const admit = pDefer<void>();
		log.pushEntryHashes.callsFake(
			async (
				_peer: string,
				hashes: string[],
				options: { onChunkAttempted: (hashes: string[]) => void },
			) => {
				options.onChunkAttempted(hashes);
				await admit.promise;
			},
		);
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				return response((args[0] as RequestPersistedEntriesV1).hashes);
			});
		log.findLeadersFromEntry.callsFake(async () => {
			if (request.called && Date.now() < firstDeadline) {
				// Cross the earlier deadline during the final plan. Its timer hasn't
				// run yet, so checking only the abort signal would accept both writes.
				clock.setSystemTime(firstDeadline + 1);
			}
			return new Map([["durable-peer", {}]]);
		});
		const stop = new AbortController();
		const outcomes: unknown[] = [];
		const pending: Promise<void>[] = [];
		const start = (index: number, value: typeof entry) =>
			pending.push(
				deliver(value, stop.signal).then(
					() => {
						outcomes[index] = "confirmed";
					},
					(error: unknown) => {
						outcomes[index] = error;
					},
				),
			);
		try {
			start(0, entry);
			await clock.tickAsync(500);
			start(1, second);
			await clock.tickAsync(0);
			admit.resolve();
			await clock.tickAsync(10);
			expect(request.callCount).to.equal(1);
			expect(request.firstCall.args[0].hashes).to.have.members([
				entry.hash,
				second.hash,
			]);
			const failure = outcomes[0] as PersistedDeliveryError;
			expect(failure).to.be.instanceOf(PersistedDeliveryError);
			expect(failure.cause).to.be.instanceOf(TimeoutError);
			expect(failure.committedHashes).to.deep.equal([entry.hash]);
			expect(outcomes[1]).to.equal("confirmed");
		} finally {
			admit.resolve();
			stop.abort();
			await clock.tickAsync(0);
			await Promise.allSettled(pending);
			clock.restore();
		}
	});

	it("cancels a shared receipt admission only after the last caller leaves", async () => {
		const { log, response, entry, second, deliver } =
			await openConcurrentReceipts();
		const entered = pDefer<AbortSignal>();
		const admission = sinon.stub(log, "waitForPersistedReceiptEgressAdmission");
		admission.onFirstCall().callsFake((...args: unknown[]) => {
			const signal = args[3] as AbortSignal;
			entered.resolve(signal);
			return new Promise<void>((_, reject) =>
				signal.addEventListener("abort", () => reject(signal.reason), {
					once: true,
				}),
			);
		});
		const request = sinon
			.stub(log.rpc, "request")
			.resolves(response([entry.hash]));
		const a = new AbortController();
		const b = new AbortController();
		const first = deliver(entry, a.signal).catch((error: unknown) => error);
		const last = deliver(second, b.signal).catch((error: unknown) => error);
		const shared = await entered.promise;
		a.abort();
		expect(await first).to.be.instanceOf(PersistedDeliveryError);
		expect(shared.aborted).to.equal(false);
		b.abort();
		expect(await last).to.be.instanceOf(PersistedDeliveryError);
		expect(shared.aborted).to.equal(true);
		expect(request.callCount).to.equal(0);
		await deliver(entry);
		expect(request.callCount).to.equal(1);
	});

	it("cancels one coalesced singleton receipt without aborting its sibling", async () => {
		const { log, response, hashes, start } = await openConcurrentReceipts();
		const entered = pDefer<AbortSignal>();
		const release = pDefer<void>();
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				entered.resolve((args[1] as { signal: AbortSignal }).signal);
				await release.promise;
				return response((args[0] as RequestPersistedEntriesV1).hashes);
			});
		const controller = new AbortController();
		const cancellation = new Error("cancel first receipt");
		const [first, second] = start(controller.signal);
		const outcome = first.catch((error: unknown) => error);
		try {
			const signal = await entered.promise;
			controller.abort(cancellation);
			const failure = await outcome;
			expect(failure).to.be.instanceOf(PersistedDeliveryError);
			expect((failure as PersistedDeliveryError).cause).to.equal(cancellation);
			expect((failure as PersistedDeliveryError).committedHashes).to.deep.equal(
				[hashes[0]],
			);
			expect(signal.aborted).to.equal(false);
		} finally {
			release.resolve();
			await second;
		}
		expect(request.callCount).to.equal(1);
		expect(request.firstCall.args[0].hashes).to.have.members(hashes);
	});

	it("bounds receipt silence after valid empty rounds until a coordinate becomes receiptable", async () => {
		const { writer, log, entry, response } =
			await openScriptedReceiptDelivery();
		const clock = sinon.useFakeTimers();
		const controller = new AbortController();
		const requestTimes: number[] = [];
		const requestTimeouts: number[] = [];
		let coordinateReady = false;
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const options = args[1] as { timeout: number; signal: AbortSignal };
				requestTimes.push(Date.now());
				requestTimeouts.push(options.timeout);
				if (requestTimes.length <= 6) return response([]);
				if (requestTimes.length === 7) {
					// The receiver becomes able to receipt while this one request is
					// silently dropped. Only a subsequent request can observe it.
					setTimeout(() => {
						coordinateReady = true;
					}, 250);
					return new Promise<ReturnType<typeof response>>((resolve, reject) => {
						const onAbort = () => {
							clearTimeout(timer);
							options.signal.removeEventListener("abort", onAbort);
							reject(options.signal.reason);
						};
						const timer = setTimeout(() => {
							options.signal.removeEventListener("abort", onAbort);
							resolve([]);
						}, options.timeout);
						options.signal.addEventListener("abort", onAbort, { once: true });
					});
				}
				expect(coordinateReady).to.equal(true);
				return response(message.hashes);
			});
		let settled = false;
		const outcome = writer.log
			.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
					signal: controller.signal,
				},
			})
			.then(
				() => {
					settled = true;
				},
				(error: unknown) => error,
			);
		try {
			await clock.tickAsync(10_000);
			expect(settled).to.equal(true);
			expect(await outcome).to.equal(undefined);
			expect(request.callCount).to.equal(8);
			expect(
				requestTimeouts.slice(0, 7).every((timeout) => timeout === 2_000),
			).to.equal(true);
			expect(requestTimeouts[7]).to.equal(4_000);
			expect(
				requestTimes
					.slice(1, 7)
					.map((time, index) => time - requestTimes[index]!),
			).to.deep.equal([50, 100, 200, 400, 800, 1_000]);
			expect(requestTimes[7]! - requestTimes[6]!).to.be.at.most(2_100);
		} finally {
			controller.abort();
			await clock.tickAsync(0);
			await outcome;
			clock.restore();
		}
	});

	const checkSlowReceiptResponse = async (
		responseMs: number,
		deadlineMs: number,
		elapsedMs: number,
		expectedTimeouts: number[],
	) => {
		const { writer, log, entry, response } =
			await openScriptedReceiptDelivery();
		log.findLeadersFromEntry.resolves(
			new Map([
				["durable-peer", {}],
				["empty-peer", {}],
			]),
		);
		const clock = sinon.useFakeTimers();
		const controller = new AbortController();
		const slowTimeouts: number[] = [];
		let emptyResponses = 0;
		sinon.stub(log.rpc, "request").callsFake(async (...args: unknown[]) => {
			const message = args[0] as RequestPersistedEntriesV1;
			const options = args[1] as {
				timeout: number;
				signal: AbortSignal;
				mode: { to: string[] };
			};
			const peer = options.mode.to[0]!;
			if (peer === "empty-peer") {
				emptyResponses++;
				return response([], peer);
			}
			slowTimeouts.push(options.timeout);
			return new Promise<ReturnType<typeof response>>((resolve, reject) => {
				const cleanup = () => {
					clearTimeout(timeout);
					clearTimeout(receipt);
					options.signal.removeEventListener("abort", onAbort);
				};
				const onAbort = () => {
					cleanup();
					reject(options.signal.reason);
				};
				const timeout = setTimeout(() => {
					cleanup();
					resolve([]);
				}, options.timeout);
				// Every request starts its own slow durability barrier, rather than
				// sharing a one-shot gate that makes all later calls instantaneous.
				const receipt = setTimeout(() => {
					cleanup();
					resolve(response(message.hashes));
				}, responseMs);
				options.signal.addEventListener("abort", onAbort, { once: true });
			});
		});
		let settled = false;
		const outcome = writer.log
			.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: deadlineMs,
					signal: controller.signal,
				},
			})
			.then(
				() => {
					settled = true;
				},
				(error: unknown) => error,
			);
		try {
			await clock.tickAsync(elapsedMs);
			expect(settled).to.equal(true);
			expect(await outcome).to.equal(undefined);
			expect(slowTimeouts).to.deep.equal(expectedTimeouts);
			expect(emptyResponses).to.equal(expectedTimeouts.length);
		} finally {
			controller.abort();
			await clock.tickAsync(0);
			await outcome;
			clock.restore();
		}
	};

	it("adapts a slow receipt response independently of another peer's empty replies", async () => {
		await checkSlowReceiptResponse(3_000, 15_000, 6_000, [2_000, 4_000]);
	});

	it("allows repeated ten-second receipt barriers within the original caller deadline", async () => {
		await checkSlowReceiptResponse(
			10_000,
			60_000,
			30_000,
			[2_000, 4_000, 8_000, 16_000],
		);
	});

	it("cancels no-progress receipt backoff without sending another request", async () => {
		const { writer, log, entry, response } =
			await openScriptedReceiptDelivery();
		const clock = sinon.useFakeTimers();
		const request = sinon.stub(log.rpc, "request").resolves(response([]));
		const controller = new AbortController();
		const cancellation = new Error("cancel empty receipt backoff");
		const outcome = writer.log
			.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
					signal: controller.signal,
				},
			})
			.catch((error: unknown) => error);
		try {
			await clock.tickAsync(200);
			expect(request.callCount).to.equal(3);
			controller.abort(cancellation);
			await clock.tickAsync(0);
			const failure = await outcome;
			expect(failure).to.be.instanceOf(PersistedDeliveryError);
			expect((failure as PersistedDeliveryError).cause).to.equal(cancellation);
			await clock.tickAsync(2_000);
			expect(request.callCount).to.equal(3);
			expect(log._persistedReceiptReadinessWaiters.size).to.equal(0);
			expect(log._v2Send._confirmations.size).to.equal(0);
		} finally {
			controller.abort(cancellation);
			await clock.tickAsync(0);
			await outcome;
			clock.restore();
		}
	});

	it("retries a failed receipt request in a fresh round", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("retry", { target: "none" });
		const log = writer.log as any;
		const peer = "durable-peer";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		const confirmation = allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const push = sinon
			.stub(log, "pushEntryHashes")
			.callsFake(async (...args: unknown[]) => {
				const hashes = args[1] as string[];
				const options = args[2] as {
					onChunkAttempted?: (hashes: string[]) => void;
				};
				options.onChunkAttempted?.(hashes);
			});
		const request = sinon
			.stub(log.rpc, "request")
			.onFirstCall()
			.rejects(new Error("dropped request"));
		request.onSecondCall().callsFake(async (...args: unknown[]) => {
			const message = args[0] as RequestPersistedEntriesV1;
			return [
				{
					response: new ConfirmEntriesMessage({ hashes: message.hashes }),
					from: { hashcode: () => peer },
					message: { header: { session: 1n } },
				},
			];
		});

		try {
			await log.deliverPersistedEntries([entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 10_000,
				},
			});
			expect(request.callCount).to.equal(2);
			expect(request.firstCall.args[0]).not.to.equal(
				request.secondCall.args[0],
			);
			expect(request.firstCall.args[1].timeout).to.equal(2_000);
			expect(request.secondCall.args[1].timeout).to.equal(4_000);
			// The growing prerequisite window is independent of receipt silence.
			expect(confirmation.secondCall.args[1].timeout).to.be.greaterThan(
				confirmation.firstCall.args[1].timeout,
			);
			const targetPushes = push
				.getCalls()
				.filter(
					(call) =>
						call.args[0] === peer &&
						call.args[1]?.length === 1 &&
						call.args[1][0] === entry.hash,
				);
			expect(targetPushes.length).to.equal(1);
			expect(targetPushes[0]!.args[2].repairHint).to.equal(false);
		} finally {
			request.restore();
			push.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("retries only hashes still missing a same-session receipt", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const first = await writer.add("carry-first", { target: "none" });
		const second = await writer.add("carry-second", { target: "none" });
		const log = writer.log as any;
		const peer = "durable-peer";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.resolves(true);
		const send = sinon.stub(log.rpc, "send").resolves();
		let requestCalls = 0;
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				requestCalls++;
				const message = args[0] as RequestPersistedEntriesV1;
				return [
					{
						response: new ConfirmEntriesMessage({
							hashes: requestCalls === 1 ? [first.entry.hash] : message.hashes,
						}),
						from: { hashcode: () => peer },
						message: { header: { session: 1n } },
					},
				];
			});

		try {
			await log.deliverPersistedEntries([first.entry, second.entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
				},
			});
			expect(
				send
					.getCalls()
					.filter((call) => call.args[0] instanceof ExchangeHeadsMessage)
					.map((call) =>
						call.args[0].heads.map((head: any) => head.entry.hash),
					),
			).to.deep.equal([
				[first.entry.hash, second.entry.hash],
				[second.entry.hash],
			]);
			expect(
				request.getCalls().map((call) => call.args[0].hashes),
			).to.deep.equal([
				[first.entry.hash, second.entry.hash],
				[second.entry.hash],
			]);
		} finally {
			request.restore();
			send.restore();
			waitForAdmission.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("binds a receipt to the ownership revision captured by its round", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("ownership-race", { target: "none" });
		const log = writer.log as any;
		const peer = "same-returning-leader";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		allowPersistedReceiptFreshness(log);
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.resolves(true);
		const send = sinon.stub(log.rpc, "send").resolves();
		let releaseSecond!: () => void;
		const secondReceiptGate = new Promise<void>((resolve) => {
			releaseSecond = resolve;
		});
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const receipt = {
					response: new ConfirmEntriesMessage({ hashes: message.hashes }),
					from: { hashcode: () => peer },
					message: { header: { session: 1n } },
				};
				if (request.callCount === 1) {
					log.invalidateLeaderSelectionContextCache();
					return [receipt];
				}
				await secondReceiptGate;
				return [receipt];
			});

		let settled = false;
		try {
			const settlement = log
				.settlePersistedDelivery(planningRecords(log, [entry]), 1, {
					reliability: "persisted",
					minAcks: 1,
					timeout: 1_000,
				})
				.then(() => {
					settled = true;
				});
			await waitForResolved(() => expect(request.callCount).to.equal(2));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(settled).to.equal(false);
			releaseSecond();
			await settlement;
			expect(settled).to.equal(true);
			expect(request.callCount).to.equal(2);
		} finally {
			releaseSecond();
			request.restore();
			send.restore();
			waitForAdmission.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("purges carried receipts when the peer session changes", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const first = await writer.add("session-first", { target: "none" });
		const second = await writer.add("session-second", { target: "none" });
		const log = writer.log as any;
		const peer = "returning-peer";
		let receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer, generation: 1 },
		};
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake(() => receiptSession);
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const push = sinon.stub(log, "pushEntryHashes").resolves();
		let requestCalls = 0;
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				requestCalls++;
				const message = args[0] as RequestPersistedEntriesV1;
				const capturedSession = receiptSession.capabilitySession;
				if (requestCalls === 1) {
					setTimeout(() => {
						receiptSession = {
							capabilitySession: 2n,
							peerSession: { peer, generation: 2 },
						};
					}, 0);
				}
				return [
					{
						response: new ConfirmEntriesMessage({
							hashes: requestCalls === 1 ? [first.entry.hash] : message.hashes,
						}),
						from: { hashcode: () => peer },
						message: { header: { session: capturedSession } },
					},
				];
			});

		try {
			await log.settlePersistedDelivery(
				planningRecords(log, [first.entry, second.entry]),
				1,
				{
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
				},
			);
			expect(
				request.getCalls().map((call) => ({
					hashes: call.args[0].hashes,
					session: call.args[0].expectedReceiverSession,
				})),
			).to.deep.equal([
				{
					hashes: [first.entry.hash, second.entry.hash],
					session: 1n,
				},
				{
					hashes: [first.entry.hash, second.entry.hash],
					session: 2n,
				},
			]);
			expect(push.callCount).to.equal(0);
		} finally {
			request.restore();
			push.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("does not receipt an entry rejected by receiver canAppend", async () => {
		const { writer, receiver } = await openPair(true, () => false);
		await waitForPersistedCapability(writer, receiver);

		await expect(
			writer.add("rejected", {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 500,
				},
			}),
		).to.be.rejectedWith("Timed out waiting for 1 persisted remote replicas.");
		const [entry] = await writer.log.log.toArray();
		expect(entry).to.exist;
		expect(await receiver.log.log.has(entry.hash)).to.equal(false);
	});

	it("groups each hash only to its planned persisted owner", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const first = await writer.add("first-owner", { target: "none" });
		const second = await writer.add("second-owner", { target: "none" });
		const log = writer.log as any;
		const ownerByHash = new Map([
			[first.entry.hash, "first-peer"],
			[second.entry.hash, "second-peer"],
		]);
		const sessions = new Map(
			[...ownerByHash.values()].map((peer, index) => [
				peer,
				{
					capabilitySession: BigInt(index + 1),
					peerSession: { peer },
				},
			]),
		);
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake((...args: unknown[]) => {
				const entry = args[0] as { hash: string };
				return Promise.resolve(
					new Map([[ownerByHash.get(entry.hash) as string, {}]]),
				);
			});
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((...args: unknown[]) => sessions.get(args[0] as string));
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.resolves(true);
		const send = sinon.stub(log.rpc, "send").resolves();
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const peer = (args[1] as any).mode.to[0] as string;
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: {
							header: { session: sessions.get(peer)!.capabilitySession },
						},
					},
				];
			});

		try {
			await log.deliverPersistedEntries([first.entry, second.entry], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
				},
			});
			expect(
				send
					.getCalls()
					.filter((call) => call.args[0] instanceof ExchangeHeadsMessage)
					.map((call) => [
						call.args[1].mode.to[0],
						call.args[0].heads.map((head: any) => head.entry.hash),
					]),
			).to.have.deep.members([
				["first-peer", [first.entry.hash]],
				["second-peer", [second.entry.hash]],
			]);
			expect(
				request
					.getCalls()
					.map((call) => [call.args[1].mode.to[0], call.args[0].hashes]),
			).to.have.deep.members([
				["first-peer", [first.entry.hash]],
				["second-peer", [second.entry.hash]],
			]);
		} finally {
			request.restore();
			send.restore();
			waitForAdmission.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("validates aligned final leaders for a persisted batch", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const result = await writer.addMany(
			["two-plan-delivery-first", "two-plan-delivery-second"],
			{ target: "none" },
		);
		const entries = result.entries;
		const log = writer.log as any;
		const peersByHash = new Map([
			[entries[0]!.hash, "first-durable-peer"],
			[entries[1]!.hash, "second-durable-peer"],
		]);
		const sessions = new Map(
			[...peersByHash.values()].map((peer, index) => [
				peer,
				{
					capabilitySession: BigInt(index + 1),
					peerSession: { peer },
				},
			]),
		);
		const events: string[] = [];
		const planLeaders = sinon
			.stub(log, "planPersistedDeliveryLeaders")
			.callsFake(async (...args: unknown[]) => {
				const plannedEntries = args[0] as Array<{ canonicalHash: string }>;
				events.push("plan");
				return plannedEntries.map(
					(entry) =>
						new Map([
							[peersByHash.get(entry.canonicalHash)!, { intersecting: true }],
						]),
				);
			});
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.callsFake((...args: unknown[]) => sessions.get(args[0] as string));
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.resolves(true);
		const send = sinon.stub(log.rpc, "send").resolves();
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				const peer = (args[1] as any).mode.to[0] as string;
				events.push(`receipt:${peer}`);
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: {
							header: { session: sessions.get(peer)!.capabilitySession },
						},
					},
				];
			});

		try {
			await log.deliverPersistedEntries(entries, {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
				},
			});
			expect(planLeaders.callCount).equal(2);
			expect(events[0]).equal("plan");
			expect(events.at(-1)).equal("plan");
			expect(events.slice(1, -1)).to.have.members([
				"receipt:first-durable-peer",
				"receipt:second-durable-peer",
			]);
		} finally {
			request.restore();
			send.restore();
			waitForAdmission.restore();
			stable.restore();
			peerSession.restore();
			planLeaders.restore();
		}
	});

	it("uses native persisted leader samples and falls back on an incomplete batch", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const result = await writer.addMany(["native-plan-a", "native-plan-b"], {
			target: "none",
		});
		const entries = result.entries;
		const log = writer.log as any;
		const originalRangePlanner = log._nativeRangePlanner;
		const originalBackbone = log._nativeBackbone;
		const nativeLeaders = [
			new Map([["native-a", { intersecting: true }]]),
			new Map([["native-b", { intersecting: true }]]),
		];
		const fallbackLeaders = [
			new Map([["fallback-a", { intersecting: true }]]),
			new Map([["fallback-b", { intersecting: true }]]),
		];
		const nativePlan = sinon.stub().returns(nativeLeaders);
		log._nativeRangePlanner = undefined;
		log._nativeBackbone = { planLeaderSamplesForGidsBatch: nativePlan };
		const context = sinon.spy(log, "createLeaderSelectionContext");
		const fallback = sinon.stub(log, "planEntryLeaderBatch").resolves(
			fallbackLeaders.map((leaders) => ({
				coordinates: [],
				leaders,
				isLeader: false,
			})),
		);

		try {
			const lifecycle = log.captureReplicationOwnershipLifecycle();
			const planned = await log.planPersistedDeliveryLeaders(
				planningRecords(log, entries),
				1,
				lifecycle,
			);
			expect(planned).to.deep.equal(nativeLeaders);
			expect(nativePlan.callCount).to.equal(1);
			expect(fallback.callCount).to.equal(0);
			expect(context.firstCall.args[0]).to.include({
				freshLeaderPlan: true,
				persist: false,
			});
			expect(nativePlan.firstCall.args[0]).to.deep.equal(
				entries.map((entry) => ({ gid: entry.meta.gid, replicas: 1 })),
			);

			nativePlan.returns([nativeLeaders[0]]);
			const fallbackPlanned = await log.planPersistedDeliveryLeaders(
				planningRecords(log, entries),
				1,
				lifecycle,
			);
			expect(fallbackPlanned).to.deep.equal(fallbackLeaders);
			expect(nativePlan.callCount).to.equal(2);
			expect(fallback.callCount).to.equal(1);
		} finally {
			fallback.restore();
			context.restore();
			log._nativeRangePlanner = originalRangePlanner;
			log._nativeBackbone = originalBackbone;
		}
	});

	it("bypasses the leader-selection context cache for a fresh receipt plan", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const staleContext = {
			roleAge: 123,
			selfHash: "stale-self",
			selfReplicating: false,
			peerFilter: new Set(["stale-peer"]),
			peerFilterArray: ["stale-peer"],
		};
		log._leaderSelectionContextCache = {
			expiresAt: Date.now() + 1_000,
			context: staleContext,
		};

		const cached = await log.createLeaderSelectionContext();
		expect(cached.selfHash).to.equal("stale-self");
		const fresh = await log.createLeaderSelectionContext({
			freshLeaderPlan: true,
		});
		expect(fresh.selfHash).to.equal(writer.node.identity.publicKey.hashcode());
		expect(fresh.selfHash).to.not.equal(cached.selfHash);
	});

	it("requires an unfiltered native proof covering only known owners before skipping discovery", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const self = writer.node.identity.publicKey.hashcode();
		const original = log._nativeBackbone;
		const planner = log._nativeRangePlanner;
		const owners = log.uniqueReplicators;
		const known = sinon.stub(log, "knownSelfReplicating").returns(true);
		const full = new Map([
			[self, { intersecting: true }],
			["known", { intersecting: true }],
		]);
		const prove = sinon.stub().returns(full);
		try {
			log._nativeBackbone = { getRoutingFullReplicaLeaders: prove };
			log._nativeRangePlanner = undefined;
			log.uniqueReplicators = new Set([self, "known"]);
			const controller = log.captureReplicationOwnershipLifecycle();
			const lookup = () => log.completePersistedReplicaPlan(2, controller);
			expect(await lookup()).to.equal(full);
			expect(prove.firstCall.args[1]).to.include({
				peerFilter: undefined,
				expandPeerFilter: false,
			});
			log.uniqueReplicators.delete("known");
			expect(await lookup()).to.equal(undefined);
			log.uniqueReplicators.add("known");
			known.returns(false);
			expect(await lookup()).to.equal(undefined);
			known.returns(undefined);
			expect(await lookup()).to.equal(undefined);
			known.returns(true);
			prove.returns(undefined);
			expect(await lookup()).to.equal(undefined);
		} finally {
			known.restore();
			log._nativeBackbone = original;
			log._nativeRangePlanner = planner;
			log.uniqueReplicators = owners;
		}
	});

	it("reuses one routing full-replica map for persisted delivery", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const result = await writer.addMany(["full-replica-a", "full-replica-b"], {
			target: "none",
		});
		const entries = result.entries;
		const log = writer.log as any;
		const originalRangePlanner = log._nativeRangePlanner;
		const originalBackbone = log._nativeBackbone;
		const fullReplicaLeaders = new Map([
			["full-replica-peer", { intersecting: true }],
		]);
		const sampledLeaders = entries.map(
			(_, index) => new Map([[`sampled-${index}`, { intersecting: true }]]),
		);
		const fullReplicaPlan = sinon.stub().returns(fullReplicaLeaders);
		const nativePlan = sinon.stub().returns(sampledLeaders);
		log._nativeRangePlanner = {
			getRoutingFullReplicaLeaders: fullReplicaPlan,
			planLeaderSamplesForGidsBatch: nativePlan,
		};
		log._nativeBackbone = undefined;
		const fallback = sinon.stub(log, "planEntryLeaderBatch").resolves([]);

		try {
			const lifecycle = log.captureReplicationOwnershipLifecycle();
			const planned = await log.planPersistedDeliveryLeaders(
				planningRecords(log, entries),
				1,
				lifecycle,
			);
			expect(planned).to.have.length(entries.length);
			expect(planned[0]).to.equal(fullReplicaLeaders);
			expect(planned[1]).to.equal(fullReplicaLeaders);
			expect(fullReplicaPlan.callCount).to.equal(1);
			expect(fullReplicaPlan.firstCall.args[0]).to.equal(1);
			expect(fullReplicaPlan.firstCall.args[1]).to.include({
				expandPeerFilter: true,
				fullReplicaFallback: true,
				includeStrictFullReplica: true,
			});
			expect(nativePlan.callCount).to.equal(0);
			expect(fallback.callCount).to.equal(0);

			fullReplicaPlan.returns(undefined);
			const sampled = await log.planPersistedDeliveryLeaders(
				planningRecords(log, entries),
				1,
				lifecycle,
			);
			expect(sampled).to.deep.equal(sampledLeaders);
			expect(nativePlan.callCount).to.equal(1);
			expect(fallback.callCount).to.equal(0);
		} finally {
			fallback.restore();
			log._nativeRangePlanner = originalRangePlanner;
			log._nativeBackbone = originalBackbone;
		}
	});

	it("materializes full entries for a custom persisted leader hook", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("custom-leader-entry", {
			target: "none",
		});
		const log = writer.log as any;
		const customLeaderHook = sinon.stub(log, "findLeadersFromEntry");
		let materializationCount = 0;

		try {
			const records = log.createPersistedDeliveryPlanningRecords(
				[log.createPreparedLocalAppendCommit(entry)],
				() => {
					materializationCount++;
					return [entry];
				},
			);
			expect(materializationCount).equal(1);
			expect(records).to.have.length(1);
			const planned = records[0].createFullPlanningSource();
			expect(planned).to.not.equal(entry);
			expect(planned.hash).to.equal(entry.hash);
		} finally {
			customLeaderHook.restore();
		}
	});

	it("gives a mutating custom planner a fresh canonical entry on every replan", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("custom-planner-replan", {
			target: "none",
		});
		const log = writer.log as any;
		const record = log.snapshotPersistedDeliveryPlanningEntry(entry);
		const observed: Array<{ source: object; hash: string; gid: string }> = [];
		const planner = sinon
			.stub(log, "findLeadersFromEntry")
			.callsFake(async (source: any) => {
				observed.push({
					source,
					hash: source.hash,
					gid: source.meta.gid,
				});
				source.hash = "planner-decoy";
				source.meta.gid = "planner-decoy-gid";
				return new Map([["leader", { intersecting: true }]]);
			});

		try {
			const lifecycle = log.captureReplicationOwnershipLifecycle();
			await log.planPersistedDeliveryLeaders([record], 1, lifecycle);
			await log.planPersistedDeliveryLeaders([record], 1, lifecycle);
			expect(observed).to.have.length(2);
			expect(observed[0]!.source).to.not.equal(observed[1]!.source);
			expect(observed.map(({ hash }) => hash)).to.deep.equal([
				entry.hash,
				entry.hash,
			]);
			expect(observed.map(({ gid }) => gid)).to.deep.equal([
				entry.meta.gid,
				entry.meta.gid,
			]);
		} finally {
			planner.restore();
		}
	});

	it("includes post-commit entry preparation in the persisted deadline", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const { entry } = await writer.add("deadline-materialization", {
			target: "none",
		});
		const log = writer.log as any;
		const settle = sinon.stub(log, "settlePersistedDelivery").resolves();
		let failure: unknown;

		try {
			await log.deliverPersistedPlanningEntries(
				() => {
					const materializationEndsAt = Date.now() + 10;
					while (Date.now() < materializationEndsAt) {
						// Deliberately synchronous: the numeric deadline must still catch it
						// before the timeout callback gets an event-loop turn.
					}
					return [entry];
				},
				[entry.hash],
				{
					target: "replicators",
					delivery: {
						reliability: "persisted",
						minAcks: 1,
						timeout: 1,
					},
				},
			);
		} catch (error) {
			failure = error;
		}

		expect(failure).to.be.instanceOf(PersistedDeliveryError);
		expect((failure as PersistedDeliveryError).cause).to.have.property(
			"message",
			"Timed out waiting for 1 persisted remote replicas.",
		);
		expect(settle.callCount).to.equal(0);
	});

	it("chunks a 513-entry persisted batch into 512 plus one per peer", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const result = await writer.addMany(
			Array.from({ length: 513 }, (_, index) => `entry-${index}`),
			{ target: "none" },
		);
		const log = writer.log as any;
		const peer = "durable-peer";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const findLeaders = sinon
			.stub(log, "findLeadersFromEntry")
			.resolves(new Map([[peer, {}]]));
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const waitForAdmission = sinon
			.stub(log, "waitForPersistedTransferAdmission")
			.resolves(true);
		const send = sinon.stub(log.rpc, "send").resolves();
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				const message = args[0] as RequestPersistedEntriesV1;
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: { header: { session: 1n } },
					},
				];
			});

		try {
			await log.deliverPersistedEntries(result.entries, {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 5_000,
				},
			});
			const transfers = send
				.getCalls()
				.filter((call) => call.args[0] instanceof ExchangeHeadsMessage);
			expect(transfers.length).to.be.at.least(3);
			expect(
				transfers.every((call) => call.args[0].heads.length <= 256),
			).to.equal(true);
			expect(
				transfers.flatMap((call) =>
					call.args[0].heads.map((head: any) => head.entry.hash),
				),
			).to.deep.equal(result.entries.map((entry) => entry.hash));
			const receiptRequests = request
				.getCalls()
				.map((call) => call.args[0])
				.filter(
					(message): message is RequestPersistedEntriesV1 =>
						message instanceof RequestPersistedEntriesV1,
				);
			expect(
				receiptRequests.map((message) => message.hashes.length),
			).to.deep.equal([512, 1]);
			expect(
				receiptRequests.flatMap((message) => message.hashes),
			).to.deep.equal(result.entries.map((entry) => entry.hash));
		} finally {
			request.restore();
			send.restore();
			waitForAdmission.restore();
			stable.restore();
			peerSession.restore();
			findLeaders.restore();
		}
	});

	it("paces an 8193-hash receipt batch without a redundant repair", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());
		const log = writer.log as any;
		const peer = "durable-peer";
		const receiptSession = {
			capabilitySession: 1n,
			peerSession: { peer },
		};
		const entries = Array.from({ length: 8_193 }, (_, index) => ({
			canonicalHash: `synthetic-${index}`,
			createDefaultPlanningSource: () => {
				throw new Error("leader planner is stubbed in this test");
			},
		}));
		const leaders = new Map([[peer, {}]]);
		const plan = sinon
			.stub(log, "planPersistedDeliveryLeaders")
			.callsFake(async (...args: unknown[]) =>
				new Array((args[0] as unknown[]).length).fill(leaders),
			);
		const peerSession = sinon
			.stub(log, "persistedReceiptPeerSession")
			.returns(receiptSession);
		allowPersistedReceiptFreshness(log);
		const stable = sinon
			.stub(log, "isReceiveOwnershipSnapshotStable")
			.returns(true);
		const push = sinon.spy(log, "pushEntryHashes");
		const requestTimes: number[] = [];
		const request = sinon
			.stub(log.rpc, "request")
			.callsFake(async (...args: unknown[]) => {
				requestTimes.push(Date.now());
				const message = args[0] as RequestPersistedEntriesV1;
				return [
					{
						response: new ConfirmEntriesMessage({ hashes: message.hashes }),
						from: { hashcode: () => peer },
						message: { header: { session: 1n } },
					},
				];
			});

		try {
			await log.settlePersistedDelivery(entries, 1, {
				reliability: "persisted",
				minAcks: 1,
			});
			expect(request.callCount).to.equal(17);
			expect(
				request.getCalls().map((call) => call.args[0].hashes.length),
			).to.deep.equal([...new Array(16).fill(512), 1]);
			expect(requestTimes[16]! - requestTimes[0]!).to.be.at.least(100);
			expect(push.callCount).to.equal(0);
		} finally {
			request.restore();
			push.restore();
			stable.restore();
			peerSession.restore();
			plan.restore();
		}
	});

	it("rejects chained appendMany persisted delivery before committing", async () => {
		session = await TestSession.disconnected(1);
		const writer = await session.peers[0].open(new EventStore<string, any>());

		await expect(
			writer.addMany(["a", "b", "c"], {
				target: "replicators",
				delivery: {
					reliability: "persisted",
					minAcks: 1,
					timeout: 15_000,
				},
			}),
		).to.be.rejectedWith(
			"persisted delivery is not supported for chained appendMany; use independent document puts",
		);
		expect(writer.log.log.length).to.equal(0);
	});
});
