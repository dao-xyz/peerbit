import { serialize } from "@dao-xyz/borsh";
import { Ed25519PublicKey } from "@peerbit/crypto";
import { AcknowledgeDelivery } from "@peerbit/stream-interface";
import { TestSession } from "@peerbit/test-utils";
import { AbortError, TimeoutError, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import {
	SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
	SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE,
	SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND,
	SyncCapabilitiesMessage,
} from "../src/exchange-heads.js";
import {
	ReplicationIntent,
	ReplicationRangeMessageU32,
} from "../src/ranges.js";
import { ReplicationInfoV2ReceiveCoordinator } from "../src/replication-info-v2-receive.js";
import {
	ReplicationInfoV2SendCoordinator,
	type ReplicationInfoV2SendState,
	deriveReplicationInfoV2ReceiverBinding,
} from "../src/replication-info-v2-send.js";
import {
	AddedReplicationInfoV2Message,
	AddedReplicationSegmentMessage,
	AllReplicatingSegmentsMessage,
	FullReplicationInfoV2Message,
	ReplicationInfoV2AppliedMessage,
	RequestReplicationInfoV2AppliedMessage,
	RequestReplicationInfoV2Message,
	StoppedReplicating,
	StoppedReplicationInfoV2Message,
} from "../src/replication.js";
import { EventStore } from "./utils/stores/index.js";

const key = (value: number) =>
	new Ed25519PublicKey({ publicKey: new Uint8Array(32).fill(value) });

const challenge = (value: number) => new Uint8Array(32).fill(value);

describe("receive admission replication-info V2 sender streams", () => {
	const self = key(1);
	const peerA = key(2);
	const peerB = key(3);
	const initialSenderTransportSession = 0x20000000000001n;
	let senderTransportSession: bigint;
	let closed: boolean;
	let openSessions: Set<object>;
	let closedReadinessGates: Set<object>;
	let rpcSend: sinon.SinonStub;
	let getSegments: sinon.SinonStub;
	let ownershipController: AbortController;
	let confirmationSupported: boolean;
	let coordinator: ReplicationInfoV2SendCoordinator<"u32">;

	const createCoordinator = (options?: {
		sendRetryMs?: number;
		maxSendRetryMs?: number;
		confirmationRetryMs?: number;
		maxConfirmationWaiters?: number;
	}) =>
		new ReplicationInfoV2SendCoordinator<"u32">({
			getRpc: () => ({ send: rpcSend }) as any,
			getSelfKey: () => self,
			getSenderTransportSession: () => senderTransportSession,
			getMyReplicationSegments: getSegments,
			validatePersistedReplicationRangeSnapshot: () => {},
			isClosed: () => closed,
			isPeerSessionCurrent: (_peerHash, peerSession) =>
				openSessions.has(peerSession),
			isPeerSessionOpen: (_peerHash, peerSession) =>
				openSessions.has(peerSession) && !closedReadinessGates.has(peerSession),
			captureReplicationOwnershipLifecycle: () => ownershipController,
			isReplicationOwnershipLifecycleActive: (controller) =>
				controller === ownershipController && !controller.signal.aborted,
			supportsApplicationConfirmation: () => confirmationSupported,
			sendRetryMs: options?.sendRetryMs,
			maxSendRetryMs: options?.maxSendRetryMs,
			confirmationRetryMs: options?.confirmationRetryMs,
			maxConfirmationWaiters: options?.maxConfirmationWaiters,
		});

	const makeRequest = (
		receiverChallenge: Uint8Array,
		intendedSender = self,
		senderSession = senderTransportSession,
	) =>
		new RequestReplicationInfoV2Message({
			receiverChallenge,
			intendedSender,
			senderSession,
		});

	const accept = (
		from: Ed25519PublicKey,
		peerSession: object,
		receiverChallenge: Uint8Array,
		requestTimestamp = 1n,
		request = makeRequest(receiverChallenge),
	) =>
		coordinator.acceptRequest(request, {
			from,
			peerSession,
			receiverTransportSession: BigInt(from.publicKey[0]),
			capabilityTimestamp: 1n,
			requestTimestamp,
		});

	beforeEach(() => {
		closed = false;
		senderTransportSession = initialSenderTransportSession;
		openSessions = new Set();
		closedReadinessGates = new Set();
		rpcSend = sinon.stub().resolves([]);
		getSegments = sinon.stub().resolves([]);
		ownershipController = new AbortController();
		confirmationSupported = true;
		coordinator = createCoordinator();
	});

	afterEach(() => {
		coordinator.clearForClose();
		sinon.restore();
	});

	it("rejects self, retargeted, wrong-session and non-open requests", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(self, peerSession, challenge(1))).to.be.false;
		expect(
			accept(
				peerA,
				peerSession,
				challenge(2),
				1n,
				makeRequest(challenge(2), peerB),
			),
		).to.be.false;
		expect(
			accept(
				peerA,
				peerSession,
				challenge(3),
				1n,
				makeRequest(challenge(3), self, senderTransportSession + 1n),
			),
		).to.be.false;
		openSessions.delete(peerSession);
		expect(accept(peerA, peerSession, challenge(4))).to.be.false;
		await coordinator.drain();
		expect(rpcSend.notCalled).to.be.true;
		expect(coordinator._sendStates.size).to.equal(0);
	});

	it("rejects a request when captured ownership is already inactive", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		ownershipController.abort();

		expect(accept(peerA, peerSession, challenge(41))).to.be.false;
		await coordinator.drain();
		expect(getSegments.notCalled).to.be.true;
		expect(rpcSend.notCalled).to.be.true;
		expect(coordinator._sendStates.size).to.equal(0);
	});

	it("starts at sequence one with a receiver-bound authoritative snapshot", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const receiverChallenge = challenge(5);
		expect(accept(peerA, peerSession, receiverChallenge)).to.be.true;
		await coordinator.drain();

		expect(rpcSend.calledOnce).to.be.true;
		const [message, options] = rpcSend.firstCall.args;
		expect(message).to.be.instanceOf(FullReplicationInfoV2Message);
		expect(message.sequence).to.equal(1n);
		expect([...message.receiverChallenge]).to.deep.equal([
			...deriveReplicationInfoV2ReceiverBinding({
				receiverChallenge,
				receiver: peerA,
				receiverTransportSession: 2n,
				sender: self,
				senderTransportSession,
			}),
		]);
		expect([...message.receiverChallenge]).to.not.deep.equal([
			...receiverChallenge,
		]);
		expect(Buffer.from(message.receiverChallenge).toString("hex")).to.equal(
			"e5947998ab731e87a670da4b2d1a8e7b46a59df06e6f9c77f1910a9d63d49746",
		);
		expect(options.mode).to.be.instanceOf(AcknowledgeDelivery);
		expect(options.mode.to).to.have.length(1);
		expect(options.mode.to[0]).to.equal(peerA.hashcode());
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.established).to.be.true;
		expect(state.nextSequence).to.equal(2n);
	});

	it("reports only an exact current confirmation-capable sender state", async () => {
		const peerSession = {};
		const peerHash = peerA.hashcode();
		const target = {
			peerHash,
			peerSession,
			receiverTransportSession: 2n,
		};
		openSessions.add(peerSession);
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.false;

		expect(accept(peerA, peerSession, challenge(6))).to.be.true;
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.true;
		expect(
			coordinator.hasCurrentStateForPeer({
				...target,
				peerSession: {},
			}),
		).to.be.false;
		expect(
			coordinator.hasCurrentStateForPeer({
				...target,
				receiverTransportSession: 3n,
			}),
		).to.be.false;

		closedReadinessGates.add(peerSession);
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.false;
		closedReadinessGates.delete(peerSession);
		senderTransportSession++;
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.false;
		senderTransportSession--;
		confirmationSupported = false;
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.false;
		confirmationSupported = true;
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.true;

		coordinator.clearPeer(peerHash, peerSession);
		expect(coordinator.hasCurrentStateForPeer(target)).to.be.false;
		await coordinator.drain();
	});

	it("keeps default and old-capability egress free of confirmation frames", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		confirmationSupported = false;
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(50))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();

		coordinator.enqueue({ added: { segments: [] } });
		const confirmation = coordinator.confirmLatest({ timeout: 20 });
		const observed = confirmation.catch((error) => error);
		await coordinator.drain();
		await clock.tickAsync(25);
		expect(await observed).to.be.instanceOf(TimeoutError);
		expect(
			rpcSend.args.some(
				(args) => args[0] instanceof RequestReplicationInfoV2AppliedMessage,
			),
		).to.be.false;
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
	});

	it("shares one 100 ms query retry without shifting the normal confirmation cadence", async () => {
		const clock = sinon.useFakeTimers();
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(87))).to.be.true;
		await coordinator.drain();
		const target = {
			peerHash: peerA.hashcode(),
			peerSession,
			receiverTransportSession: 2n,
		};
		const queries: [number, RequestReplicationInfoV2AppliedMessage][] = [];
		const snapshots: number[] = [];
		rpcSend.callsFake(async (message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries.push([Date.now(), message]);
			} else if (message instanceof FullReplicationInfoV2Message) {
				snapshots.push(Date.now());
			}
			return [];
		});

		// Delivery and its readiness watchdog can wait on the same Full.
		const controller = new AbortController();
		const wait = () =>
			coordinator
				.confirmLatestForPeer(target, { signal: controller.signal })
				.catch((error) => error);
		const first = wait();
		await clock.tickAsync(50);
		const second = wait();
		await clock.tickAsync(2_950);
		expect(snapshots).to.deep.equal([0, 2_000]);
		expect(queries.map(([time]) => time)).to.deep.equal([
			0, 100, 1_000, 2_000, 3_000,
		]);
		for (const [, query] of queries.slice(1)) {
			expect(query).to.deep.equal(queries[0][1]);
		}

		const cancellation = new Error("cancel both confirmations");
		controller.abort(cancellation);
		expect(await first).to.equal(cancellation);
		expect(await second).to.equal(cancellation);
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
	});

	it("accepts a delayed first confirmation when the early query fails", async () => {
		const clock = sinon.useFakeTimers();
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(89))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		const queries: RequestReplicationInfoV2AppliedMessage[] = [];
		rpcSend.callsFake(async (message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries.push(message);
				if (queries.length === 2) throw new Error("early query failed");
			}
			return [];
		});

		const confirmation = coordinator.confirmLatest({ timeout: 500 });
		void confirmation.catch(() => {});
		await clock.tickAsync(120);
		expect(queries).to.have.length(2);
		expect(queries[1]).to.deep.equal(queries[0]);
		expect(
			coordinator.acceptApplied(
				new ReplicationInfoV2AppliedMessage({
					receiverChallenge: queries[0].receiverChallenge.slice(),
					senderEpoch: queries[0].senderEpoch.slice(),
					sequence: queries[0].sequence,
					revision: queries[0].revision,
				}),
				{ from: peerA, receiverTransportSession: 2n },
			),
		).to.be.true;
		await confirmation;
		await clock.tickAsync(2_000);
		expect(rpcSend.callCount).to.equal(3); // One Full and two queries.
		expect(clock.countTimers()).to.equal(0);
	});

	it("cancels the early query when the last confirmation waiter aborts", async () => {
		const clock = sinon.useFakeTimers();
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(88))).to.be.true;
		await coordinator.drain();
		const controller = new AbortController();
		const observed = coordinator
			.confirmLatest({ signal: controller.signal })
			.catch((error) => error);
		await clock.tickAsync(99);
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.applicationConfirmationRequest).to.exist;
		rpcSend.resetHistory();
		const cancellation = new Error("cancel before early query");
		controller.abort(cancellation);
		expect(await observed).to.equal(cancellation);
		expect(state.applicationConfirmationRequest).to.be.undefined;
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
		expect(clock.countTimers()).to.equal(0);
		await clock.tickAsync(2_000);
		expect(rpcSend.notCalled).to.be.true;
	});

	it("reasserts a dropped first update until remote application is confirmed", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(51))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		let queries = 0;
		let repaired = false;
		rpcSend.callsFake(async (message) => {
			if (message instanceof FullReplicationInfoV2Message) {
				repaired = true;
			}
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries++;
				if (repaired) {
					expect(
						coordinator.acceptApplied(
							new ReplicationInfoV2AppliedMessage({
								receiverChallenge: message.receiverChallenge.slice(),
								senderEpoch: message.senderEpoch.slice(),
								sequence: message.sequence,
								revision: message.revision,
							}),
							{
								from: peerA,
								receiverTransportSession: 2n,
							},
						),
					).to.be.true;
				}
			}
			return [];
		});

		coordinator.enqueue({ added: { segments: [] } });
		const confirmation = coordinator.confirmLatest({ timeout: 100 });
		await coordinator.drain();
		expect(queries).to.equal(1);
		await clock.tickAsync(10);
		await coordinator.drain();
		await confirmation;
		expect(queries).to.equal(3);
		expect(
			rpcSend.args.filter(
				(args) => args[0] instanceof FullReplicationInfoV2Message,
			),
		).to.have.length(1);
		expect(
			rpcSend.args.filter(
				(args) => args[0] instanceof AddedReplicationInfoV2Message,
			),
		).to.have.length(1);
	});

	it("accepts an outstanding applied response after a same-revision reassertion", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(68))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();

		coordinator.enqueue({ added: { segments: [] } });
		const confirmation = coordinator.confirmLatest({ timeout: 100 });
		void confirmation.catch(() => {});
		await coordinator.drain();
		const firstQuery = rpcSend.args.find(
			(args) => args[0] instanceof RequestReplicationInfoV2AppliedMessage,
		)![0] as RequestReplicationInfoV2AppliedMessage;
		await clock.tickAsync(10);
		await coordinator.drain();
		const queries = rpcSend.args
			.map((args) => args[0])
			.filter(
				(message): message is RequestReplicationInfoV2AppliedMessage =>
					message instanceof RequestReplicationInfoV2AppliedMessage,
			);
		expect(queries).to.have.length(3);
		expect(
			coordinator.acceptApplied(
				new ReplicationInfoV2AppliedMessage({
					receiverChallenge: firstQuery.receiverChallenge.slice(),
					senderEpoch: firstQuery.senderEpoch.slice(),
					sequence: firstQuery.sequence,
					revision: firstQuery.revision,
				}),
				{ from: peerA, receiverTransportSession: 2n },
			),
		).to.be.true;
		await confirmation;
		expect(queries[1].sequence).to.equal(firstQuery.sequence);
		expect(coordinator._confirmations.size).to.equal(0);
	});

	for (const applyDelay of [8, 12]) {
		it(`confirms with a real receiver whose ${applyDelay}ms apply reservation outlasts the retry interval`, async () => {
			const clock = sinon.useFakeTimers();
			coordinator.clearForClose();
			coordinator = createCoordinator({
				confirmationRetryMs: 5,
				sendRetryMs: 1,
				maxSendRetryMs: 5,
			});
			const peerSession = {};
			const receiveEpoch = {};
			let requestTimestamp = 1n;
			openSessions.add(peerSession);
			const receiver = new ReplicationInfoV2ReceiveCoordinator({
				getSelfKey: () => peerA,
				getReceiverTransportSession: () => 2n,
				isClosed: () => closed,
				isPeerSessionCurrent: (_hash, session) => session === peerSession,
				isReceiveEpochCurrent: (_hash, epoch) => epoch === receiveEpoch,
				isPeerStateCurrent: (_hash, session, epoch) =>
					session === peerSession && epoch === receiveEpoch,
				isSenderTransportSessionCurrent: (_hash, session) =>
					session === senderTransportSession,
				sendRequest: async (request) => {
					expect(
						accept(
							peerA,
							peerSession,
							request.receiverChallenge,
							++requestTimestamp,
							request,
						),
					).to.be.true;
				},
				refreshLocalCapability: async () => ({
					receiverTransportSession: 2n,
					requestNotBeforeMs: Date.now(),
				}),
			});
			const source = {
				from: self,
				peerSession,
				receiveEpoch,
				senderTransportSession,
			};
			let commitDelay = 0;
			const queries: RequestReplicationInfoV2AppliedMessage[] = [];
			rpcSend.callsFake(async (message) => {
				if (message instanceof RequestReplicationInfoV2AppliedMessage) {
					queries.push(message);
					const response = receiver.confirmApplied(message, source);
					if (response) {
						coordinator.acceptApplied(response, {
							from: peerA,
							receiverTransportSession: 2n,
						});
					}
				} else {
					const admission = receiver.reserve(message, {
						...source,
						transportTimestamp: message.sequence,
					});
					if (admission) {
						if (commitDelay === 0) {
							expect(receiver.commit(admission)).to.be.true;
						} else {
							setTimeout(() => receiver.commit(admission), commitDelay);
						}
					}
				}
				return [];
			});
			try {
				expect(
					receiver.observeCapability({
						peerHash: self.hashcode(),
						target: self,
						peerSession,
						receiveEpoch,
						capabilities:
							SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
							SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND,
						senderTransportSession,
						capabilityTimestamp: 1n,
					}),
				).to.be.true;
				expect(
					receiver.markLocalCapabilityReady({
						peerHash: self.hashcode(),
						peerSession,
						receiveEpoch,
						receiverTransportSession: 2n,
						requestNotBeforeMs: Date.now(),
					}),
				).to.be.true;
				const state = receiver._receiveStates.get(self.hashcode())!;
				expect(accept(peerA, peerSession, state.receiverRequestChallenge)).to.be
					.true;
				await coordinator.drain();
				commitDelay = applyDelay;
				rpcSend.resetHistory();
				coordinator.enqueue({ added: { segments: [] } });
				let confirmed = false;
				const confirmation = coordinator
					.confirmLatest({ timeout: 100 })
					.then(() => {
						confirmed = true;
					});
				void confirmation.catch(() => {});
				await coordinator.drain();
				expect(state.reservedAdmission).to.exist;
				await clock.tickAsync(80);
				await coordinator.drain();
				expect(confirmed).to.be.true;
				await confirmation;
				if (applyDelay === 12) {
					expect(requestTimestamp > 1n).to.be.true;
				}
				expect(queries.length).to.be.greaterThan(2);
				expect(new Set(queries.map((query) => query.sequence))).to.deep.equal(
					new Set([2n]),
				);
				expect(coordinator._confirmations.size).to.equal(0);
			} finally {
				receiver.clearForClose();
			}
		});
	}

	it("settles an outstanding revision without confirming a newer revision or replacement session", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(70))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		const queries: RequestReplicationInfoV2AppliedMessage[] = [];
		rpcSend.callsFake(async (message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries.push(message);
			}
			return [];
		});
		const respond = (query: RequestReplicationInfoV2AppliedMessage) =>
			coordinator.acceptApplied(
				new ReplicationInfoV2AppliedMessage({
					receiverChallenge: query.receiverChallenge.slice(),
					senderEpoch: query.senderEpoch.slice(),
					sequence: query.sequence,
					revision: query.revision,
				}),
				{ from: peerA, receiverTransportSession: 2n },
			);

		coordinator.enqueue({ added: { segments: [] } });
		const first = coordinator.confirmLatest({ timeout: 100 });
		void first.catch(() => {});
		await coordinator.drain();
		const firstQuery = queries[0];
		coordinator.enqueue({ stopped: { segmentIds: [] } });
		let secondConfirmed = false;
		const second = coordinator.confirmLatest({ timeout: 100 }).then(() => {
			secondConfirmed = true;
		});
		void second.catch(() => {});
		await coordinator.drain();
		expect(respond(firstQuery)).to.be.true;
		await first;
		expect(secondConfirmed).to.be.false;
		await clock.tickAsync(5);
		await coordinator.drain();
		const secondQuery = queries.at(-1)!;
		expect(secondQuery.revision).to.equal(2n);
		expect(respond(firstQuery)).to.be.false;

		openSessions.delete(peerSession);
		coordinator.clearPeer(peerA.hashcode(), peerSession);
		const replacementSession = {};
		openSessions.add(replacementSession);
		expect(accept(peerA, replacementSession, challenge(71), 2n)).to.be.true;
		await coordinator.drain();
		expect(respond(secondQuery)).to.be.false;
		expect(secondConfirmed).to.be.false;
		const replacementQuery = queries.at(-1)!;
		expect(replacementQuery.sequence).to.equal(1n);
		expect(replacementQuery.revision).to.equal(2n);
		expect(respond(replacementQuery)).to.be.true;
		await second;
		expect(coordinator._confirmations.size).to.equal(0);
	});

	it("advances a newer waiter after an older query-only retry expires", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(72))).to.be.true;
		await coordinator.drain();
		const blockedQuery = pDefer<never[]>();
		let queries = 0;
		rpcSend.callsFake(async (message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries++;
				if (queries === 2) return blockedQuery.promise;
				if (message.revision === 2n) {
					coordinator.acceptApplied(
						new ReplicationInfoV2AppliedMessage({
							receiverChallenge: message.receiverChallenge.slice(),
							senderEpoch: message.senderEpoch.slice(),
							sequence: message.sequence,
							revision: message.revision,
						}),
						{ from: peerA, receiverTransportSession: 2n },
					);
				}
			}
			return [];
		});
		coordinator.enqueue({ added: { segments: [] } });
		const older = coordinator
			.confirmLatest({ timeout: 6 })
			.catch((error) => error);
		await coordinator.drain();
		await clock.tickAsync(5);
		expect(queries).to.equal(2);
		coordinator.enqueue({ stopped: { segmentIds: [] } });
		const newer = coordinator.confirmLatest({ timeout: 100 });
		void newer.catch(() => {});
		await clock.tickAsync(1);
		expect(await older).to.be.instanceOf(TimeoutError);
		await coordinator.drain();
		await newer;
		expect(queries).to.equal(3);
		expect(coordinator._confirmations.size).to.equal(0);
		blockedQuery.resolve([]);
	});

	it("survives reconnect and confirms the replacement peer session", async () => {
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 50 });
		const oldSession = {};
		const newSession = {};
		openSessions.add(oldSession);
		expect(accept(peerA, oldSession, challenge(52))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		let answer = false;
		rpcSend.callsFake(async (message) => {
			if (answer && message instanceof RequestReplicationInfoV2AppliedMessage) {
				coordinator.acceptApplied(
					new ReplicationInfoV2AppliedMessage({
						receiverChallenge: message.receiverChallenge.slice(),
						senderEpoch: message.senderEpoch.slice(),
						sequence: message.sequence,
						revision: message.revision,
					}),
					{ from: peerA, receiverTransportSession: 2n },
				);
			}
			return [];
		});

		coordinator.enqueue({ added: { segments: [] } });
		const confirmation = coordinator.confirmLatest({ timeout: 200 });
		await coordinator.drain();
		openSessions.delete(oldSession);
		coordinator.clearPeer(peerA.hashcode(), oldSession);
		openSessions.add(newSession);
		answer = true;
		expect(accept(peerA, newSession, challenge(53), 2n)).to.be.true;
		await coordinator.drain();
		await confirmation;
		expect(coordinator._sendStates.get(peerA.hashcode())?.peerSession).to.equal(
			newSession,
		);
		expect(
			coordinator._sendStates.get(peerA.hashcode())?.appliedRevision,
		).to.equal(1n);
	});

	it("fences pre-recovery in-flight Full and Applied while retaining its stream", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(91))).to.be.true;
		await coordinator.drain();
		const target = {
			peerHash: peerA.hashcode(),
			peerSession,
			receiverTransportSession: 2n,
		};
		const state = coordinator._sendStates.get(target.peerHash)!;
		const inFlight = pDefer<void>();
		const release = pDefer<void>();
		let oldFull: FullReplicationInfoV2Message | undefined;
		const queries: RequestReplicationInfoV2AppliedMessage[] = [];
		rpcSend.callsFake(async (message) => {
			if (message instanceof FullReplicationInfoV2Message && !oldFull) {
				oldFull = message;
				inFlight.resolve();
				await release.promise;
			}
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries.push(message);
			}
			return [];
		});
		const confirmation = coordinator.confirmLatestForPeer(target, {
			timeout: 1_000,
		});
		void confirmation.catch(() => {});
		try {
			await inFlight.promise;
			coordinator.reconfirmAfterPeerRecovery(target.peerHash);
			expect(coordinator._sendStates.get(target.peerHash)).to.equal(state);
			expect(state.minimumConfirmationSequence).to.equal(
				oldFull!.sequence + 1n,
			);
			release.resolve();
			await coordinator.drain();
			expect(queries).to.have.length(1);
			expect(queries[0]!.sequence > oldFull!.sequence).to.equal(true);
			const properties = { from: peerA, receiverTransportSession: 2n };
			expect(
				coordinator.acceptApplied(
					new ReplicationInfoV2AppliedMessage({
						receiverChallenge: oldFull!.receiverChallenge,
						senderEpoch: oldFull!.senderEpoch,
						sequence: oldFull!.sequence,
						revision: queries[0]!.revision,
					}),
					properties,
				),
			).to.equal(false);
			expect(coordinator.isLatestConfirmedForPeer(target)).to.equal(false);
			expect(
				coordinator.acceptApplied(
					new ReplicationInfoV2AppliedMessage({
						receiverChallenge: queries[0]!.receiverChallenge,
						senderEpoch: queries[0]!.senderEpoch,
						sequence: queries[0]!.sequence,
						revision: queries[0]!.revision,
					}),
					properties,
				),
			).to.equal(true);
			await confirmation;
			expect(coordinator.isLatestConfirmedForPeer(target)).to.equal(true);
		} finally {
			release.resolve();
		}
	});

	it("coalesces rapid revisions and a newer apply satisfies older waiters", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(54))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		const queries: RequestReplicationInfoV2AppliedMessage[] = [];
		rpcSend.callsFake(async (message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				queries.push(message);
				coordinator.acceptApplied(
					new ReplicationInfoV2AppliedMessage({
						receiverChallenge: message.receiverChallenge.slice(),
						senderEpoch: message.senderEpoch.slice(),
						sequence: message.sequence,
						revision: message.revision,
					}),
					{ from: peerA, receiverTransportSession: 2n },
				);
			}
			return [];
		});

		coordinator.enqueue({ added: { segments: [] } });
		const first = coordinator.confirmLatest({ timeout: 100 });
		coordinator.enqueue({ stopped: { segmentIds: [] } });
		const second = coordinator.confirmLatest({ timeout: 100 });
		coordinator.enqueue({ full: { segments: [] } });
		const third = coordinator.confirmLatest({ timeout: 100 });
		await coordinator.drain();
		await Promise.all([first, second, third]);
		expect(queries).to.have.length(1);
		expect(queries[0].revision).to.equal(3n);
		expect(coordinator._confirmations.size).to.equal(0);
	});

	it("coalesces an exact-peer barrier and cannot satisfy it from another peer", async () => {
		const peerASession = {};
		const peerBSession = {};
		openSessions.add(peerASession);
		openSessions.add(peerBSession);
		expect(accept(peerA, peerASession, challenge(64))).to.be.true;
		expect(accept(peerB, peerBSession, challenge(65))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();

		let peerBQuery: RequestReplicationInfoV2AppliedMessage | undefined;
		rpcSend.callsFake(async (message, options) => {
			if (!(message instanceof RequestReplicationInfoV2AppliedMessage)) {
				return [];
			}
			const target = options.mode.to[0];
			if (target === peerA.hashcode()) {
				expect(
					coordinator.acceptApplied(
						new ReplicationInfoV2AppliedMessage({
							receiverChallenge: message.receiverChallenge.slice(),
							senderEpoch: message.senderEpoch.slice(),
							sequence: message.sequence,
							revision: message.revision,
						}),
						{ from: peerA, receiverTransportSession: 2n },
					),
				).to.be.true;
			} else if (target === peerB.hashcode()) {
				peerBQuery = message;
			}
			return [];
		});

		coordinator.enqueue({ added: { segments: [] } });
		const anyPeer = coordinator.confirmLatest({ timeout: 1_000 });
		const target = {
			peerHash: peerB.hashcode(),
			peerSession: peerBSession,
			receiverTransportSession: 3n,
		};
		let exactSettled = false;
		const firstExact = coordinator
			.confirmLatestForPeer(target, { timeout: 1_000 })
			.then(() => {
				exactSettled = true;
			});
		const secondExact = coordinator.confirmLatestForPeer(target, {
			timeout: 1_000,
		});
		await coordinator.drain();
		await anyPeer;

		expect(peerBQuery).to.exist;
		expect(exactSettled).to.be.false;
		expect(
			rpcSend.args.filter(
				(args) =>
					args[0] instanceof RequestReplicationInfoV2AppliedMessage &&
					args[1].mode.to[0] === peerB.hashcode(),
			),
		).to.have.length(1);

		expect(
			coordinator.acceptApplied(
				new ReplicationInfoV2AppliedMessage({
					receiverChallenge: peerBQuery!.receiverChallenge.slice(),
					senderEpoch: peerBQuery!.senderEpoch.slice(),
					sequence: peerBQuery!.sequence,
					revision: peerBQuery!.revision,
				}),
				{ from: peerB, receiverTransportSession: 3n },
			),
		).to.be.true;
		await Promise.all([firstExact, secondExact]);
		expect(coordinator._confirmations.size).to.equal(0);
	});

	it("rejects an exact barrier when its peer clears before a sender stream exists", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const confirmation = coordinator
			.confirmLatestForPeer(
				{
					peerHash: peerA.hashcode(),
					peerSession,
					receiverTransportSession: 2n,
				},
				{ timeout: 1_000 },
			)
			.then(
				() => undefined,
				(error) => error,
			);
		expect(coordinator._sendStates.size).to.equal(0);
		expect(coordinator._confirmations.size).to.equal(1);

		openSessions.delete(peerSession);
		coordinator.clearPeer(peerA.hashcode(), peerSession);
		expect(await confirmation).to.be.instanceOf(AbortError);
		expect(coordinator._confirmations.size).to.equal(0);
	});

	it("does not carry an exact-peer barrier across a same-key reconnect", async () => {
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const oldSession = {};
		const newSession = {};
		openSessions.add(oldSession);
		expect(accept(peerA, oldSession, challenge(66))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();

		let answerNewSession = false;
		rpcSend.callsFake(async (message) => {
			if (
				answerNewSession &&
				message instanceof RequestReplicationInfoV2AppliedMessage
			) {
				expect(
					coordinator.acceptApplied(
						new ReplicationInfoV2AppliedMessage({
							receiverChallenge: message.receiverChallenge.slice(),
							senderEpoch: message.senderEpoch.slice(),
							sequence: message.sequence,
							revision: message.revision,
						}),
						{ from: peerA, receiverTransportSession: 2n },
					),
				).to.be.true;
			}
			return [];
		});

		coordinator.enqueue({ added: { segments: [] } });
		let oldExactSettled = false;
		const oldExact = coordinator
			.confirmLatestForPeer(
				{
					peerHash: peerA.hashcode(),
					peerSession: oldSession,
					receiverTransportSession: 2n,
				},
				{ timeout: 1_000 },
			)
			.then(
				() => {
					oldExactSettled = true;
				},
				(error) => error,
			);
		const secondOldExact = coordinator
			.confirmLatestForPeer(
				{
					peerHash: peerA.hashcode(),
					peerSession: oldSession,
					receiverTransportSession: 2n,
				},
				{ timeout: 1_000 },
			)
			.then(
				() => undefined,
				(error) => error,
			);
		const anyCurrentPeer = coordinator.confirmLatest({ timeout: 1_000 });
		await coordinator.drain();

		openSessions.delete(oldSession);
		coordinator.clearPeer(peerA.hashcode(), oldSession);
		expect(await oldExact).to.be.instanceOf(AbortError);
		expect(await secondOldExact).to.be.instanceOf(AbortError);
		expect(oldExactSettled).to.be.false;
		// The untargeted quorum waiter remains eligible for the replacement.
		expect(coordinator._confirmations.size).to.equal(1);
		openSessions.add(newSession);
		answerNewSession = true;
		expect(accept(peerA, newSession, challenge(67), 2n)).to.be.true;
		await coordinator.drain();
		await anyCurrentPeer;
		expect(coordinator._confirmations.size).to.equal(0);
		expect(oldExactSettled).to.be.false;
		expect(coordinator._sendStates.get(peerA.hashcode())?.peerSession).to.equal(
			newSession,
		);
	});

	it("resolves on an applied response that races ahead of transport settle", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(55))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		const queryTransport = pDefer<never[]>();
		rpcSend.callsFake((message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				expect(
					coordinator.acceptApplied(
						new ReplicationInfoV2AppliedMessage({
							receiverChallenge: message.receiverChallenge.slice(),
							senderEpoch: message.senderEpoch.slice(),
							sequence: message.sequence,
							revision: message.revision,
						}),
						{ from: peerA, receiverTransportSession: 2n },
					),
				).to.be.true;
				return queryTransport.promise;
			}
			return Promise.resolve([]);
		});

		coordinator.enqueue({ added: { segments: [] } });
		const confirmation = coordinator.confirmLatest({ timeout: 100 });
		await confirmation;
		expect(coordinator._confirmations.size).to.equal(0);
		await coordinator.drain();
		expect(coordinator._sendStates.get(peerA.hashcode())?.worker).to.be
			.undefined;
		queryTransport.resolve([]);
	});

	it("authenticates every destination, binding, epoch, sequence and revision", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(58))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		const queryTransport = pDefer<never[]>();
		let query: RequestReplicationInfoV2AppliedMessage | undefined;
		rpcSend.callsFake((message) => {
			if (message instanceof RequestReplicationInfoV2AppliedMessage) {
				query = message;
				return queryTransport.promise;
			}
			return Promise.resolve([]);
		});

		coordinator.enqueue({ added: { segments: [] } });
		const confirmation = coordinator.confirmLatest({ timeout: 100 });
		await waitForResolved(() => expect(query).to.exist);
		const response = (overrides?: {
			receiverChallenge?: Uint8Array;
			senderEpoch?: Uint8Array;
			sequence?: bigint;
			revision?: bigint;
		}) =>
			new ReplicationInfoV2AppliedMessage({
				receiverChallenge:
					overrides?.receiverChallenge ?? query!.receiverChallenge.slice(),
				senderEpoch: overrides?.senderEpoch ?? query!.senderEpoch.slice(),
				sequence: overrides?.sequence ?? query!.sequence,
				revision: overrides?.revision ?? query!.revision,
			});

		expect(
			coordinator.acceptApplied(response(), {
				from: peerB,
				receiverTransportSession: 3n,
			}),
		).to.be.false;
		expect(
			coordinator.acceptApplied(response(), {
				from: peerA,
				receiverTransportSession: 3n,
			}),
		).to.be.false;
		for (const mismatched of [
			response({ receiverChallenge: challenge(99) }),
			response({ senderEpoch: challenge(98) }),
			response({ sequence: query!.sequence + 1n }),
			response({ revision: query!.revision + 1n }),
		]) {
			expect(
				coordinator.acceptApplied(mismatched, {
					from: peerA,
					receiverTransportSession: 2n,
				}),
			).to.be.false;
		}
		expect(
			coordinator.acceptApplied(response(), {
				from: peerA,
				receiverTransportSession: 2n,
			}),
		).to.be.true;
		await confirmation;
		await coordinator.drain();
		queryTransport.resolve([]);
	});

	it("cleans timeout, abort and close waiters and their retry timer", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 5 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(56))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		coordinator.enqueue({ added: { segments: [] } });
		const controller = new AbortController();
		const timedOut = coordinator
			.confirmLatest({ timeout: 20 })
			.catch((error) => error);
		const aborted = coordinator
			.confirmLatest({ timeout: 100, signal: controller.signal })
			.catch((error) => error);
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.applicationConfirmationRequest).to.exist;
		controller.abort(new Error("test abort"));
		expect(state.applicationConfirmationRequest).to.exist;
		await clock.tickAsync(25);
		expect(await timedOut).to.be.instanceOf(TimeoutError);
		expect((await aborted).message).to.equal("test abort");
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
		expect(state.applicationConfirmationRequest).to.be.undefined;

		const closeSignal = new AbortController();
		const closedWaiter = coordinator
			.confirmLatest({ timeout: 100, signal: closeSignal.signal })
			.catch((error) => error);
		coordinator.clearForClose();
		expect(await closedWaiter).to.be.instanceOf(AbortError);
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
		closeSignal.abort(new Error("must no longer be observed"));
	});

	it("detaches a timeout from a confirmation transport that ignores abort", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 50 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(57))).to.be.true;
		await coordinator.drain();
		rpcSend.resetHistory();
		const blockedQuery = pDefer<never[]>();
		rpcSend.callsFake((message) =>
			message instanceof RequestReplicationInfoV2AppliedMessage
				? blockedQuery.promise
				: Promise.resolve([]),
		);

		coordinator.enqueue({ added: { segments: [] } });
		const observed = coordinator
			.confirmLatest({ timeout: 20 })
			.catch((error) => error);
		await clock.tickAsync(0);
		expect(
			rpcSend.args.some(
				(args) => args[0] instanceof RequestReplicationInfoV2AppliedMessage,
			),
		).to.be.true;
		await clock.tickAsync(25);
		expect(await observed).to.be.instanceOf(TimeoutError);
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.worker).to.be.undefined;
		expect(state.applicationConfirmationRequest).to.be.undefined;
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
		blockedQuery.resolve([]);
	});

	it("retains a physical confirmation charge across repeated waiter timeouts", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 50 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(57))).to.be.true;
		await coordinator.drain();
		const physical: ReturnType<typeof pDefer<never[]>>[] = [];
		rpcSend.callsFake((message) => {
			if (!(message instanceof RequestReplicationInfoV2AppliedMessage))
				return Promise.resolve([]);
			const blocked = pDefer<never[]>();
			physical.push(blocked);
			return blocked.promise; // Deliberately ignores logical waiter cancellation.
		});
		try {
			for (let attempt = 0; attempt < 8; attempt++) {
				const result = coordinator
					.confirmLatestForPeer(
						{
							peerHash: peerA.hashcode(),
							peerSession,
							receiverTransportSession: 2n,
						},
						{ timeout: 20 },
					)
					.catch((error) => error);
				await clock.tickAsync(25);
				expect(await result).to.be.instanceOf(TimeoutError);
				await coordinator.drain();
			}
			expect(physical).to.have.length(1);
		} finally {
			for (const blocked of physical) blocked.resolve([]);
			await clock.tickAsync(0);
		}
	});

	for (const transition of [
		"session replacement",
		"coordinator reopen",
		"authenticated rearm",
		"committed revision",
	] as const) {
		it(`bounds physical queries across ${transition} and resumes after settlement`, async () => {
			const clock = sinon.useFakeTimers();
			coordinator.clearForClose();
			coordinator = createCoordinator({ confirmationRetryMs: 50 });
			let peerSession = {};
			openSessions.add(peerSession);
			expect(accept(peerA, peerSession, challenge(57))).to.be.true;
			await coordinator.drain();
			const physical: {
				request: RequestReplicationInfoV2AppliedMessage;
				blocked: ReturnType<typeof pDefer<never[]>>;
			}[] = [];
			rpcSend.callsFake((message) => {
				if (!(message instanceof RequestReplicationInfoV2AppliedMessage))
					return Promise.resolve([]);
				const blocked = pDefer<never[]>();
				physical.push({ request: message, blocked });
				return blocked.promise;
			});
			const confirm = (timeout: number) =>
				coordinator
					.confirmLatestForPeer(
						{
							peerHash: peerA.hashcode(),
							peerSession,
							receiverTransportSession: 2n,
						},
						{ timeout },
					)
					.then(
						() => "confirmed",
						(error) => error,
					);
			const respond = (request: RequestReplicationInfoV2AppliedMessage) =>
				coordinator.acceptApplied(
					new ReplicationInfoV2AppliedMessage({
						receiverChallenge: request.receiverChallenge.slice(),
						senderEpoch: request.senderEpoch.slice(),
						sequence: request.sequence,
						revision: request.revision,
					}),
					{ from: peerA, receiverTransportSession: 2n },
				);
			const rotate = async (number: number) => {
				if (transition === "committed revision")
					coordinator.enqueue({ added: { segments: [] } });
				else if (transition === "authenticated rearm")
					coordinator.reconfirmAfterPeerRecovery(peerA.hashcode());
				else {
					if (transition === "session replacement") {
						coordinator.clearPeer(peerA.hashcode(), peerSession);
						openSessions.delete(peerSession);
						peerSession = {};
						openSessions.add(peerSession);
					} else coordinator.resetForOpen();
					await coordinator.drain();
					expect(accept(peerA, peerSession, challenge(57 + number))).to.be.true;
				}
				await coordinator.drain();
			};
			try {
				const first = confirm(20);
				await clock.tickAsync(25);
				expect(await first).to.be.instanceOf(TimeoutError);
				await coordinator.drain();
				expect(physical).to.have.length(1);
				await rotate(1);
				const replacement = confirm(20);
				await clock.tickAsync(25);
				expect(await replacement).to.be.instanceOf(TimeoutError);
				await coordinator.drain();
				expect(physical).to.have.length(2); // One replacement has physical headroom.
				await rotate(2);
				const current = confirm(300);
				await clock.tickAsync(25);
				await coordinator.drain();
				expect(physical).to.have.length(2); // Another generation cannot evade the cap.
				expect(respond(physical[0].request)).to.equal(false);
				expect(
					coordinator.isLatestConfirmedForPeer({
						peerHash: peerA.hashcode(),
						peerSession,
						receiverTransportSession: 2n,
					}),
				).to.equal(false);
				physical[0].blocked.resolve([]);
				await clock.tickAsync(50);
				expect(physical).to.have.length(3); // Existing waiter/retry resumes, no new wake.
				expect((coordinator as any).physicalConfirmationCount).to.equal(2);
				physical[1].blocked.reject(
					new Error("late obsolete transport rejection"),
				);
				await clock.tickAsync(0);
				expect((coordinator as any).physicalConfirmationCount).to.equal(1);
				expect(respond(physical[1].request)).to.equal(false);
				expect(respond(physical[2].request)).to.equal(true);
				expect(await current).to.equal("confirmed");
				await coordinator.drain();
				expect((coordinator as any).physicalConfirmationCount).to.equal(1); // Logical success is not physical release.
			} finally {
				for (const { blocked } of physical) blocked.resolve([]);
				await clock.tickAsync(0);
			}
			expect((coordinator as any).physicalConfirmationCount).to.equal(0);
			expect((coordinator as any).physicalConfirmations.size).to.equal(0);
		});
	}

	it("caps physical confirmation queries globally without blocking other peers below the cap", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ confirmationRetryMs: 50 });
		const physical: {
			request: RequestReplicationInfoV2AppliedMessage;
			blocked: ReturnType<typeof pDefer<never[]>>;
		}[] = [];
		rpcSend.callsFake((message) => {
			if (!(message instanceof RequestReplicationInfoV2AppliedMessage))
				return Promise.resolve([]);
			const blocked = pDefer<never[]>();
			physical.push({ request: message, blocked });
			return blocked.promise;
		});
		try {
			for (let i = 0; i < 64; i++) {
				const peer = key(i + 2);
				const peerSession = {};
				openSessions.add(peerSession);
				expect(accept(peer, peerSession, challenge(i + 1))).to.be.true;
				await coordinator.drain();
				const confirmation = coordinator
					.confirmLatestForPeer(
						{
							peerHash: peer.hashcode(),
							peerSession,
							receiverTransportSession: BigInt(i + 2),
						},
						{ timeout: 20 },
					)
					.catch((error) => error);
				await clock.tickAsync(25);
				expect(await confirmation).to.be.instanceOf(TimeoutError);
				await coordinator.drain();
				expect(physical).to.have.length(i + 1);
			}
			expect((coordinator as any).physicalConfirmationCount).to.equal(64);
			const waitingPeer = key(66);
			const waitingSession = {};
			openSessions.add(waitingSession);
			expect(accept(waitingPeer, waitingSession, challenge(65))).to.be.true;
			await coordinator.drain();
			const waiting = coordinator
				.confirmLatestForPeer(
					{
						peerHash: waitingPeer.hashcode(),
						peerSession: waitingSession,
						receiverTransportSession: 66n,
					},
					{ timeout: 300 },
				)
				.then(
					() => "confirmed",
					(error) => error,
				);
			await clock.tickAsync(25);
			await coordinator.drain();
			expect(physical).to.have.length(64);
			physical[0].blocked.resolve([]);
			await clock.tickAsync(50);
			expect(physical).to.have.length(65);
			const fresh = physical[64].request;
			expect(
				coordinator.acceptApplied(
					new ReplicationInfoV2AppliedMessage({
						receiverChallenge: fresh.receiverChallenge.slice(),
						senderEpoch: fresh.senderEpoch.slice(),
						sequence: fresh.sequence,
						revision: fresh.revision,
					}),
					{ from: waitingPeer, receiverTransportSession: 66n },
				),
			).to.equal(true);
			expect(await waiting).to.equal("confirmed");
			await coordinator.drain();
			expect((coordinator as any).physicalConfirmationCount).to.equal(64);
			coordinator.clearForClose();
			coordinator.resetForOpen();
			expect((coordinator as any).physicalConfirmationCount).to.equal(64);
		} finally {
			for (const { blocked } of physical) blocked.resolve([]);
			await clock.tickAsync(0);
		}
		expect((coordinator as any).physicalConfirmationCount).to.equal(0);
		expect((coordinator as any).physicalConfirmations.size).to.equal(0);
	});

	it("rejects confirmation waiter overflow without retaining timers or listeners", async () => {
		coordinator.clearForClose();
		coordinator = createCoordinator({
			confirmationRetryMs: 5,
			maxConfirmationWaiters: 2,
		});
		const firstController = new AbortController();
		const secondController = new AbortController();
		const first = coordinator
			.confirmLatest({ timeout: 1_000, signal: firstController.signal })
			.catch((error) => error);
		const second = coordinator
			.confirmLatest({ timeout: 1_000, signal: secondController.signal })
			.catch((error) => error);
		const overflow = await coordinator
			.confirmLatest({ timeout: 1_000 })
			.catch((error) => error);
		expect(overflow).to.be.instanceOf(RangeError);
		expect(overflow.message).to.contain("maximum 2");
		expect(coordinator._confirmations.size).to.equal(2);

		firstController.abort(new Error("first cancelled"));
		secondController.abort(new Error("second cancelled"));
		expect((await first).message).to.equal("first cancelled");
		expect((await second).message).to.equal("second cancelled");
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;
	});

	it("rejects non-integer peer counts and out-of-range host timers", async () => {
		for (const options of [
			{ minPeers: 1.5 },
			{ timeout: 1.5 },
			{ timeout: 2_147_483_648 },
		]) {
			const error = await coordinator
				.confirmLatest(options)
				.catch((failure) => failure);
			expect(error).to.be.instanceOf(RangeError);
		}
		expect(coordinator._confirmations.size).to.equal(0);
		expect(coordinator._confirmationRetryTimer).to.be.undefined;

		coordinator.clearForClose();
		coordinator = createCoordinator({ maxConfirmationWaiters: Number.NaN });
		expect((coordinator as any).maxConfirmationWaiters).to.equal(1_024);
	});

	it("retries an exact newer request without resetting its stream", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const receiverChallenge = challenge(6);
		expect(accept(peerA, peerSession, receiverChallenge, 10n)).to.be.true;
		await coordinator.drain();
		const epoch = (
			rpcSend.firstCall.args[0] as FullReplicationInfoV2Message
		).senderEpoch.slice();

		expect(accept(peerA, peerSession, receiverChallenge, 10n)).to.be.false;
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;

		expect(accept(peerA, peerSession, receiverChallenge, 11n)).to.be.true;
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
		const retried = rpcSend.secondCall.args[0] as FullReplicationInfoV2Message;
		expect(retried.sequence).to.equal(2n);
		expect([...retried.senderEpoch]).to.deep.equal([...epoch]);
	});

	it("pins the first challenge and bounds a different-challenge flood", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const snapshot = pDefer<never[]>();
		getSegments.returns(snapshot.promise);
		expect(accept(peerA, peerSession, challenge(7), 20n)).to.be.true;
		await waitForResolved(() => expect(getSegments.calledOnce).to.be.true);
		const firstState = coordinator._sendStates.get(peerA.hashcode())!;

		for (let index = 0; index < 10_000; index++) {
			expect(accept(peerA, peerSession, challenge(8), 21n + BigInt(index))).to
				.be.false;
		}
		expect(getSegments.calledOnce).to.be.true;
		expect(rpcSend.notCalled).to.be.true;
		expect(coordinator._sendStates.get(peerA.hashcode())).to.equal(firstState);
		expect(firstState.controller.signal.aborted).to.be.false;

		snapshot.resolve([]);
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;
	});

	it("serializes capability rebinds behind a retiring snapshot read", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const firstSnapshot = pDefer<never[]>();
		getSegments.onFirstCall().returns(firstSnapshot.promise);
		expect(accept(peerA, peerSession, challenge(18), 30n)).to.be.true;
		await waitForResolved(() => expect(getSegments.calledOnce).to.be.true);

		coordinator.advancePeerCapability(peerA.hashcode());
		expect(coordinator._sendStates.size).to.equal(0);
		expect(coordinator._retiringWorkersByPeer.size).to.equal(1);
		let drainSettled = false;
		const drain = coordinator.drain().then(() => {
			drainSettled = true;
		});
		await Promise.resolve();
		expect(drainSettled).to.be.false;
		const abort = new AbortController();
		const abortableDrain = coordinator.drain(abort.signal);
		abort.abort();
		await abortableDrain;
		expect(drainSettled).to.be.false;
		for (let index = 0; index < 10_000; index++) {
			coordinator.advancePeerCapability(peerA.hashcode());
			expect(accept(peerA, peerSession, challenge(19), 31n + BigInt(index))).to
				.be.false;
		}
		expect(getSegments.calledOnce).to.be.true;
		expect(rpcSend.notCalled).to.be.true;

		firstSnapshot.resolve([]);
		await drain;
		expect(drainSettled).to.be.true;
		expect(coordinator._retiringWorkersByPeer.size).to.equal(0);
		expect(coordinator._spentPeerSessions.has(peerSession)).to.be.false;
		expect(accept(peerA, peerSession, challenge(19), 10_031n)).to.be.true;
		await coordinator.drain();
		expect(getSegments.callCount).to.equal(2);
		expect(rpcSend.calledOnce).to.be.true;
	});

	it("serializes a reconnect behind the previous session's snapshot read", async () => {
		const oldPeerSession = {};
		const newPeerSession = {};
		openSessions.add(oldPeerSession);
		const firstSnapshot = pDefer<never[]>();
		getSegments.onFirstCall().returns(firstSnapshot.promise);
		expect(accept(peerA, oldPeerSession, challenge(22), 40n)).to.be.true;
		await waitForResolved(() => expect(getSegments.calledOnce).to.be.true);

		openSessions.delete(oldPeerSession);
		openSessions.add(newPeerSession);
		expect(accept(peerA, newPeerSession, challenge(23), 41n)).to.be.false;
		expect(coordinator._sendStates.size).to.equal(0);
		expect(coordinator._retiringWorkersByPeer.size).to.equal(1);
		expect(getSegments.calledOnce).to.be.true;

		firstSnapshot.resolve([]);
		await coordinator.drain();
		expect(coordinator._retiringWorkersByPeer.size).to.equal(0);
		expect(accept(peerA, newPeerSession, challenge(23), 42n)).to.be.true;
		await coordinator.drain();
		expect(getSegments.callCount).to.equal(2);
		expect(rpcSend.calledOnce).to.be.true;
	});

	it("fences an old state when the local sender transport session rotates", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const oldSnapshot = pDefer<never[]>();
		getSegments.onFirstCall().returns(oldSnapshot.promise);
		expect(accept(peerA, peerSession, challenge(42), 10n)).to.be.true;
		await waitForResolved(() => expect(getSegments.calledOnce).to.be.true);
		const oldState = coordinator._sendStates.get(peerA.hashcode())!;

		senderTransportSession += 1n;
		oldSnapshot.resolve([]);
		await coordinator.drain();
		expect(oldState.controller.signal.aborted).to.be.true;
		expect(coordinator._sendStates.size).to.equal(0);
		expect(rpcSend.notCalled).to.be.true;

		expect(accept(peerA, peerSession, challenge(43), 11n)).to.be.true;
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;
		const replacement = rpcSend.firstCall
			.args[0] as FullReplicationInfoV2Message;
		expect(replacement.sequence).to.equal(1n);
		expect(coordinator._sendStates.get(peerA.hashcode())?.peerSession).to.equal(
			peerSession,
		);
	});

	it("keeps independent sequences and challenges for two destinations", async () => {
		const sessionA = {};
		const sessionB = {};
		openSessions.add(sessionA);
		openSessions.add(sessionB);
		expect(accept(peerA, sessionA, challenge(9))).to.be.true;
		expect(accept(peerB, sessionB, challenge(9))).to.be.true;
		await coordinator.drain();

		const messages = rpcSend.args.map(
			(args) => args[0] as FullReplicationInfoV2Message,
		);
		expect(messages).to.have.length(2);
		expect(messages.every((message) => message.sequence === 1n)).to.be.true;
		expect(messages[0]).to.not.equal(messages[1]);
		expect(
			new Set(
				messages.map((message) =>
					Buffer.from(message.receiverChallenge).toString("hex"),
				),
			).size,
		).to.equal(2);
	});

	it("bounds a blocked destination to one coalesced pending snapshot", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const firstSend = pDefer<void>();
		rpcSend.onFirstCall().returns(firstSend.promise);
		expect(accept(peerA, peerSession, challenge(11))).to.be.true;
		await waitForResolved(() => expect(rpcSend.calledOnce).to.be.true);

		coordinator.enqueue({ added: { segments: [] } });
		for (let index = 0; index < 10_000; index++) {
			coordinator.enqueue({ added: { segments: [] } });
		}
		const state = coordinator._sendStates.get(
			peerA.hashcode(),
		) as ReplicationInfoV2SendState;
		expect(state.pending).to.deep.equal({
			kind: "snapshot",
			revision: 10_001n,
		});

		firstSend.resolve();
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
		expect(rpcSend.secondCall.args[0]).to.be.instanceOf(
			FullReplicationInfoV2Message,
		);
		expect(rpcSend.secondCall.args[0].sequence).to.equal(2n);
	});

	it("suspends only a failing destination and resumes with a safe Full", async () => {
		const sessionA = {};
		const sessionB = {};
		openSessions.add(sessionA);
		openSessions.add(sessionB);
		let failA = true;
		rpcSend.callsFake(async (_message, options) => {
			if (failA && options.mode.to[0] === peerA.hashcode()) {
				throw new Error("peer A delivery failed");
			}
			return [];
		});

		expect(accept(peerA, sessionA, challenge(12))).to.be.true;
		expect(accept(peerB, sessionB, challenge(13))).to.be.true;
		await coordinator.drain();
		const failedState = coordinator._sendStates.get(peerA.hashcode());
		expect(failedState?.suspended).to.be.true;
		expect(failedState?.nextSequence).to.equal(2n);
		expect(coordinator._sendStates.get(peerB.hashcode())?.established).to.be
			.true;
		coordinator.clearPeer(peerB.hashcode());
		rpcSend.resetHistory();
		coordinator.enqueue({ added: { segments: [] } });
		expect(accept(peerA, sessionA, challenge(12), 1n)).to.be.false;
		await coordinator.drain();
		expect(rpcSend.notCalled).to.be.true;

		failA = false;
		expect(accept(peerA, sessionA, challenge(12), 2n)).to.be.true;
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;
		const resumed = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		expect(resumed.sequence).to.equal(2n);
		expect(failedState?.suspended).to.be.false;
		expect(failedState?.established).to.be.true;
	});

	it("self-heals an ambiguous send with a Full at the next sequence", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		rpcSend.onFirstCall().rejects(new Error("ambiguous delivery"));
		rpcSend.onSecondCall().resolves([]);

		expect(accept(peerA, peerSession, challenge(26))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.suspended).to.be.true;
		expect(state.nextSequence).to.equal(2n);
		expect(state.retryAttempts).to.equal(1);
		expect(state.retryTimer).to.exist;
		expect((state.retryTimer as any).hasRef()).to.be.false;

		await clock.tickAsync(5);
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
		expect(rpcSend.firstCall.args[0]).to.be.instanceOf(
			FullReplicationInfoV2Message,
		);
		const recovered = rpcSend.secondCall
			.args[0] as FullReplicationInfoV2Message;
		expect(recovered).to.be.instanceOf(FullReplicationInfoV2Message);
		expect(recovered.sequence).to.equal(2n);
		expect(state.suspended).to.be.false;
		expect(state.retryAttempts).to.equal(0);
		expect(state.retryTimer).to.be.undefined;
	});

	it("parks sequence one when readiness closes during snapshot creation", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		const snapshot = pDefer<never[]>();
		getSegments.returns(snapshot.promise);

		expect(accept(peerA, peerSession, challenge(36))).to.be.true;
		await clock.tickAsync(0);
		expect(getSegments.calledOnce).to.be.true;
		closedReadinessGates.add(peerSession);
		snapshot.resolve([]);
		await coordinator.drain();

		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(rpcSend.notCalled).to.be.true;
		expect(state.nextSequence).to.equal(1n);
		expect(state.suspended).to.be.true;
		expect(state.pending).to.deep.equal({ kind: "snapshot", revision: 0n });
		expect(state.retryTimer).to.exist;

		closedReadinessGates.delete(peerSession);
		await clock.tickAsync(5);
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;
		const resumed = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		expect(resumed.sequence).to.equal(1n);
		expect(state.established).to.be.true;
	});

	it("recovers when readiness closes before a successful send continuation", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		let closeGateOnSend = true;
		rpcSend.callsFake(async () => {
			if (closeGateOnSend) {
				closeGateOnSend = false;
				closedReadinessGates.add(peerSession);
			}
			return [];
		});

		expect(accept(peerA, peerSession, challenge(44))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(rpcSend.calledOnce).to.be.true;
		expect(rpcSend.firstCall.args[0].sequence).to.equal(1n);
		expect(state.nextSequence).to.equal(2n);
		expect(state.suspended).to.be.true;
		expect(state.pending).to.deep.equal({ kind: "snapshot", revision: 0n });

		closedReadinessGates.delete(peerSession);
		await clock.tickAsync(5);
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
		const recovered = rpcSend.secondCall
			.args[0] as FullReplicationInfoV2Message;
		expect(recovered).to.be.instanceOf(FullReplicationInfoV2Message);
		expect(recovered.sequence).to.equal(2n);
		expect(state.established).to.be.true;
	});

	it("recovers a consumed sequence rejection after the readiness gate reopens", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(37))).to.be.true;
		await coordinator.drain();
		const initial = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		const rejectedSend = pDefer<void>();
		rpcSend.onSecondCall().returns(rejectedSend.promise);

		coordinator.enqueue({ added: { segments: [] } });
		await clock.tickAsync(0);
		expect(rpcSend.callCount).to.equal(2);
		expect(rpcSend.secondCall.args[0].sequence).to.equal(2n);
		closedReadinessGates.add(peerSession);
		rejectedSend.reject(new Error("gate closed after sequence consumption"));
		await coordinator.drain();

		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.nextSequence).to.equal(3n);
		expect(state.inFlightSequence).to.be.undefined;
		expect(state.suspended).to.be.true;
		expect(state.pending).to.deep.equal({ kind: "snapshot", revision: 1n });

		closedReadinessGates.delete(peerSession);
		await clock.tickAsync(5);
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(3);
		const recovered = rpcSend.thirdCall.args[0] as FullReplicationInfoV2Message;
		expect(recovered).to.be.instanceOf(FullReplicationInfoV2Message);
		expect(recovered.sequence).to.equal(3n);
		expect([...recovered.senderEpoch]).to.deep.equal([...initial.senderEpoch]);
		expect([...recovered.receiverChallenge]).to.deep.equal([
			...initial.receiverChallenge,
		]);
	});

	it("spends a MAX_U64 stream before ownership teardown can retain it", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(38))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		state.nextSequence = (1n << 64n) - 1n;
		rpcSend.resetHistory();
		rpcSend.callsFake(
			async (_message, options) =>
				await new Promise<void>((_resolve, reject) => {
					options.signal.addEventListener(
						"abort",
						() => reject(new Error("ownership closed at MAX_U64")),
						{ once: true },
					);
				}),
		);

		coordinator.enqueue({ added: { segments: [] } });
		await waitForResolved(() => expect(rpcSend.calledOnce).to.be.true);
		expect(rpcSend.firstCall.args[0].sequence).to.equal((1n << 64n) - 1n);
		ownershipController.abort();
		await coordinator.drain();

		expect(state.inFlightSequence).to.be.undefined;
		expect(coordinator._sendStates.has(peerA.hashcode())).to.be.false;
		expect(coordinator._spentPeerSessions.has(peerSession)).to.be.true;
		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.calledOnce).to.be.true;
	});

	it("lets an actual PeerSession replacement start a new binding at sequence one", async () => {
		const oldPeerSession = {};
		const newPeerSession = {};
		openSessions.add(oldPeerSession);
		expect(accept(peerA, oldPeerSession, challenge(39))).to.be.true;
		await coordinator.drain();
		const oldState = coordinator._sendStates.get(peerA.hashcode())!;
		const oldBinding = (
			rpcSend.firstCall.args[0] as FullReplicationInfoV2Message
		).receiverChallenge.slice();

		closedReadinessGates.add(oldPeerSession);
		coordinator.enqueue({ added: { segments: [] } });
		expect(oldState.suspended).to.be.true;
		expect(oldState.pending).to.deep.equal({ kind: "snapshot", revision: 1n });
		openSessions.delete(oldPeerSession);
		openSessions.add(newPeerSession);

		expect(accept(peerA, newPeerSession, challenge(40), 2n)).to.be.true;
		await coordinator.drain();
		expect(oldState.controller.signal.aborted).to.be.true;
		expect(rpcSend.callCount).to.equal(2);
		const replacement = rpcSend.secondCall
			.args[0] as FullReplicationInfoV2Message;
		expect(replacement.sequence).to.equal(1n);
		expect([...replacement.receiverChallenge]).to.not.deep.equal([
			...oldBinding,
		]);
		expect(coordinator._sendStates.get(peerA.hashcode())?.peerSession).to.equal(
			newPeerSession,
		);
	});

	it("coalesces every backoff mutation into the current authoritative Full", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		rpcSend.onFirstCall().rejects(new Error("ambiguous delivery"));
		rpcSend.onSecondCall().resolves([]);

		expect(accept(peerA, peerSession, challenge(27))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		for (let index = 0; index < 10_000; index++) {
			coordinator.enqueue({ added: { segments: [] } });
		}
		expect(state.pending).to.deep.equal({
			kind: "snapshot",
			revision: 10_000n,
		});
		expect(state.retryTimer).to.exist;

		await clock.tickAsync(5);
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
		expect(rpcSend.secondCall.args[0]).to.be.instanceOf(
			FullReplicationInfoV2Message,
		);
		expect(rpcSend.secondCall.args[0].sequence).to.equal(2n);
		expect(getSegments.callCount).to.equal(2);
	});

	it("lets a newer same-challenge request preempt backoff exactly once", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		const receiverChallenge = challenge(28);
		rpcSend.onFirstCall().rejects(new Error("ambiguous delivery"));
		rpcSend.onSecondCall().resolves([]);

		expect(accept(peerA, peerSession, receiverChallenge, 10n)).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(state.retryTimer).to.exist;
		expect(accept(peerA, peerSession, receiverChallenge, 11n)).to.be.true;
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
		expect(rpcSend.secondCall.args[0].sequence).to.equal(2n);
		expect(state.retryTimer).to.be.undefined;

		await clock.tickAsync(1_000);
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(2);
	});

	for (const authenticatedHint of [false, true]) {
		it(`preempts default escalated backoff after ${authenticatedHint ? "authenticated" : "transport"} recovery`, async () => {
			const clock = sinon.useFakeTimers();
			const peerSession = {};
			openSessions.add(peerSession);
			const attemptedAt: number[] = [];
			let healthy = false;
			rpcSend.callsFake(async () => {
				attemptedAt.push(clock.now);
				if (!healthy) throw new Error("partitioned");
				return [];
			});
			expect(accept(peerA, peerSession, challenge(92))).to.be.true;
			await coordinator.drain();
			for (const elapsed of [1_000, 2_000, 4_000]) {
				await clock.tickAsync(elapsed);
				await coordinator.drain();
			}
			expect(attemptedAt).to.deep.equal([0, 1_000, 3_000, 7_000]);
			const state = coordinator._sendStates.get(peerA.hashcode())!;
			const first = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
			expect(state.nextSequence).to.equal(5n);
			expect(state.retryAttempts).to.equal(4);
			expect((state.retryTimer as any).hasRef()).to.be.false;
			state.appliedRevision = 0n;
			for (let index = 0; index < 100; index++) {
				coordinator.enqueue({ added: { segments: [] } });
			}
			healthy = true;
			if (authenticatedHint) {
				coordinator.reconfirmAfterPeerRecovery(peerA.hashcode());
				expect(state.appliedRevision).to.be.undefined;
				expect(state.minimumConfirmationSequence).to.equal(5n);
			} else {
				for (let index = 0; index < 100; index++) {
					coordinator.resumeAfterTransportRecovery(
						peerA.hashcode(),
						peerSession,
					);
				}
				expect(state.appliedRevision).to.equal(0n);
				expect(state.minimumConfirmationSequence).to.be.undefined;
			}
			expect(state.pending).to.deep.equal({ kind: "snapshot", revision: 100n });
			await coordinator.drain();
			expect(attemptedAt).to.deep.equal([0, 1_000, 3_000, 7_000, 7_000]);
			expect(coordinator._sendStates.get(peerA.hashcode())).to.equal(state);
			expect(state.peerSession).to.equal(peerSession);
			const resumed = rpcSend.lastCall.args[0] as FullReplicationInfoV2Message;
			expect(resumed).to.be.instanceOf(FullReplicationInfoV2Message);
			expect(resumed.sequence).to.equal(5n);
			expect(resumed.senderEpoch).to.deep.equal(first.senderEpoch);
			expect(resumed.receiverChallenge).to.deep.equal(first.receiverChallenge);
			expect(state.retryTimer).to.be.undefined;
			await clock.tickAsync(8_000);
			await coordinator.drain();
			expect(rpcSend.callCount).to.equal(5);
		});
	}

	it("ignores a queued old retry callback after recovery arms a new timer", async () => {
		const clock = sinon.useFakeTimers();
		const timeouts = sinon.spy(globalThis, "setTimeout");
		const peerSession = {};
		openSessions.add(peerSession);
		rpcSend.onFirstCall().rejects(new Error("first ambiguous send"));
		rpcSend.onSecondCall().rejects(new Error("recovery attempt failed"));
		expect(accept(peerA, peerSession, challenge(93))).to.be.true;
		await coordinator.drain();
		const staleCallback = timeouts.lastCall.args[0] as () => void;
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		const oldTimer = state.retryTimer;
		coordinator.resumeAfterTransportRecovery(peerA.hashcode(), peerSession);
		await coordinator.drain();
		const currentTimer = state.retryTimer;
		expect(currentTimer).to.exist.and.not.equal(oldTimer);
		expect(state.retryAttempts).to.equal(1);
		staleCallback();
		await coordinator.drain();
		expect(state.retryTimer).to.equal(currentTimer);
		expect(state.suspended).to.be.true;
		expect(rpcSend.callCount).to.equal(2);
		await clock.tickAsync(999);
		expect(rpcSend.callCount).to.equal(2);
		await clock.tickAsync(1);
		await coordinator.drain();
		expect(rpcSend.thirdCall.args[0].sequence).to.equal(3n);
		staleCallback();
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(3);
		expect(state.retryTimer).to.be.undefined;
	});

	for (const unavailable of [
		"wrong session",
		"stale session",
		"closed",
		"closed readiness",
		"inactive ownership",
		"exhausted",
		"healthy",
	] as const) {
		it(`does not wake ${unavailable} state on transport recovery`, async () => {
			sinon.useFakeTimers();
			const peerSession = {};
			openSessions.add(peerSession);
			if (unavailable !== "healthy") rpcSend.rejects(new Error("partitioned"));
			expect(accept(peerA, peerSession, challenge(94))).to.be.true;
			await coordinator.drain();
			const state = coordinator._sendStates.get(peerA.hashcode())!;
			if (unavailable === "stale session") openSessions.delete(peerSession);
			if (unavailable === "closed") closed = true;
			if (unavailable === "closed readiness")
				closedReadinessGates.add(peerSession);
			if (unavailable === "inactive ownership") ownershipController.abort();
			if (unavailable === "exhausted") state.nextSequence = 1n << 64n;
			state.appliedRevision = 0n;
			const { retryTimer, retryAttempts, pending, nextSequence } = state;
			coordinator.resumeAfterTransportRecovery(
				peerA.hashcode(),
				unavailable === "wrong session" ? {} : peerSession,
			);
			await coordinator.drain();
			expect(rpcSend.callCount).to.equal(1);
			expect(state.retryTimer).to.equal(retryTimer);
			expect(state.retryAttempts).to.equal(retryAttempts);
			expect(state.pending).to.equal(pending);
			expect(state.nextSequence).to.equal(nextSequence);
			expect(state.appliedRevision).to.equal(0n);
		});
	}

	it("resets backoff without duplicating an in-flight attempt that rejects after recovery", async () => {
		const clock = sinon.useFakeTimers();
		const peerSession = {};
		openSessions.add(peerSession);
		const held = pDefer<never>();
		rpcSend.callsFake(async () => {
			if (rpcSend.callCount < 5) throw new Error("partitioned");
			if (rpcSend.callCount === 5) return held.promise;
			return [];
		});
		expect(accept(peerA, peerSession, challenge(95))).to.be.true;
		await coordinator.drain();
		for (const elapsed of [1_000, 2_000, 4_000]) {
			await clock.tickAsync(elapsed);
			await coordinator.drain();
		}
		await clock.tickAsync(8_000);
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		expect(rpcSend.callCount).to.equal(5);
		expect(state.inFlightSequence).to.equal(5n);
		const worker = state.worker;
		try {
			for (let index = 0; index < 100; index++) {
				coordinator.resumeAfterTransportRecovery(peerA.hashcode(), peerSession);
			}
			expect(state.worker).to.equal(worker);
			expect(state.pending).to.be.undefined;
			expect(state.retryAttempts).to.equal(0);
			expect(rpcSend.callCount).to.equal(5);
		} finally {
			held.reject(new Error("old attempt rejected after recovery"));
		}
		await coordinator.drain();
		expect(state.retryAttempts).to.equal(1);
		expect(state.nextSequence).to.equal(6n);
		await clock.tickAsync(999);
		expect(rpcSend.callCount).to.equal(5);
		await clock.tickAsync(1);
		await coordinator.drain();
		expect(rpcSend.callCount).to.equal(6);
		expect(rpcSend.lastCall.args[0]).to.be.instanceOf(
			FullReplicationInfoV2Message,
		);
		expect(rpcSend.lastCall.args[0].sequence).to.equal(6n);
	});

	it("fences retry timers on peer, reopen, session and ownership teardown", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		rpcSend.rejects(new Error("ambiguous delivery"));

		expect(accept(peerA, peerSession, challenge(29))).to.be.true;
		await coordinator.drain();
		const cleared = coordinator._sendStates.get(peerA.hashcode())!;
		coordinator.clearPeer(peerA.hashcode(), peerSession);
		expect(cleared.retryTimer).to.be.undefined;
		await clock.tickAsync(100);
		expect(rpcSend.callCount).to.equal(1);

		rpcSend.resetHistory();
		rpcSend.rejects(new Error("ambiguous delivery"));
		const reopeningSession = {};
		openSessions.add(reopeningSession);
		expect(accept(peerA, reopeningSession, challenge(30))).to.be.true;
		await coordinator.drain();
		const reopening = coordinator._sendStates.get(peerA.hashcode())!;
		coordinator.resetForOpen();
		expect(reopening.retryTimer).to.be.undefined;
		await clock.tickAsync(100);
		expect(rpcSend.callCount).to.equal(1);

		rpcSend.resetHistory();
		rpcSend.rejects(new Error("ambiguous delivery"));
		const rotatedSession = {};
		openSessions.add(rotatedSession);
		expect(accept(peerA, rotatedSession, challenge(31))).to.be.true;
		await coordinator.drain();
		openSessions.delete(rotatedSession);
		await clock.tickAsync(5);
		expect(rpcSend.callCount).to.equal(1);
		expect(coordinator._sendStates.has(peerA.hashcode())).to.be.false;

		rpcSend.resetHistory();
		rpcSend.rejects(new Error("ambiguous delivery"));
		const ownershipSession = {};
		openSessions.add(ownershipSession);
		expect(accept(peerA, ownershipSession, challenge(32))).to.be.true;
		await coordinator.drain();
		const retained = coordinator._sendStates.get(peerA.hashcode())!;
		ownershipController.abort();
		expect(retained.retryTimer).to.be.undefined;
		await clock.tickAsync(5);
		expect(rpcSend.callCount).to.equal(1);
		expect(retained.retryTimer).to.be.undefined;
		expect(coordinator._sendStates.get(peerA.hashcode())).to.equal(retained);
	});

	it("retires an ambiguous MAX_U64 attempt without scheduling a retry", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(33))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		state.nextSequence = (1n << 64n) - 1n;
		rpcSend.resetHistory();
		rpcSend.rejects(new Error("ambiguous final delivery"));

		coordinator.enqueue({ added: { segments: [] } });
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;
		expect(rpcSend.firstCall.args[0].sequence).to.equal((1n << 64n) - 1n);
		expect(coordinator._sendStates.has(peerA.hashcode())).to.be.false;
		expect(coordinator._spentPeerSessions.has(peerSession)).to.be.true;
		await clock.tickAsync(100);
		expect(rpcSend.calledOnce).to.be.true;
	});

	it("backs off a failed destination without delaying another destination", async () => {
		const clock = sinon.useFakeTimers();
		coordinator.clearForClose();
		coordinator = createCoordinator({ sendRetryMs: 5, maxSendRetryMs: 20 });
		const sessionA = {};
		const sessionB = {};
		openSessions.add(sessionA);
		openSessions.add(sessionB);
		let failedA = false;
		rpcSend.callsFake(async (_message, options) => {
			if (!failedA && options.mode.to[0] === peerA.hashcode()) {
				failedA = true;
				throw new Error("peer A delivery failed");
			}
			return [];
		});

		expect(accept(peerA, sessionA, challenge(34))).to.be.true;
		expect(accept(peerB, sessionB, challenge(35))).to.be.true;
		await coordinator.drain();
		expect(coordinator._sendStates.get(peerA.hashcode())?.retryTimer).to.exist;
		expect(coordinator._sendStates.get(peerB.hashcode())?.established).to.be
			.true;
		coordinator.enqueue({ added: { segments: [] } });
		await coordinator.drain();
		expect(
			rpcSend.args.some(
				(args) =>
					args[1].mode.to[0] === peerB.hashcode() &&
					args[0] instanceof AddedReplicationInfoV2Message,
			),
		).to.be.true;

		await clock.tickAsync(5);
		await coordinator.drain();
		expect(coordinator._sendStates.get(peerA.hashcode())?.established).to.be
			.true;
	});

	it("never wraps or recreates a stream after u64 exhaustion", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const receiverChallenge = challenge(17);
		expect(accept(peerA, peerSession, receiverChallenge)).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		state.nextSequence = (1n << 64n) - 1n;
		rpcSend.resetHistory();

		coordinator.enqueue({ added: { segments: [] } });
		await coordinator.drain();
		expect(rpcSend.calledOnce).to.be.true;
		expect(rpcSend.firstCall.args[0].sequence).to.equal((1n << 64n) - 1n);
		expect(coordinator._sendStates.has(peerA.hashcode())).to.be.false;

		rpcSend.resetHistory();
		expect(accept(peerA, peerSession, receiverChallenge, 2n)).to.be.false;
		await coordinator.drain();
		expect(rpcSend.notCalled).to.be.true;
	});

	it("fences normal sends on ownership abort and retains a terminal reset", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		let first = true;
		rpcSend.callsFake(async (_message, options) => {
			if (!first) {
				return [];
			}
			first = false;
			await new Promise<void>((_resolve, reject) => {
				options.signal.addEventListener(
					"abort",
					() => reject(new Error("ownership aborted")),
					{ once: true },
				);
			});
			return [];
		});

		expect(accept(peerA, peerSession, challenge(16))).to.be.true;
		await waitForResolved(() => expect(rpcSend.calledOnce).to.be.true);
		ownershipController.abort();
		await coordinator.drain();
		const retained = coordinator._sendStates.get(peerA.hashcode());
		expect(retained).to.exist;
		expect(retained!.established).to.be.false;

		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.callCount).to.equal(2);
		const terminal = rpcSend.secondCall.args[0] as FullReplicationInfoV2Message;
		expect(terminal.sequence).to.equal(2n);
		expect(terminal.segments).to.deep.equal([]);
	});

	it("consumes a new sequence for every terminal attempt, including sync throws", async () => {
		const peerSessionA = {};
		const peerSessionB = {};
		openSessions.add(peerSessionA);
		openSessions.add(peerSessionB);
		expect(accept(peerA, peerSessionA, challenge(45))).to.be.true;
		expect(accept(peerB, peerSessionB, challenge(46))).to.be.true;
		await coordinator.drain();
		const stateA = coordinator._sendStates.get(peerA.hashcode())!;
		const stateB = coordinator._sendStates.get(peerB.hashcode())!;
		ownershipController.abort();
		rpcSend.resetHistory();
		rpcSend.onFirstCall().throws(new Error("synchronous terminal failure"));
		rpcSend.onSecondCall().resolves([]);

		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.callCount).to.equal(2);
		const failed = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		const continued = rpcSend.secondCall
			.args[0] as FullReplicationInfoV2Message;
		expect(failed.sequence).to.equal(2n);
		expect(continued.sequence).to.equal(2n);
		expect(continued.segments).to.deep.equal([]);
		expect(stateA.nextSequence).to.equal(3n);
		expect(stateB.nextSequence).to.equal(3n);

		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.callCount).to.equal(4);
		const retriedA = rpcSend.thirdCall.args[0] as FullReplicationInfoV2Message;
		const retriedB = rpcSend.getCall(3).args[0] as FullReplicationInfoV2Message;
		expect(retriedA.sequence).to.equal(3n);
		expect(retriedB.sequence).to.equal(3n);
		expect(retriedA.segments).to.deep.equal([]);
		expect(retriedB.segments).to.deep.equal([]);
		expect(stateA.nextSequence).to.equal(4n);
		expect(stateB.nextSequence).to.equal(4n);
	});

	it("honors the terminal bound when the transport ignores abort", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(47))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		ownershipController.abort();
		rpcSend.resetHistory();
		const transport = pDefer<unknown>();
		rpcSend.returns(transport.promise);
		const terminalController = new AbortController();

		const terminal = coordinator.sendTerminalReset(terminalController.signal);
		await waitForResolved(() => expect(rpcSend.calledOnce).to.be.true);
		let settled = false;
		void terminal.then(() => {
			settled = true;
		});
		await new Promise<void>((resolve) => setImmediate(resolve));
		expect(settled).to.be.false;

		terminalController.abort();
		await terminal;
		expect(settled).to.be.true;
		const reset = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		expect(reset.sequence).to.equal(2n);
		expect(reset.segments).to.deep.equal([]);
		expect(state.nextSequence).to.equal(3n);
		transport.resolve([]);
	});

	it("spends the last u64 terminal sequence and cannot retry or recreate it", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		const receiverChallenge = challenge(24);
		expect(accept(peerA, peerSession, receiverChallenge)).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		state.nextSequence = (1n << 64n) - 1n;
		rpcSend.resetHistory();
		ownershipController.abort();

		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.calledOnce).to.be.true;
		const terminal = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		expect(terminal.sequence).to.equal((1n << 64n) - 1n);
		expect(terminal.segments).to.deep.equal([]);
		expect(state.nextSequence).to.equal(1n << 64n);
		expect(coordinator._spentPeerSessions.has(peerSession)).to.be.true;
		expect(coordinator._sendStates.has(peerA.hashcode())).to.be.false;

		rpcSend.resetHistory();
		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.notCalled).to.be.true;
		ownershipController = new AbortController();
		expect(accept(peerA, peerSession, receiverChallenge, 2n)).to.be.false;
		await coordinator.drain();
		expect(rpcSend.notCalled).to.be.true;
	});

	it("uses the last safe u64 sequence after an ambiguous predecessor", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(25))).to.be.true;
		await coordinator.drain();
		const state = coordinator._sendStates.get(peerA.hashcode())!;
		state.nextSequence = (1n << 64n) - 2n;
		rpcSend.rejects(new Error("ambiguous predecessor"));
		coordinator.enqueue({ added: { segments: [] } });
		await coordinator.drain();
		expect(state.suspended).to.be.true;
		expect(state.nextSequence).to.equal((1n << 64n) - 1n);
		rpcSend.resetHistory();
		rpcSend.resolves([]);
		ownershipController.abort();

		await coordinator.sendTerminalReset(new AbortController().signal);
		expect(rpcSend.calledOnce).to.be.true;
		const terminal = rpcSend.firstCall.args[0] as FullReplicationInfoV2Message;
		expect(terminal.sequence).to.equal((1n << 64n) - 1n);
		expect(terminal.segments).to.deep.equal([]);
	});

	it("rotates the sender epoch and aborts old queues across reopen", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(14))).to.be.true;
		await coordinator.drain();
		const oldState = coordinator._sendStates.get(peerA.hashcode())!;
		const oldEpoch = oldState.senderEpoch.slice();

		coordinator.resetForOpen();
		expect(oldState.controller.signal.aborted).to.be.true;
		expect(coordinator._sendStates.size).to.equal(0);
		expect([...coordinator._senderEpoch]).to.not.deep.equal([...oldEpoch]);
	});

	it("serializes incremental messages after the initial full", async () => {
		const peerSession = {};
		openSessions.add(peerSession);
		expect(accept(peerA, peerSession, challenge(15))).to.be.true;
		await coordinator.drain();
		coordinator.enqueue({ added: { segments: [] } });
		await coordinator.drain();

		expect(rpcSend.callCount).to.equal(2);
		expect(rpcSend.secondCall.args[0]).to.be.instanceOf(
			AddedReplicationInfoV2Message,
		);
		expect(rpcSend.secondCall.args[0].sequence).to.equal(2n);
	});
});

describe("receive admission replication-info V2 sender integration", () => {
	let session: TestSession | undefined;

	afterEach(async () => {
		sinon.restore();
		await session?.stop();
		session = undefined;
	});

	it("requires current signed capabilities before honoring a request", async () => {
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const peerSession = log._peerSessions.rotate(remoteHash, "opening");
		log._peerSessions.unblockReplicationInfo(remoteHash);
		log._peerSessions.markOpen(remoteHash, peerSession);
		const receiverTransportSession = 77n;
		const localTransportSession = BigInt(log.node.services.pubsub.session);
		const request = new RequestReplicationInfoV2Message({
			receiverChallenge: challenge(20),
			intendedSender: log.node.identity.publicKey,
			senderSession: localTransportSession,
		});
		const send = sinon.stub(log.rpc, "send").resolves([] as any);
		const activity = sinon.spy(log._liveness, "markReplicatorActivity");
		const context = (transportSession: bigint, timestamp: bigint) =>
			({
				from: remote,
				message: { header: { session: transportSession, timestamp } },
			}) as any;

		log._peerSyncCapabilities.set(
			remoteHash,
			SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND,
		);
		log._peerSyncCapabilitySessions.set(remoteHash, receiverTransportSession);
		log._peerSyncCapabilityTimestamps.set(remoteHash, 0n);
		await log.onMessage(request, context(receiverTransportSession, 1n));
		expect(send.notCalled).to.be.true;
		expect(activity.notCalled).to.be.true;
		expect(log._v2Send._sendStates.size).to.equal(0);

		log._peerSyncCapabilities.set(
			remoteHash,
			SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
		);
		await log.onMessage(request, context(receiverTransportSession + 1n, 2n));
		expect(send.notCalled).to.be.true;
		expect(activity.notCalled).to.be.true;

		await log.onMessage(request, context(receiverTransportSession, 3n));
		await waitForResolved(
			() =>
				expect(
					send.calledWith(sinon.match.instanceOf(FullReplicationInfoV2Message)),
				).to.be.true,
		);
		expect(activity.calledOnceWith(remoteHash)).to.be.true;
		const state = log._v2Send._sendStates.get(remoteHash);
		expect(state.peerSession).to.equal(peerSession);
		expect(state.receiverTransportSession).to.equal(receiverTransportSession);

		await log._v2Send.drain();
		send.resetHistory();
		activity.resetHistory();
		await log.onMessage(request, context(receiverTransportSession, 3n));
		expect(send.notCalled).to.be.true;
		expect(activity.notCalled).to.be.true;
	});

	it("inherits only transport-matched pre-opening capabilities and fences departure", async () => {
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const remoteTransportSession = 78n;
		const capabilityTimestamp = 10n;
		const capability = new SyncCapabilitiesMessage({
			capabilities:
				SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
		});
		const requestSubscribers = sinon
			.stub(session.peers[0].services.pubsub, "requestSubscribers")
			.resolves();
		await log.onMessage(capability, {
			from: remote,
			message: {
				header: {
					session: remoteTransportSession,
					timestamp: capabilityTimestamp,
				},
			},
		} as any);
		expect(log._peerSessions.current(remoteHash)).to.equal(null);
		expect(log._peerSyncCapabilitySessions.get(remoteHash)).to.equal(
			remoteTransportSession,
		);
		await waitForResolved(
			() =>
				expect(requestSubscribers.calledOnceWith(log.topic, remote)).to.be.true,
		);

		sinon.stub(log.rpc, "send").resolves([] as any);
		const event = {
			detail: {
				from: remote,
				topics: [log.topic],
				session: remoteTransportSession,
			},
		} as any;
		await log._onSubscription(event);
		const firstSession = log._peerSessions.current(remoteHash);
		expect(log._peerSyncCapabilitySessions.get(remoteHash)).to.equal(
			remoteTransportSession,
		);
		expect(log._peerSyncCapabilityTimestamps.get(remoteHash)).to.equal(
			capabilityTimestamp,
		);
		expect(
			log._v2Receive._receiveStates.get(remoteHash)?.senderTransportSession,
		).to.equal(remoteTransportSession);

		const successorTransportSession = 79n;
		await log.onMessage(capability, {
			from: remote,
			message: {
				header: {
					session: successorTransportSession,
					timestamp: capabilityTimestamp + 1n,
				},
			},
		} as any);
		await log._onSubscription({
			detail: {
				from: remote,
				topics: [log.topic],
				session: successorTransportSession,
			},
		} as any);
		const replacement = log._peerSessions.current(remoteHash);
		expect(replacement).not.to.equal(firstSession);
		expect(log._peerSyncCapabilitySessions.get(remoteHash)).to.equal(
			successorTransportSession,
		);
		expect(log._peerSyncCapabilityTimestamps.get(remoteHash)).to.equal(
			capabilityTimestamp + 1n,
		);
		expect(
			log._v2Receive._receiveStates.get(remoteHash)?.senderTransportSession,
		).to.equal(successorTransportSession);

		await log._onSubscription({
			detail: {
				from: remote,
				topics: [log.topic],
				session: successorTransportSession + 1n,
			},
		} as any);
		expect(log._peerSyncCapabilitySessions.has(remoteHash)).to.be.false;
		expect(log._peerSyncCapabilityTimestamps.has(remoteHash)).to.be.false;
		expect(log._v2Receive._receiveStates.has(remoteHash)).to.be.false;

		const unboundTransportSession = successorTransportSession + 2n;
		await log.onMessage(capability, {
			from: remote,
			message: {
				header: {
					session: unboundTransportSession,
					timestamp: capabilityTimestamp + 2n,
				},
			},
		} as any);
		await log._onSubscription({
			detail: { from: remote, topics: [log.topic] },
		} as any);
		expect(log._peerSyncCapabilitySessions.has(remoteHash)).to.be.false;
		expect(log._peerSyncCapabilityTimestamps.has(remoteHash)).to.be.false;
		expect(log._v2Receive._receiveStates.has(remoteHash)).to.be.false;

		await log._onUnsubscription(event);
		expect(log._peerSyncCapabilitySessions.has(remoteHash)).to.be.false;
		expect(log._peerSyncCapabilityTimestamps.has(remoteHash)).to.be.false;
	});

	it("inherits pre-opening capability on the first snapshot-fallback opening", async () => {
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const remoteTransportSession = 91n;
		const capabilityTimestamp = 5n;
		const requestSubscribers = sinon
			.stub(session.peers[0].services.pubsub, "requestSubscribers")
			.resolves();
		await log.onMessage(
			new SyncCapabilitiesMessage({
				capabilities:
					SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
			}),
			{
				from: remote,
				message: {
					header: {
						session: remoteTransportSession,
						timestamp: capabilityTimestamp,
					},
				},
			} as any,
		);
		expect(log._peerSessions.current(remoteHash)).to.equal(null);
		expect(log._peerSyncCapabilitySessions.get(remoteHash)).to.equal(
			remoteTransportSession,
		);

		sinon.stub(log.rpc, "send").resolves([] as any);
		// A snapshot-fallback opening carries no signed transport session on the
		// subscription event. Its FIRST session (no predecessor) may inherit the
		// pre-opening capability; only successor openings must wipe it.
		await log._onSubscription({
			detail: { from: remote, topics: [log.topic] },
		} as any);
		const opened = log._peerSessions.current(remoteHash);
		expect(opened?.phase).to.equal("open");
		// The branch under test: fallback arm with hasPredecessor === false.
		expect(opened?.hasPredecessor).to.be.false;
		expect(log._peerSyncCapabilitySessions.get(remoteHash)).to.equal(
			remoteTransportSession,
		);
		expect(log._peerSyncCapabilityTimestamps.get(remoteHash)).to.equal(
			capabilityTimestamp,
		);
		// The inherited signed capability promotes straight into a receive state
		// bound to the pre-opening transport generation.
		expect(
			log._v2Receive._receiveStates.get(remoteHash)?.senderTransportSession,
		).to.equal(remoteTransportSession);
		requestSubscribers.restore();
	});

	it("coalesces subscriber snapshot requests for a session-less capability burst", async () => {
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const capability = new SyncCapabilitiesMessage({
			capabilities:
				SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
		});
		let releaseSnapshot!: () => void;
		const snapshot = new Promise<void>((resolve) => {
			releaseSnapshot = resolve;
		});
		const requestSubscribers = sinon
			.stub(session.peers[0].services.pubsub, "requestSubscribers")
			.returns(snapshot);
		const frame = (timestamp: bigint) =>
			log.onMessage(capability, {
				from: remote,
				message: { header: { session: 80n, timestamp } },
			} as any);

		try {
			// Every frame advances its sender-controlled timestamp, so each one
			// passes the observed gate — but the burst must coalesce into ONE
			// in-flight targeted snapshot request.
			for (let index = 0; index < 5; index++) {
				await frame(BigInt(10 + index));
			}
			await waitForResolved(() =>
				expect(requestSubscribers.callCount).to.equal(1),
			);
			expect(log._peerSessions.current(remoteHash)).to.equal(null);
			expect(requestSubscribers.firstCall.args).to.deep.equal([
				log.topic,
				remote,
			]);

			// Once the in-flight snapshot settles, a genuinely new session-less
			// capability may solicit a fresh snapshot again.
			releaseSnapshot();
			await waitForResolved(
				() =>
					expect(log._subscriberSnapshotRequestsByPeer.has(remoteHash)).to.be
						.false,
			);
			await frame(20n);
			await waitForResolved(() =>
				expect(requestSubscribers.callCount).to.equal(2),
			);
		} finally {
			releaseSnapshot();
			requestSubscribers.restore();
		}
	});

	it("does not open a replication session for an unsubscribed discovery candidate", async () => {
		session = await TestSession.connected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const remoteHash = session.peers[1].identity.publicKey.hashcode();

		expect((db.log as any)._peerSessions.current(remoteHash)).to.equal(null);
	});

	it("egresses only V2 mutations for a default open", async () => {
		// B12 default-mode pin: with no compatibility option, a mutation
		// announcement produces exactly ONE outbound frame — the directed V2
		// mutation — and no legacy primary of any class.
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const peerSession = log._peerSessions.rotate(remoteHash, "opening");
		log._peerSessions.unblockReplicationInfo(remoteHash);
		log._peerSessions.markOpen(remoteHash, peerSession);
		const receiverTransportSession = 88n;
		log._peerSyncCapabilities.set(
			remoteHash,
			SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
				SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
		);
		log._peerSyncCapabilitySessions.set(remoteHash, receiverTransportSession);
		log._peerSyncCapabilityTimestamps.set(remoteHash, 0n);
		const send = sinon.stub(log.rpc, "send").resolves([] as any);
		const request = new RequestReplicationInfoV2Message({
			receiverChallenge: challenge(21),
			intendedSender: log.node.identity.publicKey,
			senderSession: BigInt(log.node.services.pubsub.session),
		});
		await log.onMessage(request, {
			from: remote,
			message: {
				header: { session: receiverTransportSession, timestamp: 1n },
			},
		} as any);
		await log._v2Send.drain();
		send.resetHistory();

		await log._announcements.sendReplicationAnnouncement({
			added: { segments: [] },
		});
		await log._v2Send.drain();
		const outbound = send.args.map((args: any[]) => args[0]);
		const legacyMessages = outbound.filter(
			(message: unknown) => message instanceof AddedReplicationSegmentMessage,
		);
		const v2Messages = outbound.filter(
			(message: unknown) => message instanceof AddedReplicationInfoV2Message,
		) as AddedReplicationInfoV2Message[];
		expect(outbound).to.have.length(1);
		expect(legacyMessages).to.have.length(0);
		expect(v2Messages).to.have.length(1);
		expect(v2Messages[0].sequence).to.equal(2n);
	});

	it("uses a newer capability to authorize one bounded challenge rebind", async () => {
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const peerSession = log._peerSessions.rotate(remoteHash, "opening");
		log._peerSessions.unblockReplicationInfo(remoteHash);
		log._peerSessions.markOpen(remoteHash, peerSession);
		const receiverTransportSession = 99n;
		const context = (timestamp: bigint) =>
			({
				from: remote,
				message: {
					header: { session: receiverTransportSession, timestamp },
				},
			}) as any;

		await log.onMessage(
			new SyncCapabilitiesMessage({
				capabilities:
					SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
			}),
			context(10n),
		);
		const request = (value: number) =>
			new RequestReplicationInfoV2Message({
				receiverChallenge: challenge(value),
				intendedSender: log.node.identity.publicKey,
				senderSession: BigInt(log.node.services.pubsub.session),
			});
		const firstSend = pDefer<void>();
		let blockFirst = true;
		const send = sinon.stub(log.rpc, "send").callsFake(async () => {
			if (!blockFirst) {
				return [] as any;
			}
			blockFirst = false;
			await firstSend.promise;
			return [] as any;
		});

		await log.onMessage(request(30), context(11n));
		await waitForResolved(() => expect(send.calledOnce).to.be.true);
		await log.onMessage(
			new SyncCapabilitiesMessage({ capabilities: 0 }),
			context(12n),
		);
		expect(log._v2Send._sendStates.size).to.equal(1);
		expect(
			log._peerSyncCapabilities.get(remoteHash) &
				SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
		).to.equal(SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY);
		expect(log._peerSyncCapabilityTimestamps.get(remoteHash)).to.equal(12n);
		expect(log._v2Send._retiringWorkersByPeer.size).to.equal(0);
		firstSend.resolve();
		await log._v2Send.drain();

		await log.onMessage(request(30), context(11n));
		expect(send.calledOnce).to.be.true;
		await log.onMessage(request(31), context(12n));
		expect(send.calledOnce).to.be.true;
		await log.onMessage(request(31), context(13n));
		await waitForResolved(() => expect(send.callCount).to.equal(2));
		await log.onMessage(request(30), context(13n));
		expect(send.callCount).to.equal(2);
		await log._v2Send.drain();
		expect(log._v2Send._sendStates.get(remoteHash)?.established).to.be.true;
		expect([
			...log._v2Send._sendStates.get(remoteHash)!.receiverRequestChallenge,
		]).to.deep.equal([...challenge(31)]);
	});

	it("keeps opening-barrier capabilities monotonic within a signed session", async () => {
		session = await TestSession.disconnected(2);
		const db = await session.peers[0].open(new EventStore(), {
			args: { replicate: false, timeUntilRoleMaturity: 0 },
		});
		const log = db.log as any;
		const remote = session.peers[1].identity.publicKey;
		const remoteHash = remote.hashcode();
		const peerSession = log._peerSessions.rotate(remoteHash, "opening");
		const receiverTransportSession = 101n;
		const context = (timestamp: bigint) =>
			({
				from: remote,
				message: {
					header: { session: receiverTransportSession, timestamp },
				},
			}) as any;
		peerSession.beginOpeningBarrier();
		log._peerSessions.blockReplicationInfo(remoteHash);

		try {
			await log.onMessage(
				new SyncCapabilitiesMessage({
					capabilities:
						SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
						SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
				}),
				context(10n),
			);
			await log.onMessage(
				new SyncCapabilitiesMessage({
					capabilities: SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND,
				}),
				context(9n),
			);
			let staged = log._openingSyncCapabilitiesByPeer.get(remoteHash);
			expect(staged.capabilities).to.equal(
				SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
			);
			expect(staged.timestamp).to.equal(10n);

			await log.onMessage(
				new SyncCapabilitiesMessage({
					capabilities: SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND,
				}),
				context(11n),
			);
			staged = log._openingSyncCapabilitiesByPeer.get(remoteHash);
			expect(staged.capabilities).to.equal(
				SYNC_CAPABILITY_REPLICATION_INFO_V2_DECODE |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_SEND |
					SYNC_CAPABILITY_REPLICATION_INFO_V2_APPLY,
			);
			expect(staged.transportSession).to.equal(receiverTransportSession);
			expect(staged.timestamp).to.equal(11n);
			expect(log._peerSyncCapabilities.has(remoteHash)).to.be.false;
		} finally {
			log._openingSyncCapabilitiesByPeer.delete(remoteHash);
			log._peerSessions.unblockReplicationInfo(remoteHash);
			peerSession.finishOpeningBarrier();
		}
	});
});

describe("receive admission replication-info V2 mutation byte equivalence", () => {
	// B12 stage-2 identical-state pin: the neutral full/added/stopped mutation
	// union must map byte-for-byte onto the V2 frames that the legacy
	// All/Added/Stopped inputs produced before the retype. The hex fixtures
	// below were captured from the pre-refactor legacy-input path with this
	// exact deterministic harness (fixed keys, challenge, transport session and
	// sender epoch) immediately before the union landed.
	const FROZEN_PRE_REFACTOR_FRAMES = {
		snapshot:
			"000106dfb663ff222b5883c4625f41fa21d98a1d0122a9041a6fd9087d58c418a7526e0707070707070707070707070707070707070707070707070707070707070707010000000000000000000000",
		full: "000106dfb663ff222b5883c4625f41fa21d98a1d0122a9041a6fd9087d58c418a7526e070707070707070707070707070707070707070707070707070707070707070702000000000000000100000000200000000b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b15030000000000007b000000c801000000",
		added:
			"000107dfb663ff222b5883c4625f41fa21d98a1d0122a9041a6fd9087d58c418a7526e070707070707070707070707070707070707070707070707070707070707070703000000000000000100000000200000000c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0cb80b000000000000e8030000d007000001",
		stopped:
			"000108dfb663ff222b5883c4625f41fa21d98a1d0122a9041a6fd9087d58c418a7526e0707070707070707070707070707070707070707070707070707070707070707040000000000000001000000200000000d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d0d",
	};

	const toHex = (bytes: Uint8Array) => Buffer.from(bytes).toString("hex");

	const fixtureKey = (value: number) =>
		new Ed25519PublicKey({ publicKey: new Uint8Array(32).fill(value) });

	it("maps neutral mutations onto byte-identical V2 frames", async () => {
		const self = fixtureKey(1);
		const peer = fixtureKey(2);
		const senderTransportSession = 0x20000000000001n;
		const captured: Uint8Array[] = [];
		const openSessions = new Set<object>();
		const ownershipController = new AbortController();
		const coordinator = new ReplicationInfoV2SendCoordinator<"u32">({
			getRpc: () =>
				({
					send: async (message: unknown) => {
						captured.push(serialize(message as any));
						return [];
					},
				}) as any,
			getSelfKey: () => self,
			getSenderTransportSession: () => senderTransportSession,
			getMyReplicationSegments: async () => [],
			validatePersistedReplicationRangeSnapshot: () => {},
			isClosed: () => false,
			isPeerSessionCurrent: (_hash, peerSession) =>
				openSessions.has(peerSession),
			isPeerSessionOpen: (_hash, peerSession) => openSessions.has(peerSession),
			captureReplicationOwnershipLifecycle: () => ownershipController,
			isReplicationOwnershipLifecycleActive: (controller) =>
				controller === ownershipController && !controller.signal.aborted,
		});
		coordinator._senderEpoch = new Uint8Array(32).fill(7);
		const peerSession = {};
		openSessions.add(peerSession);
		const accepted = coordinator.acceptRequest(
			new RequestReplicationInfoV2Message({
				receiverChallenge: new Uint8Array(32).fill(9),
				intendedSender: self,
				senderSession: senderTransportSession,
			}),
			{
				from: peer,
				peerSession,
				receiverTransportSession: 2n,
				capabilityTimestamp: 1n,
				requestTimestamp: 1n,
			},
		);
		expect(accepted).to.be.true;
		await coordinator.drain();

		const rangeFull = new ReplicationRangeMessageU32({
			id: new Uint8Array(32).fill(11),
			offset: 123,
			factor: 456,
			timestamp: 789n,
			mode: ReplicationIntent.NonStrict,
		});
		const rangeAdded = new ReplicationRangeMessageU32({
			id: new Uint8Array(32).fill(12),
			offset: 1000,
			factor: 2000,
			timestamp: 3000n,
			mode: ReplicationIntent.Strict,
		});
		const stoppedId = new Uint8Array(32).fill(13);

		coordinator.enqueue({ full: { segments: [rangeFull] } });
		await coordinator.drain();
		coordinator.enqueue({ added: { segments: [rangeAdded] } });
		await coordinator.drain();
		coordinator.enqueue({ stopped: { segmentIds: [stoppedId] } });
		await coordinator.drain();

		const state = coordinator._sendStates.get(peer.hashcode())!;
		expect(state).to.exist;
		const receiverChallenge = state.receiverChallenge.slice();
		const senderEpoch = state.senderEpoch.slice();
		coordinator.clearForClose();

		expect(captured).to.have.length(4);

		// Frozen-fixture leg: bytes must equal the pre-refactor legacy-input
		// output exactly (variant tags, binding, epoch, sequence and payload).
		expect(toHex(captured[0])).to.equal(FROZEN_PRE_REFACTOR_FRAMES.snapshot);
		expect(toHex(captured[1])).to.equal(FROZEN_PRE_REFACTOR_FRAMES.full);
		expect(toHex(captured[2])).to.equal(FROZEN_PRE_REFACTOR_FRAMES.added);
		expect(toHex(captured[3])).to.equal(FROZEN_PRE_REFACTOR_FRAMES.stopped);

		// Legacy-oracle leg: the retired wire classes remain constructible
		// decode tombstones. Deriving the expected V2 frames from their payload
		// fields (the exact mapping the pre-refactor sender performed) must
		// reproduce the same bytes as the union path.
		const legacyFull = new AllReplicatingSegmentsMessage({
			segments: [rangeFull],
		});
		const legacyAdded = new AddedReplicationSegmentMessage({
			segments: [rangeAdded],
		});
		const legacyStopped = new StoppedReplicating({ segmentIds: [stoppedId] });
		expect(toHex(captured[1])).to.equal(
			toHex(
				serialize(
					new FullReplicationInfoV2Message({
						receiverChallenge,
						senderEpoch,
						sequence: 2n,
						segments: legacyFull.segments,
					}),
				),
			),
		);
		expect(toHex(captured[2])).to.equal(
			toHex(
				serialize(
					new AddedReplicationInfoV2Message({
						receiverChallenge,
						senderEpoch,
						sequence: 3n,
						segments: legacyAdded.segments,
					}),
				),
			),
		);
		expect(toHex(captured[3])).to.equal(
			toHex(
				serialize(
					new StoppedReplicationInfoV2Message({
						receiverChallenge,
						senderEpoch,
						sequence: 4n,
						segmentIds: legacyStopped.segmentIds,
					}),
				),
			),
		);
	});
});
