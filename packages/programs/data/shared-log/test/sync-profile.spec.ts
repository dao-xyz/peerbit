import { expect } from "chai";
import sinon from "sinon";
import {
	ExchangeHeadsMessage,
	RawExchangeHeadsMessage,
	SharedLog,
	type SyncProfileEvent,
	type SyncProfileFn,
} from "../src/index.js";

describe("advisory sync profiling", () => {
	const methods = SharedLog.prototype as any;
	afterEach(() => sinon.restore());

	const adaptiveHost = (profile?: SyncProfileFn) => {
		const controller = new AbortController();
		const debouncer = { call: sinon.spy() };
		const host = {
			_logProperties: { sync: { profile } },
			_isAdaptiveReplicating: true,
			_isReplicating: true,
			closed: false,
			_instanceLifecycle: {
				roleGeneration: 1,
				isActiveFor: () => true,
				isRebalanceDebouncerCurrent: () => true,
				isRoleCurrent: () => true,
			},
			_lastLocalAppendAt: 0,
			adaptiveRebalanceIdleMs: 10_000,
			shouldDelayAdaptiveRebalance: methods.shouldDelayAdaptiveRebalance,
			getMemoryUsage: sinon.stub().resolves(100),
			scheduleReplicationStatusRefreshForStorage: sinon.spy(),
			getDynamicRange: sinon.stub().resolves({
				widthNormalized: 0.2,
				start1: 0,
				hash: "private-peer",
				id: new Uint8Array(32),
				mode: 0,
				timestamp: 0,
			}),
			getParticipations: sinon.stub().callsFake(
				async () =>
					new Map([
						["private-peer", 0.2],
						["private-other", 0.2],
					]),
			),
			replicationController: {
				maxMemoryLimit: 200,
				step: sinon.stub().returns(0.3),
			},
			cpuUsage: { value: sinon.stub().returns(0.1) },
			indexableDomain: {
				constructorRange: class {
					constructor(properties: object) {
						Object.assign(this, properties);
					}
				},
				numbers: { denormalize: (value: number) => value },
			},
			startAnnounceReplicating: sinon.stub().resolves(),
		};
		return {
			host,
			run: () =>
				methods.rebalanceParticipation.call(host, controller, debouncer),
			debouncer,
		};
	};

	const placementHost = (profile?: SyncProfileFn) => ({
		_logProperties: { sync: { profile } },
		captureReplicationOwnershipLifecycle: () => new AbortController(),
		isRepairLifecycleActive: () => true,
		closed: false,
		node: { identity: { publicKey: { hashcode: () => "private-self" } } },
		log: { trim: sinon.stub().resolves() },
		getReplicators: async () => new Set(),
		getFullReplicas: async () => ({ peers: new Set(), allCoverAll: false }),
		_coordinates: {
			canUseBackboneOnlyCoordinatePersistence: () => false,
			persistHeads: async () => {},
		},
		_isAdaptiveReplicating: false,
	});

	for (const throws of [false, true]) {
		describe(throws ? "throwing sink" : "recording sink", () => {
			let events: SyncProfileEvent[];
			let profile: SyncProfileFn;
			beforeEach(() => {
				events = [];
				profile = (event) => {
					events.push(event);
					if (throws) throw new Error("diagnostic sink failure");
				};
			});
			afterEach(() => {
				for (const event of events) {
					expect(event.durationMs).to.be.at.least(0);
					expect(JSON.stringify(event)).not.to.contain("private-");
					expect(JSON.stringify(event).length).to.be.lessThan(2_048);
					expect(event.bytes).to.equal(undefined);
				}
			});

			it("summarizes adaptive inputs and update settlement without additional reads", async () => {
				const { host, run, debouncer } = adaptiveHost(profile);
				expect(await run()).to.equal(true);
				expect(host.getMemoryUsage.callCount).to.equal(1);
				expect(host.getDynamicRange.callCount).to.equal(1);
				expect(host.getParticipations.callCount).to.equal(1);
				expect(host.cpuUsage.value.callCount).to.equal(1);
				expect(host.replicationController.step.callCount).to.equal(1);
				expect(host.startAnnounceReplicating.callCount).to.equal(1);
				expect(debouncer.call.callCount).to.equal(1);
				expect(events).to.have.length(1);
				expect(events[0].name).to.equal("sharedLog.adaptive.rebalance");
				expect(events[0].details).to.include({
					outcome: "apply-settled",
					idleRemainingMs: 0,
					storageUsedBytes: 100,
					storageObjectiveBytes: 200,
					currentFactor: 0.2,
					proposedFactor: 0.3,
					totalFactor: 0.4,
					controllerPeerCount: 2,
					cpuUsage: 0.1,
				});
				for (const name of ["preStepMs", "stepMs", "applyMs"])
					expect(events[0].details?.[name]).to.be.at.least(0);
			});

			it("reports the idle gate without entering the controller", async () => {
				sinon.stub(Date, "now").returns(10_000);
				const { host, run, debouncer } = adaptiveHost(profile);
				host._lastLocalAppendAt = 5_000;
				expect(await run()).to.equal(false);
				expect(host.getMemoryUsage.callCount).to.equal(0);
				expect(host.replicationController.step.callCount).to.equal(0);
				expect(host.startAnnounceReplicating.callCount).to.equal(0);
				expect(debouncer.call.callCount).to.equal(1);
				expect(events[0].details).to.deep.equal({
					outcome: "idle-deferred",
					idleRemainingMs: 5_000,
				});
			});

			it("reports unchanged and stale adaptive ticks", async () => {
				const { host, run } = adaptiveHost(profile);
				host.replicationController.step.returns(0.2);
				expect(await run()).to.equal(false);
				expect(events[0].details?.outcome).to.equal("unchanged");
				host._instanceLifecycle.isActiveFor = () => false;
				expect(await run()).to.equal(false);
				expect(events[1].details?.outcome).to.equal("stale");
				expect(host.getMemoryUsage.callCount).to.equal(1);
				expect(host.startAnnounceReplicating.callCount).to.equal(0);
			});

			it("preserves adaptive failures", async () => {
				const { host, run } = adaptiveHost(profile);
				const error = new Error("controller input failure");
				host.getMemoryUsage.rejects(error);
				let caught: unknown;
				try {
					await run();
				} catch (value) {
					caught = value;
				}
				expect(caught).to.equal(error);
				expect(events[0].details?.outcome).to.equal("error");
			});

			it("summarizes an empty range-change pass without scanning", async () => {
				const host = placementHost(profile);
				expect(await methods.onReplicationChange.call(host, [])).to.equal(
					false,
				);
				expect(host.log.trim.callCount).to.equal(1);
				expect(events).to.have.length(1);
				expect(events[0]).to.include({
					name: "sharedLog.placement.pass",
					entries: 0,
					count: 0,
				});
				expect(events[0].details).to.include({
					phase: "range-change",
					outcome: "completed",
					changes: 0,
					pruneScan: false,
				});
			});

			it("counts distinct existing raw heads without another lookup", async () => {
				const host = {
					node: { identity: { publicKey: {} } },
					log: { hasMany: sinon.stub().resolves(new Set(["private-known"])) },
				};
				const result = await methods.materializeRawReceiveMessage.call(
					host,
					{ heads: [{ hash: "private-known" }, { hash: "private-known" }] },
					{
						from: { equals: () => true },
						stashBackedRawMessage: {},
						syncProfile: profile,
					},
				);
				expect(result).to.equal(undefined);
				expect(host.log.hasMany.callCount).to.equal(1);
				expect(events).to.have.length(1);
				expect(events[0]).to.include({
					name: "sharedLog.rawReceive.existingHeads",
					entries: 2,
					count: 1,
				});
			});

			for (const rawContinuation of [false, true]) {
				it(`counts plain existing heads${rawContinuation ? " without repeating a raw lookup" : " and releases its receive lease"}`, async () => {
					const release = sinon.spy();
					const from = { equals: () => true, hashcode: () => "private-self" };
					const plain = new ExchangeHeadsMessage({
						heads: rawContinuation ? [] : ([{}, {}] as any),
						preparedHashes: rawContinuation
							? []
							: ["private-known", "private-known"],
					});
					const host = {
						_logProperties: {
							sync: {
								profile: (event: SyncProfileEvent) => {
									if (event.name === "sharedLog.receive.existingHeads")
										profile(event);
								},
							},
						},
						throwIfNativeDurableCommitFailed: sinon.spy(),
						_peerSessions: { current: () => null, receiveEpoch: () => 0 },
						acquirePeerReceiveLease: () => release,
						captureReplicationOwnershipLifecycle: () => new AbortController(),
						node: { identity: { publicKey: from } },
						log: { hasMany: sinon.stub().resolves(new Set(["private-known"])) },
						materializeRawReceiveMessage: sinon
							.stub()
							.resolves({ message: plain }),
					};
					await methods.onMessage.call(
						host,
						rawContinuation
							? new RawExchangeHeadsMessage({ heads: [] })
							: plain,
						{ from },
					);
					expect(host.log.hasMany.callCount).to.equal(rawContinuation ? 0 : 1);
					expect(release.callCount).to.equal(1);
					expect(events).to.have.length(1);
					expect(events[0]).to.include({
						name: "sharedLog.receive.existingHeads",
						entries: rawContinuation ? 0 : 2,
						count: rawContinuation ? undefined : 1,
					});
					expect(events[0].details?.rawMaterializedKnownMissing).to.equal(
						rawContinuation,
					);
				});
			}
		});
	}

	for (const sinkMode of ["disabled", "recording", "throwing"]) {
		const recordingSink = (
			events: SyncProfileEvent[],
		): SyncProfileFn | undefined =>
			sinkMode === "disabled"
				? undefined
				: (event) => {
						events.push(event);
						if (sinkMode === "throwing")
							throw new Error("diagnostic sink failure");
					};

		it(`reports a declined adaptive update as settled without another authorization check (${sinkMode})`, async () => {
			const events: SyncProfileEvent[] = [];
			const { host, run, debouncer } = adaptiveHost(recordingSink(events));
			const authorize = sinon.stub().resolves(false);
			authorize.onFirstCall().resolves(true);
			const enterMutationLane = sinon.spy();
			Object.assign(host, {
				_isTrustedReplicator: authorize,
				node: { identity: { publicKey: {} } },
				startAnnounceReplicating: methods.startAnnounceReplicating,
				addReplicationRange: methods.addReplicationRange,
				throwIfReplicationOwnershipLifecycleInactive: () => {},
				ensureCurrentHeadCoordinatesIndexed: sinon.stub().resolves(),
				validateReplicationRangeAnnouncement: () => {},
				withReceiveOwnershipMutationQueue: enterMutationLane,
			});
			expect(await run()).to.equal(true);
			expect(authorize.callCount).to.equal(2);
			expect(enterMutationLane.callCount).to.equal(0);
			expect(debouncer.call.callCount).to.equal(1);
			expect(events).to.have.length(sinkMode === "disabled" ? 0 : 1);
			if (events.length) {
				expect(events[0].details).to.include({
					outcome: "apply-settled",
					proposedFactor: 0.3,
				});
				expect(events[0].details).not.to.have.property("appliedFactor");
				expect(events[0].details?.applyMs).to.be.at.least(0);
			}
		});
	}

	it("separates elapsed adaptive phases without another controller invocation", async () => {
		let time = 100;
		sinon.stub(globalThis.performance, "now").callsFake(() => time);
		const events: SyncProfileEvent[] = [];
		const { host, run } = adaptiveHost((event) => events.push(event));
		host.getMemoryUsage.callsFake(async () => {
			time += 10;
			return 100;
		});
		host.replicationController.step.callsFake(() => {
			time += 2;
			return 0.3;
		});
		host.startAnnounceReplicating.callsFake(async () => {
			time += 20;
		});
		expect(await run()).to.equal(true);
		expect(events[0].durationMs).to.equal(32);
		expect(events[0].details).to.include({
			preStepMs: 10,
			stepMs: 2,
			applyMs: 20,
		});
		expect(host.replicationController.step.callCount).to.equal(1);
	});

	it("does not make an observer enter the adaptive controller", async () => {
		const profile = sinon.spy();
		const { host, run } = adaptiveHost(profile);
		host._isAdaptiveReplicating = false;
		host._isReplicating = false;
		expect(await run()).to.equal(false);
		expect(host.getMemoryUsage.callCount).to.equal(0);
		expect(host.replicationController.step.callCount).to.equal(0);
		expect(profile.callCount).to.equal(0);
	});

	it("does not read the diagnostic clock or add work when disabled", async () => {
		const now = sinon.spy(globalThis.performance, "now");
		const { host, run } = adaptiveHost();
		expect(await run()).to.equal(true);
		expect(host.getMemoryUsage.callCount).to.equal(1);
		expect(host.getDynamicRange.callCount).to.equal(1);
		expect(host.getParticipations.callCount).to.equal(1);
		expect(host.cpuUsage.value.callCount).to.equal(1);
		await methods.onReplicationChange.call(placementHost(), []);
		expect(now.callCount).to.equal(0);
	});
});
