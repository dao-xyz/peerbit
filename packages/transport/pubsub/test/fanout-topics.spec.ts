import { getPublicKeyFromPeerId, randomBytes } from "@peerbit/crypto";
import { TestSession } from "@peerbit/libp2p-test-utils";
import {
	PubSubData,
	type DataEvent as PubSubDataEvent,
	PubSubMessage,
	Subscribe,
} from "@peerbit/pubsub-interface";
import { SilentDelivery } from "@peerbit/stream-interface";
import { delay, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import {
	FanoutTree,
	TopicControlPlane,
	TopicRootControlPlane,
} from "../src/index.js";

describe("pubsub (fanout topics)", function () {
	const createSessionServices = (
		topicRootControlPlane: TopicRootControlPlane,
		getOrCreateFanout: (c: any) => FanoutTree,
		options?: {
			pubsub?: Partial<ConstructorParameters<typeof TopicControlPlane>[1]>;
		},
	) => {
		const { fanoutJoin, ...pubsubOptions } = options?.pubsub ?? {};
		return {
			services: {
				fanout: (c: any) => getOrCreateFanout(c),
				pubsub: (c: any) =>
					new TopicControlPlane(c, {
						canRelayMessage: true,
						connectionManager: false,
						topicRootControlPlane,
						fanout: getOrCreateFanout(c),
						shardCount: 16,
						// Make join tests fast/deterministic.
						fanoutJoin: {
							timeoutMs: 10_000,
							retryMs: 50,
							bootstrapEnsureIntervalMs: 200,
							trackerQueryIntervalMs: 200,
							joinReqTimeoutMs: 1_000,
							trackerQueryTimeoutMs: 1_000,
							...(fanoutJoin ?? {}),
						},
						...pubsubOptions,
					}),
			},
		};
	};

	const createSession = async (
		peerCount: number,
		options?: {
			pubsub?: Partial<ConstructorParameters<typeof TopicControlPlane>[1]>;
		},
	) => {
		const DEFAULT_SHARD_COUNT = 16;
		const topicRootControlPlane = new TopicRootControlPlane();
		const fanoutByHash = new Map<string, FanoutTree>();
		const getOrCreateFanout = (c: any) => {
			const hash = getPublicKeyFromPeerId(c.peerId).hashcode();
			let fanout = fanoutByHash.get(hash);
			if (!fanout) {
				fanout = new FanoutTree(c, {
					connectionManager: false,
					topicRootControlPlane,
				});
				fanoutByHash.set(hash, fanout);
			}
			return fanout;
		};

		const session: TestSession<{
			pubsub: TopicControlPlane;
			fanout: FanoutTree;
		}> = await TestSession.connected(
			peerCount,
			createSessionServices(topicRootControlPlane, getOrCreateFanout, options),
		);

		const configureBootstraps = (trackerIndices: number[]) => {
			const addrs: any[] = [];
			for (const i of trackerIndices) {
				for (const a of session.peers[i]!.getMultiaddrs()) addrs.push(a);
			}
			for (const peer of session.peers) {
				const self = new Set(peer.getMultiaddrs().map((a) => a.toString()));
				const filtered = addrs.filter((a) => !self.has(a.toString()));
				peer.services.fanout.setBootstraps(filtered);
			}
		};

		const configureShards = async (routerIndices: number[]) => {
			const candidates = routerIndices.map(
				(i) => session.peers[i]!.services.pubsub.publicKeyHash,
			);
			topicRootControlPlane.setTopicRootCandidates(candidates);
			await Promise.all(
				routerIndices.map((i) =>
					session.peers[i]!.services.pubsub.hostShardRootsNow(),
				),
			);
		};

		return {
			session,
			topicRootControlPlane,
			configureBootstraps,
			configureShards,
			shardCount: DEFAULT_SHARD_COUNT,
			shardTopicPrefix: "/peerbit/pubsub-shard/1/",
		};
	};

	const createDisconnectedSession = async (
		peerCount: number,
		options?: {
			pubsub?: Partial<ConstructorParameters<typeof TopicControlPlane>[1]>;
		},
	) => {
		const DEFAULT_SHARD_COUNT = 16;
		const topicRootControlPlane = new TopicRootControlPlane();
		const fanoutByHash = new Map<string, FanoutTree>();
		const getOrCreateFanout = (c: any) => {
			const hash = getPublicKeyFromPeerId(c.peerId).hashcode();
			let fanout = fanoutByHash.get(hash);
			if (!fanout) {
				fanout = new FanoutTree(c, {
					connectionManager: false,
					topicRootControlPlane,
				});
				fanoutByHash.set(hash, fanout);
			}
			return fanout;
		};

		return TestSession.disconnected<{
			pubsub: TopicControlPlane;
			fanout: FanoutTree;
		}>(
			peerCount,
			createSessionServices(topicRootControlPlane, getOrCreateFanout, options),
		);
	};

	const topicHash32 = (topic: string) => {
		let hash = 0x811c9dc5; // FNV-1a
		for (let index = 0; index < topic.length; index++) {
			hash ^= topic.charCodeAt(index);
			hash = (hash * 0x01000193) >>> 0;
		}
		return hash >>> 0;
	};

	const stableUnitInterval = (input: string) => {
		let hash = 0x811c9dc5; // FNV-1a
		for (let i = 0; i < input.length; i++) {
			hash ^= input.charCodeAt(i);
			hash = (hash * 0x01000193) >>> 0;
		}
		return hash / 0x100000000;
	};

	const isFanoutDataMessage = (message: { id?: unknown }) => {
		const id = message.id;
		return (
			id instanceof Uint8Array &&
			id[0] === 0x46 &&
			id[1] === 0x4f &&
			id[2] === 0x55 &&
			id[3] === 0x54
		);
	};

	const pickSampledFanoutTopic = (
		fanout: FanoutTree,
		rootHash: string,
		selfHash: string,
		prefix: string,
		maxSeqSeen: number,
	) => {
		for (let i = 0; i < 10_000; i++) {
			const topic = `${prefix}-${i}`;
			const id = fanout.getChannelId(topic, rootHash);
			const score = stableUnitInterval(
				`${id.suffixKey}:${selfHash}:${rootHash}:multi-channel-leaf-root-signal:${maxSeqSeen}`,
			);
			if (score < 0.015625) {
				return topic;
			}
		}
		throw new Error("unable to find sampled fanout topic");
	};

	const parentUpgradeMetricsSnapshot = (metrics: any) => ({
		reparentUpgrade: metrics.reparentUpgrade,
		skipData: metrics.reparentUpgradeSkipData,
		skipRepair: metrics.reparentUpgradeSkipRepair,
		skipQuiet: metrics.reparentUpgradeSkipQuiet,
		skipCooldown: metrics.reparentUpgradeSkipCooldown,
		skipBudget: metrics.reparentUpgradeSkipBudget,
		skipSlots: metrics.reparentUpgradeSkipCandidateSlots,
		skipLevel: metrics.reparentUpgradeSkipCandidateLevel,
		skipPressure: metrics.reparentUpgradeSkipCandidatePressure,
		skipRootPressure: metrics.reparentUpgradeSkipRootPressure,
		probeNoReply: metrics.reparentUpgradeSkipProbeNoReply,
		probeNotRooted: metrics.reparentUpgradeSkipProbeNotRooted,
		probeOverloaded: metrics.reparentUpgradeSkipProbeOverloaded,
		probeCooldown: metrics.reparentUpgradeSkipProbeCooldown,
		parentProbeReqSent: metrics.parentProbeReqSent,
		parentProbeReplyReceived: metrics.parentProbeReplyReceived,
		shadowStart: metrics.parentShadowStart,
		shadowObserve: metrics.parentShadowObserve,
		shadowPromote: metrics.parentShadowPromote,
		shadowReset: metrics.parentShadowReset,
		shadowRejectCapacity: metrics.parentShadowRejectCapacity,
		shadowRejectNoReply: metrics.parentShadowRejectNoReply,
	});

	const parentShadowSnapshot = (shadow: any) =>
		shadow == null
			? undefined
			: {
					hash: shadow.hash,
					liveDataMessages: shadow.liveDataMessages,
					liveFirstDataMessages: shadow.liveFirstDataMessages,
					liveParentFirstDataMessages: shadow.liveParentFirstDataMessages,
					liveCandidateLeadSamples: shadow.liveCandidateLeadSamples,
					liveCandidateLeadMsTotal: shadow.liveCandidateLeadMsTotal,
					liveMaxSeqSeen: shadow.liveMaxSeqSeen,
					liveLastDataAt: shadow.liveLastDataAt,
				};

	const parentUpgradeDiagnosticMessage = (
		values: Record<string, unknown> & { metrics?: any; shadow?: any },
	) => {
		const { metrics, shadow, ...rest } = values;
		return JSON.stringify({
			...rest,
			metrics:
				metrics == null ? undefined : parentUpgradeMetricsSnapshot(metrics),
			shadow: parentShadowSnapshot(shadow),
		});
	};

	it("reports the same normalized upload limits that fanout channels enforce", async () => {
		const { session, configureBootstraps, configureShards } =
			await createSession(2, {
				pubsub: {
					fanoutRootChannel: { uploadLimitBps: 1_000_000.75 },
					fanoutNodeChannel: { uploadLimitBps: -1 },
				},
			});

		try {
			const root = session.peers[0]!.services.pubsub;
			const node = session.peers[1]!.services.pubsub;
			const expectedSnapshot = {
				fanout: {
					root: { uploadLimitBps: 1_000_000 },
					node: { uploadLimitBps: 0 },
				},
			};
			expect(root.getRuntimeSnapshot()).to.deep.equal(expectedSnapshot);
			expect(node.getRuntimeSnapshot()).to.deep.equal(expectedSnapshot);

			await configureShards([0]);
			configureBootstraps([0]);
			const topic = "normalized-runtime-upload-limits";
			await Promise.all([root.subscribe(topic), node.subscribe(topic)]);
			const shardTopic = (root as any).getShardTopicForUserTopic(topic);
			const rootHash = root.publicKeyHash;
			await waitForResolved(() => {
				expect(
					root.fanout.getChannelStats(shardTopic, rootHash)?.uploadLimitBps,
				).to.equal(expectedSnapshot.fanout.root.uploadLimitBps);
				expect(
					node.fanout.getChannelStats(shardTopic, rootHash)?.uploadLimitBps,
				).to.equal(expectedSnapshot.fanout.node.uploadLimitBps);
			});
		} finally {
			await session.stop();
		}
	});

	it("delivers data over sharded fanout with direct subscription discovery", async () => {
		const { session, configureBootstraps, configureShards } =
			await createSession(4);

		try {
			const TOPIC = "fanout-backed-topic";
			await configureShards([0]);

			// Configure trackers/bootstraps for fanout join without self-dialing.
			configureBootstraps([1, 2]);

			// Direct membership discovery is allowed, but application data must still
			// travel over the shard overlay instead of the direct pubsub protocol, to
			// everyone who has been heard there.
			const subscribesByPeer = new Array<number>(session.peers.length).fill(0);
			const directDataByPeer = new Array<number>(session.peers.length).fill(0);
			for (const [i, peer] of session.peers.entries()) {
				const pubsub = peer.services.pubsub;
				const onDataMessage = pubsub.onDataMessage.bind(pubsub);
				pubsub.onDataMessage = async (f, s, message, seenBefore) => {
					try {
						if (message.data) {
							const decoded = PubSubMessage.from(message.data);
							if (
								decoded instanceof Subscribe &&
								decoded.topics.includes(TOPIC)
							) {
								subscribesByPeer[i] += 1;
							} else if (
								decoded instanceof PubSubData &&
								decoded.topics.includes(TOPIC)
							) {
								directDataByPeer[i] += 1;
							}
						}
					} catch {
						// ignore non-pubsub frames
					}
					return onDataMessage(f, s, message, seenBefore);
				};
			}

			// Subscribe a subset.
			for (const peer of session.peers.slice(0, 3)) {
				await peer.services.pubsub.subscribe(TOPIC);
			}

			const receivedByPeer: Uint8Array[][] = session.peers.map(
				(): Uint8Array[] => [],
			);
			for (const [i, peer] of session.peers.entries()) {
				peer.services.pubsub.addEventListener("data", (ev: any) => {
					const detail = ev.detail as PubSubDataEvent;
					if (!detail?.data?.topics?.includes?.(TOPIC)) return;
					receivedByPeer[i]!.push(detail.data.data);
				});
			}

			const publisher = session.peers[2].services.pubsub;
			const { topics, subscribersOnOverlay } = publisher as any;
			await waitForResolved(() => {
				for (const { services } of session.peers.slice(0, 2)) {
					const subscriber = topics
						.get(TOPIC)
						.get(services.pubsub.publicKeyHash);
					expect(subscribersOnOverlay.has(subscriber)).to.equal(true);
				}
			});
			const payload = new Uint8Array([1, 2, 3, 4]);
			await publisher.publish(payload, { topics: [TOPIC] });

			await waitForResolved(() => {
				expect(subscribesByPeer.some((count) => count > 0)).to.equal(true);
				for (const [i, received] of receivedByPeer.entries()) {
					// Match DirectStream behaviour: don't dispatch self-signed messages.
					if (i === 2) {
						expect(received.length).to.equal(0);
						continue;
					}
					// Peer 3 is not subscribed, should not receive.
					if (i === 3) {
						expect(received.length).to.equal(0);
						continue;
					}
					expect(received.length).to.equal(1);
					expect([...received[0]!]).to.deep.equal([...payload]);
				}
			});

			// Membership control traffic does not turn topic data into direct gossip.
			for (const count of directDataByPeer) {
				expect(count).to.equal(0);
			}
		} finally {
			await session.stop();
		}
	});

	it("exposes unified route hints from directstream and fanout", async () => {
		const { session, configureBootstraps, configureShards } =
			await createSession(2);

		try {
			const TOPIC = "fanout-route-hints-topic";
			await configureShards([0]);
			configureBootstraps([0]);

			await session.peers[0]!.services.pubsub.subscribe(TOPIC);
			await session.peers[1]!.services.pubsub.subscribe(TOPIC);

			const targetHash = session.peers[1]!.services.pubsub.publicKeyHash;
			await waitForResolved(() => {
				const hints = session.peers[0]!.services.pubsub.getUnifiedRouteHints!(
					TOPIC,
					targetHash,
				);
				expect(hints[0]?.kind).to.equal("directstream-ack");
				expect(hints.some((h) => h.kind === "directstream-ack")).to.equal(true);
				expect(hints.some((h) => h.kind === "fanout-token")).to.equal(true);
			});
		} finally {
			await session.stop();
		}
	});

	it("preserves publish id/priority/signatures for fanout-backed topics", async () => {
		const { session, configureBootstraps, configureShards } =
			await createSession(3);

		try {
			const TOPIC = "fanout-signed-topic";
			await configureShards([0]);
			configureBootstraps([1, 2]);

			for (const peer of session.peers) {
				await peer.services.pubsub.subscribe(TOPIC);
			}

			const received: PubSubDataEvent[] = [];
			const receiver = session.peers[1]!.services.pubsub;
			receiver.addEventListener("data", (ev: any) => {
				const detail = ev.detail as PubSubDataEvent;
				if (!detail?.data?.topics?.includes?.(TOPIC)) return;
				received.push(detail);
			});

			const publisher = session.peers[2]!.services.pubsub;
			const payload = new Uint8Array([9, 8, 7, 6]);
			const wantedId = randomBytes(32);
			const priority = 123;
			const returnedId = await publisher.publish(payload, {
				topics: [TOPIC],
				id: wantedId,
				priority,
			});
			expect(returnedId).to.exist;
			expect([...returnedId!]).to.deep.equal([...wantedId]);

			await waitForResolved(() => expect(received).to.have.length(1));

			const ev = received[0]!;
			expect([...ev.message.id]).to.deep.equal([...wantedId]);
			expect(ev.message.header.priority).to.equal(priority);
			expect(await ev.message.verify(true)).to.equal(true);
			expect(
				ev.message.header.signatures?.publicKeys[0]?.equals(
					publisher.publicKey,
				),
			).to.equal(true);
		} finally {
			await session.stop();
		}
	});

	it("can publish on fanout topics without subscribing (ephemeral join auto-closes)", async () => {
		const fanoutPublishIdleCloseMs = 2_000;
		const {
			session,
			configureBootstraps,
			configureShards,
			shardCount,
			shardTopicPrefix,
		} = await createSession(4, {
			pubsub: {
				fanoutPublishIdleCloseMs,
			} as any,
		});

		try {
			const TOPIC = "fanout-ephemeral-publish-topic";
			await configureShards([0]);
			configureBootstraps([1, 2]);

			// Subscribe a subset (publisher stays unsubscribed).
			await session.peers[0]!.services.pubsub.subscribe(TOPIC);
			await session.peers[1]!.services.pubsub.subscribe(TOPIC);
			await session.peers[2]!.services.pubsub.subscribe(TOPIC);

			const received: Uint8Array[] = [];
			const receiver = session.peers[1]!.services.pubsub;
			receiver.addEventListener("data", (ev: any) => {
				const detail = ev.detail as PubSubDataEvent;
				if (!detail?.data?.topics?.includes?.(TOPIC)) return;
				received.push(detail.data.data);
			});

			const publisher = session.peers[3]!.services.pubsub;
			const payload = new Uint8Array([1, 2, 3]);
			await publisher.publish(payload, { topics: [TOPIC] });

			await waitForResolved(() => expect(received).to.have.length(1));
			expect([...received[0]!]).to.deep.equal([...payload]);

			const shardIndex = topicHash32(TOPIC) % shardCount;
			const shardTopic = `${shardTopicPrefix}${shardIndex}`;

			// Publisher is not subscribed, but should have an ephemeral shard channel right after publish.
			await waitForResolved(() => {
				expect(
					Boolean((publisher as any).fanoutChannels?.get(shardTopic)),
				).to.equal(true);
			});

			// After idle timeout, the ephemeral join should be closed.
			await waitForResolved(() => {
				expect(
					Boolean((publisher as any).fanoutChannels?.get(shardTopic)),
				).to.equal(false);
			});
		} finally {
			await session.stop();
		}
	});

	it("de-dups delivery when publishing to multiple topics across shards", async () => {
		const { session, configureBootstraps, configureShards, shardCount } =
			await createSession(4);

		try {
			await configureShards([0]);
			configureBootstraps([2, 3]);

			// Pick two topics that map to different shard indices.
			let TOPIC_A = "fanout-topic-a";
			let TOPIC_B = "fanout-topic-b";
			let a = topicHash32(TOPIC_A) % shardCount;
			let b = topicHash32(TOPIC_B) % shardCount;
			let k = 0;
			while (a === b && k < 1000) {
				k += 1;
				TOPIC_A = `fanout-topic-a-${k}`;
				TOPIC_B = `fanout-topic-b-${k}`;
				a = topicHash32(TOPIC_A) % shardCount;
				b = topicHash32(TOPIC_B) % shardCount;
			}
			expect(a === b).to.equal(false);

			for (const peer of session.peers) {
				await peer.services.pubsub.subscribe(TOPIC_A);
				await peer.services.pubsub.subscribe(TOPIC_B);
			}

			const received: PubSubDataEvent[] = [];
			const receiver = session.peers[2]!.services.pubsub;
			receiver.addEventListener("data", (ev: any) => {
				const detail = ev.detail as PubSubDataEvent;
				const topics = detail?.data?.topics || [];
				if (!topics.includes(TOPIC_A) && !topics.includes(TOPIC_B)) return;
				received.push(detail);
			});

			const publisher = session.peers[3]!.services.pubsub;
			const payload = new Uint8Array([4, 5, 6]);
			await publisher.publish(payload, { topics: [TOPIC_A, TOPIC_B] });

			await waitForResolved(() => expect(received).to.have.length(1));
			expect([...received[0]!.data.data]).to.deep.equal([...payload]);
			expect(received[0]!.data.topics.sort()).to.deep.equal(
				[TOPIC_A, TOPIC_B].sort(),
			);
		} finally {
			await session.stop();
		}
	});

	it("listens from the moment it subscribes until everyone who did has left", async () => {
		const { session } = await createSession(1, {
			pubsub: {
				subscriptionDebounceDelay: 500,
			},
		});

		try {
			const topic = "pending-subscribe-topic";
			const pubsub = session.peers[0]!.services.pubsub as any;

			const subscribed = [pubsub.subscribe(topic), pubsub.subscribe(topic)];
			const listens = () => {
				expect(pubsub.topics.has(topic)).to.equal(true);
				expect(pubsub.getSubscribers(topic)).to.deep.equal([pubsub.publicKey]);
				expect(pubsub.getSubscriptionOverlap([topic])).to.deep.equal([topic]);
			};
			listens();
			expect(await pubsub.unsubscribe(topic)).to.equal(true);
			listens();
			expect(await pubsub.unsubscribe(topic)).to.equal(true);
			expect(pubsub.topics.has(topic)).to.equal(false);
			expect(pubsub.getSubscribers(topic)).to.equal(undefined);
			expect(await pubsub.unsubscribe(topic)).to.equal(false);

			await Promise.all(subscribed);
		} finally {
			await session.stop();
		}
	});

	it("accepts strict direct delivery while subscribe is pending", async () => {
		const { session } = await createSession(2, {
			pubsub: {
				subscriptionDebounceDelay: 500,
			},
		});

		try {
			const topic = "pending-strict-delivery-topic";
			const sender = session.peers[0]!.services.pubsub;
			const receiver = session.peers[1]!.services.pubsub;
			const received: Uint8Array[] = [];

			receiver.addEventListener("data", (ev: any) => {
				const detail = ev.detail as PubSubDataEvent;
				if (!detail?.data?.topics?.includes?.(topic)) return;
				received.push(detail.data.data);
			});

			const pendingSubscribe = receiver.subscribe(topic);
			const payload = new Uint8Array([7, 9, 11, 13]);
			const strictMessage = await (sender as any).createMessage(
				new PubSubData({
					topics: [topic],
					data: payload,
					strict: true,
				}).bytes(),
				{
					mode: new SilentDelivery({
						to: [receiver.publicKeyHash],
						redundancy: 1,
					}),
					skipRecipientValidation: true,
				},
			);
			await receiver.onDataMessage(
				sender.publicKey,
				{} as any,
				strictMessage,
				0,
			);

			await waitForResolved(() => {
				expect(received).to.have.length(1);
				expect([...received[0]!]).to.deep.equal([...payload]);
			});

			await pendingSubscribe;
		} finally {
			await session.stop();
		}
	});

	it("keeps single topic delivery after adding a direct connection to an already-joined shard root", async () => {
		const session = await createDisconnectedSession(3);

		try {
			const topic = "fanout-direct-upgrade-to-root";
			const root = session.peers[0]!.services.pubsub;
			const publisher = session.peers[2]!.services.pubsub;
			const rootHash = root.publicKeyHash;
			const publisherHash = publisher.publicKeyHash;

			await session.connect([
				[session.peers[0], session.peers[1]],
				[session.peers[1], session.peers[2]],
			]);

			const relayBootstraps = session.peers[1]!.getMultiaddrs();
			for (const peer of session.peers) {
				const self = new Set(peer!.getMultiaddrs().map((a) => a.toString()));
				peer!.services.fanout.setBootstraps(
					relayBootstraps.filter((a) => !self.has(a.toString())),
				);
			}

			for (const peer of session.peers) {
				peer!.services.pubsub.setTopicRootCandidates([rootHash]);
			}
			await root.hostShardRootsNow();

			const receivedByRoot: Uint8Array[] = [];
			const receivedByPublisher: Uint8Array[] = [];
			root.addEventListener("data", (ev: any) => {
				const detail = ev.detail as PubSubDataEvent;
				if (!detail?.data?.topics?.includes?.(topic)) return;
				receivedByRoot.push(detail.data.data);
			});
			publisher.addEventListener("data", (ev: any) => {
				const detail = ev.detail as PubSubDataEvent;
				if (!detail?.data?.topics?.includes?.(topic)) return;
				receivedByPublisher.push(detail.data.data);
			});

			await Promise.all([root.subscribe(topic), publisher.subscribe(topic)]);

			await waitForResolved(() => {
				const shardTopic = (root as any).getShardTopicForUserTopic(topic);
				expect(Boolean((root as any).fanoutChannels?.get(shardTopic))).to.equal(
					true,
				);
				expect(
					Boolean((publisher as any).fanoutChannels?.get(shardTopic)),
				).to.equal(true);
			});

			const firstPayload = randomBytes(256);
			await publisher.publish(firstPayload, { topics: [topic] });

			await waitForResolved(() => expect(receivedByRoot).to.have.length(1));
			expect([...receivedByRoot[0]!]).to.deep.equal([...firstPayload]);
			expect(receivedByPublisher).to.have.length(0);
			await delay(250);
			expect(receivedByRoot).to.have.length(1);

			await session.connect([[session.peers[0], session.peers[2]]]);
			await waitForResolved(() =>
				expect(root.peers.has(publisherHash)).to.equal(true),
			);
			await waitForResolved(() =>
				expect(publisher.peers.has(rootHash)).to.equal(true),
			);

			const secondPayload = randomBytes(256);
			await publisher.publish(secondPayload, { topics: [topic] });

			await waitForResolved(() => expect(receivedByRoot).to.have.length(2));
			expect([...receivedByRoot[1]!]).to.deep.equal([...secondPayload]);
			expect(receivedByPublisher).to.have.length(0);
			await delay(250);
			expect(receivedByRoot).to.have.length(2);
		} finally {
			await session.stop();
		}
	});

	const runLateDirectRootScenario = async (options: {
		topic: string;
		parentUpgradeIntervalMs?: number;
		parentUpgradeDataGuard?: boolean;
		parentUpgradeRepairGuard?: boolean;
		parentUpgradeMode?: "direct" | "probe" | "shadow";
		parentUpgradeRootMinLevelGain?: number;
		parentUpgradeMinFreeSlots?: number;
		parentUpgradeRootMinFreeSlots?: number;
		parentUpgradeFailedBackoffMinMs?: number;
		parentUpgradeFailedBackoffMaxMs?: number;
		parentProbeRejectCooldownMs?: number;
		parentProbeRejectCooldownMaxMs?: number;
		parentShadowObserveMs?: number;
		parentShadowMinObservations?: number;
		parentShadowDualPathMs?: number;
		parentShadowDualPathMinMessages?: number;
		parentUpgradeQuietMs?: number;
		parentUpgradeRepairQuietMs?: number;
		expectedParentAfterDirect: "relay" | "root";
		expectedShadowPromotion?: boolean;
		expectedShadowStartWithoutPromotion?: boolean;
	}) => {
		const session = await createDisconnectedSession(
			3,
			options.parentUpgradeIntervalMs === undefined
				? undefined
				: {
						pubsub: {
							fanoutJoin: {
								parentUpgradeIntervalMs: options.parentUpgradeIntervalMs,
								...(options.parentUpgradeDataGuard === undefined
									? {}
									: { parentUpgradeDataGuard: options.parentUpgradeDataGuard }),
								...(options.parentUpgradeRepairGuard === undefined
									? {}
									: {
											parentUpgradeRepairGuard:
												options.parentUpgradeRepairGuard,
										}),
								...(options.parentUpgradeMode === undefined
									? {}
									: { parentUpgradeMode: options.parentUpgradeMode }),
								...(options.parentUpgradeRootMinLevelGain === undefined
									? {}
									: {
											parentUpgradeRootMinLevelGain:
												options.parentUpgradeRootMinLevelGain,
										}),
								...(options.parentUpgradeMinFreeSlots === undefined
									? {}
									: {
											parentUpgradeMinFreeSlots:
												options.parentUpgradeMinFreeSlots,
										}),
								...(options.parentUpgradeRootMinFreeSlots === undefined
									? {}
									: {
											parentUpgradeRootMinFreeSlots:
												options.parentUpgradeRootMinFreeSlots,
										}),
								...(options.parentUpgradeFailedBackoffMinMs === undefined
									? {}
									: {
											parentUpgradeFailedBackoffMinMs:
												options.parentUpgradeFailedBackoffMinMs,
										}),
								...(options.parentUpgradeFailedBackoffMaxMs === undefined
									? {}
									: {
											parentUpgradeFailedBackoffMaxMs:
												options.parentUpgradeFailedBackoffMaxMs,
										}),
								...(options.parentProbeRejectCooldownMs === undefined
									? {}
									: {
											parentProbeRejectCooldownMs:
												options.parentProbeRejectCooldownMs,
										}),
								...(options.parentProbeRejectCooldownMaxMs === undefined
									? {}
									: {
											parentProbeRejectCooldownMaxMs:
												options.parentProbeRejectCooldownMaxMs,
										}),
								...(options.parentShadowObserveMs === undefined
									? {}
									: { parentShadowObserveMs: options.parentShadowObserveMs }),
								...(options.parentShadowMinObservations === undefined
									? {}
									: {
											parentShadowMinObservations:
												options.parentShadowMinObservations,
										}),
								...(options.parentShadowDualPathMs === undefined
									? {}
									: {
											parentShadowDualPathMs: options.parentShadowDualPathMs,
										}),
								...(options.parentShadowDualPathMinMessages === undefined
									? {}
									: {
											parentShadowDualPathMinMessages:
												options.parentShadowDualPathMinMessages,
										}),
								...(options.parentUpgradeQuietMs === undefined
									? {}
									: { parentUpgradeQuietMs: options.parentUpgradeQuietMs }),
								...(options.parentUpgradeRepairQuietMs === undefined
									? {}
									: {
											parentUpgradeRepairQuietMs:
												options.parentUpgradeRepairQuietMs,
										}),
							},
						},
					},
		);
		const rootPeer = session.peers[0]!;
		const relayPeer = session.peers[1]!;
		const publisherPeer = session.peers[2]!;
		const publisherFanout = publisherPeer.services.pubsub.fanout as any;
		const originalPublisherDial = publisherPeer.dial.bind(publisherPeer);
		const originalSendControl =
			publisherFanout._sendControl.bind(publisherFanout);

		try {
			const topic = options.topic;
			const root = rootPeer.services.pubsub;
			const relay = relayPeer.services.pubsub;
			const publisher = publisherPeer.services.pubsub;
			const rootHash = root.publicKeyHash;
			const relayHash = relay.publicKeyHash;
			const shardTopic = (root as any).getShardTopicForUserTopic(topic);
			const rootAddrs = new Set(
				rootPeer.getMultiaddrs().map((a) => a.toString()),
			);
			let allowDirectRootTraffic = false;
			publisherPeer.dial = (async (addrs: any) => {
				const list = Array.isArray(addrs) ? addrs : [addrs];
				if (
					!allowDirectRootTraffic &&
					list.some((addr) => rootAddrs.has(addr.toString()))
				) {
					throw new Error("blocked direct root dial");
				}
				return originalPublisherDial(addrs as any);
			}) as typeof publisherPeer.dial;
			publisherFanout._sendControl = (async (to: string, bytes: Uint8Array) => {
				if (!allowDirectRootTraffic && to === rootHash) {
					return;
				}
				return originalSendControl(to, bytes);
			}) as typeof publisherFanout._sendControl;

			await session.connect([
				[rootPeer, relayPeer],
				[relayPeer, publisherPeer],
			]);

			const relayBootstraps = relayPeer.getMultiaddrs();
			for (const peer of session.peers) {
				const self = new Set(peer!.getMultiaddrs().map((a) => a.toString()));
				peer!.services.fanout.setBootstraps(
					relayBootstraps.filter((a) => !self.has(a.toString())),
				);
			}

			for (const peer of session.peers) {
				peer!.services.pubsub.setTopicRootCandidates([rootHash]);
			}
			await root.hostShardRootsNow();

			await root.subscribe(topic);
			await relay.subscribe(topic);
			await waitForResolved(() => {
				const relayStats = relay.fanout.getChannelStats(shardTopic, rootHash);
				expect(relayStats?.parent).to.equal(rootHash);
			});
			await publisher.subscribe(topic);

			await waitForResolved(() => {
				const stats = publisher.fanout.getChannelStats(shardTopic, rootHash);
				expect(stats?.parent).to.equal(relayHash);
			});
			expect(
				publisher.fanout.getChannelMetrics(shardTopic, rootHash)
					.reparentUpgrade,
			).to.equal(0);

			allowDirectRootTraffic = true;
			await session.connect([[rootPeer, publisherPeer]]);
			await waitForResolved(() =>
				expect(root.peers.has(publisher.publicKeyHash)).to.equal(true),
			);
			await waitForResolved(() =>
				expect(publisher.peers.has(rootHash)).to.equal(true),
			);

			if (options.expectedParentAfterDirect === "root") {
				await waitForResolved(() => {
					const statsAfterDirect = publisher.fanout.getChannelStats(
						shardTopic,
						rootHash,
					);
					const metrics = publisher.fanout.getChannelMetrics(
						shardTopic,
						rootHash,
					);
					expect(
						statsAfterDirect?.parent,
						parentUpgradeDiagnosticMessage({
							parent: statsAfterDirect?.parent,
							root: rootHash,
							metrics,
						}),
					).to.equal(rootHash);
				});
				expect(
					publisher.fanout.getChannelMetrics(shardTopic, rootHash)
						.reparentUpgrade,
				).to.be.greaterThan(0);
				if (options.expectedShadowPromotion === true) {
					expect(
						publisher.fanout.getChannelMetrics(shardTopic, rootHash)
							.parentShadowPromote,
					).to.be.greaterThan(0);
				}
			} else {
				if (options.expectedShadowStartWithoutPromotion === true) {
					await waitForResolved(() => {
						const metrics = publisher.fanout.getChannelMetrics(
							shardTopic,
							rootHash,
						);
						expect(metrics.parentShadowStart).to.be.greaterThan(0);
						expect(metrics.parentShadowPromote).to.equal(0);
					});
				} else {
					await delay(700);
				}
				const statsAfterDirect = publisher.fanout.getChannelStats(
					shardTopic,
					rootHash,
				);
				expect(statsAfterDirect?.parent).to.equal(relayHash);
				const metrics = publisher.fanout.getChannelMetrics(
					shardTopic,
					rootHash,
				);
				expect(metrics.reparentUpgrade).to.equal(0);
				if (options.parentUpgradeIntervalMs === undefined) {
					expect(metrics.parentProbeReqSent).to.equal(0);
					expect(metrics.parentShadowStart).to.equal(0);
				}
			}
		} finally {
			publisherFanout._sendControl = originalSendControl;
			publisherPeer.dial = originalPublisherDial;
			await session.stop();
		}
	};

	const runThirdBatchParentUpgradeScenario = async (options: {
		topicPrefix: string;
		rootCandidateDataDelayMs: number;
		expectedPromotion: boolean;
	}) => {
		const learnMessages = 16;
		const thirdBatchMessages = 8;
		const relayDataDelayMs = 300;
		const session = await createDisconnectedSession(3);
		const rootPeer = session.peers[0]!;
		const relayPeer = session.peers[1]!;
		const publisherPeer = session.peers[2]!;
		const rootFanout = rootPeer.services.fanout;
		const publisherFanout = publisherPeer.services.fanout as any;
		const rootHash = rootFanout.publicKeyHash;
		const relayHash = relayPeer.services.fanout.publicKeyHash;
		const publisherHash = publisherPeer.services.fanout.publicKeyHash;
		const targetTopic = pickSampledFanoutTopic(
			publisherPeer.services.fanout,
			rootHash,
			publisherHash,
			options.topicPrefix,
			learnMessages - 1,
		);
		const auxTopic = `${targetTopic}-aux`;
		const targetId = publisherPeer.services.fanout.getChannelId(
			targetTopic,
			rootHash,
		);
		const originalPublisherOnData =
			publisherFanout.onDataMessage.bind(publisherFanout);
		let allowDirectRootTraffic = false;

		const channelOptions = {
			maxChildren: 16,
			uploadLimitBps: 100_000_000,
			msgRate: 100,
			msgSize: 128,
			repair: true,
			repairIntervalMs: 50,
			repairWindowMessages: 64,
			repairMaxPerReq: 64,
			neighborRepair: false,
			peerHintMaxEntries: 64,
			routeCacheMaxEntries: 64,
		};
		const joinOptions = {
			timeoutMs: 10_000,
			retryMs: 50,
			joinReqTimeoutMs: 1_000,
			trackerQueryIntervalMs: 50,
			trackerQueryTimeoutMs: 500,
			bootstrapEnsureIntervalMs: 50,
			parentUpgradeIntervalMs: 50,
			parentUpgradeDataGuard: false,
			parentUpgradeRepairGuard: false,
			parentUpgradeMode: "shadow" as const,
			parentUpgradeRootMinLevelGain: 1,
			parentUpgradeRootMinSubtreeGain: 1,
			parentUpgradeMinFreeSlots: 0,
			parentUpgradeRootMinFreeSlots: 0,
			parentUpgradeMaxChildLoadRatio: 0,
			parentUpgradeRootMaxChildLoadRatio: 0,
			parentUpgradeQuietMs: 0,
			parentUpgradeRepairQuietMs: 0,
			parentUpgradeCooldownMs: 50,
			parentUpgradeFailedBackoffMinMs: 50,
			parentUpgradeFailedBackoffMaxMs: 50,
			// Keep stale-root sampling deterministic; the scenario still asserts
			// learned parent latency before the root candidate is allowed to deliver.
			parentUpgradeStaleRootProbeProbability: 1,
			parentProbeTimeoutMs: 500,
			parentProbeRejectCooldownMs: 50,
			parentProbeRejectCooldownMaxMs: 50,
			parentShadowObserveMs: 0,
			parentShadowMinObservations: 1,
			parentShadowDualPathMs: 1_000,
			parentShadowDualPathMinMessages: 4,
		};

		const publisherTargetChannel = () =>
			publisherFanout.channelsBySuffixKey.get(targetId.suffixKey);

		const publishBatch = async (count: number) => {
			for (let i = 0; i < count; i++) {
				await rootFanout.publishData(
					targetTopic,
					rootHash,
					new Uint8Array([i & 0xff]),
				);
				await delay(5);
			}
		};

		try {
			publisherFanout.onDataMessage = (async (
				from: any,
				stream: any,
				message: any,
				seenBefore: number,
			) => {
				const fromHash = from.hashcode();
				const isData = isFanoutDataMessage(message);
				if (!allowDirectRootTraffic && fromHash === rootHash && isData) {
					return false;
				}
				if (fromHash === relayHash && isData && relayDataDelayMs > 0) {
					await delay(relayDataDelayMs);
				}
				if (
					options.rootCandidateDataDelayMs > 0 &&
					fromHash === rootHash &&
					isData
				) {
					await delay(options.rootCandidateDataDelayMs);
				}
				return originalPublisherOnData(from, stream, message, seenBefore);
			}) as typeof publisherFanout.onDataMessage;

			await session.connect([
				[rootPeer, relayPeer],
				[relayPeer, publisherPeer],
			]);

			for (const topic of [targetTopic, auxTopic]) {
				rootFanout.openChannel(topic, rootHash, {
					...channelOptions,
					role: "root",
				});
				await relayPeer.services.fanout.joinChannel(
					topic,
					rootHash,
					channelOptions,
					{
						bootstrap: rootPeer.getMultiaddrs(),
						...joinOptions,
					},
				);
				await publisherPeer.services.fanout.joinChannel(
					topic,
					rootHash,
					channelOptions,
					{
						bootstrap: relayPeer.getMultiaddrs(),
						...joinOptions,
					},
				);
			}

			await waitForResolved(() => {
				const stats = publisherPeer.services.fanout.getChannelStats(
					targetTopic,
					rootHash,
				);
				expect(stats?.parent).to.equal(relayHash);
			});

			await publishBatch(learnMessages);
			await rootFanout.publishEnd(targetTopic, rootHash, learnMessages);

			await waitForResolved(() => {
				const ch = publisherTargetChannel();
				expect(ch?.maxSeqSeen).to.be.at.least(learnMessages - 1);
				expect(ch?.parentDataLatencySamples).to.be.at.least(8);
				expect(ch?.endSeqExclusive).to.equal(learnMessages);
				expect(ch?.missingSeqs.size).to.equal(0);
			});

			const targetChannel = publisherTargetChannel();
			// Isolate the third-batch proof from stale tracker capacity; the root's
			// real capacity is still verified by the shadow join/probe.
			targetChannel.cachedTrackerCandidates = [
				{
					hash: rootHash,
					addrs: rootPeer.getMultiaddrs(),
					level: 0,
					freeSlots: 15,
					bidPerByte: 0,
				},
			];
			targetChannel.parentUpgradeBackoffUntil = 0;
			targetChannel.parentProbeRejectUntilByHash.clear();
			targetChannel.parentProbeRejectBackoffMsByHash.clear();

			allowDirectRootTraffic = true;
			await session.connect([[rootPeer, publisherPeer]]);
			await waitForResolved(() =>
				expect(rootFanout.peers.has(publisherHash)).to.equal(true),
			);
			await waitForResolved(() =>
				expect(publisherPeer.services.fanout.peers.has(rootHash)).to.equal(
					true,
				),
			);
			await waitForResolved(() => {
				const metrics = publisherPeer.services.fanout.getChannelMetrics(
					targetTopic,
					rootHash,
				);
				const ch = publisherTargetChannel();
				const rootStats = rootFanout.getChannelStats(targetTopic, rootHash);
				const rootChannel = (rootFanout as any).channelsBySuffixKey.get(
					targetId.suffixKey,
				);
				expect(
					metrics.parentShadowStart,
					parentUpgradeDiagnosticMessage({
						parent: ch?.parent,
						level: ch?.level,
						children: ch?.children?.size,
						channelPeers: ch?.channelPeers?.size,
						localChannels: publisherFanout.channelsBySuffixKey.size,
						maxSeqSeen: ch?.maxSeqSeen,
						endSeqExclusive: ch?.endSeqExclusive,
						nextExpectedSeq: ch?.nextExpectedSeq,
						missingSeqs: ch?.missingSeqs?.size,
						parentDataLatencySamples: ch?.parentDataLatencySamples,
						parentDataLatencyEwmaMs: ch?.parentDataLatencyEwmaMs,
						parentDataLatencyMaxMs: ch?.parentDataLatencyMaxMs,
						rootChildren: rootStats?.children,
						rootChildHashes:
							rootChannel == null
								? undefined
								: [...rootChannel.children.keys()],
						rootEffectiveMaxChildren: rootStats?.effectiveMaxChildren,
						sampleScore:
							ch == null
								? undefined
								: stableUnitInterval(
										`${ch.id.suffixKey}:${publisherHash}:${rootHash}:multi-channel-leaf-root-signal:${ch.maxSeqSeen}`,
									),
						metrics,
					}),
				).to.be.greaterThan(0);
			});
			await waitForResolved(() => {
				const rootChannel = (rootFanout as any).channelsBySuffixKey.get(
					targetId.suffixKey,
				);
				expect(rootChannel?.children.has(publisherHash)).to.equal(true);
			});

			await publishBatch(thirdBatchMessages);

			if (options.expectedPromotion) {
				await waitForResolved(() => {
					const stats = publisherPeer.services.fanout.getChannelStats(
						targetTopic,
						rootHash,
					);
					const metrics = publisherPeer.services.fanout.getChannelMetrics(
						targetTopic,
						rootHash,
					);
					const ch = publisherTargetChannel();
					const shadow = ch?.parentShadow;
					const message = parentUpgradeDiagnosticMessage({
						parent: stats?.parent,
						root: rootHash,
						metrics,
						shadow,
					});
					expect(stats?.parent, message).to.equal(rootHash);
					expect(metrics.parentShadowPromote, message).to.be.greaterThan(0);
					expect(metrics.reparentUpgrade, message).to.be.greaterThan(0);
				});
			} else {
				await delay(1_500);
				const stats = publisherPeer.services.fanout.getChannelStats(
					targetTopic,
					rootHash,
				);
				const metrics = publisherPeer.services.fanout.getChannelMetrics(
					targetTopic,
					rootHash,
				);
				expect(stats?.parent).to.equal(relayHash);
				expect(metrics.parentShadowStart).to.be.greaterThan(0);
				expect(metrics.parentShadowPromote).to.equal(0);
				expect(metrics.reparentUpgrade).to.equal(0);
			}

			await waitForResolved(() => {
				const ch = publisherTargetChannel();
				expect(ch?.maxSeqSeen).to.be.at.least(
					learnMessages + thirdBatchMessages - 1,
				);
				expect(ch?.missingSeqs.size).to.equal(0);
			});
		} finally {
			publisherFanout.onDataMessage = originalPublisherOnData;
			await session.stop();
		}
	};

	const lateDirectRootUpgradeOptions = (
		options: Parameters<typeof runLateDirectRootScenario>[0],
	) => ({
		parentUpgradeIntervalMs: 200,
		parentUpgradeDataGuard: false,
		parentUpgradeRepairGuard: false,
		parentUpgradeRootMinLevelGain: 1,
		parentUpgradeMinFreeSlots: 1,
		parentUpgradeRootMinFreeSlots: 1,
		parentUpgradeFailedBackoffMinMs: 100,
		parentUpgradeFailedBackoffMaxMs: 100,
		parentProbeRejectCooldownMs: 100,
		parentProbeRejectCooldownMaxMs: 100,
		...options,
	});

	it("keeps a relay parent after a late direct root edge when parent upgrades are disabled", async () => {
		await runLateDirectRootScenario({
			topic: "fanout-direct-no-reparent-to-root",
			expectedParentAfterDirect: "relay",
		});
	});

	it("can proactively reparent to the root when a late direct edge becomes available", async () => {
		await runLateDirectRootScenario(
			lateDirectRootUpgradeOptions({
				topic: "fanout-direct-reparent-to-root",
				parentUpgradeMode: "direct",
				expectedParentAfterDirect: "root",
			}),
		);
	});

	it("defaults parent upgrades to shadow mode when enabled", async () => {
		await runLateDirectRootScenario(
			lateDirectRootUpgradeOptions({
				topic: "fanout-default-shadow-reparent-to-root",
				parentShadowObserveMs: 0,
				parentShadowMinObservations: 1,
				parentShadowDualPathMs: 0,
				expectedParentAfterDirect: "root",
				expectedShadowPromotion: true,
			}),
		);
	});

	it("defaults shadow upgrades to make-before-break cutover", async () => {
		await runLateDirectRootScenario(
			lateDirectRootUpgradeOptions({
				topic: "fanout-default-shadow-dual-path-waits-for-data",
				parentShadowObserveMs: 0,
				parentShadowMinObservations: 1,
				parentUpgradeQuietMs: 0,
				parentUpgradeRepairQuietMs: 0,
				expectedParentAfterDirect: "relay",
				expectedShadowStartWithoutPromotion: true,
			}),
		);
	});

	it("promotes on a third batch after learning the parent path is slow", async () => {
		await runThirdBatchParentUpgradeScenario({
			topicPrefix: "fanout-third-batch-learned-slow-parent",
			rootCandidateDataDelayMs: 0,
			expectedPromotion: true,
		});
	});

	it("does not promote on a third batch without a material candidate lead", async () => {
		await runThirdBatchParentUpgradeScenario({
			topicPrefix: "fanout-third-batch-weak-candidate-lead",
			rootCandidateDataDelayMs: 420,
			expectedPromotion: false,
		});
	});

	it("can probe then reparent to the root when a late direct edge becomes available", async () => {
		await runLateDirectRootScenario(
			lateDirectRootUpgradeOptions({
				topic: "fanout-probe-reparent-to-root",
				parentUpgradeMode: "probe",
				expectedParentAfterDirect: "root",
			}),
		);
	});

	it("can shadow-observe then reparent to the root when a late direct edge becomes available", async () => {
		await runLateDirectRootScenario(
			lateDirectRootUpgradeOptions({
				topic: "fanout-shadow-reparent-to-root",
				parentUpgradeMode: "shadow",
				parentShadowObserveMs: 0,
				parentShadowMinObservations: 2,
				parentShadowDualPathMs: 0,
				expectedParentAfterDirect: "root",
				expectedShadowPromotion: true,
			}),
		);
	});
});
