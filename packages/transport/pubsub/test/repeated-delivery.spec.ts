import { TestSession } from "@peerbit/libp2p-test-utils";
import { waitForNeighbour } from "@peerbit/stream";
import { ACK, AcknowledgeDelivery } from "@peerbit/stream-interface";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import sinon from "sinon";
import {
	FanoutTree,
	TopicControlPlane,
	TopicRootControlPlane,
} from "../src/index.js";

const TOPIC = "repeated-delivery";

describe("repeated delivery", function () {
	this.timeout(30_000);
	let session: TestSession<{ pubsub: TopicControlPlane; fanout: FanoutTree }>;
	let sender: TopicControlPlane;
	let receiver: TopicControlPlane;

	const connect = async () => {
		await session.peers[0]!.dial(session.peers[1]!.getMultiaddrs());
		await waitForNeighbour(sender, receiver);
	};

	const reconnect = async () => {
		const streams = () => [
			sender.peers.get(receiver.publicKeyHash),
			receiver.peers.get(sender.publicKeyHash),
		];
		const former = streams();
		await session.peers[0]!.hangUp(session.peers[1]!.peerId);
		await connect();
		await waitForResolved(() => {
			for (const [i, stream] of streams().entries()) {
				expect(stream?.isWritable).to.be.true;
				expect(stream).to.not.equal(former[i]);
			}
		});
	};

	/** Publishes to the receiver, and resolves to whether it acknowledged. */
	const publish = () => {
		const received: unknown[] = [];
		receiver.addEventListener("data", ({ detail }) => {
			if (detail.data.topics.includes(TOPIC)) received.push(detail);
		});
		const acknowledged = sender
			.publish(new Uint8Array([1, 2, 3]), {
				topics: [TOPIC],
				mode: new AcknowledgeDelivery({
					redundancy: 1,
					to: [receiver.publicKey],
				}),
			})
			.then(
				() => true,
				() => false,
			);
		return { acknowledged, received };
	};

	beforeEach(async () => {
		const roots = new Map<string, TopicRootControlPlane>();
		const fanouts = new Map<string, FanoutTree>();
		session = await TestSession.disconnected(2, {
			connectionManager: { reconnectRetries: 0 },
			services: {
				fanout: (components: any) => {
					const id = components.peerId.toString();
					const topicRootControlPlane = new TopicRootControlPlane();
					const fanout = new FanoutTree(components, {
						connectionManager: false,
						topicRootControlPlane,
					});
					roots.set(id, topicRootControlPlane);
					fanouts.set(id, fanout);
					return fanout;
				},
				pubsub: (components: any) => {
					const id = components.peerId.toString();
					return new TopicControlPlane(components, {
						fanout: fanouts.get(id)!,
						topicRootControlPlane: roots.get(id)!,
						connectionManager: false,
						seekTimeout: 3_000,
						shardCount: 1,
					});
				},
			},
		});
		[sender, receiver] = session.peers.map(({ services }) => services.pubsub);
		await connect();
	});

	afterEach(async () => {
		sinon.restore();
		await session.stop();
	});

	it("acknowledges again what it has handled", async () => {
		await receiver.subscribe(TOPIC);
		const send = receiver.publishMessageMaybe.bind(receiver);
		let lost = 0;
		sinon
			.stub(receiver, "publishMessageMaybe")
			.callsFake(async (from, message, ...rest) =>
				message instanceof ACK && lost === 0
					? ++lost > 0
					: send(from, message, ...rest),
			);
		const { acknowledged, received } = publish();
		await waitForResolved(() => expect(lost).to.equal(1));
		await reconnect();
		expect(await acknowledged).to.be.true;
		expect(received).to.have.length(1);
	});

	it("does not acknowledge what it has not handled", async () => {
		const handle = sinon.spy(receiver, "onDataMessage");
		const { acknowledged, received } = publish();
		await waitForResolved(() =>
			expect(
				handle
					.getCalls()
					.filter(
						({ args }) => args[2].header.mode instanceof AcknowledgeDelivery,
					),
			).to.have.length(1),
		);
		await receiver.subscribe(TOPIC);
		await reconnect();
		expect(await acknowledged).to.be.false;
		expect(received).to.be.empty;
	});
});
