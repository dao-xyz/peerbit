import { tcp } from "@libp2p/tcp";
import { TestSession } from "@peerbit/libp2p-test-utils";
import {
	ACK,
	AcknowledgeDelivery,
	type DataMessage,
} from "@peerbit/stream-interface";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import sinon from "sinon";
import {
	DirectStream,
	type DirectStreamComponents,
	waitForNeighbour,
} from "../src/index.js";

class RepeatingStream extends DirectStream {
	constructor(components: DirectStreamComponents) {
		super(components, ["/repeated-delivery/1.0.0"], {
			canRelayMessage: true,
			connectionManager: false,
		});
	}
}

describe("repeated delivery", function () {
	this.timeout(30_000);
	let session: TestSession<{ directstream: RepeatingStream }>;
	let streams: RepeatingStream[];

	const connect = async (from: number, to: number) => {
		await session.peers[from]!.dial(session.peers[to]!.getMultiaddrs());
		await waitForNeighbour(streams[from]!, streams[to]!);
	};

	const publish = (from: number, to: number) => {
		const received: DataMessage[] = [];
		streams[to]!.addEventListener("data", ({ detail }) => {
			received.push(detail);
		});
		const delivery = streams[from]!.publish(new Uint8Array([1, 2, 3]), {
			mode: new AcknowledgeDelivery({
				redundancy: 1,
				to: [streams[to]!.publicKey],
			}),
		});
		return { delivery, received };
	};

	beforeEach(async () => {
		session = await TestSession.disconnected(3, {
			addresses: { listen: ["/ip4/127.0.0.1/tcp/0"] },
			transports: [tcp()],
			connectionManager: { reconnectRetries: 0 },
			services: {
				directstream: (components) => new RepeatingStream(components),
			},
		});
		streams = session.peers.map(({ services }) => services.directstream);
	});

	afterEach(async () => {
		sinon.restore();
		await session.stop();
	});

	it("delivers what was sent before the recipient connected", async () => {
		await connect(0, 1);
		const relayed = sinon.spy(streams[1]!, "onDataMessage");
		const { delivery, received } = publish(0, 2);
		await waitForResolved(() => expect(relayed.callCount).to.equal(1));
		expect(received).to.be.empty;
		await connect(0, 2);
		await delivery;
		expect(received).to.have.length(1);
	});

	it("acknowledges again after a reconnect if the acknowledgement was lost", async () => {
		await connect(0, 1);
		const send = streams[1]!.publishMessageMaybe.bind(streams[1]);
		const acknowledge = sinon
			.stub(streams[1]!, "publishMessageMaybe")
			.callsFake(async (from, message, ...rest) =>
				message instanceof ACK && acknowledge.callCount === 1
					? true
					: send(from, message, ...rest),
			);
		const { delivery, received } = publish(0, 1);
		await waitForResolved(() => expect(acknowledge.callCount).to.equal(1));
		expect(received).to.have.length(1);
		await session.peers[0]!.hangUp(session.peers[1]!.peerId);
		await waitForResolved(() =>
			expect(streams.slice(0, 2).map(({ peers }) => peers.size)).to.deep.equal([
				0, 0,
			]),
		);
		await connect(0, 1);
		await delivery;
		expect(received).to.have.length(1);
	});
});
