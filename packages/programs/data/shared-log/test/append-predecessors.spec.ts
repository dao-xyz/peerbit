import { serialize } from "@dao-xyz/borsh";
import { SilentDelivery } from "@peerbit/stream-interface";
import { TestSession } from "@peerbit/test-utils";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import pDefer from "p-defer";
import sinon from "sinon";
import {
	EXCHANGE_HEADS_REPAIR_HINT,
	ExchangeHeadsMessage,
} from "../src/exchange-heads.js";
import { EventStore } from "./utils/stores/index.js";

describe("appendMany predecessor offers", function () {
	this.timeout(60_000);
	let session: TestSession;

	afterEach(async () => {
		sinon.restore();
		await session?.stop();
	});

	for (const scenario of ["send", "drop", "stall"] as const) {
		it(
			{
				send: "offers signed predecessors to both replicas before the ordinary head",
				drop: "converges through the ordinary head when the predecessor offer is lost",
				stall:
					"cancels stalled sends and skips further offers until physical settlement",
			}[scenario],
			async () => {
				session = await TestSession.connected(3);
				const template = new EventStore<string, any>();
				const stores = await Promise.all(
					session.peers.map((peer) =>
						peer.open(template.clone(), {
							args: {
								replicate: { offset: 0, factor: 1 },
								replicas: { min: 3 },
								timeUntilRoleMaturity: 0,
								sync: { rawExchangeHeads: false },
								nativeBackbone: false,
							},
						}),
					),
				);
				const peers = session.peers.map((peer) =>
					peer.identity.publicKey.hashcode(),
				);
				const writer = stores[0]!;
				await waitForResolved(
					() => {
						for (const peer of peers.slice(1)) {
							expect((writer.log as any).currentReplicationPeerSession(peer)).to
								.exist;
						}
					},
					{ timeout: 15_000 },
				);

				const values = Array.from({ length: 16 }, (_, i) => `event-${i}`);
				const sent: { message: ExchangeHeadsMessage<unknown>; to: string[] }[] =
					[];
				const stalled = pDefer<void>();
				let signal: AbortSignal | undefined;
				const rpc = writer.log.rpc;
				const send = rpc.send.bind(rpc);
				sinon.stub(rpc, "send").callsFake(async (message, options) => {
					const mode = options && "mode" in options ? options.mode : undefined;
					if (
						message instanceof ExchangeHeadsMessage &&
						mode instanceof SilentDelivery &&
						!(message.reserved[0] & EXCHANGE_HEADS_REPAIR_HINT)
					) {
						sent.push({ message, to: [...mode.to] });
						// Leave the ordinary head and all repair traffic untouched.
						if (message.heads.length === values.length - 1) {
							if (scenario === "drop") return;
							if (scenario === "stall") {
								signal = options?.signal;
								return stalled.promise;
							}
						}
					}
					return send(message, options);
				});

				const { entries } = await writer.addMany(values);
				const hashes = entries.map((entry) => entry.hash);
				const tip = hashes.at(-1)!;
				const offer = sent.find(
					({ message }) => message.heads.length === values.length - 1,
				)!;
				const head = sent.find(
					// Background inventory may independently unicast the same tip.
					({ message, to }) =>
						message.heads.length === 1 &&
						message.heads[0]!.entry.hash === tip &&
						peers.slice(1).every((peer) => to.includes(peer)),
				)!;
				expect(offer).to.exist;
				expect(head).to.exist;
				expect(sent.indexOf(offer)).to.be.lessThan(sent.indexOf(head));
				expect(offer.to).to.have.members(peers.slice(1));
				expect(head.to.filter((peer) => peer !== peers[0])).to.have.members(
					peers.slice(1),
				);
				if (scenario === "stall") {
					try {
						expect(signal?.aborted).to.equal(true);
						const next = await writer.addMany(values);
						expect(
							sent.filter(
								({ message }) => message.heads.length === values.length - 1,
							),
						).to.have.length(1);
						expect(
							sent.some(
								({ message }) =>
									message.heads[0]?.entry.hash === next.entries.at(-1)!.hash,
							),
						).to.equal(true);
					} finally {
						stalled.resolve();
					}
					return;
				}
				const delivered = [...offer.message.heads, ...head.message.heads];
				expect(delivered.map(({ entry }) => entry.hash)).to.deep.equal(hashes);
				for (const [i, { entry, gidRefrences }] of delivered.entries()) {
					expect(serialize(entry)).to.deep.equal(serialize(entries[i]!));
					expect(await entry.verifySignatures()).to.equal(true);
					expect(gidRefrences).to.deep.equal([]);
				}

				await waitForResolved(
					async () => {
						for (const { log } of stores) {
							expect(log.log.length).to.equal(values.length);
							const heads = await log.log.getHeads().all();
							expect(heads.map((entry) => entry.hash)).to.deep.equal([tip]);
							const rows = await log.entryCoordinatesIndex
								.iterate({}, { shape: { hash: true } })
								.all();
							expect(rows.map((row) => row.value.hash)).to.deep.equal([tip]);
						}
					},
					{ timeout: 20_000 },
				);
				for (const { log } of stores) {
					for (const [i, hash] of hashes.entries()) {
						const local = await log.log.get(hash, { remote: false });
						expect(local).to.exist;
						expect(local!.meta.next).to.deep.equal(i ? [hashes[i - 1]] : []);
						expect((await local!.getPayloadValue()).value).to.equal(values[i]);
					}
				}
			},
		);
	}
});
