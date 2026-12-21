import { deserialize, serialize } from "@dao-xyz/borsh";
import {
	BlockRequest,
	BlockResponse,
	type RemoteBlocks,
} from "@peerbit/blocks";
import { SilentDelivery } from "@peerbit/stream-interface";
import { TestSession } from "@peerbit/test-utils";
import { waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import sinon from "sinon";
import {
	EXCHANGE_HEADS_REPAIR_HINT,
	EntryWithRefs,
	ExchangeHeadsMessage,
	RawExchangeHeadsMessage,
} from "../src/exchange-heads.js";
import { TransportMessage } from "../src/message.js";
import { HistoryWindowCredit } from "../src/sync/append-history.js";
import { HISTORY_FRAME } from "../src/sync/history-receive.js";
import { EventStore } from "./utils/stores/index.js";

describe("appendMany history stream", function () {
	this.timeout(180_000);
	let session: TestSession;

	afterEach(async () => {
		sinon.restore();
		await session?.stop();
	});

	for (const loseRequest of [false, true]) {
		it(
			loseRequest
				? "refreshes a lost parent request against another replica"
				: "pulls each missing predecessor once from the signed head's author",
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
				const keys = session.peers.map((peer) => peer.identity.publicKey);
				const writer = stores[0]!;
				const author = keys[0]!.hashcode();
				await waitForResolved(
					() => {
						for (const [i, store] of stores.entries()) {
							for (const [j, key] of keys.entries()) {
								if (i === j) continue;
								expect(
									(store.log as any).currentReplicationPeerSession(
										key.hashcode(),
									),
								).to.exist;
							}
						}
					},
					{ timeout: 20_000 },
				);

				// Lose only the speculative history; keep the real signed tip and repairs.
				const send = writer.log.rpc.send.bind(writer.log.rpc);
				let dropped = false;
				sinon
					.stub(writer.log.rpc, "send")
					.callsFake(async (message, options) => {
						if (
							message instanceof ExchangeHeadsMessage &&
							message.reserved[0] & HISTORY_FRAME
						) {
							dropped = true;
							return;
						}
						return send(message, options);
					});
				const blocks = stores.map(({ log }) => log.log.blocks as RemoteBlocks);
				const received = sinon.spy(blocks[2]!, "onMessage");
				const requests = blocks.map(({ options }, i) => {
					const sent: { cid: string; to: string[] }[] = [];
					const publish = options.publish.bind(options);
					sinon.stub(options, "publish").callsFake(async (message, opts) => {
						if (message instanceof BlockRequest) {
							const mode = "mode" in opts ? opts.mode : undefined;
							sent.push({
								cid: message.cid,
								to: mode instanceof SilentDelivery ? [...mode.to] : [],
							});
							if (loseRequest && i === 2 && sent.length === 1) return;
						}
						return publish(message, opts);
					});
					return sent;
				});

				const values = loseRequest ? ["parent", "tip"] : ["a", "b", "c", "tip"];
				const { entries } = await writer.addMany(values);
				expect(dropped).to.be.true;
				const hashes = entries.map(({ hash }) => hash);
				const tip = hashes.at(-1)!;
				if (loseRequest) {
					// Wake the real resolver only once its alternate provider has the block.
					await waitForResolved(
						async () => {
							expect(requests[2]![0]).to.deep.equal({
								cid: hashes[0],
								to: [author],
							});
							expect(await blocks[1]!.localStore.has(hashes[0]!)).to.be.true;
						},
						{ timeout: 20_000 },
					);
					blocks[2]!.onReachable(keys[1]!);
				}
				await waitForResolved(
					async () => {
						for (const { log } of stores) {
							expect(log.log.length).to.equal(values.length);
							const heads = await log.log.getHeads().all();
							expect(heads.map(({ hash }) => hash)).to.deep.equal([tip]);
							const rows = await log.entryCoordinatesIndex
								.iterate({}, { shape: { hash: true } })
								.all();
							expect(rows.map((row) => row.value.hash)).to.deep.equal([tip]);
						}
					},
					{ timeout: 40_000 },
				);
				expect(requests[0]).to.be.empty;
				const direct = hashes
					.slice(0, -1)
					.reverse()
					.map((cid) => ({ cid, to: [author] }));
				expect(requests[1]).to.deep.equal(direct);
				if (loseRequest) {
					const alternate = keys[1]!.hashcode();
					expect(requests[2]).to.deep.include({
						cid: hashes[0],
						to: [alternate],
					});
					expect(
						received
							.getCalls()
							.some(
								({ args: [message, context] }) =>
									message instanceof BlockResponse &&
									message.cid === hashes[0] &&
									context?.from === alternate,
							),
					).to.be.true;
				} else {
					expect(requests[2]).to.deep.equal(direct);
				}
				for (const { log } of stores) {
					for (const [i, hash] of hashes.entries()) {
						const local = await log.log.get(hash, { remote: false });
						expect(local?.meta.next).to.deep.equal(i ? [hashes[i - 1]] : []);
						expect((await local!.getPayloadValue()).value).to.equal(values[i]);
					}
				}
			},
		);
	}

	for (const loseConfirmation of [false, true]) {
		it(
			loseConfirmation
				? "falls back after the prior append's confirmation expires"
				: "streams the next append when the prior confirmation arrives during handoff",
			async () => {
				session = await TestSession.connected(2);
				const template = new EventStore<string, any>();
				const [writer, reader] = await Promise.all(
					session.peers.map((peer) =>
						peer.open(template.clone(), {
							args: {
								replicate: { offset: 0, factor: 1 },
								replicas: { min: 2 },
								timeUntilRoleMaturity: 0,
								sync: { rawExchangeHeads: false },
								nativeBackbone: false,
							},
						}),
					),
				);
				const host = writer.log as any;
				const remote = reader.node.identity.publicKey.hashcode();
				await waitForResolved(
					() => expect(host.currentReplicationPeerSession(remote)).to.exist,
				);

				// Don't block a receive lease or the publish itself. Hold the
				// credit notification until the next append has claimed its slot.
				let claimed = false;
				const held: (() => void)[] = [];
				const offers: string[][] = [];
				const send = writer.log.rpc.send.bind(writer.log.rpc);
				sinon.stub(writer.log.rpc, "send").callsFake(async (m, opts) => {
					if (
						m instanceof ExchangeHeadsMessage &&
						m.reserved[0] & HISTORY_FRAME
					) {
						offers.push(m.heads.map(({ entry }) => entry.hash));
						if (offers.length === 1) {
							const credit: HistoryWindowCredit = host._appendHistoryCredit;
							const confirm = credit.confirm.bind(credit);
							sinon.stub(credit, "confirm").callsFake((...args) => {
								if (loseConfirmation) return;
								if (claimed) return confirm(...args);
								held.push(() => confirm(...args));
							});
							const take = credit.takeSuccessor.bind(credit);
							sinon.stub(credit, "takeSuccessor").callsFake((...args) => {
								const slot = take(...args);
								claimed = !!slot;
								for (const deliver of held) deliver();
								return slot;
							});
						}
					}
					return send(m, opts);
				});
				const first = await writer.addMany(["a", "b", "c"]);
				const second = await writer.addMany(["d", "e", "f"]);
				expect(claimed).to.equal(true);
				const hashes = [...first.entries, ...second.entries].map((e) => e.hash);
				expect(offers).to.deep.equal(
					loseConfirmation
						? [hashes.slice(0, 2)]
						: [hashes.slice(0, 2), hashes.slice(3, 5)],
				);
				await waitForResolved(
					async () => {
						expect(host._appendHistoryCredit).to.be.undefined;
						expect(reader.log.log.length).to.equal(hashes.length);
						const heads = await reader.log.log.getHeads().all();
						expect(heads.map((e) => e.hash)).to.deep.equal([hashes.at(-1)]);
						const rows = await reader.log.entryCoordinatesIndex
							.iterate({}, { shape: { hash: true } })
							.all();
						expect(rows.map((row) => row.value.hash)).to.deep.equal([
							hashes.at(-1),
						]);
					},
					{ timeout: 20_000 },
				);
			},
		);
	}

	it("keeps a streaming tip on the repair frontier without delaying unrelated heads", async () => {
		session = await TestSession.disconnected(1);
		const store = await session.peers[0]!.open(new EventStore<string, any>(), {
			args: { replicate: { factor: 1 }, timeUntilRoleMaturity: 0 },
		});
		const host = store.log as any;
		const mode = "join-authoritative";
		const recipient = {
			peer: "alice",
			capabilitySession: 1n,
			peerSession: {} as any,
			receiveEpoch: null,
		};
		const revision = host._instanceLifecycle._receiveOwnershipRevision;
		const credit = new HistoryWindowCredit("tip", revision);
		void credit.expect([recipient], ["parent"]);
		host._appendHistoryCredit = credit;
		sinon.stub(host, "currentReplicationPeerSession").returns(recipient);
		const pending = new Map([
			["tip", {}],
			["other", {}],
		]);
		host._repairFrontierByMode.get(mode).set("alice", pending);
		const sent: string[][] = [];
		sinon
			.stub(host, "sendRepairEntriesWithTransport")
			.callsFake((_peer: unknown, entries: any) => {
				sent.push([...entries.keys()]);
				for (const hash of entries.keys()) pending.delete(hash);
			});
		host.ensureRepairFrontierRunner(mode, "alice", [0, 10]);
		await waitForResolved(() => expect(sent).to.have.length(1));
		expect(sent[0]).to.deep.equal(["other"]);
		expect([...pending.keys()]).to.deep.equal(["tip"]);
		expect(host._recentRepairDispatch.get("alice").has("tip")).to.be.false;
		credit.cancel();
		await waitForResolved(() => expect(sent).to.have.length(2));
		expect(sent[1]).to.deep.equal(["tip"]);
		expect(pending.size).to.equal(0);
	});

	it("does not restore superseded coordinates when a longer chain overtakes a receive", async () => {
		session = await TestSession.disconnected(2);
		const template = new EventStore<string, any>();
		const [source, target] = await Promise.all(
			session.peers.map((peer) =>
				peer.open(template.clone(), {
					args: {
						replicate: { factor: 1 },
						timeUntilRoleMaturity: 0,
						sync: { rawExchangeHeads: false },
						nativeBackbone: false,
					},
				}),
			),
		);
		const { entries } = await source.addMany(["a", "b", "c"]);
		const tip = entries[2]!.hash;
		const deliver = (chain: typeof entries) => {
			const message = new ExchangeHeadsMessage({
				heads: chain.map(
					(entry) => new EntryWithRefs({ entry, gidRefrences: [] }),
				),
			});
			return target.log.onMessage(
				deserialize(serialize(message), TransportMessage),
				{
					from: source.node.identity.publicKey,
				} as any,
			);
		};
		const expectOnlyTip = async () => {
			expect(target.log.log.length).to.equal(3);
			const heads = await target.log.log.getHeads().all();
			expect(heads.map((entry) => entry.hash)).to.deep.equal([tip]);
			const rows = await target.log.entryCoordinatesIndex
				.iterate({}, { shape: { hash: true } })
				.all();
			expect(rows.map((row) => row.value.hash)).to.deep.equal([tip]);
		};

		// The first receive already planned a and b as missing. Let another
		// receive commit a -> b -> c before that first lower join starts.
		const join = target.log.log.join.bind(target.log.log);
		const first = sinon.stub(target.log.log, "join");
		first.callsFake(async (...args) => {
			first.restore();
			await deliver(entries);
			await expectOnlyTip();
			return join(...args);
		});
		await deliver(entries.slice(0, 2));
		expect(first.calledOnce).to.equal(true);
		await expectOnlyTip();
	});

	it("keeps raw history recoverable when the second frame overtakes the first", async () => {
		session = await TestSession.connected(3);
		const template = new EventStore<string, any>();
		const stores = await Promise.all(
			session.peers.map((peer) =>
				peer.open(template.clone(), {
					args: {
						replicate: { offset: 0, factor: 1 },
						replicas: { min: 3 },
						timeUntilRoleMaturity: 0,
						sync: { rawExchangeHeads: true },
						nativeBackbone: { optional: false },
					},
				}),
			),
		);
		const writer = stores[0]!;
		const remotes = session.peers
			.slice(1)
			.map((peer) => peer.identity.publicKey.hashcode());
		await waitForResolved(
			() => {
				for (const remote of remotes) {
					expect((writer.log as any).currentReplicationPeerSession(remote)).to
						.exist;
					expect(
						(writer.log as any).peerSupportsRawExchangeHeads(remote),
					).to.equal(true);
				}
			},
			{ timeout: 20000 },
		);
		const rpc = writer.log.rpc;
		const send = rpc.send.bind(rpc);
		let release: (() => Promise<void>) | undefined;
		let frames = 0;
		const sent: string[] = [];
		sinon.stub(rpc, "send").callsFake(async (message, options) => {
			if (
				message instanceof RawExchangeHeadsMessage &&
				options?.isCurrent &&
				message.reserved[0] & HISTORY_FRAME
			) {
				frames++;
				expect(serialize(message).byteLength).to.be.at.most(256 * 1024);
				if (frames === 1) {
					release = async () => {
						await send(message, options);
						sent.push("first");
					};
					return;
				}
				if (frames === 2) {
					await send(message, options);
					sent.push("second");
					await release!();
					return;
				}
			}
			return send(message, options);
		});
		const values = Array.from({ length: 300 }, (_, i) =>
			String(i).padEnd(1024, "x"),
		);
		const { entries } = await writer.addMany(values);
		expect(sent).to.deep.equal(["second", "first"]);
		const tip = entries.at(-1)!.hash;
		await waitForResolved(
			async () => {
				for (const { log } of stores) {
					expect(log.log.length).to.equal(entries.length);
					expect(
						(await log.log.getHeads().all()).map((e) => e.hash),
					).to.deep.equal([tip]);
					const rows = await log.entryCoordinatesIndex
						.iterate({}, { shape: { hash: true } })
						.all();
					expect(rows.map((r) => r.value.hash)).to.deep.equal([tip]);
				}
			},
			{ timeout: 20000 },
		);
		for (const { log } of stores) {
			for (const [i, entry] of entries.entries()) {
				const local = await log.log.get(entry.hash, { remote: false });
				expect((await local!.getPayloadValue()).value).to.equal(values[i]);
				expect(local!.meta.next).to.deep.equal(i ? [entries[i - 1]!.hash] : []);
			}
		}
	});

	for (const dropMiddle of [false, true]) {
		it(
			dropMiddle
				? "converges through the ordinary head after a middle history chunk is lost"
				: "offers bounded oldest-first history to both replicas before the ordinary head",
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
				const writer = stores[0]!;
				const remotes = session.peers
					.slice(1)
					.map((peer) => peer.identity.publicKey.hashcode());
				await waitForResolved(
					() => {
						for (const peer of remotes) {
							expect((writer.log as any).currentReplicationPeerSession(peer)).to
								.exist;
						}
					},
					{ timeout: 30_000 },
				);

				// Enough for a second flight. A missing confirmation must stop
				// the sender after three frames even when publish succeeded.
				const values = Array.from({ length: 640 }, (_, i) =>
					`event-${i}`.padEnd(1024, "."),
				);
				const offers: ExchangeHeadsMessage<unknown>[] = [];
				const ordinary: ExchangeHeadsMessage<unknown>[] = [];
				let offersAtHead = 0;
				let dropped: ExchangeHeadsMessage<unknown> | undefined;
				const rpc = writer.log.rpc;
				const send = rpc.send.bind(rpc);
				sinon.stub(rpc, "send").callsFake(async (message, options) => {
					const mode = options && "mode" in options ? options.mode : undefined;
					// Exclude targeted repair and unicast responses to background sync.
					if (
						message instanceof ExchangeHeadsMessage &&
						mode instanceof SilentDelivery &&
						!(message.reserved[0] & EXCHANGE_HEADS_REPAIR_HINT) &&
						remotes.every((peer) => mode.to.includes(peer))
					) {
						if (options?.isCurrent) {
							offers.push(message);
							if (dropMiddle && offers.length === 2) {
								dropped = message;
								return;
							}
						} else {
							offersAtHead = offers.length;
							ordinary.push(message);
						}
					}
					return send(message, options);
				});

				const { entries } = await writer.addMany(values);
				const hashes = entries.map((entry) => entry.hash);
				const tip = hashes.at(-1)!;
				expect(
					ordinary.map((message) =>
						message.heads.map(({ entry }) => entry.hash),
					),
				).to.deep.equal([[tip]]);
				expect(offers.length).to.be.at.least(dropMiddle ? 2 : 3);
				expect(offersAtHead).to.equal(offers.length);
				for (const offer of offers) {
					expect(offer.heads.length).to.be.within(1, 256);
					expect(serialize(offer).byteLength).to.be.at.most(256 * 1024);
				}
				const attempted = offers.flatMap((message) =>
					message.heads.map(({ entry }) => entry.hash),
				);
				const history = hashes.slice(0, -1);
				if (dropMiddle) {
					expect(offers).to.have.length(3);
					expect(dropped).to.exist;
					expect(dropped!.heads.at(-1)!.entry.hash).not.to.equal(
						history.at(-1),
					);
					expect(attempted).to.deep.equal(history.slice(0, attempted.length));
				} else {
					expect(attempted).to.deep.equal(history);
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
					{ timeout: 30_000 },
				);
				for (const { log } of stores) {
					for (const [i, hash] of hashes.entries()) {
						const local = await log.log.get(hash, { remote: false });
						expect(local, hash).to.exist;
						expect(local!.meta.next).to.deep.equal(i ? [hashes[i - 1]] : []);
						expect((await local!.getPayloadValue()).value).to.equal(values[i]);
					}
				}
			},
		);
	}
});
