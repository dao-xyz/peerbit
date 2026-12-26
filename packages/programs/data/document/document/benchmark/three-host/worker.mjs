import { deserialize } from "@dao-xyz/borsh";
import { Ed25519PublicKey } from "@peerbit/crypto";
import assert from "node:assert/strict";
import { isIPv4 } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { Peerbit } from "peerbit";
import {
	FsDocument,
	FsProjection,
	FsStore,
	projectFsDocument,
} from "../../dist/benchmark/shared-fs-fixture.js";
import { Documents } from "../../dist/src/index.js";
import { expectedParent, makeDocument, writers } from "./common.mjs";

const byPeer = (create) => Array.from({ length: 3 }, create);
const keyOf = (connection) =>
	Ed25519PublicKey.fromPeerId(connection.remotePeer);

// Use the measured libp2p connections, not the orchestration channel. The
// protocol and handler are scoped to this run and only echo a bounded sequence.
async function echo(stream, initiate) {
	const signal = AbortSignal.timeout(15_000);
	const abort = () => stream.abort(signal.reason);
	signal.addEventListener("abort", abort, { once: true });
	try {
		const reader = stream[Symbol.asyncIterator]();
		const samples = [];
		for (let i = 0; i <= 8; i++) {
			const start = performance.now();
			if (initiate) stream.send(Uint8Array.of(i));
			const { value, done } = await reader.next();
			const elapsed = performance.now() - start;
			assert(!done && value.byteLength === 1 && value.subarray()[0] === i);
			if (!initiate) stream.send(Uint8Array.of(i));
			if (i > 0) samples.push(elapsed); // exclude first-use warmup
		}
		await stream.close({ signal });
		return samples;
	} catch (error) {
		stream.abort(error);
		throw error;
	} finally {
		signal.removeEventListener("abort", abort);
	}
}

function observe(log, ids) {
	const confirmed = byPeer(() => new Set());
	const first = byPeer(() => new Map());
	const received = byPeer(() => new Map());
	let receiptValidations = 0;
	let validatedProbeHashes = 0;
	let shortReceipts = 0;
	let missingReplies = 0;

	// Both pooled and individual probes pass through the real reply validator.
	// Preserve its sender/session checks, return value and synchronous semantics.
	// Validation counts exclude requests rejected/cancelled before this point.
	const validate = log.validatePersistedReplies.bind(log);
	log.validatePersistedReplies = (peer, session, hashes, replies) => {
		const valid = validate(peer, session, hashes, replies);
		receiptValidations++;
		validatedProbeHashes += hashes.length;
		if (!valid) missingReplies++;
		else {
			if (valid.size < hashes.length) shortReceipts++;
			const target = confirmed[ids.indexOf(peer)];
			for (const hash of valid) target.add(hash);
		}
		return valid;
	};

	// Receiver-local span, keyed by source AND hash. Never subtract clocks on
	// different hosts or restart the clock for a retry/duplicate transfer.
	const receive = log.onMessage.bind(log);
	log.onMessage = (message, context, ...rest) => {
		const name = message.constructor.name;
		const request = name === "RequestPersistedEntriesV1";
		if (!request && !name.endsWith("ExchangeHeadsMessage"))
			return receive(message, context, ...rest);
		const now = performance.now();
		const source = ids.indexOf(context.from.hashcode());
		const arrivals = first[source];
		// Raw (including stash-backed) and prepared heads expose hash without
		// materializing the entry. Only ordinary plain heads need entry.hash.
		const hashes = request
			? message.hashes
			: message.heads.map((head) => head.hash ?? head.entry?.hash);
		for (const hash of hashes)
			if (hash && !arrivals.has(hash)) arrivals.set(hash, now);
		const result = receive(message, context, ...rest);
		if (request) {
			void result.then(
				(response) => {
					const end = performance.now();
					const spans = received[source];
					for (const hash of response?.hashes ?? []) {
						if (!spans.has(hash)) spans.set(hash, end - arrivals.get(hash));
					}
				},
				() => {},
			);
		}
		return result;
	};
	return () => ({
		confirmed: confirmed.map((set) => [...set]),
		received: received.map((map) => [...map]),
		receiptValidations,
		validatedProbeHashes,
		shortReceipts,
		missingReplies,
	});
}

async function write(docs, config, documents, startAtEpochMs) {
	const { count, width, batch, kind } = config;
	const hashes = new Array(count);
	const issuedMs = kind === "linked" && width === 1 ? [] : undefined;
	const latenciesMs = new Array(count / batch);
	const delivery = { reliability: "persisted", minAcks: 2 };
	let next = 0;
	const lane = async (file) => {
		// Independent chunks share a work queue. For linked documents each
		// lane owns one file and must finish its parent before issuing a child.
		for (let version = 0; ; version++) {
			const offset =
				kind === "linked" ? version * width + file : next++ * batch;
			if (offset >= count) break;
			const group = documents.slice(offset, offset + batch);
			const before = performance.now();
			if (issuedMs) issuedMs.push(before - start);
			const entries =
				kind === "linked"
					? [(await docs.put(group[0], { delivery })).entry]
					: (
							await docs.putMany(group, {
								delivery,
								unique: true,
								batching: "required",
							})
						).entries;
			latenciesMs[offset / batch] = performance.now() - before;
			assert.equal(entries.length, batch);
			for (const [i, entry] of entries.entries()) {
				const parent = expectedParent(config, offset + i);
				assert.deepEqual(
					[...entry.meta.next],
					parent === null ? [] : [hashes[parent]],
				);
				hashes[offset + i] = entry.hash;
			}
		}
	};
	assert(Number.isFinite(startAtEpochMs));
	await delay(Math.max(0, startAtEpochMs - Date.now()));
	const startAt = Date.now();
	const start = performance.now();
	const cpu = process.cpuUsage();
	await Promise.all(Array.from({ length: width }, (_, i) => lane(i)));
	const wallMs = performance.now() - start;
	const { user, system } = process.cpuUsage(cpu);
	return {
		hashes,
		wallMs,
		issuedMs,
		latenciesMs,
		startAt,
		cpuMs: (user + system) / 1000,
	};
}

function checkDocument(actual, expected) {
	assert.equal(actual.id, expected.id);
	assert.equal(actual.kind, expected.kind);
	assert.deepEqual(actual.chunkRefs, expected.chunkRefs);
	assert.deepEqual(actual.causalRefs, expected.causalRefs);
	assert(Buffer.from(actual.bytes).equals(expected.bytes), "document bytes");
}

async function verifyStore(docs, config, ids, writes) {
	const profiles = writers(config);
	const entries = await docs.log.log.toArray();
	assert.equal(
		entries.length,
		profiles.reduce((sum, c) => sum + c.count, 0),
	);
	const byHash = new Map(entries.map((entry) => [entry.hash, entry]));
	const tips = new Map();
	let edges = 0;
	assert.equal(writes.length, 3);
	for (const [writer, { hashes }] of writes.entries()) {
		assert.equal(hashes.length, profiles[writer].count);
		for (const [offset, hash] of hashes.entries()) {
			const entry = byHash.get(hash);
			assert(
				entry && (await entry.verifySignatures()),
				"missing or invalid entry",
			);
			byHash.delete(hash);
			const keys = await entry.getPublicKeys();
			assert.deepEqual(
				keys.map((key) => key.hashcode()),
				[ids[writer]],
			);
			const parent = expectedParent(profiles[writer], offset);
			assert.deepEqual(
				[...entry.meta.next],
				parent === null ? [] : [hashes[parent]],
			);
			edges += entry.meta.next.length;
			const expected = makeDocument(profiles[writer], writer, offset);
			const payload = await entry.getPayloadValue();
			checkDocument(deserialize(payload.data, FsDocument), expected);
			tips.set(expected.id, { hash, writer, offset });
		}
	}
	assert.equal(byHash.size, 0);
	const heads = await docs.log.log.getHeads().all();
	assert.equal(heads.length, tips.size);
	assert.deepEqual(
		new Set(heads.map((entry) => entry.hash)),
		new Set([...tips.values()].map(({ hash }) => hash)),
	);
	assert.equal(await docs.index.getSize(), tips.size);
	const local = { local: true, remote: false };
	for (const [id, { hash, writer, offset }] of tips) {
		const row = await docs.index.get(id, { ...local, resolve: false });
		assert.equal(row.__context.head, hash);
		assert.equal(row.byteLength, profiles[writer].bytes);
		checkDocument(
			await docs.get(id, local),
			makeDocument(profiles[writer], writer, offset),
		);
	}
	return { records: entries.length, edges, heads: heads.length };
}

export async function createWorker({
	config,
	index,
	directory,
	host,
	port,
	offline,
}) {
	const raw = config.wire === "raw" || (config.wire === "mixed" && index !== 2);
	const protocol = "/peerbit/three-host/" + config.id + "/1.0.0";
	const profiles = writers(config);
	const writer = profiles[index];
	const documents = offline
		? []
		: Array.from({ length: writer.count }, (_, i) =>
				makeDocument(writer, index, i),
			);
	if (!offline) {
		assert(isIPv4(host) && host !== "0.0.0.0");
		assert(Number.isInteger(port) && port >= 0 && port <= 65535);
	}
	const node = await Peerbit.create({
		directory,
		relay: false,
		libp2p: {
			addresses: { listen: offline ? [] : [`/ip4/${host}/tcp/${port}`] },
		},
	});
	const id = node.identity.publicKey.hashcode();
	const connections = () => node.libp2p.getConnections();
	const peers = new Map();
	let changed = false;
	const onChange = () => {
		changed = true;
	};
	function checkConnections() {
		assert(!changed, "connection changed during the benchmark");
		assert.equal(connections().length, offline ? 0 : 2);
		for (const conn of connections()) assert(peers.has(conn.id));
	}
	if (offline) node.libp2p.addEventListener("connection:open", onChange);

	let docs;
	let counters;
	async function open() {
		const storeId = Uint8Array.from(Buffer.from(config.id, "hex"));
		const store = new FsStore({ id: storeId });
		store.docs = new Documents({ id: storeId });
		docs = store.docs;
		await node.open(store, {
			args: {
				replicate: { offset: 0, factor: 1 },
				replicas: { min: 3 },
				timeUntilRoleMaturity: 0,
				nativeBackbone: { optional: false },
				sync: { rawExchangeHeads: raw },
				batchIndependentPuts: true,
				canPerform: async ({ type, value }) =>
					type === "put" &&
					value instanceof FsDocument &&
					value.kind === "chunk" &&
					profiles.some(
						(p, i) =>
							p.count > 0 &&
							value.bytes.length === p.bytes &&
							value.id.startsWith("chunk:/writer-" + i + "/file-"),
					),
				index: { type: FsProjection, transform: projectFsDocument },
			},
		});
		assert(
			docs.log._nativeBackbone && docs.log._nativeBackboneCoordinatePersistence,
		);
		assert.equal(docs.log._logProperties.sync.rawExchangeHeads, raw);
	}
	return {
		async address() {
			if (offline) return { id, addr: null };
			const addr = node
				.getMultiaddrs()
				.map(String)
				.find((s) => s.startsWith(`/ip4/${host}/tcp/`));
			assert(addr?.endsWith("/p2p/" + node.libp2p.peerId.toString()));
			return { id, addr };
		},
		async dial(addr) {
			assert(!offline);
			assert(await node.dial(addr, { dialTimeoutMs: 30_000 }));
		},
		open,
		async ready(ids) {
			assert(!offline);
			assert.equal(ids[index], id);
			node.libp2p.addEventListener("connection:open", onChange);
			node.libp2p.addEventListener("connection:close", onChange);
			for (const conn of connections()) {
				const key = keyOf(conn);
				const peer = ids.indexOf(key.hashcode());
				assert(peer >= 0 && peer !== index && !conn.limits);
				peers.set(conn.id, peer);
				await docs.log.waitForReplicator(key, { roleAge: 0, timeout: 30_000 });
				await docs.log.waitForPersistedReceiptPeerReadiness(key, {
					timeout: 30_000,
				});
			}
			assert.equal(new Set(peers.values()).size, 2);
			assert.deepEqual(await docs.log.getReplicators(), new Set(ids));
			checkConnections();
			counters = observe(docs.log, ids);
			await node.libp2p.handle(protocol, async (stream, conn) => {
				if (!peers.has(conn.id))
					return stream.abort(new Error("unexpected connection"));
				await echo(stream, false);
			});
		},
		async rtt() {
			assert(counters);
			checkConnections();
			const samples = byPeer(() => []);
			for (const conn of connections()) {
				const stream = await conn.newStream(protocol, {
					negotiateFully: true,
					signal: AbortSignal.timeout(15_000),
				});
				samples[peers.get(conn.id)] = await echo(stream, true);
			}
			return samples;
		},
		async run(startAtEpochMs) {
			assert(counters);
			checkConnections();
			return write(docs, writer, documents, startAtEpochMs);
		},
		async stats() {
			checkConnections();
			return { ...counters(), connections: connections().length };
		},
		async verify({ ids, writes }) {
			assert(offline);
			assert.equal(ids[index], id);
			checkConnections();
			if (!docs) await open();
			const result = await verifyStore(docs, config, ids, writes);
			checkConnections();
			return result;
		},
		async stop() {
			await node.stop();
		},
	};
}
