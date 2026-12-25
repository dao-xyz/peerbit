// From a built @peerbit/shared-log, run a fresh three-peer TCP mesh:
//   node benchmark/three-peer-append.mjs log 128 3 0 3
//   node benchmark/three-peer-append.mjs chain 128 1 40 3
//   PEERBIT_SETUP_OFFSET_MS=35 node benchmark/three-peer-append.mjs chain 128 1 50 1
// Use PEERBIT_SETUP_OFFSET_MS=serial to compare throughput on older builds
// susceptible to repeated confirmation cancellation during concurrent setup.
// Arguments: mode, entries per writer per burst, writers, added RTT (ms), bursts.
// "log" = concurrent independent durable writes. "chain" = one ordinary
// appendMany per burst; its local return is NOT a persisted acknowledgment.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { connect, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const [
	mode = "log",
	n = "128",
	w = "1",
	lag = "0",
	repetitions = "1",
	directory,
] = process.argv.slice(2);
const [count, writers, rttMs, bursts] = [n, w, lag, repetitions].map(Number);
const total = count * writers * bursts;
const chain = mode === "chain";
assert(chain || mode === "log", "Expected log or chain");
assert(
	writers === 1 || (!chain && writers === 3),
	"Expected 1 writer, or 3 for log",
);
assert([count, bursts, total].every((v) => Number.isSafeInteger(v) && v > 0));
assert(Number.isFinite(rttMs) && rttMs >= 0);
const offset = process.env.PEERBIT_SETUP_OFFSET_MS ?? "0";
const setupOffsetMs = offset === "serial" ? offset : Number(offset);
assert(
	setupOffsetMs === "serial" ||
		(Number.isInteger(setupOffsetMs) &&
			setupOffsetMs >= 0 &&
			setupOffsetMs <= 2000),
);
const config = { mode, count, writers, rttMs, bursts, setupOffsetMs };
const host = "127.0.0.1";
const setupWaitMs = 30_000;
const value = (i) => String(i).padEnd(1024, "x");
const elapsed = (start) => Math.round((performance.now() - start) * 10) / 10;

// Per worker, per burst. Count retries at the requester and duplicate payloads
// at the recipient, including races between providers. A multicast delivering
// the same CID to two different replicas is NOT itself a duplicate.
function measureBurst(historyInFlight) {
	const requests = new Set();
	const responses = new Set();
	const heads = new Set();
	const stats = {
		receiptRPCs: 0,
		receiptHashes: 0,
		heads: 0,
		historyFrames: 0,
		historyRawFrames: 0,
		historyEntries: 0,
		historyBytes: 0,
		historyPeakFrameBytes: 0,
		historyPeakInFlightFrames: historyInFlight.frames,
		historyPeakInFlightBytes: historyInFlight.bytes,
		blockRequests: 0,
		blockBytes: 0,
		duplicateBlockRequests: 0,
		duplicateRequestCidBytes: 0,
		receivedBlockResponses: 0,
		receivedBlockBytes: 0,
		duplicateBlockResponses: 0,
		duplicateResponseBytes: 0,
		receivedHeads: 0,
		duplicateReceivedHeads: 0,
		headBlockOverlapCids: 0,
		duplicatePayloadBytes: 0,
		cidLimitPerSet: 32_768,
		cidTrackingTruncated: false,
		peakRssBytes: 0,
		peakHeapUsedBytes: 0,
		maxSampleLagMs: 0,
		samples: 0,
	};
	const seen = (set, cid) => {
		if (set.has(cid)) return true;
		if (!cid || set.size >= stats.cidLimitPerSet) {
			stats.cidTrackingTruncated = true;
			return undefined;
		}
		set.add(cid);
		return false;
	};
	const intervalMs = 25;
	let last = performance.now();
	const sample = () => {
		const now = performance.now();
		const { rss, heapUsed } = process.memoryUsage();
		stats.peakRssBytes = Math.max(stats.peakRssBytes, rss);
		stats.peakHeapUsedBytes = Math.max(stats.peakHeapUsedBytes, heapUsed);
		stats.maxSampleLagMs = Math.max(
			stats.maxSampleLagMs,
			Math.round(now - last - intervalMs),
		);
		stats.samples++;
		last = now;
	};
	sample();
	const timer = setInterval(sample, intervalMs).unref();
	return {
		stats,
		request(cid) {
			stats.blockRequests++;
			// Requests carry a CID, not the block. Exclude protocol framing.
			if (seen(requests, cid)) {
				stats.duplicateBlockRequests++;
				stats.duplicateRequestCidBytes += Buffer.byteLength(cid);
			}
		},
		response({ cid, bytes }) {
			stats.receivedBlockResponses++;
			stats.receivedBlockBytes += bytes.byteLength;
			const duplicate = seen(responses, cid);
			if (duplicate) {
				stats.duplicateBlockResponses++;
				stats.duplicateResponseBytes += bytes.byteLength;
				stats.duplicatePayloadBytes += bytes.byteLength;
			} else if (duplicate === false && heads.has(cid)) {
				stats.headBlockOverlapCids++;
				stats.duplicatePayloadBytes += bytes.byteLength;
			}
		},
		head(cid, storedSize) {
			stats.receivedHeads++;
			const duplicate = seen(heads, cid);
			if (duplicate) stats.duplicateReceivedHeads++;
			else if (duplicate === false && responses.has(cid))
				stats.headBlockOverlapCids++;
			if (duplicate || (duplicate === false && responses.has(cid)))
				stats.duplicatePayloadBytes += storedSize();
		},
		finish() {
			clearInterval(timer);
			sample();
			return stats;
		},
	};
}

async function worker() {
	const { serialize } = await import("@dao-xyz/borsh");
	const { Peerbit } = await import("peerbit");
	const { Ed25519PublicKey } = await import("@peerbit/crypto");
	const { TimeoutError } = await import("@peerbit/time");
	const { BlockRequest, BlockResponse } = await import("@peerbit/blocks");
	// Keep build outputs out of the TypeScript compiler's input graph.
	const load = (path) => import(`../dist/${path}`);
	const { EventStore } = await load("test/utils/stores/event-store.js");
	const { RequestPersistedEntriesV1 } = await load("src/sync/messages.js");
	const {
		EXCHANGE_HEADS_REPAIR_HINT,
		ExchangeHeadsMessage,
		RawExchangeHeadsMessage,
	} = await load("src/exchange-heads.js");
	const node = await Peerbit.create({
		directory,
		libp2p: { addresses: { listen: ["/ip4/127.0.0.1/tcp/0"] } },
	});
	const identity = node.identity.publicKey.hashcode();
	const store = new EventStore({ id: new Uint8Array(32).fill(17) });
	const log = store.log;
	const open = () =>
		node.open(store, {
			args: {
				replicate: { offset: 0, factor: 1 },
				replicas: { min: 3 },
				timeUntilRoleMaturity: 0,
			},
		});
	const keys = () =>
		node.libp2p
			.getConnections()
			.map((c) => Ed25519PublicKey.fromPeerId(c.remotePeer));
	let counters, expectedPeers;
	const fanout = node.services.fanout;
	let initialProviders;
	const sampleQueue = () => {
		if (!counters) return;
		const stats = counters.stats;
		stats.peakFanoutQueuedBytes = Math.max(
			stats.peakFanoutQueuedBytes ?? 0,
			fanout.getQueuedBytes(),
		);
	};
	// Gauges survive a burst boundary if a previous publish is still pending.
	const historyInFlight = { frames: 0, bytes: 0 };
	const checkTopology = () => {
		const peers = keys();
		assert.equal(peers.length, 2);
		assert.deepEqual(
			new Set(peers.map((key) => key.hashcode())),
			expectedPeers,
		);
		return peers;
	};
	const setup = async (ids) => {
		const start = performance.now();
		expectedPeers = new Set(ids.filter((id) => id !== identity));
		for (const key of checkTopology()) {
			await log.waitForReplicator(key, { roleAge: 0, timeout: setupWaitMs });
			await log.waitForPersistedReceiptPeerReadiness(key, {
				timeout: setupWaitMs,
			});
		}
		assert.deepEqual(await log.getReplicators(), new Set(ids));
		const readyMs = elapsed(start);
		for (const peer of fanout.peers.values())
			peer.addEventListener("queue:outbound", sampleQueue);
		// Count actual request invocations, not logical per-append profile events.
		const request = log.rpc.request.bind(log.rpc);
		log.rpc.request = (message, options) => {
			if (counters && message instanceof RequestPersistedEntriesV1) {
				counters.stats.receiptRPCs++;
				counters.stats.receiptHashes += message.hashes.length;
			}
			return request(message, options);
		};
		const send = log.rpc.send.bind(log.rpc);
		log.rpc.send = (message, options) => {
			if (counters) {
				counters.stats.heads += message.heads?.length ?? 0;
				if (message.message instanceof BlockRequest)
					counters.request(message.message.cid);
				if (message.message instanceof BlockResponse)
					counters.stats.blockBytes += message.message.bytes.length;
			}
			// Count speculative offers once per send, not per recipient. Measure
			// serialized SharedLog frames before RPC/transport wrapping, and hold
			// them in flight through publish, even on cancellation or rejection.
			if (
				options?.isCurrent &&
				(message instanceof ExchangeHeadsMessage ||
					message instanceof RawExchangeHeadsMessage) &&
				!(message.reserved[0] & EXCHANGE_HEADS_REPAIR_HINT)
			) {
				const bytes = serialize(message).byteLength;
				const pending = send(message, options);
				historyInFlight.frames++;
				historyInFlight.bytes += bytes;
				if (counters) {
					const { stats } = counters;
					stats.historyFrames++;
					if (message instanceof RawExchangeHeadsMessage)
						stats.historyRawFrames++;
					stats.historyEntries += message.heads.length;
					stats.historyBytes += bytes;
					stats.historyPeakFrameBytes = Math.max(
						stats.historyPeakFrameBytes,
						bytes,
					);
					stats.historyPeakInFlightFrames = Math.max(
						stats.historyPeakInFlightFrames,
						historyInFlight.frames,
					);
					stats.historyPeakInFlightBytes = Math.max(
						stats.historyPeakInFlightBytes,
						historyInFlight.bytes,
					);
				}
				const release = () => {
					historyInFlight.frames--;
					historyInFlight.bytes -= bytes;
				};
				pending.then(release, release);
				return pending;
			}
			return send(message, options);
		};
		const receive = log.onMessage.bind(log);
		log.onMessage = (message, context) => {
			if (counters) {
				if (message.message instanceof BlockResponse)
					counters.response(message.message);
				// Raw/stash-backed heads expose hash without materializing bytes.
				if (message.heads) {
					for (const head of message.heads)
						counters.head(head.hash ?? head.entry?.hash, () => {
							if (head.hash) return head.bytes.byteLength;
							// The CID is present on the wire, not in the stored block.
							// Avoid mutating a live receive or counting its wrapper.
							const copy = Object.create(head.entry);
							copy.hash = undefined;
							return serialize(copy).byteLength;
						});
				}
			}
			return receive(message, context);
		};
		return readyMs;
	};

	const write = async (offset) => {
		const start = performance.now();
		if (chain) {
			const { entries } = await store.addMany(
				Array.from({ length: count }, (_, i) => value(offset + i)),
			);
			return {
				hashes: entries.map((e) => e.hash),
				wallMs: elapsed(start),
				timeouts: 0,
			};
		}
		let timeouts = 0;
		const times = [];
		const hashes = await Promise.all(
			Array.from({ length: count }, async (_, i) => {
				const t = performance.now();
				try {
					const { entry } = await store.add(value(offset + i), {
						meta: { next: [] },
						delivery: { reliability: "persisted", minAcks: 2 },
					});
					times.push(elapsed(t));
					return entry.hash;
				} catch (error) {
					// Keep the exact local hash: verify all replicas before failing.
					if (
						!error.localCommitSucceeded ||
						!(error.cause instanceof TimeoutError)
					)
						throw error;
					assert.equal(error.committedHashes.length, 1);
					timeouts++;
					return error.committedHashes[0];
				}
			}),
		);
		const wallMs = elapsed(start);
		times.sort((a, b) => a - b);
		return {
			hashes,
			wallMs,
			timeouts,
			confirmedP95Ms: times[Math.ceil(times.length * 0.95) - 1] ?? null,
		};
	};
	const ops = {
		address: () => ({
			identity,
			address: node
				.getMultiaddrs()
				.map((a) => a.toString())
				.find((a) => a.startsWith(`/ip4/${host}/tcp/`)),
		}),
		dial: async (address) =>
			assert(await node.dial(address, { dialTimeoutMs: 15_000 })),
		open: async () => {
			await open();
		},
		setup,
		reset: () => {
			counters = measureBurst(historyInFlight);
			initialProviders = { ...fanout.getProviderControlMetrics() };
			sampleQueue();
		},
		run: async ({ index, burst }) => {
			const target = (burst + 1) * count * writers;
			const start = performance.now();
			const writes =
				index < writers ? write((burst * writers + index) * count) : null;
			const visible = async () => {
				while (log.log.length < target) await delay(15);
				assert.equal(log.log.length, target);
				return elapsed(start);
			};
			const [result, visibleMs] = await Promise.all([writes, visible()]);
			return { visibleMs, ...result };
		},
		stats: () => {
			checkTopology();
			const stats = counters.finish();
			const providers = fanout.getProviderControlMetrics();
			stats.providerControlFrames =
				providers.controlSends - initialProviders.controlSends;
			stats.providerControlBytes =
				providers.controlBytesSent - initialProviders.controlBytesSent;
			counters = undefined;
			return stats;
		},
		verify: async ({ expected, hashes, measureBytes }) => {
			assert.equal(identity, expected);
			await open();
			assert.equal(keys().length, 0);
			const entries = await log.log.toArray();
			assert.equal(entries.length, total);
			const byHash = new Map(entries.map((e) => [e.hash, e]));
			const encodedBytes = measureBytes ? new Array(bursts).fill(0) : undefined;
			for (const [i, hash] of hashes.entries()) {
				const entry = byHash.get(hash);
				assert(entry, `Missing ${hash}`);
				if (encodedBytes) {
					assert(Number.isSafeInteger(entry.size) && entry.size > 0);
					encodedBytes[Math.floor(i / (writers * count))] += entry.size;
				}
				assert.equal((await entry.getPayloadValue()).value, value(i));
				assert.deepEqual(
					[...entry.meta.next],
					chain && i ? [hashes[i - 1]] : [],
				);
			}
			const heads = (await log.log.getHeads(true).all()).map((e) => e.hash);
			if (chain) assert.deepEqual(heads, [hashes.at(-1)]);
			else assert.deepEqual(new Set(heads), new Set(hashes));
			assert.equal(keys().length, 0);
			return { verified: entries.length, heads: heads.length, encodedBytes };
		},
		stop: async () => {
			counters?.finish();
			await node.stop();
		},
	};
	process.on("message", async ({ method, arg }) => {
		try {
			process.send({ data: await ops[method](arg) });
		} catch (error) {
			process.send({ error: error.stack || String(error) });
		}
	});
	process.on("disconnect", () => process.exit(0));
}

// Only one outstanding parent command per child. A stuck startup, convergence,
// verification or clean shutdown fails the run instead of hanging the harness.
function spawn(directory) {
	const child = fork(new URL(import.meta.url), [
		mode,
		n,
		w,
		lag,
		repetitions,
		directory,
	]);
	// IPC disconnect may not emit "close" after manual disconnect. The
	// process exit itself releases the on-disk database locks.
	const exit = new Promise((resolve) => {
		child.once("exit", resolve);
		child.once("error", () => {
			if (!child.pid) resolve();
		});
	});
	const call = (method, arg) =>
		new Promise((resolve, reject) => {
			const finish = (error, data) => {
				clearTimeout(timer);
				child.off("message", reply);
				child.off("exit", closed);
				child.off("error", finish);
				if (error) reject(new Error(`${directory} ${method}: ${error}`));
				else resolve(data);
			};
			const reply = ({ data, error }) => finish(error, data);
			const closed = () => finish("worker exited");
			// Setup performs two sequential readiness checks for each other peer.
			const timeoutMs =
				method === "setup"
					? 4 * setupWaitMs + 5_000
					: method === "run" || method === "verify"
						? 600_000
						: 60_000;
			const timer = setTimeout(() => finish("command timeout"), timeoutMs);
			child.once("message", reply);
			child.once("exit", closed);
			child.once("error", finish);
			child.send({ method, arg }, (error) => {
				if (error) finish(error);
			});
		});
	const close = async () => {
		if (child.connected) child.disconnect();
		const kill = setTimeout(() => child.kill("SIGKILL"), 5_000);
		await exit;
		clearTimeout(kill);
	};
	return { call, close };
}

// Measure both directions of each TCP stream, including framing, encryption,
// repairs and control traffic. Delay chunks in parallel to avoid adding a
// separate RTT per packet, and propagate backpressure in both directions.
async function proxy(address, a, b, links) {
	const port = Number(address.split("/")[4]);
	const sockets = new Set();
	const link = { a, b, up: 0, down: 0 };
	let opens = 0;
	const server = createServer((front) => {
		opens++;
		const back = connect({ host, port });
		for (const [from, to, key] of [
			[front, back, "up"],
			[back, front, "down"],
		]) {
			sockets.add(from);
			from.setNoDelay(true);
			from.on("data", (chunk) => {
				link[key] += chunk.byteLength;
				const forward = () => {
					if (!to.destroyed && !to.write(chunk)) from.pause();
				};
				if (rttMs) setTimeout(forward, rttMs / 2).unref();
				else forward();
			});
			to.on("drain", () => from.resume());
			from.on("error", () => to.destroy());
			from.on("close", () => {
				sockets.delete(from);
				to.destroy();
			});
		}
	});
	links.push({
		reset: () => {
			link.up = link.down = 0;
		},
		snapshot: () => {
			assert.equal(opens, 1);
			assert.equal(sockets.size, 2);
			return { ...link };
		},
		close: () => {
			server.close();
			for (const socket of sockets) socket.destroy();
		},
	});
	server.listen(0, host);
	await once(server, "listening");
	return address.replace(`/tcp/${port}`, `/tcp/${server.address().port}`);
}

async function main() {
	const path = await mkdtemp(join(tmpdir(), "peerbit-three-peer-"));
	const peers = [0, 1, 2];
	const links = [];
	const results = [];
	const hashes = [];
	let ids;
	const readyMs = [];
	const phase = async (run) => {
		const nodes = [];
		const all = (method, arg) =>
			Promise.all(nodes.map((node) => node.call(method, arg)));
		try {
			for (const peer of peers) nodes.push(spawn(join(path, String(peer))));
			const result = await run(nodes, all);
			await all("stop");
			return result;
		} finally {
			await Promise.all(nodes.map((node) => node.close()));
		}
	};
	try {
		try {
			await phase(async (nodes, all) => {
				const addresses = await all("address");
				ids = addresses.map((p) => p.identity);
				assert.equal(new Set(ids).size, 3);
				for (const [a, b] of [
					[0, 1],
					[0, 2],
					[1, 2],
				]) {
					const address = await proxy(addresses[b].address, a, b, links);
					await nodes[a].call("dial", address);
				}
				await all("open");
				if (setupOffsetMs === "serial") {
					for (const node of nodes) readyMs.push(await node.call("setup", ids));
				} else {
					await Promise.all(
						nodes.map(async (node, i) => {
							if (i && setupOffsetMs) await delay(i * setupOffsetMs);
							readyMs[i] = await node.call("setup", ids);
						}),
					);
				}
				await delay(400 + rttMs);
				for (let burst = 0; burst < bursts; burst++) {
					await all("reset");
					for (const link of links) link.reset();
					const runs = await Promise.all(
						nodes.map((node, index) => node.call("run", { index, burst })),
					);
					await delay(150 + rttMs);
					const stats = await all("stats");
					const traffic = links.map((link) => link.snapshot());
					for (const run of runs) {
						hashes.push(...(run.hashes ?? []));
						delete run.hashes;
					}
					results.push({ runs, stats, traffic });
				}
			});
		} finally {
			for (const link of links) link.close();
		}
		assert.equal(hashes.length, total);
		assert.equal(new Set(hashes).size, total);
		const verify = await phase((nodes) =>
			Promise.all(
				nodes.map((node, i) =>
					node.call("verify", {
						expected: ids[i],
						hashes,
						measureBytes: i === 0,
					}),
				),
			),
		);
		// Each writer already has its own entries; two remote copies are useful.
		// The remainder includes control traffic and framing as well as retries.
		for (const [i, result] of results.entries()) {
			const encodedEntryBytes = verify[0].encodedBytes[i];
			const usefulReplicaBytes = encodedEntryBytes * (peers.length - 1);
			const tcpBytes = result.traffic.reduce(
				(sum, link) => sum + link.up + link.down,
				0,
			);
			result.bytes = {
				encodedEntryBytes,
				usefulReplicaBytes,
				tcpBytes,
				tcpExcessBytes: tcpBytes - usefulReplicaBytes,
			};
		}
		delete verify[0].encodedBytes;
		const timeouts = results
			.flatMap((r) => r.runs)
			.reduce((sum, r) => sum + (r.timeouts ?? 0), 0);
		console.log(JSON.stringify({ config, readyMs, results, verify, timeouts }));
		if (timeouts) process.exitCode = 1;
	} catch (error) {
		console.error(JSON.stringify({ config, results, error: String(error) }));
		throw error;
	} finally {
		await rm(path, { recursive: true, force: true });
	}
}

if (directory && process.send) await worker();
else {
	assert(!directory, "Unexpected extra argument");
	await main();
}
