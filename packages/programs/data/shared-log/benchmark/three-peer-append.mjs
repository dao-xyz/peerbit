// From a built @peerbit/shared-log, run a fresh three-peer TCP mesh:
//   node benchmark/three-peer-append.mjs log 128 3 0 3
//   node benchmark/three-peer-append.mjs chain 128 1 40 3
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
const config = { mode, count, writers, rttMs, bursts };
const host = "127.0.0.1";
const value = (i) => String(i).padEnd(1024, "x");
const elapsed = (start) => Math.round((performance.now() - start) * 10) / 10;

async function worker() {
	const { Peerbit } = await import("peerbit");
	const { Ed25519PublicKey } = await import("@peerbit/crypto");
	const { TimeoutError } = await import("@peerbit/time");
	const { BlockRequest, BlockResponse } = await import("@peerbit/blocks");
	// Keep build outputs out of the TypeScript compiler's input graph.
	const load = (path) => import(`../dist/${path}`);
	const { EventStore } = await load("test/utils/stores/event-store.js");
	const { RequestPersistedEntriesV1 } = await load("src/sync/simple.js");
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
		expectedPeers = new Set(ids.filter((id) => id !== identity));
		for (const key of checkTopology()) {
			await log.waitForReplicator(key, { roleAge: 0, timeout: 15_000 });
			await log.waitForPersistedReceiptPeerReadiness(key, { timeout: 15_000 });
		}
		assert.deepEqual(await log.getReplicators(), new Set(ids));
		// Count actual request invocations, not logical per-append profile events.
		const request = log.rpc.request.bind(log.rpc);
		log.rpc.request = (message, options) => {
			if (counters && message instanceof RequestPersistedEntriesV1) {
				counters.receiptRPCs++;
				counters.receiptHashes += message.hashes.length;
			}
			return request(message, options);
		};
		const send = log.rpc.send.bind(log.rpc);
		log.rpc.send = (message, options) => {
			if (counters) {
				counters.heads += message.heads?.length ?? 0;
				if (message.message instanceof BlockRequest) counters.blockRequests++;
				if (message.message instanceof BlockResponse)
					counters.blockBytes += message.message.bytes.length;
			}
			return send(message, options);
		};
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
			counters = {
				receiptRPCs: 0,
				receiptHashes: 0,
				heads: 0,
				blockRequests: 0,
				blockBytes: 0,
			};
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
			return counters;
		},
		verify: async ({ expected, hashes }) => {
			assert.equal(identity, expected);
			await open();
			assert.equal(keys().length, 0);
			const entries = await log.log.toArray();
			assert.equal(entries.length, total);
			const byHash = new Map(entries.map((e) => [e.hash, e]));
			for (const [i, hash] of hashes.entries()) {
				const entry = byHash.get(hash);
				assert(entry, `Missing ${hash}`);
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
			return { verified: entries.length, heads: heads.length };
		},
		stop: async () => {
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
			const timer = setTimeout(() => finish("command timeout"), 60_000);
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
				await all("setup", ids);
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
					node.call("verify", { expected: ids[i], hashes }),
				),
			),
		);
		const timeouts = results
			.flatMap((r) => r.runs)
			.reduce((sum, r) => sum + (r.timeouts ?? 0), 0);
		console.log(JSON.stringify({ config, results, verify, timeouts }));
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
