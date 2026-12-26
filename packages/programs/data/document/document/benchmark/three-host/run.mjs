// Run from the workspace root after building. See README.md for configuration.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { checkConfig, checkResults, summary, writers } from "./common.mjs";
import { checkHost } from "./endpoint.mjs";
import { delayLink } from "./loopback.mjs";

const endpoint = fileURLToPath(new URL("./endpoint.mjs", import.meta.url));
const distinct = (items) => assert.equal(new Set(items).size, items.length);

export function targets(inventory) {
	if (inventory === undefined)
		return [0, 1, 2].map(() => ({ host: "127.0.0.1", port: 0 }));
	assert(Array.isArray(inventory) && inventory.length === 3);
	for (const target of inventory) {
		const { alias, host, port, workspace, scratch, disk, node } = target;
		assert.deepEqual(Object.keys(target).sort(), [
			"alias",
			"disk",
			"host",
			"node",
			"port",
			"scratch",
			"workspace",
		]);
		assert.match(alias, /^[a-zA-Z0-9][a-zA-Z0-9._-]*$/);
		for (const path of [workspace, scratch, node]) {
			assert.match(path, /^\/[a-zA-Z0-9_./-]+$/);
			assert(!path.split("/").includes(".."));
		}
		assert.match(disk, /^[a-zA-Z0-9_-]+$/);
		assert(Number.isInteger(port) && port >= 1024 && port < 65536);
		checkHost(host, false);
	}
	for (const field of ["alias", "host", "disk"])
		distinct(inventory.map((x) => x[field]));
	return inventory;
}

function launch(target) {
	const { alias, workspace, node } = target;
	const proc = alias
		? spawn(
				"ssh",
				[
					"-T",
					"-o",
					"BatchMode=yes",
					"-o",
					"StrictHostKeyChecking=yes",
					"-o",
					"ConnectTimeout=15",
					"-o",
					"ClearAllForwardings=yes",
					"--",
					alias,
					node,
					workspace +
						"/packages/programs/data/document/document/benchmark/three-host/endpoint.mjs",
					"endpoint",
				],
				{ stdio: ["pipe", "pipe", "inherit"] },
			)
		: spawn(process.execPath, [endpoint, "endpoint"], {
				stdio: ["pipe", "pipe", "inherit"],
			});
	const lines = createInterface({ input: proc.stdout, crlfDelay: Infinity })[
		Symbol.asyncIterator
	]();
	const done = once(proc, "close");
	void done.catch(() => {});
	proc.stdin.on("error", () => {}); // stdout EOF also rejects pending calls
	async function call(method, arg) {
		assert(proc.exitCode === null && proc.stdin.writable);
		const timeout = setTimeout(() => proc.kill("SIGKILL"), 660_000);
		try {
			proc.stdin.write(JSON.stringify({ method, arg }) + "\n");
			const line = await lines.next();
			assert(!line.done, "benchmark endpoint closed during " + method);
			const { value, error } = JSON.parse(line.value);
			if (error) throw new Error(error);
			return value;
		} finally {
			clearTimeout(timeout);
		}
	}
	return {
		call,
		async close(success) {
			const timeout = setTimeout(() => proc.kill("SIGKILL"), 30_000);
			try {
				if (success) proc.stdin.write('{"method":"finish"}\n');
				else proc.stdin.end();
				const [code] = await done;
				if (success) assert.equal(code, 0);
			} finally {
				clearTimeout(timeout);
				proc.stdin.end();
			}
		},
	};
}

// Midpoint estimate for scheduling only. Receiver timings never use this clock.
async function calibrate(peer) {
	let best;
	for (let i = 0; i < 7; i++) {
		const before = Date.now();
		const remote = await peer.call("clock");
		const after = Date.now();
		assert(after >= before, "controller clock moved backwards");
		const uncertaintyMs = 1 + (after - before) / 2;
		if (!best || uncertaintyMs < best.uncertaintyMs)
			best = { offset: remote - (after + before) / 2, uncertaintyMs };
	}
	return best;
}

// Use only active writers for overlap. Bound start times in both directions:
// a late edit counts even if its completion falls outside the bulk window.
export function timing(config, writes, stats, clocks, result) {
	const active = writes.flatMap((w, i) => (w.hashes.length ? [i] : []));
	const start = writes.map((w, i) => w.startAt - clocks[i].offset);
	const end = writes.map((w, i) => start[i] + w.wallMs);
	const span = (ids) =>
		Math.max(...ids.map((i) => end[i])) - Math.min(...ids.map((i) => start[i]));
	const left = Math.max(
		...active.map((i) => start[i] + clocks[i].uncertaintyMs),
	);
	const right = Math.min(
		...active.map((i) => end[i] - clocks[i].uncertaintyMs),
	);
	const overlapMs = right - left;
	assert(
		overlapMs > 0.8 * Math.min(...active.map((i) => writes[i].wallMs)),
		"insufficient writer overlap",
	);
	result.makespanRate = (1000 * result.confirmedWrites) / span(active);
	if (config.edits !== undefined) {
		const [editor, a, b] = writes;
		if (a.hashes.length) {
			result.bulkPerSecond =
				(1000 * (a.hashes.length + b.hashes.length)) / span([1, 2]);
			result.bulkReceiverMs = summary(
				stats.flatMap((s) =>
					s.received
						.slice(1)
						.flat()
						.map(([, ms]) => ms),
				),
			);
		}
		if (editor.hashes.length) {
			const { issuedMs, latenciesMs } = editor;
			assert.equal(issuedMs.length, latenciesMs.length);
			const slack = clocks[0].uncertaintyMs;
			const first = Math.max(
				...[1, 2].map((i) => start[i] + clocks[i].uncertaintyMs),
			);
			const last = Math.min(
				...[1, 2].map((i) => end[i] - clocks[i].uncertaintyMs),
			);
			const indices = [];
			let previousEnd = 0;
			for (const [i, t] of issuedMs.entries()) {
				assert(t + 0.001 >= previousEnd, "overlapping serial edits");
				previousEnd = t + latenciesMs[i];
				assert(
					Number.isFinite(t) && t >= 0 && previousEnd <= editor.wallMs + 0.001,
				);
				if (
					i > 0 &&
					(!a.hashes.length ||
						(start[0] + t - slack >= first && start[0] + t + slack < last))
				)
					indices.push(i);
			}
			assert(indices.length, "no edits issued during uploads");
			result.editIndices = indices;
			result.updateMs = summary(indices.map((i) => latenciesMs[i]));
		}
	}
	return {
		spreadMs:
			Math.max(...active.map((i) => start[i])) -
			Math.min(...active.map((i) => start[i])),
		overlapMs,
	};
}

async function run(input) {
	assert(
		input &&
			typeof input === "object" &&
			!Array.isArray(input) &&
			!("id" in input),
	);
	const { inventory, ...params } = input;
	const hosts = targets(inventory);
	const local = inventory === undefined;
	const kind = params.kind ?? "chunks";
	const config = checkConfig({
		kind,
		width: 4,
		batch: kind === "linked" ? 1 : 4,
		count: kind === "linked" ? 192 : 768,
		bytes: kind === "linked" ? 1024 : 65536,
		wire: "plain",
		lag: local ? 50 : 0,
		crash: false,
		...params,
		id: randomBytes(32).toString("hex"),
	});
	if (!local) assert.equal(config.lag, 0);
	const peers = hosts.map(launch);
	const links = [];
	const all = (method, arg) =>
		Promise.all(peers.map((peer) => peer.call(method, arg)));
	let success = false;
	try {
		const info = await Promise.all(
			peers.map((peer, index) => {
				const { host, port, scratch } = hosts[index];
				return peer.call("start", {
					config,
					index,
					host,
					port,
					local,
					scratch,
				});
			}),
		);
		const ids = info.map((p) => p.id);
		distinct(ids);
		if (!local) distinct(info.map((p) => p.hostTag));
		for (const p of info) {
			assert.equal(p.build, info[0].build);
			assert.equal(p.node, info[0].node);
		}
		for (const [a, b] of [
			[0, 1],
			[0, 2],
			[1, 2],
		]) {
			let addr = info[b].addr;
			if (local && config.lag) {
				const link = await delayLink(addr, config.lag);
				links.push(link);
				addr = link.addr;
			}
			await peers[a].call("dial", addr);
		}
		await all("open");
		await all("ready", ids);
		const rtt = await all("rtt");
		const rttMs = rtt.map((row, i) =>
			row.map((samples, j) => (i === j ? null : summary(samples))),
		);
		const clocks = await Promise.all(peers.map(calibrate));
		const when =
			Date.now() +
			Math.max(500, 10 * Math.max(...clocks.map((c) => c.uncertaintyMs)));
		const before = links.map((link) => link.stats().bytes);
		const writes = await Promise.all(
			peers.map((peer, i) =>
				peer.call("run", Math.round(when + clocks[i].offset)),
			),
		);
		const stats = await all("stats");
		const result = checkResults(config, writes, stats);
		const tcpBytes = links.map((link, i) => {
			const { opens, bytes } = link.stats();
			assert.equal(opens, 1);
			return bytes - before[i];
		});
		const { overlapMs, spreadMs } = timing(
			config,
			writes,
			stats,
			clocks,
			result,
		);
		const profiles = writers(config);
		const verified = await all("reopen", {
			ids,
			writes: writes.map(({ hashes }) => ({ hashes })),
		});
		for (const [i, v] of verified.entries()) {
			assert.equal(v.id, ids[i]);
			assert.equal(v.records, result.confirmedWrites);
			assert.equal(
				v.heads,
				profiles.reduce(
					(sum, c) =>
						sum + (c.kind === "linked" ? Math.min(c.width, c.count) : c.count),
					0,
				),
			);
			assert.equal(v.edges, v.records - v.heads);
		}
		success = true;
		return {
			mode: local ? "single-host" : "operator-inventory",
			config,
			info,
			rttMs,
			clocks,
			spreadMs,
			overlapMs,
			result,
			tcpBytes,
			writes,
			stats,
			verified,
		};
	} finally {
		await Promise.all(links.map((l) => l.close()));
		await Promise.all(peers.map((p) => p.close(success)));
	}
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
	const input = process.argv[2]
		? JSON.parse(await readFile(process.argv[2], "utf8"))
		: {};
	const result = await run(input);
	console.log(JSON.stringify(result));
}
