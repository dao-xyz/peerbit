// One private stdio control channel per machine. No control port or shell RPC.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import {
	mkdtemp,
	open,
	readFile,
	readdir,
	rm,
	stat,
	statfs,
} from "node:fs/promises";
import { isIPv4 } from "node:net";
import { hostname, tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { createInterface } from "node:readline";
import { checkConfig, summary } from "./common.mjs";

export function checkHost(host, local) {
	assert(isIPv4(host));
	const [a, b] = host.split(".").map(Number);
	assert(
		local
			? host === "127.0.0.1"
			: a === 10 ||
					(a === 192 && b === 168) ||
					(a === 172 && b >= 16 && b <= 31),
		"use a private test interface",
	);
}

async function metadata(dir, config) {
	const hash = createHash("sha256");
	for (const path of [
		"common.mjs",
		"worker.mjs",
		"endpoint.mjs",
		"../../dist/benchmark/shared-fs-fixture.js",
		"../../dist/src/program.js",
		"../../../../shared-log/dist/src/index.js",
	]) {
		hash.update(await readFile(new URL(path, import.meta.url)));
	}
	const fs = await statfs(dir);
	assert(
		fs.bavail * fs.bsize > config.count * config.bytes * 6 + 64 * 1024 * 1024,
		"low scratch space",
	);
	return {
		// Avoid logging system hostnames. A distinct hostname is not proof of distinct hardware.
		hostTag: createHash("sha256")
			.update(config.id + hostname())
			.digest("hex")
			.slice(0, 20),
		build: hash.digest("hex"),
		node: process.version,
		platform: process.platform,
		arch: process.arch,
		device: (await stat(dir)).dev,
		fsType: fs.type,
	};
}

async function diskProbe(root) {
	const file = await open(join(root, "probe"), "wx", 0o600);
	const bytes = Buffer.alloc(64 * 1024);
	const times = [];
	try {
		for (let i = 0; i < 24; i++) {
			bytes.writeUInt32LE(i);
			const start = performance.now();
			await file.writeFile(bytes);
			await file.sync();
			times.push(performance.now() - start);
		}
	} finally {
		await file.close();
	}
	return summary(times);
}

async function allocatedBytes(dir) {
	let bytes = 0;
	for (const entry of await readdir(dir, { withFileTypes: true })) {
		const path = join(dir, entry.name);
		if (entry.isDirectory()) bytes += await allocatedBytes(path);
		if (entry.isFile()) bytes += (await stat(path)).blocks * 512;
	}
	return bytes;
}

async function serveWorker() {
	const { createWorker } = await import("./worker.mjs");
	let worker;
	process.on("disconnect", () => process.exit(1));
	process.on("message", async ({ method, arg }) => {
		try {
			if (method === "init") worker = await createWorker(arg);
			const value =
				method === "init" ? await worker.address() : await worker[method](arg);
			process.send({ value }, () => {
				if (method === "stop") process.exit(0);
			});
		} catch (e) {
			process.send({ error: String(e.stack) });
		}
	});
}

function startChild() {
	const child = fork(new URL("./endpoint.mjs", import.meta.url), ["child"], {
		stdio: ["ignore", 2, 2, "ipc"],
	});
	let pending;
	const terminate = () => child.kill("SIGKILL");
	const exited = once(child, "exit");
	child.on("exit", () => pending?.reject(new Error("worker exited early")));
	child.on("message", ({ value, error }) => {
		if (error) pending.reject(new Error(error));
		else pending.resolve(value);
		pending = undefined;
	});
	const call = (method, arg) =>
		new Promise((resolve, reject) => {
			assert(!pending && child.connected);
			pending = { resolve, reject };
			child.send({ method, arg });
		});
	return {
		call,
		terminate,
		async finish(crash) {
			if (crash) child.kill("SIGKILL");
			else await call("stop");
			const [code, signal] = await exited;
			if (crash) assert.equal(signal, "SIGKILL");
			else assert.equal(code, 0);
		},
	};
}

async function serveEndpoint() {
	let root, options, child;
	const send = (data) => process.stdout.write(JSON.stringify(data) + "\n");
	const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
	let ended = false;
	input.once("close", () => {
		ended = true;
		child?.terminate();
	});
	const begin = () => {
		assert(!ended, "control channel closed");
		return startChild();
	};
	const cleanup = async () => {
		if (child) await child.finish(true).catch(() => {});
		if (root) await rm(root, { recursive: true, force: true });
	};
	const handle = async (method, arg) => {
		if (method === "start") {
			assert(!root);
			const { config, index, host, port, local, scratch } = arg;
			checkConfig(config);
			checkHost(host, local);
			assert([0, 1, 2].includes(index));
			const base = scratch ?? tmpdir();
			assert(isAbsolute(base));
			root = await mkdtemp(join(base, "peerbit-three-host-"));
			options = { config, index, host, port, directory: join(root, "store") };
			const info = await metadata(root, config);
			const syncMs = await diskProbe(root);
			child = begin();
			return { ...info, syncMs, ...(await child.call("init", options)) };
		}
		assert(child);
		if (method === "clock") return Date.now();
		if (method === "reopen") {
			await child.finish(options.config.crash);
			child = undefined;
			const diskBytes = await allocatedBytes(options.directory);
			child = begin();
			const reopened = await child.call("init", { ...options, offline: true });
			const result = await child.call("verify", arg);
			return { ...reopened, diskBytes, ...result };
		}
		assert(["dial", "open", "ready", "rtt", "run", "stats"].includes(method));
		return child.call(method, arg);
	};
	try {
		for await (const line of input) {
			const { method, arg } = JSON.parse(line);
			if (method === "finish") {
				await child.finish(false);
				child = undefined;
				break;
			}
			const timer = setTimeout(() => child?.terminate(), 600_000);
			try {
				send({ value: await handle(method, arg) });
			} finally {
				clearTimeout(timer);
			}
		}
	} finally {
		await cleanup();
	}
	input.close();
	process.stdin.destroy();
}

if (process.argv[2] === "child" && process.send) await serveWorker();
if (process.argv[2] === "endpoint") {
	try {
		await serveEndpoint();
	} catch (e) {
		process.stdin.destroy();
		process.stdout.write(JSON.stringify({ error: e.stack }) + "\n");
		process.exitCode = 1;
	}
}
