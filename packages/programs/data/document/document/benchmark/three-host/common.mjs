import assert from "node:assert/strict";
import { FsDocument } from "../../dist/benchmark/shared-fs-fixture.js";

export function checkConfig(config) {
	const { id, kind, count, width, batch, bytes, wire, lag, crash } = config;
	for (const key of Object.keys(config))
		assert(
			[
				"id",
				"kind",
				"count",
				"width",
				"batch",
				"bytes",
				"wire",
				"lag",
				"crash",
			].includes(key),
			"unknown configuration key: " + key,
		);
	assert.match(id, /^[a-f0-9]{64}$/);
	assert(["chunks", "linked"].includes(kind));
	assert(["plain", "raw", "mixed"].includes(wire));
	assert([count, width, batch, bytes, lag].every(Number.isSafeInteger));
	assert(width >= 1 && width <= 32 && batch >= 1 && batch <= 32);
	assert(
		count >= width * batch && count % (width * batch) === 0 && count <= 8192,
	);
	assert(
		bytes >= 8 &&
			bytes % 4 === 0 &&
			bytes <= 1024 * 1024 &&
			count * bytes <= 128 * 1024 * 1024,
	);
	assert(kind !== "linked" || (batch === 1 && count >= width * 2));
	assert(lag >= 0 && lag <= 500);
	assert.equal(typeof crash, "boolean");
	return config;
}

export function expectedParent(config, offset) {
	return config.kind === "linked" && offset >= config.width
		? offset - config.width
		: null;
}

// Deterministic low-compressibility fixture. Independent of run ID for paired comparisons.
export function makeDocument(config, writer, offset) {
	const key = config.kind === "linked" ? offset % config.width : offset;
	const bytes = new Uint8Array(config.bytes);
	const view = new DataView(bytes.buffer);
	let state = Math.imul(1 + writer * config.count + offset, 0x9e3779b1);
	for (let i = 0; i < bytes.length; i += 4) {
		state ^= state << 13;
		state ^= state >>> 17;
		state ^= state << 5;
		view.setUint32(i, state, true);
	}
	return new FsDocument({
		id: "chunk:/writer-" + writer + "/file-" + key,
		kind: "chunk",
		bytes,
	});
}

export function summary(samples) {
	assert(
		samples.length > 0 && samples.every((t) => Number.isFinite(t) && t >= 0),
	);
	const sorted = samples.toSorted((a, b) => a - b);
	const percentile = (p) => sorted[Math.ceil(p * sorted.length) - 1];
	return {
		n: samples.length,
		median: percentile(0.5),
		p95: percentile(0.95),
		p99: percentile(0.99),
		max: sorted.at(-1),
	};
}

export function checkResults(config, writes, stats) {
	const { count, batch, kind, width } = config;
	assert.equal(writes.length, 3);
	assert.equal(stats.length, 3);
	const timing = [];
	const allHashes = writes.flatMap((w) => w.hashes);
	assert(allHashes.every((h) => typeof h === "string" && h.length > 0));
	assert.equal(new Set(allHashes).size, 3 * count);
	for (const [writer, w] of writes.entries()) {
		assert.equal(w.hashes.length, count);
		assert(
			w.wallMs > 0 && Number.isFinite(w.wallMs) && Number.isFinite(w.startAt),
		);
		assert.equal(w.latenciesMs.length, count / batch);
		assert.equal(stats[writer].connections, 2);
		assert.equal(stats[writer].confirmed.length, 3);
		assert.equal(stats[writer].received.length, 3);
		for (const [target, remote] of stats.entries()) {
			const expected = target === writer ? [] : w.hashes;
			const confirmed = stats[writer].confirmed[target];
			const received = remote.received[writer];
			const route = "writer " + writer + " → owner " + target;
			assert.equal(confirmed.length, expected.length, route);
			assert.equal(received.length, expected.length, route);
			assert.deepEqual(new Set(confirmed), new Set(expected), route);
			assert.deepEqual(
				new Set(received.map(([hash]) => hash)),
				new Set(expected),
				route,
			);
			for (const [, ms] of received) timing.push(ms);
		}
	}
	return {
		confirmedWrites: count * 3,
		remoteConfirmations: timing.length,
		receiverMs: summary(timing),
		perReceiverMs: stats.map((s) =>
			summary(s.received.flat().map(([, ms]) => ms)),
		),
		callerMs: summary(writes.flatMap((w) => w.latenciesMs)),
		...(kind === "linked"
			? { updateMs: summary(writes.flatMap((w) => w.latenciesMs.slice(width))) }
			: {}),
		writesPerSecond: (3000 * count) / Math.max(...writes.map((w) => w.wallMs)),
	};
}
