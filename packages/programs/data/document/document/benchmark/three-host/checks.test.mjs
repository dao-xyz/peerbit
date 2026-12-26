import assert from "node:assert/strict";
import { test } from "node:test";
import {
	checkConfig,
	checkResults,
	expectedParent,
	makeDocument,
	writers,
} from "./common.mjs";
import { targets, timing } from "./run.mjs";

const config = checkConfig({
	kind: "linked",
	id: "a".repeat(64),
	count: 4,
	width: 2,
	batch: 1,
	bytes: 1024,
	wire: "plain",
	lag: 0,
	crash: false,
});
const ids = [0, 1, 2];

test("chain keys repeat, payload and previous hash change by version", () => {
	const a = makeDocument(config, 0, 1);
	const b = makeDocument(config, 0, 3);
	assert.equal(a.id, b.id);
	assert.notDeepEqual(a.bytes, b.bytes);
	assert.notEqual(a.id, makeDocument(config, 1, 1).id);
	assert.equal(expectedParent(config, 1), null);
	assert.equal(expectedParent(config, 3), 1);
	assert.equal(expectedParent({ ...config, kind: "chunks" }, 3), null);
	for (const bad of [
		{ width: 0 },
		{ count: 5 },
		{ count: 2 },
		{ batch: 2 },
		{ bytes: 13 },
		{ lag: -1 },
		{ bytes: 2 ** 21 },
	]) {
		assert.throws(() => checkConfig({ ...config, ...bad }));
	}
});

test("reject a swapped or repeated hash even if the global count matches", () => {
	const writes = ids.map((i) => ({
		hashes: [0, 1, 2, 3].map((n) => i + ":" + n),
		latenciesMs: [100, 100, 10, 20],
		wallMs: 150,
		startAt: 1,
	}));
	const stats = ids.map((i) => ({
		confirmed: ids.map((j) => (i === j ? [] : writes[i].hashes.slice())),
		received: ids.map((j) =>
			i === j ? [] : writes[j].hashes.map((h) => [h, 3]),
		),
		connections: 2,
	}));
	const valid = checkResults(config, writes, stats);
	assert.equal(valid.remoteConfirmations, 24);
	assert.equal(valid.updateMs.p95, 20);
	for (const mutate of [
		(s) => (s[1].confirmed[2][1] = "1:0"),
		(s) => (s[1].received[2][0][0] = "1:0"),
		(s) => (s[0].received[2][0][1] = NaN),
		(s) => (s[1].connections = 1),
	]) {
		const copy = structuredClone(stats);
		mutate(copy);
		assert.throws(() => checkResults(config, writes, copy));
	}
});

test("local default is loopback only; private inventory needs three distinct host and disk declarations", () => {
	assert(targets().every((t) => t.host === "127.0.0.1"));
	const hosts = ids.map((i) => ({
		alias: "bench" + i,
		host: "192.168.10." + (10 + i),
		disk: "local" + i,
		port: 9700,
		workspace: "/opt/peerbit",
		scratch: "/var/tmp",
		node: "/usr/bin/node",
	}));
	assert.equal(targets(hosts).length, 3);
	for (const bad of [
		{ alias: "-o" },
		{ node: "/bin/node -e" },
		{ host: "0.0.0.0" },
		{ host: "127.0.0.1" },
		{ disk: "local2" },
		{ host: hosts[1].host },
	]) {
		assert.throws(() => targets([{ ...hosts[0], ...bad }, ...hosts.slice(1)]));
	}
});

test("isolate edits from bulk, count slow completions and verify passive replicas", () => {
	const clocks = ids.map(() => ({ offset: 0, uncertaintyMs: 1 }));
	for (const kind of ["edit-only", "bulk-only", "concurrent"]) {
		const cfg = checkConfig({
			...config,
			kind,
			edits: 4,
			bytes: 65536,
			batch: 2,
		});
		const profiles = writers(cfg);
		assert.deepEqual(
			profiles.map((c) => c.count),
			[
				kind === "bulk-only" ? 0 : 4,
				...(kind === "edit-only" ? [0, 0] : [4, 4]),
			],
		);
		const writes = profiles.map(({ count }, i) => ({
			hashes: Array.from({ length: count }, (_, j) => i + ":" + j),
			startAt: i === 0 ? 0 : 10,
			latenciesMs: !count ? [] : i === 0 ? [5, 15, 100, 10] : [80, 100],
			issuedMs: i === 0 ? [0, 5, 20, 120] : undefined,
			wallMs: !count ? 0.1 : i === 0 ? 130 : 100,
		}));
		const stats = ids.map((i) => ({
			confirmed: ids.map((j) => (i === j ? [] : writes[i].hashes.slice())),
			received: ids.map((j) =>
				i === j ? [] : writes[j].hashes.map((h) => [h, j === 0 ? 200 : 8]),
			),
			connections: 2,
		}));
		const result = checkResults(cfg, writes, stats);
		timing(cfg, writes, stats, clocks, result);
		assert.equal(result.remoteConfirmations, result.confirmedWrites * 2);
		assert.equal(result.bulkPerSecond, kind === "edit-only" ? undefined : 80);
		assert.equal(
			result.bulkReceiverMs?.p95,
			kind === "edit-only" ? undefined : 8,
		);
		assert.deepEqual(
			result.editIndices,
			kind === "bulk-only" ? undefined : kind === "edit-only" ? [1, 2, 3] : [2],
		);
		assert.equal(result.updateMs?.p95, kind === "bulk-only" ? undefined : 100);
		if (kind === "concurrent") {
			writes[0].issuedMs = [0, 5, 19, 120];
			assert.throws(
				() => timing(cfg, writes, stats, clocks, result),
				/overlapping serial edits/,
			);
			writes[0].issuedMs = [0, 5, 120, 220];
			writes[0].wallMs = 230;
			assert.throws(
				() => timing(cfg, writes, stats, clocks, result),
				/no edits issued/,
			);
		} else {
			const [sender, passive] = kind === "bulk-only" ? [1, 0] : [0, 1];
			stats[passive].received[sender].pop();
			assert.throws(() => checkResults(cfg, writes, stats));
		}
	}
	for (const edits of [undefined, 0, 1, 1.5, 8193]) {
		assert.throws(() => checkConfig({ ...config, kind: "concurrent", edits }));
	}
	assert.throws(() => checkConfig({ ...config, edits: 4 }));
});
