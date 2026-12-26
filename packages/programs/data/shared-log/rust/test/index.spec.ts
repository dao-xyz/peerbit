import { expect } from "chai";
import { createRangePlanner } from "../src/index.js";

const range = (properties: {
	id: string;
	hash: string;
	start1: number;
	end1: number;
	timestamp?: bigint;
	mode?: number;
	start2?: number;
	end2?: number;
}) => {
	const start2 = properties.start2 ?? properties.start1;
	const end2 = properties.end2 ?? properties.end1;
	return {
		...properties,
		start2,
		end2,
		width:
			properties.end1 -
			properties.start1 +
			(end2 < properties.end1 ? end2 - start2 : 0),
		timestamp: properties.timestamp ?? 0n,
		mode: properties.mode ?? 0,
	};
};

describe("native shared-log range planner", () => {
	it("returns intersecting leaders", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 10, end1: 20 }));

		expect(planner.getSamples([15], { now: 1_000 })).to.deep.equal(
			new Map([["peer-a", { intersecting: true }]]),
		);
	});

	it("falls back to closest mature non-strict ranges", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 90, end1: 100 }));

		expect(planner.getSamples([50, 75], { now: 1_000 })).to.deep.equal(
			new Map([
				["peer-a", { intersecting: false }],
				["peer-b", { intersecting: false }],
			]),
		);
	});

	it("returns samples in deterministic cursor-major put order", async () => {
		const build = async () => {
			const planner = await createRangePlanner("u32");
			// Put order deliberately disagrees with both hash order and
			// coordinate order so the assertions below pin put order.
			planner.put(range({ id: "c", hash: "peer-c", start1: 40, end1: 60 }));
			planner.put(range({ id: "a", hash: "peer-a", start1: 30, end1: 70 }));
			planner.put(range({ id: "b", hash: "peer-b", start1: 10, end1: 55 }));
			planner.put(range({ id: "d", hash: "peer-d", start1: 90, end1: 100 }));
			return planner;
		};

		const planner = await build();
		const samples = planner.getSamples([50, 95], { now: 1_000 });
		expect([...samples.keys()]).to.deep.equal([
			"peer-c",
			"peer-a",
			"peer-b",
			"peer-d",
		]);

		expect([
			...planner.getSamples([50, 95], { now: 1_000 }).entries(),
		]).to.deep.equal([...samples.entries()]);
		expect([
			...(await build()).getSamples([50, 95], { now: 1_000 }).entries(),
		]).to.deep.equal([...samples.entries()]);
	});

	it("appends fallback samples after intersecting matches", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "d", hash: "peer-d", start1: 90, end1: 100 }));
		planner.put(
			range({
				id: "a",
				hash: "peer-a",
				start1: 75,
				end1: 85,
				timestamp: 950n,
			}),
		);

		expect([
			...planner.getSamples([80], { now: 1_000, roleAge: 100 }).entries(),
		]).to.deep.equal([
			["peer-a", { intersecting: true }],
			["peer-d", { intersecting: false }],
		]);
	});

	it("returns full replica leaders when ranges fit within the replica count", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 90, end1: 100 }));

		expect(planner.getFullReplicaLeaders(2, { now: 1_000 })).to.deep.equal(
			new Map([
				["peer-a", { intersecting: true }],
				["peer-b", { intersecting: true }],
			]),
		);
	});

	it("skips full replica leaders when ranges exceed the replica count", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 90, end1: 100 }));

		expect(planner.getFullReplicaLeaders(1, { now: 1_000 })).to.equal(
			undefined,
		);
	});

	it("returns only routing-safe full replica leaders", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(
			range({
				id: "b",
				hash: "peer-b",
				start1: 90,
				end1: 100,
				mode: 1,
			}),
		);

		const options = {
			now: 1_000,
			peerFilter: ["peer-a"],
			expandPeerFilter: true,
			selfHash: "peer-a",
			selfReplicating: true,
			fullReplicaFallback: true,
		};
		expect(planner.getRoutingFullReplicaLeaders(2, options)).to.deep.equal(
			new Map([
				["peer-a", { intersecting: true }],
				["peer-b", { intersecting: true }],
			]),
		);
		expect(
			planner.getRoutingFullReplicaLeaders(2, {
				...options,
				includeStrictFullReplica: false,
			}),
		).to.equal(undefined);
		expect(
			planner.getRoutingFullReplicaLeaders(2, {
				...options,
				fullReplicaFallback: false,
			}),
		).to.equal(undefined);
	});

	it("honors full replica filters, maturity, and strict fallback options", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(
			range({
				id: "b",
				hash: "peer-b",
				start1: 20,
				end1: 30,
				mode: 1,
			}),
		);
		planner.put(
			range({
				id: "c",
				hash: "peer-c",
				start1: 40,
				end1: 50,
				timestamp: 950n,
			}),
		);

		expect(
			planner.getFullReplicaLeaders(3, {
				now: 1_000,
				roleAge: 100,
				includeStrict: false,
				peerFilter: ["peer-a", "peer-b", "peer-c"],
			}),
		).to.deep.equal(new Map([["peer-a", { intersecting: true }]]));
	});

	for (const includeStrictFullReplica of [false, true]) {
		it(`samples every intersecting young owner for degree three (strict fallback ${includeStrictFullReplica})`, async () => {
			const planner = await createRangePlanner("u32");
			const peers = ["a", "b", "c", "d"];
			for (const [index, hash] of peers.entries()) {
				planner.put(
					range({
						id: hash,
						hash,
						start1: 0,
						end1: 0xffffffff,
						timestamp: index === 0 ? 0n : 950n,
					}),
				);
			}
			const options = {
				now: 1_000,
				roleAge: 100,
				peerFilter: peers,
				fullReplicaFallback: true,
				includeStrictFullReplica,
			};
			const cursors = [10, 20, 30];
			const canonical = planner.getSamples(cursors, options);
			expect([...canonical.keys()]).to.deep.equal(peers);
			expect(planner.getFullReplicaLeaders(3, options)).to.deep.equal(
				new Map([["a", { intersecting: true }]]),
			);
			expect(planner.getRoutingFullReplicaLeaders(3, options)).to.equal(
				undefined,
			);
			expect(planner.findLeaders(cursors, 3, options)).to.deep.equal(canonical);
			expect(
				planner.findLeadersBatch([{ cursors, replicas: 3 }], options),
			).to.deep.equal([canonical]);
			expect(
				planner.planLeaderSamplesForGidsBatch(
					[{ gid: "fresh-full-custodians", replicas: 3 }],
					options,
				),
			).to.deep.equal([canonical]);
			expect(
				planner.planLocalLeaderHashesForGidsBatch(
					[{ hash: "entry", gid: "fresh-full-custodians", replicas: 3 }],
					{ ...options, selfHash: "b", selfReplicating: true },
				),
			).to.deep.equal(new Set(["entry"]));
		});
	}

	it("keeps young nonintersecting owners out of fallback routing", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "a", start1: 0, end1: 50 }));
		planner.put(
			range({ id: "b", hash: "b", start1: 70, end1: 80, timestamp: 950n }),
		);
		const options = { now: 1_000, roleAge: 100, fullReplicaFallback: true };
		const canonical = planner.getSamples([5, 15, 25], options);
		expect([...canonical.keys()]).to.deep.equal(["a"]);
		expect(planner.findLeaders([5, 15, 25], 3, options)).to.deep.equal(
			canonical,
		);
	});

	for (const includeStrictFullReplica of [false, true]) {
		it(`preserves mature strict fallback while sampling young owners (strict fallback ${includeStrictFullReplica})`, async () => {
			const planner = await createRangePlanner("u32");
			planner.put(range({ id: "a", hash: "a", start1: 10, end1: 20, mode: 1 }));
			planner.put(
				range({ id: "b", hash: "b", start1: 40, end1: 60, timestamp: 950n }),
			);
			const options = {
				now: 1_000,
				roleAge: 100,
				fullReplicaFallback: true,
				includeStrictFullReplica,
			};
			for (const intersecting of [false, true]) {
				const cursors = intersecting ? [50, 75] : [70, 75];
				const expected = new Map<string, { intersecting: boolean }>();
				if (includeStrictFullReplica) {
					expected.set("a", { intersecting: false });
				}
				if (intersecting) expected.set("b", { intersecting: true });
				expect(planner.findLeaders(cursors, 2, options)).to.deep.equal(
					expected,
				);
				expect(
					planner.findLeadersBatch([{ cursors, replicas: 2 }], options),
				).to.deep.equal([expected]);
			}
		});
	}

	it("retains complete routing shortcuts for same-owner evidence and explicit filters", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(
			range({
				id: "young-a",
				hash: "a",
				start1: 0,
				end1: 100,
				timestamp: 950n,
			}),
		);
		planner.put(range({ id: "mature-a", hash: "a", start1: 0, end1: 100 }));
		planner.put(
			range({
				id: "young-b",
				hash: "b",
				start1: 0,
				end1: 100,
				timestamp: 950n,
			}),
		);
		const options = {
			now: 1_000,
			roleAge: 100,
			peerFilter: ["a"],
			fullReplicaFallback: true,
		};
		const canonical = planner.getSamples([10, 20, 30], options);
		expect([...canonical.keys()]).to.deep.equal(["a"]);
		expect(planner.getRoutingFullReplicaLeaders(3, options)).to.deep.equal(
			canonical,
		);
		expect(planner.findLeaders([10, 20, 30], 3, options)).to.deep.equal(
			canonical,
		);
	});

	it("expands underfilled peer filters with mature indexed peers", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(
			range({
				id: "b",
				hash: "peer-b",
				start1: 20,
				end1: 30,
				mode: 1,
			}),
		);
		planner.put(
			range({
				id: "c",
				hash: "peer-c",
				start1: 40,
				end1: 50,
				timestamp: 950n,
			}),
		);

		expect(
			planner.includeMaturedPeers(["peer-a"], 1, {
				now: 1_000,
				roleAge: 100,
				selfHash: "peer-self",
				selfReplicating: true,
			}),
		).to.deep.equal(new Set(["peer-a", "peer-b"]));
	});

	it("does not add self to peer filters when self is not replicating", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));

		expect(
			planner.includeMaturedPeers(["peer-a"], 1, {
				now: 1_000,
				selfHash: "peer-b",
				selfReplicating: false,
			}),
		).to.deep.equal(new Set(["peer-a"]));
	});

	it("finds leaders through the combined native path", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));

		expect(
			planner.findLeaders([5], 1, {
				now: 1_000,
				peerFilter: ["peer-a"],
				fullReplicaFallback: false,
			}),
		).to.deep.equal(new Map([["peer-a", { intersecting: true }]]));
	});

	it("uses full replica fallback through the combined native path", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));

		expect(
			planner.findLeaders([5, 75], 2, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		).to.deep.equal(
			new Map([
				["peer-a", { intersecting: true }],
				["peer-b", { intersecting: false }],
			]),
		);
	});

	it("samples intersecting strict ranges excluded from full replica fallback", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(
			range({ id: "writer", hash: "peer-writer", start1: 0, end1: 100 }),
		);
		planner.put(
			range({
				id: "viewer",
				hash: "peer-viewer",
				start1: 0,
				end1: 10,
				mode: 1,
			}),
		);

		expect(
			planner.findLeaders([5, 75], 2, {
				now: 1_000,
				fullReplicaFallback: true,
				includeStrictFullReplica: false,
			}),
		).to.deep.equal(
			new Map([
				["peer-writer", { intersecting: true }],
				["peer-viewer", { intersecting: true }],
			]),
		);
	});

	it("finds hash gid leaders without returning coordinates to TypeScript", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));

		const gid = "entry-gid";
		expect(
			planner.findLeadersForGid(gid, 2, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		).to.deep.equal(
			planner.findLeaders(planner.getGidCoordinates(gid, 2), 2, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		);
	});

	it("plans hash gid coordinates and leaders together", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));

		const gid = "entry-gid";
		const coordinates = planner.getGidCoordinates(gid, 2);
		expect(
			planner.planLeadersForGid(gid, 2, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		).to.deep.equal({
			coordinates,
			leaders: planner.findLeaders(coordinates, 2, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		});
	});

	it("finds persisted-coordinate leaders in one native batch", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));
		planner.put(range({ id: "c", hash: "peer-c", start1: 80, end1: 90 }));

		const items = [
			{ cursors: [5], replicas: 1 },
			{ cursors: [50, 75], replicas: 2 },
		];

		expect(
			planner.findLeadersBatch(items, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		).to.deep.equal(
			items.map((item) =>
				planner.findLeaders(item.cursors, item.replicas, {
					now: 1_000,
					fullReplicaFallback: true,
				}),
			),
		);
	});

	it("plans hash gid coordinates and leaders in one native batch", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));
		planner.put(range({ id: "c", hash: "peer-c", start1: 80, end1: 90 }));

		const items = [
			{ gid: "entry-gid-a", replicas: 1 },
			{ gid: "entry-gid-b", replicas: 2 },
		];

		const plans = planner.planLeadersForGidsBatch(items, {
			now: 1_000,
			fullReplicaFallback: true,
		});
		expect(plans).to.deep.equal(
			items.map((item) =>
				planner.planLeadersForGid(item.gid, item.replicas, {
					now: 1_000,
					fullReplicaFallback: true,
				}),
			),
		);
		expect(
			planner.planLeaderSamplesForGidsBatch(items, {
				now: 1_000,
				fullReplicaFallback: true,
			}),
		).to.deep.equal(plans.map((plan) => plan.leaders));
	});

	it("plans local hash gid leaders without returning leader maps", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));
		planner.put(range({ id: "c", hash: "peer-c", start1: 80, end1: 90 }));

		const items = [
			{ hash: "entry-a", gid: "entry-gid-a", replicas: 1 },
			{ hash: "entry-b", gid: "entry-gid-b", replicas: 2 },
		];

		const expected = new Set<string>();
		const fullPlans = planner.planLeadersForGidsBatch(items, {
			now: 1_000,
			fullReplicaFallback: true,
			selfHash: "peer-a",
			selfReplicating: true,
		});
		for (let i = 0; i < fullPlans.length; i++) {
			if (fullPlans[i]!.leaders.has("peer-a")) {
				expected.add(items[i]!.hash);
			}
		}

		expect(
			planner.planLocalLeaderHashesForGidsBatch(items, {
				now: 1_000,
				fullReplicaFallback: true,
				selfHash: "peer-a",
				selfReplicating: true,
			}),
		).to.deep.equal(expected);
	});

	it("short-circuits and tracks exact full-replica candidates", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "self", hash: "peer-self", start1: 0, end1: 10 }));
		planner.put(range({ id: "a-1", hash: "peer-a", start1: 10, end1: 20 }));
		planner.put(range({ id: "a-2", hash: "peer-a", start1: 20, end1: 30 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 30, end1: 30 }));

		expect(planner.fullReplicaCandidatesFor(2, "peer-self")).to.deep.equal([]);
		expect(planner.fullReplicaCandidatesFor(3, "peer-self")).to.deep.equal([
			"peer-self",
			"peer-a",
			"peer-b",
		]);

		expect(planner.delete("a-1")).equal(true);
		expect(planner.fullReplicaCandidatesFor(2, "peer-self")).to.deep.equal([]);
		expect(planner.delete("a-2")).equal(true);
		expect(planner.fullReplicaCandidatesFor(2, "peer-self")).to.deep.equal([
			"peer-self",
			"peer-b",
		]);
	});

	it("expands peer filters through the combined native path", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 0, end1: 10 }));
		planner.put(range({ id: "b", hash: "peer-b", start1: 20, end1: 30 }));

		expect(
			planner.findLeaders([50, 75], 2, {
				now: 1_000,
				peerFilter: ["peer-a"],
				expandPeerFilter: true,
				selfHash: "peer-self",
				selfReplicating: true,
				fullReplicaFallback: true,
			}),
		).to.deep.equal(
			new Map([
				["peer-a", { intersecting: false }],
				["peer-b", { intersecting: false }],
			]),
		);
	});

	it("honors peer filters and maturity", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(range({ id: "a", hash: "peer-a", start1: 10, end1: 20 }));
		planner.put(
			range({
				id: "b",
				hash: "peer-b",
				start1: 10,
				end1: 20,
				timestamp: 950n,
			}),
		);

		expect(
			planner.getSamples([15], {
				now: 1_000,
				roleAge: 100,
				peerFilter: ["peer-b"],
			}),
		).to.deep.equal(new Map([["peer-b", { intersecting: true }]]));
	});

	it("does not fallback to future ranges", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(
			range({
				id: "a",
				hash: "peer-a",
				start1: 10,
				end1: 20,
				timestamp: 2_000n,
			}),
		);

		expect(planner.getSamples([50], { now: 1_000 })).to.deep.equal(new Map());
	});

	it("supports wrapped ranges", async () => {
		const planner = await createRangePlanner("u32");
		planner.put(
			range({
				id: "a",
				hash: "peer-a",
				start1: 90,
				end1: 100,
				start2: 0,
				end2: 10,
			}),
		);

		expect(planner.getSamples([5], { now: 1_000 })).to.deep.equal(
			new Map([["peer-a", { intersecting: true }]]),
		);
	});

	it("supports u64 cursor values", async () => {
		const planner = await createRangePlanner("u64");
		planner.put({
			id: "a",
			hash: "peer-a",
			timestamp: 0n,
			start1: 10n,
			end1: 20n,
			start2: 10n,
			end2: 20n,
			width: 10n,
			mode: 0,
		});

		expect(planner.getSamples([15n], { now: 1_000n })).to.deep.equal(
			new Map([["peer-a", { intersecting: true }]]),
		);
	});

	it("creates u32 coordinate grids", async () => {
		const planner = await createRangePlanner("u32");
		const max = 4_294_967_295;
		const from = 100;

		expect(planner.getGrid(from, 3)).to.deep.equal([
			from,
			Math.round(from + max / 3) % max,
			Math.round(from + (2 * max) / 3) % max,
		]);
	});

	it("creates u64 coordinate grids", async () => {
		const planner = await createRangePlanner("u64");
		const max = 18_446_744_073_709_551_615n;
		const from = 100n;

		expect(planner.getGrid(from, 3)).to.deep.equal([
			from,
			(from + max / 3n) % max,
			(from + (2n * max) / 3n) % max,
		]);
	});
});
