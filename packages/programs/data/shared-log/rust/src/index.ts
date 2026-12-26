export type RangeResolution = "u32" | "u64";

export type NativeReplicationRange = {
	id: string;
	hash: string;
	timestamp: bigint | number | string;
	start1: bigint | number | string;
	end1: bigint | number | string;
	start2: bigint | number | string;
	end2: bigint | number | string;
	width: bigint | number | string;
	mode: number;
};

type SampleOptions = {
	roleAge?: number;
	now?: bigint | number | string;
	onlyIntersecting?: boolean;
	uniqueReplicators?: Iterable<string>;
	peerFilter?: Iterable<string>;
};

type FullReplicaLeaderOptions = {
	roleAge?: number;
	now?: bigint | number | string;
	includeStrict?: boolean;
	peerFilter?: Iterable<string>;
};

type MaturedPeerOptions = {
	roleAge?: number;
	now?: bigint | number | string;
	selfHash: string;
	selfReplicating: boolean;
};

type FindLeaderOptions = {
	roleAge?: number;
	now?: bigint | number | string;
	peerFilter?: Iterable<string>;
	expandPeerFilter?: boolean;
	selfHash?: string;
	selfReplicating?: boolean;
	fullReplicaFallback?: boolean;
	includeStrictFullReplica?: boolean;
};

type LeaderSample = {
	intersecting: boolean;
};

type LeaderPlan = {
	coordinates: Array<number | bigint>;
	leaders: Map<string, LeaderSample>;
};

type LeaderBatchInput = {
	cursors: Iterable<bigint | number | string>;
	replicas: number;
};

type LeaderGidBatchInput = {
	gid: string;
	replicas: number;
};

type LeaderGidHashBatchInput = LeaderGidBatchInput & {
	hash: string;
};

type NativeRangePlannerHandle = {
	len: () => number;
	clear: () => void;
	put: (
		id: string,
		hash: string,
		timestamp: string,
		start1: string,
		end1: string,
		start2: string,
		end2: string,
		width: string,
		mode: number,
	) => void;
	delete: (id: string) => boolean;
	get_samples: (
		cursors: string[],
		roleAgeMs: number,
		now: string,
		onlyIntersecting: boolean,
		uniqueReplicators?: string[],
		peerFilter?: string[],
	) => unknown[];
	find_leaders: (
		cursors: string[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	find_leaders_batch: (
		cursorBatches: string[][],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	find_leaders_for_gid: (
		gid: string,
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_leaders_for_gid: (
		gid: string,
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => [unknown[], unknown[]];
	plan_leaders_for_gids_batch: (
		gids: string[],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_leader_samples_for_gids_batch?: (
		gids: string[],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_local_leaders_for_gids_batch?: (
		hashes: string[],
		gids: string[],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => string[];
	get_full_replica_leaders: (
		replicas: number,
		roleAgeMs: number,
		now: string,
		includeStrict: boolean,
		peerFilter?: string[],
	) => unknown[] | undefined;
	get_routing_full_replica_leaders?: (
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[] | undefined;
	include_matured_peers: (
		peerFilter: string[] | undefined,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		includeSelf: boolean,
	) => unknown[] | undefined;
	full_replica_candidates_for: (
		minReplicas: number,
		selfHash: string,
		includeStrict: boolean,
	) => string[];
	get_grid: (from: string, count: number) => unknown[];
	get_gid_coordinates: (gid: string, count: number) => unknown[];
};

type WasmModule = {
	default: (input?: unknown) => Promise<unknown>;
	initSync: (input?: unknown) => unknown;
	NativeRangePlanner: new (resolution: string) => NativeRangePlannerHandle;
};

let wasmModulePromise: Promise<WasmModule> | undefined;
let wasmInitialized = false;
let wasmInitPromise: Promise<void> | undefined;

const loadWasm = async (): Promise<WasmModule> => {
	if (!wasmModulePromise) {
		// Keep this import lazy, but leave the relative specifier visible to
		// bundlers so they emit the wasm-bindgen glue as a real browser chunk.
		// Node resolves the same path against dist/src/index.js.
		wasmModulePromise = import(
			"../wasm/shared_log_rust.js"
		) as unknown as Promise<WasmModule>;
	}

	const wasm = await wasmModulePromise;
	if (!wasmInitialized) {
		wasmInitPromise ??= (async () => {
			const processLike = (
				globalThis as { process?: { versions?: { node?: string } } }
			).process;
			if (processLike?.versions?.node) {
				const fsPromises = "fs/promises";
				const { readFile } = (await import(
					/* @vite-ignore */ fsPromises
				)) as typeof import("fs/promises");
				const bytes = await readFile(
					new URL("../wasm/shared_log_rust_bg.wasm", import.meta.url),
				);
				wasm.initSync({ module: bytes });
			} else {
				await wasm.default({
					module_or_path: new URL(
						"../wasm/shared_log_rust_bg.wasm",
						import.meta.url,
					),
				});
			}
			wasmInitialized = true;
		})();
	}
	await wasmInitPromise;

	return wasm;
};

const asIntegerString = (value: bigint | number | string) =>
	typeof value === "bigint"
		? value.toString()
		: typeof value === "number"
			? Math.trunc(value).toString()
			: value;

const optionalIterableToArray = <T>(values?: Iterable<T>): T[] | undefined => {
	if (!values) {
		return undefined;
	}
	return Array.isArray(values) ? values : [...values];
};

const rowsToSamples = (rows: unknown[]): Map<string, LeaderSample> => {
	const out = new Map<string, LeaderSample>();
	for (const row of rows) {
		const [hash, intersecting] = row as [string, boolean];
		out.set(hash, { intersecting });
	}
	return out;
};

const rowsToNumbers = (
	resolution: RangeResolution,
	rows: unknown[],
): Array<number | bigint> =>
	rows.map((row) => {
		const value = row as string;
		return resolution === "u64" ? BigInt(value) : Number(value);
	});

const findLeaderArguments = (
	options?: FindLeaderOptions,
): [
	number,
	string,
	string[] | undefined,
	boolean,
	string,
	boolean,
	boolean,
	boolean,
] => [
	options?.roleAge ?? 0,
	asIntegerString(options?.now ?? Date.now()),
	optionalIterableToArray(options?.peerFilter),
	options?.expandPeerFilter === true,
	options?.selfHash ?? "",
	options?.selfReplicating === true,
	options?.fullReplicaFallback === true,
	options?.includeStrictFullReplica !== false,
];

export class SharedLogRangePlanner {
	private constructor(
		private readonly native: NativeRangePlannerHandle,
		private readonly resolution: RangeResolution,
	) {}

	static async create(
		resolution: RangeResolution,
	): Promise<SharedLogRangePlanner> {
		const wasm = await loadWasm();
		return new SharedLogRangePlanner(
			new wasm.NativeRangePlanner(resolution),
			resolution,
		);
	}

	get length(): number {
		return this.native.len();
	}

	clear(): void {
		this.native.clear();
	}

	put(range: NativeReplicationRange): void {
		this.native.put(
			range.id,
			range.hash,
			asIntegerString(range.timestamp),
			asIntegerString(range.start1),
			asIntegerString(range.end1),
			asIntegerString(range.start2),
			asIntegerString(range.end2),
			asIntegerString(range.width),
			range.mode,
		);
	}

	delete(id: string): boolean {
		return this.native.delete(id);
	}

	getSamples(
		cursors: Iterable<bigint | number | string>,
		options?: SampleOptions,
	): Map<string, LeaderSample> {
		const rows = this.native.get_samples(
			[...cursors].map(asIntegerString),
			options?.roleAge ?? 0,
			asIntegerString(options?.now ?? Date.now()),
			options?.onlyIntersecting === true,
			optionalIterableToArray(options?.uniqueReplicators),
			optionalIterableToArray(options?.peerFilter),
		);
		return rowsToSamples(rows);
	}

	findLeaders(
		cursors: Iterable<bigint | number | string>,
		replicas: number,
		options?: FindLeaderOptions,
	): Map<string, LeaderSample> {
		const rows = this.native.find_leaders(
			[...cursors].map(asIntegerString),
			replicas,
			...findLeaderArguments(options),
		);
		return rowsToSamples(rows);
	}

	findLeadersBatch(
		items: Iterable<LeaderBatchInput>,
		options?: FindLeaderOptions,
	): Array<Map<string, LeaderSample>> {
		const cursorBatches: string[][] = [];
		const replicaCounts: number[] = [];
		for (const item of items) {
			cursorBatches.push([...item.cursors].map(asIntegerString));
			replicaCounts.push(item.replicas);
		}

		const rows = this.native.find_leaders_batch(
			cursorBatches,
			replicaCounts,
			...findLeaderArguments(options),
		);
		return rows.map((row) => rowsToSamples(row as unknown[]));
	}

	findLeadersForGid(
		gid: string,
		replicas: number,
		options?: FindLeaderOptions,
	): Map<string, LeaderSample> {
		const rows = this.native.find_leaders_for_gid(
			gid,
			replicas,
			...findLeaderArguments(options),
		);
		return rowsToSamples(rows);
	}

	planLeadersForGid(
		gid: string,
		replicas: number,
		options?: FindLeaderOptions,
	): LeaderPlan {
		const [coordinateRows, leaderRows] = this.native.plan_leaders_for_gid(
			gid,
			replicas,
			...findLeaderArguments(options),
		);
		return {
			coordinates: rowsToNumbers(this.resolution, coordinateRows),
			leaders: rowsToSamples(leaderRows),
		};
	}

	planLeadersForGidsBatch(
		items: Iterable<LeaderGidBatchInput>,
		options?: FindLeaderOptions,
	): LeaderPlan[] {
		const gids: string[] = [];
		const replicaCounts: number[] = [];
		for (const item of items) {
			gids.push(item.gid);
			replicaCounts.push(item.replicas);
		}

		const rows = this.native.plan_leaders_for_gids_batch(
			gids,
			replicaCounts,
			...findLeaderArguments(options),
		);
		return rows.map((row) => {
			const [coordinateRows, leaderRows] = row as [unknown[], unknown[]];
			return {
				coordinates: rowsToNumbers(this.resolution, coordinateRows),
				leaders: rowsToSamples(leaderRows),
			};
		});
	}

	planLeaderSamplesForGidsBatch(
		items: Iterable<LeaderGidBatchInput>,
		options?: FindLeaderOptions,
	): Array<Map<string, LeaderSample>> | undefined {
		if (!this.native.plan_leader_samples_for_gids_batch) {
			return undefined;
		}
		const entries = [...items];
		const rows = this.native.plan_leader_samples_for_gids_batch(
			entries.map((entry) => entry.gid),
			entries.map((entry) => entry.replicas),
			...findLeaderArguments(options),
		);
		return rows.map((row) => rowsToSamples(row as unknown[]));
	}

	planLocalLeaderHashesForGidsBatch(
		items: Iterable<LeaderGidHashBatchInput>,
		options?: FindLeaderOptions,
	): Set<string> | undefined {
		if (!this.native.plan_local_leaders_for_gids_batch) {
			return undefined;
		}
		const hashes: string[] = [];
		const gids: string[] = [];
		const replicaCounts: number[] = [];
		for (const item of items) {
			hashes.push(item.hash);
			gids.push(item.gid);
			replicaCounts.push(item.replicas);
		}
		return new Set(
			this.native.plan_local_leaders_for_gids_batch(
				hashes,
				gids,
				replicaCounts,
				...findLeaderArguments(options),
			),
		);
	}

	getFullReplicaLeaders(
		replicas: number,
		options?: FullReplicaLeaderOptions,
	): Map<string, LeaderSample> | undefined {
		const rows = this.native.get_full_replica_leaders(
			replicas,
			options?.roleAge ?? 0,
			asIntegerString(options?.now ?? Date.now()),
			options?.includeStrict !== false,
			optionalIterableToArray(options?.peerFilter),
		);
		return rows ? rowsToSamples(rows) : undefined;
	}

	getRoutingFullReplicaLeaders(
		replicas: number,
		options?: FindLeaderOptions,
	): Map<string, LeaderSample> | undefined {
		if (!this.native.get_routing_full_replica_leaders) {
			return undefined;
		}
		const rows = this.native.get_routing_full_replica_leaders(
			replicas,
			...findLeaderArguments(options),
		);
		return rows ? rowsToSamples(rows) : undefined;
	}

	includeMaturedPeers(
		peerFilter: Iterable<string> | undefined,
		replicas: number,
		options: MaturedPeerOptions,
	): Set<string> | undefined {
		const peers = this.native.include_matured_peers(
			peerFilter ? [...peerFilter] : undefined,
			replicas,
			options.roleAge ?? 0,
			asIntegerString(options.now ?? Date.now()),
			options.selfHash,
			options.selfReplicating,
		);
		return peers ? new Set(peers as string[]) : undefined;
	}

	/**
	 * This peer and every other one with ranges if there are at most `minReplicas`
	 * of them, so that each can hold every entry, and none otherwise. Without
	 * `includeStrict`, peers with only strict ranges do not count.
	 */
	fullReplicaCandidatesFor(
		minReplicas: number,
		selfHash: string,
		includeStrict = true,
	): string[] {
		return this.native.full_replica_candidates_for(
			minReplicas,
			selfHash,
			includeStrict,
		);
	}

	getGrid(
		from: bigint | number | string,
		count: number,
	): Array<number | bigint> {
		return rowsToNumbers(
			this.resolution,
			this.native.get_grid(asIntegerString(from), count),
		);
	}

	getGidCoordinates(gid: string, count: number): Array<number | bigint> {
		return rowsToNumbers(
			this.resolution,
			this.native.get_gid_coordinates(gid, count),
		);
	}
}

export const createRangePlanner = SharedLogRangePlanner.create;
