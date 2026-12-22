import { deserialize, serialize } from "@dao-xyz/borsh";
import { type Blocks, type GetOptions } from "@peerbit/blocks-interface";
import { Cache } from "@peerbit/cache";
import { DecryptedThing, type PublicSignKey } from "@peerbit/crypto";
import {
	BoolQuery,
	type Index,
	type IndexedResults,
	Not,
	Or,
	type Query,
	type Shape,
	Sort,
	SortDirection,
	StringMatch,
	StringMatchMethod,
	toId,
} from "@peerbit/indexer-interface";
import { FOREGROUND_READ_MESSAGE_PRIORITY } from "@peerbit/stream-interface";
import { LamportClock as Clock, Timestamp } from "./clock.js";
import { ShallowEntry, ShallowMeta } from "./entry-shallow.js";
import { EntryType } from "./entry-type.js";
import { EntryV0 } from "./entry-v0.js";
import {
	Entry,
	type PreparedEntryBlock,
	type PreparedNativeLogEntry,
	type ShallowOrFullEntry,
} from "./entry.js";
import type { SortFn, SortableEntry } from "./log-sorting.js";
import { logger as baseLogger } from "./logger.js";

const log = baseLogger.newScope("entry-index");
const LOG_ENTRY_REMOTE_READ_PRIORITY = FOREGROUND_READ_MESSAGE_PRIORITY;

/**
 * Internal marker for failures after a generic entry row became locally
 * admitted. Callers must not retry the logical append without accounting for
 * `committedHash`; the original failure remains available as `cause`.
 */
export class EntryIndexPostCommitError extends Error {
	readonly cause: unknown;
	readonly committedHash: string;

	constructor(committedHash: string, cause: unknown) {
		super(
			`Entry ${committedHash} was admitted before append finalization failed: ${
				cause instanceof Error ? cause.message : String(cause)
			}`,
		);
		this.name = "EntryIndexPostCommitError";
		this.committedHash = committedHash;
		this.cause = cause;
	}
}

/**
 * Native local append can cache a concrete EntryV0 whose payload/signature
 * bytes stay only in the native block store. Unlike the lazy wire wrapper,
 * that EntryV0 inherits Entry.toMaterialized() as a no-op. Detect the missing
 * required borsh bytes without serializing the healthy/common case.
 */
const isStorageHollowDecryptedThing = (value: unknown): boolean =>
	value instanceof DecryptedThing && value._data == null;

const isStorageHollowEntryV0 = <T>(entry: Entry<T>): boolean =>
	entry instanceof EntryV0 &&
	(isStorageHollowDecryptedThing(entry._meta) ||
		isStorageHollowDecryptedThing(entry._payload) ||
		entry._signatures?.signatures.some(isStorageHollowDecryptedThing) === true);

export type ResultsIterator<T> = {
	close: () => void | Promise<void>;
	next: (number: number) => T[] | Promise<T[]>;
	done: () => boolean | undefined;
	all(): T[] | Promise<T[]>;
};

const ENTRY_CACHE_MAX_SIZE = 10; // TODO as param for log
const DEFERRED_INDEX_FLUSH_IDLE_MS = 250;
const NATIVE_GRAPH_REBUILD_BATCH_SIZE = 512;
const TIMESTAMP_WALL_TIME_KEY = ["meta", "clock", "timestamp", "wallTime"];
const TIMESTAMP_LOGICAL_KEY = ["meta", "clock", "timestamp", "logical"];

type EntryIndexProfileValue = string | number | boolean | undefined;
type EntryIndexProfileEvent = {
	name: string;
	component?: string;
	durationMs?: number;
	entries?: number;
	messages?: number;
	count?: number;
	details?: Record<string, EntryIndexProfileValue>;
};
type EntryIndexProfileSink = (event: EntryIndexProfileEvent) => void;

const entryIndexProfileNow = () =>
	globalThis.performance?.now?.() ?? Date.now();

const shallowEntryEquals = (
	left: ShallowEntry | undefined,
	right: ShallowEntry | undefined,
) => {
	if (!left || !right) {
		return left === right;
	}
	const leftBytes = serialize(left);
	const rightBytes = serialize(right);
	if (leftBytes.byteLength !== rightBytes.byteLength) {
		return false;
	}
	for (let index = 0; index < leftBytes.byteLength; index++) {
		if (leftBytes[index] !== rightBytes[index]) {
			return false;
		}
	}
	return true;
};
const entryIndexProfileStart = (sink: EntryIndexProfileSink | undefined) =>
	sink ? entryIndexProfileNow() : 0;
const emitEntryIndexProfileDuration = (
	sink: EntryIndexProfileSink | undefined,
	startedAt: number,
	event: Omit<EntryIndexProfileEvent, "durationMs">,
) => {
	if (!sink) {
		return;
	}
	sink({
		...event,
		durationMs: entryIndexProfileNow() - startedAt,
	});
};

type BlocksWithGetMany = Blocks & {
	getMany?: (
		cids: string[],
		options?: GetOptions,
	) => Promise<Array<Uint8Array | undefined>> | Array<Uint8Array | undefined>;
};

type BlocksWithRmMany = Blocks & {
	rmMany?: (cids: string[]) => Promise<number | void> | number | void;
};

type BlocksWithNativeDeleteMirror = Blocks & {
	rmManyAfterNativeDelete: (
		cids: string[],
		cleanupToken?: unknown,
	) => Promise<number | void> | number | void;
};

type NativeTrimConsumeOptions = {
	skipNextHeadUpdates?: boolean;
	deleteBlocks?: boolean;
	/** The native transaction positively reported that it deleted hot blocks. */
	nativeBlocksDeleted?: boolean;
	/** Opaque token for a delete announced before the native prepare awaited. */
	nativeDeleteCleanupToken?: unknown;
	/** Operation-scoped rollback ownership for strict native publication. */
	nativeCommittedAppendFactsTransaction?: NativeCommittedAppendFactsTransaction;
	/** Reentrant ownership for ordinary native graph/index mutations. */
	hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
};

export type EntryIndexDeleteOptions = {
	skipNextHeadUpdates?: boolean;
	hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
	/** Additional rows completed atomically with this deletion. */
	mutationHashes?: string[];
	/** Return true only after completing the mandatory coupled metadata. */
	onDeleteCommitted?: (
		removed: ShallowEntry[],
		owner: EntryIndexHashMutationLockOwner,
	) => MaybePromise<boolean>;
};

type BlocksWithPutKnown = Blocks & {
	putKnown?: (cid: string, bytes: Uint8Array) => Promise<string> | string;
};

const hasRmMany = (store: Blocks): store is BlocksWithRmMany =>
	typeof (store as BlocksWithRmMany).rmMany === "function";

const hasNativeDeleteMirror = (
	store: Blocks,
): store is BlocksWithNativeDeleteMirror =>
	typeof (store as BlocksWithNativeDeleteMirror).rmManyAfterNativeDelete ===
	"function";

const mirrorNativeDelete = (
	store: BlocksWithNativeDeleteMirror,
	cids: string[],
	cleanupToken?: unknown,
) =>
	cleanupToken === undefined
		? store.rmManyAfterNativeDelete(cids)
		: store.rmManyAfterNativeDelete(cids, cleanupToken);

type IndexWithExactDelete = Index<any> & {
	delIds: (
		deleteIds: string[],
	) => Promise<ReturnType<typeof toId>[]> | ReturnType<typeof toId>[];
};

const hasExactDelete = (index: Index<any>): index is IndexWithExactDelete =>
	typeof (index as IndexWithExactDelete).delIds === "function";

type IndexWithExactDeleteCount = Index<any> & {
	delIdsCount: (deleteIds: string[]) => Promise<number> | number;
};

const hasExactDeleteCount = (
	index: Index<any>,
): index is IndexWithExactDeleteCount =>
	typeof (index as IndexWithExactDeleteCount).delIdsCount === "function";

const putPreparedEntryBlock = async (
	store: Blocks,
	prepared: PreparedEntryBlock,
) => {
	const storeWithKnown = store as BlocksWithPutKnown;
	return typeof storeWithKnown.putKnown === "function"
		? await storeWithKnown.putKnown(prepared.cid, prepared.block.bytes)
		: await store.put(prepared);
};

type NativeLogEntry = PreparedNativeLogEntry;

export type PreparedAppendIndexFacts = {
	hash: string;
	meta: {
		clock: Clock;
		gid: string;
		next: string[];
		type: EntryType;
		data?: Uint8Array;
	};
	size?: number;
	shallowEntry?: ShallowEntry;
	getShallowEntry?: (isHead?: boolean) => ShallowEntry;
	nativeEntry?: NativeLogEntry;
};

type NativeJoinCutCheck = {
	gid: string;
	wallTime: bigint | number | string;
	logical?: number;
};

type NativeJoinPlanInput = {
	hash: string;
	next: string[];
	type: number;
	cutCheck?: NativeJoinCutCheck;
};

type MaybePromise<T> = T | Promise<T>;
type PendingIndexWrite = ShallowEntry | (() => ShallowEntry);

type NativeCommittedAppendFactsTransactionRow = {
	hash: string;
	pending: PendingIndexWrite;
	generation: number;
	previousPending?: PendingIndexWrite;
	previousGeneration?: number;
	lengthIncremented: boolean;
	shared: boolean;
	hasNewerPendingWrite: boolean;
	pendingRemovedByFlush: boolean;
	indexValueBefore?: ShallowEntry;
	indexSnapshotTaken: boolean;
	indexWriteAttempted: boolean;
};

type NativeCommittedAppendFactsTrimTransactionRow = {
	hash: string;
	previousPending?: PendingIndexWrite;
	previousGeneration?: number;
	previousIndex?: ShallowEntry;
	pendingRemoved: boolean;
	indexDeleteAttempted: boolean;
	lengthDecremented: boolean;
};

type NativeCommittedAppendFactsTrimTransactionBatch = {
	rows: NativeCommittedAppendFactsTrimTransactionRow[];
	nativeBlocksDeleted: boolean;
	nativeDeleteCleanupToken?: unknown;
};

type NativeCommittedAppendFactsHeadTransactionRow = {
	hash: string;
	previousPending?: PendingIndexWrite;
	previousGeneration?: number;
	previousIndex?: ShallowEntry;
	pendingRemoved: boolean;
	pendingAfterCommit?: ShallowEntry;
	coveredByAppend: boolean;
	indexWriteAttempted: boolean;
};

type NativeCommittedAppendFactsHashLock = {
	hash: string;
	tail: Promise<void>;
	ready: Promise<void>;
	waitsForPrevious: boolean;
	release: () => void;
};

/**
 * @internal Opaque, operation-scoped ownership of entry-index hash mutations.
 * Callers may pass this back to trusted lower-log APIs, but cannot construct it.
 */
export type EntryIndexHashMutationLockOwner = {
	readonly __peerbitEntryIndexHashMutationLockOwner: never;
};

type EntryIndexHashMutationLockOwnerState = {
	locks: Map<string, NativeCommittedAppendFactsHashLock>;
	exclusive: boolean;
	disjointInventory?: boolean;
	releaseAdmission: () => void;
	released: boolean;
};

type MutationAdmission = {
	ready?: Promise<void>;
	isReady: () => boolean;
	release: () => void;
};

/** @internal Opaque ownership for one native no-next index publication. */
export type NativeCommittedAppendFactsTransaction = {
	id: number;
	state:
		| "open"
		| "rolling-back"
		| "rollback-failed"
		| "acknowledged"
		| "rolled-back";
	rows: NativeCommittedAppendFactsTransactionRow[];
	externalNextHashes: Set<string>;
	headRows: NativeCommittedAppendFactsHeadTransactionRow[];
	trimRows: NativeCommittedAppendFactsTrimTransactionRow[];
	trimBatches: NativeCommittedAppendFactsTrimTransactionBatch[];
	hashLocks: Map<string, NativeCommittedAppendFactsHashLock>;
	hashLocksReady: Promise<void>;
	hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
	mutationAdmission?: MutationAdmission;
	rollbackPromise?: Promise<void>;
	retainedPendingGenerations?: Map<string, number>;
};

const isPromiseLike = <T>(value: MaybePromise<T>): value is Promise<T> =>
	!!value && typeof (value as { then?: unknown }).then === "function";

const mapMaybePromise = <T, R>(
	value: MaybePromise<T>,
	fn: (value: T) => MaybePromise<R>,
): MaybePromise<R> => (isPromiseLike(value) ? value.then(fn) : fn(value));

const materializePreparedAppendShallowEntry = (
	entry: PreparedAppendIndexFacts,
	isHead: boolean,
): ShallowEntry => {
	const shallowEntry = entry.shallowEntry ?? entry.getShallowEntry?.(isHead);
	if (!shallowEntry) {
		throw new Error("Missing prepared append shallow entry");
	}
	shallowEntry.head = isHead;
	entry.shallowEntry = shallowEntry;
	return shallowEntry;
};

export type NativeLogGraph = {
	readonly length: number;
	has: (hash: string) => boolean;
	hasMany: (hashes: Iterable<string>) => Set<string>;
	put: (entry: NativeLogEntry) => void;
	putBatch?: (entries: NativeLogEntry[]) => void;
	putAppendChain?: (entries: NativeLogEntry[]) => void;
	prepareEntryV0PlainChainAndPut?: (input: {
		clockId: Uint8Array;
		privateKey: Uint8Array;
		publicKey: Uint8Array;
		wallTimes: Array<bigint | number | string>;
		logicals?: number[];
		gid: string;
		initialNext?: string[];
		type?: number;
		metaDatas?: Array<Uint8Array | undefined>;
		payloadDatas: Uint8Array[];
	}) => MaybePromise<
		Array<{
			bytes: Uint8Array;
			cid: string;
			byteLength: number;
			signature: Uint8Array;
			next: string[];
			metaBytes: Uint8Array;
			payloadBytes: Uint8Array;
			signatureBytes: Uint8Array;
		}>
	>;
	prepareEntryV0PlainEntryAndPut?: (input: {
		clockId: Uint8Array;
		privateKey: Uint8Array;
		publicKey: Uint8Array;
		wallTime: bigint | number | string;
		logical?: number;
		gid: string;
		next?: string[];
		type?: number;
		metaData?: Uint8Array;
		payloadData: Uint8Array;
		includeMaterializationBytes?: boolean;
		includeAppendFactsBytes?: boolean;
		trimLengthTo?: number;
	}) => MaybePromise<{
		bytes: Uint8Array;
		cid: string;
		byteLength: number;
		signature?: Uint8Array;
		next: string[];
		metaBytes?: Uint8Array;
		payloadBytes?: Uint8Array;
		signatureBytes?: Uint8Array;
		hashDigestBytes?: Uint8Array;
		trimmedEntries?: PreparedNativeLogEntry[];
	}>;
	prepareEntryV0PlainChainCommit?: (
		input: {
			clockId: Uint8Array;
			privateKey: Uint8Array;
			publicKey: Uint8Array;
			wallTimes: Array<bigint | number | string>;
			logicals?: number[];
			gid: string;
			initialNext?: string[];
			type?: number;
			metaDatas?: Array<Uint8Array | undefined>;
			payloadDatas: Uint8Array[];
		},
		blockStore: unknown,
	) => MaybePromise<
		| Array<{
				bytes?: Uint8Array;
				cid: string;
				byteLength: number;
				signature: Uint8Array;
				next: string[];
				metaBytes: Uint8Array;
				payloadBytes: Uint8Array;
				signatureBytes: Uint8Array;
		  }>
		| undefined
	>;
	prepareEntryV0PlainEntryCommit?: (
		input: {
			clockId: Uint8Array;
			privateKey: Uint8Array;
			publicKey: Uint8Array;
			wallTime: bigint | number | string;
			logical?: number;
			gid: string;
			next?: string[];
			type?: number;
			metaData?: Uint8Array;
			payloadData: Uint8Array;
			resolveTrimmedEntries?: boolean;
		},
		blockStore: unknown,
	) => MaybePromise<
		| {
				bytes?: Uint8Array;
				cid: string;
				byteLength: number;
				signature?: Uint8Array;
				next: string[];
				metaBytes?: Uint8Array;
				payloadBytes?: Uint8Array;
				signatureBytes?: Uint8Array;
				hashDigestBytes?: Uint8Array;
				trimmedEntries?: PreparedNativeLogEntry[];
				trimmedEntryHashes?: string[];
				trimmedEntryGids?: string[];
		  }
		| undefined
	>;
	prepareEntryV0PlainEntriesCommit?: (
		input: {
			clockId: Uint8Array;
			privateKey: Uint8Array;
			publicKey: Uint8Array;
			wallTimes: Array<bigint | number | string>;
			logicals?: number[];
			gids: string[];
			nexts: string[][];
			type?: number;
			metaDatas?: Array<Uint8Array | undefined>;
			payloadDatas: Uint8Array[];
		},
		blockStore: unknown,
	) => MaybePromise<
		| Array<{
				bytes?: Uint8Array;
				cid: string;
				byteLength: number;
				signature?: Uint8Array;
				next: string[];
				metaBytes?: Uint8Array;
				payloadBytes?: Uint8Array;
				signatureBytes?: Uint8Array;
				hashDigestBytes?: Uint8Array;
		  }>
		| undefined
	>;
	delete: (hash: string) => boolean;
	deleteMany?: (hashes: Iterable<string>) => number;
	oldestEntries?: (limit: number) => NativeLogEntry[];
	clear: () => void;
	heads: (gid?: string) => string[];
	hasHead: (gid?: string) => boolean;
	hasAnyHead: (gids: Iterable<string>) => boolean;
	hasAnyHeadBatch: (gidSets: Iterable<Iterable<string>>) => boolean[];
	headDataEntries: (gid?: string) => NativeLogHeadDataEntry[];
	maxHeadDataU32: (gid?: string) => number | undefined;
	maxHeadDataU32Batch?: (gids: Iterable<string>) => Array<number | undefined>;
	headEntries: (gid?: string) => SortableEntry[];
	joinHeadEntries: (gid?: string) => NativeLogJoinEntry[];
	childJoinEntries: (hash: string) => NativeLogJoinEntry[];
	entryMetadataBatch?: (
		hashes: Iterable<string>,
	) => Array<NativeLogEntryMetadata | undefined>;
	entryMetadataHintsBatch?: (
		hashes: Iterable<string>,
	) => Array<NativeLogEntryMetadata | undefined>;
	entrySignaturePublicKeysBatch?: (
		hashes: Iterable<string>,
	) => Array<Uint8Array | undefined>;
	uniqueReferenceGids: (hash: string) => string[] | undefined;
	uniqueReferenceGidRowsBatch?: (
		hashes: Iterable<string>,
	) => Array<Array<[string, string]> | undefined>;
	uniqueReferenceGidRowsFlatBatch?: (
		hashes: Iterable<string>,
	) => Array<[number, string, string]> | undefined;
	planDeleteRecursively: (
		hashes: Iterable<string>,
		skipFirst?: boolean,
	) => string[];
	payloadSizeSum: () => number;
	oldestHash?: () => string | undefined;
	newestHash?: () => string | undefined;
	countHasNext: (next: string, excludeHash?: string) => number;
	shadowedGids: (gid: string, next: string[], excludeHash?: string) => string[];
	planJoin: (
		hash: string,
		next: string[],
		type: number,
		reset?: boolean,
		cutCheck?: NativeJoinCutCheck,
	) => JoinPlan;
	planJoinBatch?: (
		entries: NativeJoinPlanInput[],
		reset?: boolean,
	) => JoinPlan[];
};

export type JoinPlan = {
	skip: boolean;
	missingParents: string[];
	cutChecked: boolean;
	coveredByCut: boolean;
};

export type NativeLogJoinEntry = SortableEntry & {
	meta: SortableEntry["meta"] & {
		type: EntryType;
		next: string[];
	};
};

export type NativeLogHeadDataEntry = {
	hash: string;
	meta: {
		data?: Uint8Array;
	};
};

export type NativeLogEntryMetadata = {
	hash: string;
	gid: string;
	data?: Uint8Array;
	replicas?: number;
};

type ResolveFullyOptions =
	| true
	| {
			type: "full";
			remote?:
				| {
						replicate?: boolean;
						signal?: AbortSignal;
						timeout?: number;
						from?: string[];
						priority?: number;
				  }
				| boolean;
			ignoreMissing?: boolean;
	  };

type ResolveShapeOptions = { type: "shape"; shape: Shape };
export type MaybeResolveOptions =
	| false
	| ResolveFullyOptions
	| ResolveShapeOptions;

type RemoteReadOptionsWithPriority = {
	remote?:
		| {
				replicate?: boolean;
				signal?: AbortSignal;
				timeout?: number;
				from?: string[];
				priority?: number;
		  }
		| boolean;
};

const withDefaultRemoteReadPriority = <
	O extends RemoteReadOptionsWithPriority | undefined,
>(
	options: O,
): O => {
	if (!options?.remote) {
		return options;
	}
	if (options.remote === true) {
		return {
			...options,
			remote: { priority: LOG_ENTRY_REMOTE_READ_PRIORITY },
		} as O;
	}
	if (options.remote.priority != null) {
		return options;
	}
	return {
		...options,
		remote: {
			...options.remote,
			priority: LOG_ENTRY_REMOTE_READ_PRIORITY,
		},
	} as O;
};

const canBatchResolveFromStore = (
	store: Blocks,
	options?: ResolveFullyOptions,
): store is BlocksWithGetMany => {
	if (typeof (store as BlocksWithGetMany).getMany !== "function") {
		return false;
	}
	return typeof options !== "object" || !options.remote;
};

const sortKeyEquals = (sort: Sort | undefined, key: string[]) =>
	Array.isArray(sort?.key) &&
	sort.key.length === key.length &&
	sort.key.every((part, index) => part === key[index]);

const timestampSortDirection = (sort: Sort[]): SortDirection | undefined => {
	if (sort.length < 2) {
		return;
	}
	const [wallTime, logical] = sort;
	if (
		!sortKeyEquals(wallTime, TIMESTAMP_WALL_TIME_KEY) ||
		!sortKeyEquals(logical, TIMESTAMP_LOGICAL_KEY) ||
		wallTime.direction !== logical.direction
	) {
		return;
	}
	return wallTime.direction;
};
export type ReturnTypeFromResolveOptions<
	R extends MaybeResolveOptions,
	T,
> = R extends false | undefined
	? ShallowEntry
	: R extends { type: "shape" }
		? any
		: Entry<T>;

type CachePublicationGuard = { invalidated: boolean };

export class EntryIndex<T> {
	private cache: Cache<Entry<T>>;
	private inFlightCachePublications: Map<string, Set<CachePublicationGuard>>;
	private activeCacheInvalidations: Map<string, number>;
	private sortReversed: Sort[];
	private initialied = false;
	private _length: number;
	private insertionPromises: Map<string, Promise<void>>;
	private pendingIndexWrites: Map<string, PendingIndexWrite>;
	private pendingIndexWriteGenerations: Map<string, number>;
	private retainedBlockHashesForDrop: Set<string>;
	private nextPendingIndexWriteGeneration = 0;
	private nextNativeCommittedAppendFactsTransactionId = 0;
	private nativeCommittedAppendFactsOwners: Map<
		string,
		Set<NativeCommittedAppendFactsTransaction>
	>;
	private hashMutationLockTails: Map<string, Promise<void>>;
	private sharedMutationAdmissions = 0;
	private disjointInventoryOwners = 0;
	private exclusiveMutationAdmission = false;
	private mutationGeneration = Symbol();
	private mutationAdmissionQueue: Array<{
		exclusive: boolean;
		grant: () => void;
	}> = [];
	private hashMutationLockOwners: WeakMap<
		EntryIndexHashMutationLockOwner,
		EntryIndexHashMutationLockOwnerState
	>;
	private failedNativeCommittedAppendFactsRollbacks: Set<NativeCommittedAppendFactsTransaction>;
	private nativeCommittedAppendFactsRollbackFailure?: unknown;
	private nativeDurableTransactionMutationFailure?: unknown;
	private retainedNativeCommittedAppendFacts =
		new Set<NativeCommittedAppendFactsTransaction>();
	private pendingIndexFlushTimer?: ReturnType<typeof setTimeout>;
	private pendingIndexFlushLastWriteMs = 0;
	private clearIndexRestartPending = false;
	private clearIndexAmbiguousDropRestartPending = false;
	constructor(
		readonly properties: {
			store: Blocks;
			publicKey: PublicSignKey;
			init: (entry: Entry<T>) => void;
			cache?: Cache<Entry<T>>;
			index: Index<ShallowEntry>;
			sort: SortFn;
			onGidRemoved?: (gid: string[]) => Promise<void> | void;
			/** @internal Complete coupled local state before releasing mutation ownership. */
			onDeleteCommitted?: (
				entries: readonly { hash: string }[],
				owner: EntryIndexHashMutationLockOwner,
			) => MaybePromise<void>;
			nativeGraph?: {
				graph: NativeLogGraph;
				useHeads: boolean;
			};
			resolveRemotePeers?: (
				hash: string,
				options?: { signal?: AbortSignal },
			) => Promise<string[] | undefined> | string[] | undefined;
		},
	) {
		this.sortReversed = properties.sort.sort.map((x) =>
			deserialize(serialize(x), Sort),
		);
		this.sortReversed.map(
			(x) =>
				(x.direction =
					x.direction === SortDirection.DESC
						? SortDirection.ASC
						: SortDirection.DESC),
		);
		this.cache = properties.cache ?? new Cache({ max: ENTRY_CACHE_MAX_SIZE });
		this.inFlightCachePublications = new Map();
		this.activeCacheInvalidations = new Map();
		this._length = 0;
		this.insertionPromises = new Map();
		this.pendingIndexWrites = new Map();
		this.pendingIndexWriteGenerations = new Map();
		this.retainedBlockHashesForDrop = new Set();
		this.nativeCommittedAppendFactsOwners = new Map();
		this.hashMutationLockTails = new Map();
		this.hashMutationLockOwners = new WeakMap();
		this.failedNativeCommittedAppendFactsRollbacks = new Set();
	}

	/**
	 * Cache publication is guarded separately from the storage read. Deletions
	 * invalidate reads that were already in flight, while the active counter
	 * makes reads started during the delete window invalid from the outset.
	 */
	private beginCachePublication(hash: string): CachePublicationGuard {
		const guard: CachePublicationGuard = {
			invalidated: this.activeCacheInvalidations.has(hash),
		};
		let guards = this.inFlightCachePublications.get(hash);
		if (!guards) {
			guards = new Set();
			this.inFlightCachePublications.set(hash, guards);
		}
		guards.add(guard);
		return guard;
	}

	private endCachePublication(hash: string, guard: CachePublicationGuard) {
		const guards = this.inFlightCachePublications.get(hash);
		if (!guards) {
			return;
		}
		guards.delete(guard);
		if (guards.size === 0) {
			this.inFlightCachePublications.delete(hash);
		}
	}

	private invalidateCachedEntry(hash: string) {
		this.cache.del(hash);
		for (const guard of this.inFlightCachePublications.get(hash) ?? []) {
			guard.invalidated = true;
		}
	}

	private beginCacheInvalidation(hash: string) {
		this.activeCacheInvalidations.set(
			hash,
			(this.activeCacheInvalidations.get(hash) ?? 0) + 1,
		);
		this.invalidateCachedEntry(hash);
	}

	private endCacheInvalidation(hash: string) {
		this.invalidateCachedEntry(hash);
		const remaining = (this.activeCacheInvalidations.get(hash) ?? 1) - 1;
		if (remaining === 0) {
			this.activeCacheInvalidations.delete(hash);
		} else {
			this.activeCacheInvalidations.set(hash, remaining);
		}
	}

	private withCacheInvalidation<R>(
		hashes: Iterable<string>,
		fn: () => MaybePromise<R>,
	): MaybePromise<R> {
		const uniqueHashes = [...new Set(hashes)];
		for (const hash of uniqueHashes) {
			this.beginCacheInvalidation(hash);
		}
		const finish = () => {
			for (const hash of uniqueHashes) {
				this.endCacheInvalidation(hash);
			}
		};
		let result: MaybePromise<R>;
		try {
			result = fn();
		} catch (error) {
			finish();
			throw error;
		}
		if (isPromiseLike(result)) {
			return result.finally(finish);
		}
		finish();
		return result;
	}

	private markNativeCommittedAppendFactsShared(
		hash: string,
		except?: NativeCommittedAppendFactsTransaction,
	) {
		for (const transaction of this.nativeCommittedAppendFactsOwners.get(hash) ??
			[]) {
			if (transaction === except) {
				continue;
			}
			for (const row of transaction.rows) {
				if (row.hash === hash) {
					row.shared = true;
					row.hasNewerPendingWrite = true;
				}
			}
		}
	}

	/** Reject mutations while exact compensation remains incomplete. */
	throwIfNativeCommittedAppendFactsRollbackFailed() {
		if (this.nativeCommittedAppendFactsRollbackFailure !== undefined) {
			throw new Error(
				"Entry index is poisoned by an incomplete native transaction rollback",
				{ cause: this.nativeCommittedAppendFactsRollbackFailure },
			);
		}
	}

	/** Reject new lower mutations while a durable intent needs recovery. */
	poisonNativeDurableTransactionMutations(cause: unknown) {
		this.mutationGeneration = Symbol();
		this.nativeDurableTransactionMutationFailure ??= cause;
	}

	/** Recovery has retired the durable intent. */
	clearNativeDurableTransactionMutationFailure() {
		this.nativeDurableTransactionMutationFailure = undefined;
	}

	/** Reject new mutations while any native recovery is incomplete. */
	throwIfNativeDurableTransactionMutationsFailed() {
		this.throwIfNativeCommittedAppendFactsRollbackFailed();
		if (this.nativeDurableTransactionMutationFailure !== undefined) {
			throw new Error(
				"Entry index is poisoned by a retained native durable transaction intent",
				{ cause: this.nativeDurableTransactionMutationFailure },
			);
		}
	}

	/** Internal non-waiting fence for coupled authoritative state inventories. */
	captureMutationGeneration(): symbol | undefined {
		this.throwIfNativeDurableTransactionMutationsFailed();
		return this.initialied &&
			!this.sharedMutationAdmissions &&
			!this.exclusiveMutationAdmission &&
			this.mutationAdmissionQueue.length === 0
			? this.mutationGeneration
			: undefined;
	}

	/** Internal: includes queued admission, not just completed index writes. */
	isMutationGenerationCurrent(generation: symbol): boolean {
		return this.captureMutationGeneration() === generation;
	}

	/**
	 * Internal: opt in only after acquiring a fixed lease covering every entry
	 * and parent touched through finalization. Never infer this from admission:
	 * a queued grant can precede its hash claims, and ownerless native
	 * transactions can extend their claims without a new admission.
	 */
	allowDisjointInventory(owner: EntryIndexHashMutationLockOwner) {
		const state = this.getHashMutationLockOwnerState(owner);
		if (state.exclusive || !state.locks.size || state.disjointInventory) return;
		state.disjointInventory = true;
		this.disjointInventoryOwners++;
	}

	/** Internal non-durable point presence only, never scans or receipts. */
	captureDisjointInventory(
		hashes: readonly string[],
	): (() => boolean) | undefined {
		this.throwIfNativeDurableTransactionMutationsFailed();
		if (
			!this.initialied ||
			!this.disjointInventoryOwners ||
			this.sharedMutationAdmissions !== this.disjointInventoryOwners ||
			this.exclusiveMutationAdmission ||
			this.mutationAdmissionQueue.length ||
			hashes.some((hash) => this.hashMutationLockTails.has(hash))
		)
			return undefined;
		// Existing fixed leases can only leave. Every new admission, even a
		// queued or already-released no-op, rotates the generation synchronously.
		const generation = this.mutationGeneration;
		return () => {
			this.throwIfNativeDurableTransactionMutationsFailed();
			return this.initialied && generation === this.mutationGeneration;
		};
	}

	private acquireMutationAdmission(exclusive: boolean): MutationAdmission {
		// Invalidate before granting or queueing: an attempted/no-op mutation also
		// breaks an inventory, and native ownership spans durable finalization.
		this.mutationGeneration = Symbol();
		let granted = false;
		let released = false;
		const grant = () => {
			granted = true;
			if (exclusive) this.exclusiveMutationAdmission = true;
			else this.sharedMutationAdmissions++;
		};
		let ready: Promise<void> | undefined;
		if (
			!this.exclusiveMutationAdmission &&
			this.mutationAdmissionQueue.length === 0 &&
			(!exclusive || this.sharedMutationAdmissions === 0)
		) {
			grant();
		} else {
			ready = new Promise<void>((resolve) => {
				this.mutationAdmissionQueue.push({
					exclusive,
					grant: () => {
						grant();
						resolve();
					},
				});
			});
		}
		return {
			ready,
			isReady: () => granted,
			release: () => {
				if (released || !granted) {
					throw new Error("Invalid mutation admission release");
				}
				released = true;
				if (exclusive) this.exclusiveMutationAdmission = false;
				else this.sharedMutationAdmissions--;
				while (!this.exclusiveMutationAdmission) {
					const next = this.mutationAdmissionQueue[0];
					if (!next || (next.exclusive && this.sharedMutationAdmissions > 0)) {
						break;
					}
					this.mutationAdmissionQueue.shift()!.grant();
				}
			},
		};
	}

	private claimHashMutationLocks(
		hashes: Iterable<string>,
		admissionReady?: Promise<void>,
	): {
		locks: Map<string, NativeCommittedAppendFactsHashLock>;
		ready?: Promise<void>;
	} {
		const locks = new Map<string, NativeCommittedAppendFactsHashLock>();
		const waits: Promise<void>[] = [];
		for (const hash of [...new Set(hashes)].filter(Boolean).sort()) {
			if (admissionReady) {
				let claimed: NativeCommittedAppendFactsHashLock | undefined;
				const ready = admissionReady.then(() => {
					claimed = this.claimHashMutationLocks([hash]).locks.get(hash)!;
					return claimed.ready;
				});
				locks.set(hash, {
					hash,
					ready,
					tail: ready,
					waitsForPrevious: true,
					release: () => this.releaseHashMutationLock(claimed!),
				});
				waits.push(ready);
				continue;
			}
			const previousTail = this.hashMutationLockTails.get(hash);
			let release!: () => void;
			const held = new Promise<void>((resolve) => {
				release = resolve;
			});
			const tail = previousTail ? previousTail.then(() => held) : held;
			this.hashMutationLockTails.set(hash, tail);
			void tail.then(() => {
				if (this.hashMutationLockTails.get(hash) === tail) {
					this.hashMutationLockTails.delete(hash);
				}
			});
			locks.set(hash, {
				hash,
				tail,
				ready: previousTail ?? Promise.resolve(),
				waitsForPrevious: previousTail !== undefined,
				release,
			});
			if (previousTail) {
				waits.push(previousTail);
			}
		}
		return {
			locks,
			ready:
				waits.length > 0 ? Promise.all(waits).then(() => undefined) : undefined,
		};
	}

	private getHashMutationLockOwnerState(
		owner: EntryIndexHashMutationLockOwner,
	): EntryIndexHashMutationLockOwnerState {
		const state = this.hashMutationLockOwners.get(owner);
		if (!state || state.released) {
			throw new Error(
				"Invalid or released entry-index hash mutation lock owner",
			);
		}
		return state;
	}

	private acquireHashMutationLocksMaybe(
		hashes: Iterable<string>,
	): MaybePromise<EntryIndexHashMutationLockOwner> {
		this.throwIfNativeDurableTransactionMutationsFailed();
		const admission = this.acquireMutationAdmission(false);
		return this.createMutationLockOwner(hashes, admission, false);
	}

	private createMutationLockOwner(
		hashes: Iterable<string>,
		admission: MutationAdmission,
		exclusive: boolean,
		recovery = false,
	): MaybePromise<EntryIndexHashMutationLockOwner> {
		const claimed = this.claimHashMutationLocks(hashes, admission.ready);
		const owner = {} as EntryIndexHashMutationLockOwner;
		const state: EntryIndexHashMutationLockOwnerState = {
			locks: claimed.locks,
			exclusive,
			releaseAdmission: admission.release,
			released: false,
		};
		this.hashMutationLockOwners.set(owner, state);
		const afterReady = (): EntryIndexHashMutationLockOwner => {
			try {
				// A mutation may have queued before marker retirement failed. Recheck only
				// after its predecessor releases the lease so it cannot slip into recovery.
				if (!recovery) this.throwIfNativeDurableTransactionMutationsFailed();
				return owner;
			} catch (error) {
				this.releaseHashMutationLocks(owner);
				throw error;
			}
		};
		const ready = claimed.ready ?? admission.ready;
		return ready ? ready.then(afterReady) : afterReady();
	}

	// Internal: own opaque native mutations before their hash/trim set is known.
	acquireExclusiveMutationLockMaybe(): MaybePromise<EntryIndexHashMutationLockOwner> {
		this.throwIfNativeDurableTransactionMutationsFailed();
		return this.createMutationLockOwner(
			[],
			this.acquireMutationAdmission(true),
			true,
		);
	}

	// Internal cross-package mutation scope.
	async acquireExclusiveMutationLock(): Promise<EntryIndexHashMutationLockOwner> {
		return this.acquireExclusiveMutationLockMaybe();
	}

	// Internal recovery-only exclusive scope; deliberately does not clear poison.
	withExclusiveMutationRecovery<TValue>(
		operation: (owner: EntryIndexHashMutationLockOwner) => MaybePromise<TValue>,
	): MaybePromise<TValue> {
		return mapMaybePromise(
			this.createMutationLockOwner(
				[],
				this.acquireMutationAdmission(true),
				true,
				true,
			),
			(owner) => {
				let result: MaybePromise<TValue>;
				try {
					result = operation(owner);
				} catch (error) {
					this.releaseHashMutationLocks(owner);
					throw error;
				}
				if (isPromiseLike(result))
					return result.finally(() => this.releaseHashMutationLocks(owner));
				this.releaseHashMutationLocks(owner);
				return result;
			},
		);
	}

	/** Acquire one sorted, deadlock-free lease before taking operation snapshots. */
	async acquireHashMutationLocks(
		hashes: Iterable<string>,
	): Promise<EntryIndexHashMutationLockOwner> {
		return this.acquireHashMutationLocksMaybe(hashes);
	}

	/** Verify that a trusted operation's lease covers every mutation. */
	assertHashMutationLocks(
		owner: EntryIndexHashMutationLockOwner,
		hashes: Iterable<string>,
	) {
		const state = this.getHashMutationLockOwnerState(owner);
		if (state.exclusive) return;
		for (const hash of new Set([...hashes].filter(Boolean))) {
			if (!state.locks.has(hash)) {
				throw new Error(
					`Entry-index hash mutation lock does not cover ${hash}`,
				);
			}
		}
	}

	/** Release an operation lease after its lower finalizer settles. */
	releaseHashMutationLocks(owner: EntryIndexHashMutationLockOwner) {
		const state = this.getHashMutationLockOwnerState(owner);
		state.released = true;
		if (state.disjointInventory) this.disjointInventoryOwners--;
		for (const lock of state.locks.values()) {
			this.releaseHashMutationLock(lock);
		}
		state.locks.clear();
		state.releaseAdmission();
	}

	private releaseHashMutationLock(lock: NativeCommittedAppendFactsHashLock) {
		lock.release();
		if (this.hashMutationLockTails.get(lock.hash) === lock.tail) {
			this.hashMutationLockTails.delete(lock.hash);
		}
	}

	private reserveNativeCommittedAppendFactsHashLocks(
		transaction: NativeCommittedAppendFactsTransaction,
		hashes: Iterable<string>,
	) {
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		const missing = [...new Set(hashes)].filter(
			(hash) => !!hash && !transaction.hashLocks.has(hash),
		);
		if (missing.length === 0) {
			return;
		}
		if (transaction.hashMutationLockOwner) {
			const state = this.getHashMutationLockOwnerState(
				transaction.hashMutationLockOwner,
			);
			if (state.exclusive) {
				return;
			}
			for (const hash of missing) {
				const lock = state.locks.get(hash);
				if (!lock) {
					throw new Error(
						`Native transaction attempted an unlocked hash mutation: ${hash}; locked=${[
							...state.locks.keys(),
						].join(",")}`,
					);
				}
				transaction.hashLocks.set(hash, lock);
			}
			return;
		}
		const claimed = this.claimHashMutationLocks(
			missing,
			transaction.mutationAdmission?.ready,
		);
		for (const [hash, lock] of claimed.locks) {
			transaction.hashLocks.set(hash, lock);
		}
		if (claimed.ready) {
			transaction.hashLocksReady = Promise.all([
				transaction.hashLocksReady,
				claimed.ready,
			]).then(() => undefined);
		}
	}

	private releaseNativeCommittedAppendFactsHashLocks(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		if (!transaction.hashMutationLockOwner) {
			for (const lock of transaction.hashLocks.values()) {
				this.releaseHashMutationLock(lock);
			}
		}
		transaction.hashLocks.clear();
		transaction.mutationAdmission?.release();
		transaction.mutationAdmission = undefined;
	}

	private withHashMutationLocks<TValue>(
		hashes: Iterable<string>,
		operation: (owner: EntryIndexHashMutationLockOwner) => MaybePromise<TValue>,
		owner?: EntryIndexHashMutationLockOwner,
	): MaybePromise<TValue> {
		if (owner) {
			this.assertHashMutationLocks(owner, hashes);
			return operation(owner);
		}
		const execute = (
			acquired: EntryIndexHashMutationLockOwner,
		): MaybePromise<TValue> => {
			let result: MaybePromise<TValue>;
			try {
				result = operation(acquired);
			} catch (error) {
				this.releaseHashMutationLocks(acquired);
				throw error;
			}
			if (isPromiseLike(result)) {
				return result.finally(() => this.releaseHashMutationLocks(acquired));
			}
			this.releaseHashMutationLocks(acquired);
			return result;
		};
		return mapMaybePromise(this.acquireHashMutationLocksMaybe(hashes), execute);
	}

	private setPendingIndexWrite(
		hash: string,
		pending: PendingIndexWrite,
		owner?: NativeCommittedAppendFactsTransaction,
	): number {
		this.markNativeCommittedAppendFactsShared(hash, owner);
		const generation = ++this.nextPendingIndexWriteGeneration;
		this.pendingIndexWrites.set(hash, pending);
		this.pendingIndexWriteGenerations.set(hash, generation);
		return generation;
	}

	private deletePendingIndexWrite(hash: string, generation?: number): boolean {
		if (
			generation !== undefined &&
			this.pendingIndexWriteGenerations.get(hash) !== generation
		) {
			return false;
		}
		const deleted = this.pendingIndexWrites.delete(hash);
		if (deleted) {
			this.pendingIndexWriteGenerations.delete(hash);
		}
		return deleted;
	}

	private restorePendingIndexWrite(
		hash: string,
		pending: PendingIndexWrite,
		generation: number,
	) {
		this.pendingIndexWrites.set(hash, pending);
		this.pendingIndexWriteGenerations.set(hash, generation);
	}

	/** @internal */
	beginNativeCommittedAppendFactsTransaction(
		hashes: Iterable<string> = [],
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	): NativeCommittedAppendFactsTransaction {
		this.throwIfNativeDurableTransactionMutationsFailed();
		const transaction: NativeCommittedAppendFactsTransaction = {
			id: ++this.nextNativeCommittedAppendFactsTransactionId,
			state: "open",
			rows: [],
			externalNextHashes: new Set(),
			headRows: [],
			trimRows: [],
			trimBatches: [],
			hashLocks: new Map(),
			hashLocksReady: Promise.resolve(),
			hashMutationLockOwner,
			mutationAdmission: hashMutationLockOwner
				? undefined
				: this.acquireMutationAdmission(false),
		};
		this.reserveNativeCommittedAppendFactsHashLocks(transaction, hashes);
		if (transaction.mutationAdmission?.ready) {
			transaction.hashLocksReady = Promise.all([
				transaction.hashLocksReady,
				transaction.mutationAdmission.ready,
			]).then(() => undefined);
		}
		return transaction;
	}

	private stageNativeCommittedAppendExternalNextHashes(
		transaction: NativeCommittedAppendFactsTransaction,
		hashes: Iterable<string>,
	) {
		const normalized = [...new Set(hashes)].filter(Boolean);
		if (normalized.length === 0) {
			return;
		}
		this.reserveNativeCommittedAppendFactsHashLocks(transaction, normalized);
		for (const hash of normalized) {
			transaction.externalNextHashes.add(hash);
		}
	}

	private stageNativeCommittedAppendFact(
		transaction: NativeCommittedAppendFactsTransaction,
		hash: string,
		pending: PendingIndexWrite,
		lengthIncremented: boolean,
	): Promise<void> | void {
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		this.reserveNativeCommittedAppendFactsHashLocks(transaction, [hash]);
		const lock = transaction.hashLocks.get(hash);
		if (lock?.waitsForPrevious) {
			return lock.ready.then(() => {
				this.stageNativeCommittedAppendFactAfterHashLock(
					transaction,
					hash,
					pending,
					lengthIncremented,
				);
			});
		}
		this.stageNativeCommittedAppendFactAfterHashLock(
			transaction,
			hash,
			pending,
			lengthIncremented,
		);
	}

	private stageNativeCommittedAppendFactAfterHashLock(
		transaction: NativeCommittedAppendFactsTransaction,
		hash: string,
		pending: PendingIndexWrite,
		lengthIncremented: boolean,
	) {
		this.throwIfNativeDurableTransactionMutationsFailed();
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		if (transaction.rows.length === 0) {
			this.clearPendingIndexFlushTimer();
		}
		let owners = this.nativeCommittedAppendFactsOwners.get(hash);
		if (!owners) {
			owners = new Set();
			this.nativeCommittedAppendFactsOwners.set(hash, owners);
		}
		const ownedByThisTransaction = owners.has(transaction);
		const shared =
			[...owners].some((owner) => owner !== transaction) ||
			(this.pendingIndexWrites.has(hash) && !ownedByThisTransaction);
		this.markNativeCommittedAppendFactsShared(hash, transaction);
		const previousPending = this.pendingIndexWrites.get(hash);
		const previousGeneration = this.pendingIndexWriteGenerations.get(hash);
		owners.add(transaction);
		const generation = this.setPendingIndexWrite(hash, pending, transaction);
		transaction.rows.push({
			hash,
			pending,
			generation,
			previousPending,
			previousGeneration,
			lengthIncremented,
			shared,
			hasNewerPendingWrite: false,
			pendingRemovedByFlush: false,
			indexSnapshotTaken: false,
			indexWriteAttempted: false,
		});
	}

	private releaseNativeCommittedAppendFactsTransaction(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		for (const hash of new Set(transaction.rows.map((row) => row.hash))) {
			const owners = this.nativeCommittedAppendFactsOwners.get(hash);
			owners?.delete(transaction);
			if (owners?.size === 0) {
				this.nativeCommittedAppendFactsOwners.delete(hash);
			}
		}
	}

	private materializePendingIndexWrite(
		hash: string,
		pending: PendingIndexWrite,
	): ShallowEntry {
		if (typeof pending !== "function") {
			return pending;
		}
		const shallowEntry = pending();
		this.pendingIndexWrites.set(hash, shallowEntry);
		const generation = this.pendingIndexWriteGenerations.get(hash);
		if (generation !== undefined) {
			for (const transaction of this.nativeCommittedAppendFactsOwners.get(
				hash,
			) ?? []) {
				for (const row of transaction.rows) {
					if (row.hash === hash && row.generation === generation) {
						row.pending = shallowEntry;
					}
				}
			}
		}
		return shallowEntry;
	}

	private getPendingIndexWrite(hash: string): ShallowEntry | undefined {
		const pending = this.pendingIndexWrites.get(hash);
		return pending
			? this.materializePendingIndexWrite(hash, pending)
			: undefined;
	}

	private schedulePendingIndexWriteFlush() {
		this.pendingIndexFlushLastWriteMs = Date.now();
		if (this.pendingIndexFlushTimer) {
			return;
		}
		const flushAfterIdle = () => {
			const remainingMs =
				DEFERRED_INDEX_FLUSH_IDLE_MS -
				(Date.now() - this.pendingIndexFlushLastWriteMs);
			if (remainingMs > 0) {
				this.pendingIndexFlushTimer = setTimeout(flushAfterIdle, remainingMs);
				this.pendingIndexFlushTimer.unref?.();
				return;
			}
			this.pendingIndexFlushTimer = undefined;
			void this.flushPendingWrites().catch((error) => {
				log.error("Failed to flush deferred entry-index writes", error);
			});
		};
		this.pendingIndexFlushTimer = setTimeout(
			flushAfterIdle,
			DEFERRED_INDEX_FLUSH_IDLE_MS,
		);
		this.pendingIndexFlushTimer.unref?.();
	}

	private clearPendingIndexFlushTimer() {
		if (!this.pendingIndexFlushTimer) {
			return;
		}
		clearTimeout(this.pendingIndexFlushTimer);
		this.pendingIndexFlushTimer = undefined;
	}

	private isPendingIndexWriteRetained(hash: string): boolean {
		if (this.retainedNativeCommittedAppendFacts.size === 0) return false;
		const generation = this.pendingIndexWriteGenerations.get(hash);
		if (generation === undefined) return false;
		for (const transaction of this.retainedNativeCommittedAppendFacts) {
			if (transaction.retainedPendingGenerations?.get(hash) === generation)
				return true;
		}
		return false;
	}

	async flushPendingWrites(
		hashes?: Iterable<string>,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	) {
		const requestedKeys = hashes
			? [...new Set([...hashes].filter((hash): hash is string => !!hash))]
			: [...this.pendingIndexWrites.keys()];
		// Retained intent rows are not commit markers. Only recovery may decide
		// their outcome; a later same-CID generation remains independently flushable.
		const keys = requestedKeys.filter(
			(hash) => !this.isPendingIndexWriteRetained(hash),
		);
		if (keys.length === 0) {
			return;
		}
		this.throwIfNativeCommittedAppendFactsRollbackFailed();
		await this.withHashMutationLocks(
			keys,
			async () => {
				this.throwIfNativeCommittedAppendFactsRollbackFailed();
				this.clearPendingIndexFlushTimer();
				const writes: Array<{
					hash: string;
					generation: number | undefined;
					value: ShallowEntry;
				}> = [];
				for (const hash of keys) {
					if (this.isPendingIndexWriteRetained(hash)) continue;
					const pending = this.pendingIndexWrites.get(hash);
					if (!pending) {
						continue;
					}
					writes.push({
						hash,
						generation: this.pendingIndexWriteGenerations.get(hash),
						value: this.materializePendingIndexWrite(hash, pending),
					});
				}
				if (writes.length === 0) {
					return;
				}
				if (writes.length > 1 && this.properties.index.putBatch) {
					await this.properties.index.putBatch(
						writes.map((write) => write.value),
					);
				} else {
					for (const write of writes) {
						await this.properties.index.put(write.value);
					}
				}
				for (const write of writes) {
					this.deletePendingIndexWrite(write.hash, write.generation);
				}
			},
			hashMutationLockOwner,
		);
		if (
			[...this.pendingIndexWrites.keys()].some(
				(hash) => !this.isPendingIndexWriteRetained(hash),
			)
		) {
			this.schedulePendingIndexWriteFlush();
		}
	}

	private materializeNativeCommittedAppendFact(
		row: NativeCommittedAppendFactsTransactionRow,
	): ShallowEntry {
		if (typeof row.pending !== "function") {
			return row.pending;
		}
		const shallowEntry = row.pending();
		row.pending = shallowEntry;
		if (this.pendingIndexWriteGenerations.get(row.hash) === row.generation) {
			this.pendingIndexWrites.set(row.hash, shallowEntry);
		}
		return shallowEntry;
	}

	private cloneShallowEntry(entry: ShallowEntry): ShallowEntry {
		return deserialize(serialize(entry), ShallowEntry);
	}

	private async snapshotAppendBatch(
		hashes: string[],
		owner: EntryIndexHashMutationLockOwner,
	) {
		// Snapshot the hashes the lease covers. The lease skips a missing hash
		// (an in-memory next whose hash a concurrent rejoin cleared); it names no
		// row, so restoring it would fail and leave the index poisoned.
		const keys = [...new Set(hashes)].filter(Boolean);
		await this.flushPendingWrites(keys, owner);
		const snapshots = new Map<
			string,
			NativeCommittedAppendFactsHeadTransactionRow
		>(
			keys.map((hash) => [
				hash,
				{
					hash,
					pendingRemoved: false,
					coveredByAppend: false,
					indexWriteAttempted: false,
				},
			]),
		);
		// Bound query size and avoid one read per entry on the batch fast path.
		for (let i = 0; i < keys.length; i += 64) {
			const iterator = this.properties.index.iterate({
				query: createHashMatchQuery(keys.slice(i, i + 64)),
			});
			try {
				for (const { value } of await iterator.all()) {
					snapshots.get(value.hash)!.previousIndex =
						this.cloneShallowEntry(value);
				}
			} finally {
				await iterator.close();
			}
		}
		// Reuse exact-row compensation without staging uncommitted pending writes.
		const transaction = this.beginNativeCommittedAppendFactsTransaction(
			keys,
			owner,
		);
		transaction.headRows = [...snapshots.values()];
		return transaction;
	}

	/** Publish existing-next head changes before the new append marker. */
	async flushNativeCommittedExternalNextFacts(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		await transaction.hashLocksReady;
		this.throwIfNativeCommittedAppendFactsRollbackFailed();
		for (const hash of transaction.externalNextHashes) {
			if (transaction.headRows.some((row) => row.hash === hash)) {
				continue;
			}
			const pending = this.pendingIndexWrites.get(hash);
			const previousGeneration = this.pendingIndexWriteGenerations.get(hash);
			const previousPending = pending
				? this.cloneShallowEntry(
						this.materializePendingIndexWrite(hash, pending),
					)
				: undefined;
			const previousIndex = (await this.properties.index.get(toId(hash)))
				?.value;
			const source = previousPending ?? previousIndex;
			if (!source) {
				continue;
			}
			const value = this.cloneShallowEntry(source);
			value.head = false;
			const coveredByAppend = transaction.rows.some(
				(row) =>
					row.hash === hash &&
					previousGeneration !== undefined &&
					row.generation === previousGeneration,
			);
			const row: NativeCommittedAppendFactsHeadTransactionRow = {
				hash,
				previousPending,
				previousGeneration,
				previousIndex,
				pendingRemoved: false,
				pendingAfterCommit: value,
				coveredByAppend,
				indexWriteAttempted: false,
			};
			transaction.headRows.push(row);
			if (coveredByAppend) {
				const appendRow = transaction.rows.find(
					(candidate) =>
						candidate.hash === hash &&
						candidate.generation === previousGeneration,
				)!;
				appendRow.pending = value;
				if (
					this.pendingIndexWriteGenerations.get(hash) === previousGeneration
				) {
					this.pendingIndexWrites.set(hash, value);
				}
				continue;
			}
			row.indexWriteAttempted = true;
			await this.properties.index.put(value);
			row.pendingRemoved = this.deletePendingIndexWrite(
				hash,
				previousGeneration,
			);
		}
	}

	/**
	 * Flushes exactly the rows staged by a native no-next append. A later write
	 * of the same CID owns a different generation and is never removed here.
	 * @internal
	 */
	async flushNativeCommittedAppendFacts(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		if (transaction.rows.length === 0) {
			return;
		}
		this.throwIfNativeCommittedAppendFactsRollbackFailed();
		this.reserveNativeCommittedAppendFactsHashLocks(
			transaction,
			transaction.rows.map((row) => row.hash),
		);
		await transaction.hashLocksReady;
		this.throwIfNativeCommittedAppendFactsRollbackFailed();
		this.clearPendingIndexFlushTimer();
		const transactionRowsByHash = new Map<
			string,
			NativeCommittedAppendFactsTransactionRow[]
		>();
		for (const row of transaction.rows) {
			const matching = transactionRowsByHash.get(row.hash);
			if (matching) {
				matching.push(row);
			} else {
				transactionRowsByHash.set(row.hash, [row]);
			}
		}
		const rows = [...transactionRowsByHash.values()].map(
			(matching) => matching[matching.length - 1]!,
		);
		try {
			for (const row of rows) {
				const existing = await this.properties.index.get(toId(row.hash));
				for (const matching of transactionRowsByHash.get(row.hash)!) {
					matching.indexValueBefore = existing?.value;
					matching.indexSnapshotTaken = true;
				}
			}
			const writes = rows.map((row) =>
				this.materializeNativeCommittedAppendFact(row),
			);
			if (writes.length > 1 && this.properties.index.putBatch) {
				for (const row of transaction.rows) {
					row.indexWriteAttempted = true;
				}
				await this.properties.index.putBatch(writes);
			} else {
				for (let index = 0; index < writes.length; index++) {
					const row = rows[index]!;
					for (const matching of transactionRowsByHash.get(row.hash)!) {
						matching.indexWriteAttempted = true;
					}
					await this.properties.index.put(writes[index]!);
				}
			}
			for (const row of transaction.rows) {
				row.pendingRemovedByFlush = this.deletePendingIndexWrite(
					row.hash,
					row.generation,
				);
			}
		} finally {
			if (this.pendingIndexWrites.size > 0) {
				this.schedulePendingIndexWriteFlush();
			}
		}
	}

	/** Apply transaction-owned trims after the new append facts are durable. */
	async flushNativeCommittedTrimFacts(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		await transaction.hashLocksReady;
		this.throwIfNativeCommittedAppendFactsRollbackFailed();
		for (const batch of transaction.trimBatches) {
			const rows = batch.rows.filter((row) => !row.indexDeleteAttempted);
			if (rows.length === 0) {
				continue;
			}
			for (const row of rows) {
				row.pendingRemoved = this.deletePendingIndexWrite(
					row.hash,
					row.previousGeneration,
				);
				row.indexDeleteAttempted = true;
			}
			await this.deleteNativeCommittedAppendFactsIndexHashes(
				rows.map((row) => row.hash),
			);
			const store = this.properties.store;
			if (batch.nativeBlocksDeleted && hasNativeDeleteMirror(store)) {
				await mirrorNativeDelete(
					store,
					rows.map((row) => row.hash),
					batch.nativeDeleteCleanupToken,
				);
			}
			for (const row of rows) {
				if (
					row.previousPending !== undefined ||
					row.previousIndex !== undefined
				) {
					row.lengthDecremented = true;
				}
			}
		}
	}

	/** Persist the append marker first and perform trim deletion as post-marker GC. */
	async commitNativeCommittedAppendFacts(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		await this.flushNativeCommittedExternalNextFacts(transaction);
		await this.flushNativeCommittedAppendFacts(transaction);
		await this.flushNativeCommittedTrimFacts(transaction);
	}

	/** @internal */
	acknowledgeNativeCommittedAppendFacts(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		if (transaction.state !== "open") {
			return;
		}
		if (
			transaction.mutationAdmission &&
			!transaction.mutationAdmission.isReady()
		) {
			throw new Error(
				"Native append-facts transaction is awaiting mutation admission",
			);
		}
		const appendedHashes = new Set<string>();
		for (const row of transaction.rows) {
			if (
				row.lengthIncremented &&
				row.indexSnapshotTaken &&
				row.indexValueBefore === undefined &&
				!appendedHashes.has(row.hash)
			) {
				appendedHashes.add(row.hash);
				this._length++;
			}
		}
		const trimmedHashes = new Set<string>();
		for (const row of transaction.trimRows) {
			if (row.lengthDecremented && !trimmedHashes.has(row.hash)) {
				trimmedHashes.add(row.hash);
				this._length--;
			}
		}
		for (const row of transaction.headRows) {
			if (
				row.pendingRemoved &&
				!this.pendingIndexWrites.has(row.hash) &&
				row.pendingAfterCommit &&
				row.previousGeneration !== undefined
			) {
				this.restorePendingIndexWrite(
					row.hash,
					row.pendingAfterCommit,
					row.previousGeneration,
				);
			}
		}
		transaction.state = "acknowledged";
		this.releaseNativeCommittedAppendFactsTransaction(transaction);
		this.releaseNativeCommittedAppendFactsHashLocks(transaction);
		if (this.pendingIndexWrites.size > 0) {
			this.schedulePendingIndexWriteFlush();
		}
	}

	/** Keep uncertain pending generations and their before-images for intent recovery. */
	retainNativeCommittedAppendFactsForRecovery(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		this.acknowledgeNativeCommittedAppendFacts(transaction);
		const generations = new Map<string, number>();
		for (const row of transaction.rows) {
			if (this.pendingIndexWriteGenerations.get(row.hash) === row.generation)
				generations.set(row.hash, row.generation);
		}
		for (const row of transaction.headRows) {
			if (
				row.previousGeneration !== undefined &&
				this.pendingIndexWriteGenerations.get(row.hash) ===
					row.previousGeneration &&
				this.pendingIndexWrites.get(row.hash) === row.pendingAfterCommit
			)
				generations.set(row.hash, row.previousGeneration);
		}
		if (generations.size > 0) {
			transaction.retainedPendingGenerations = generations;
			this.retainedNativeCommittedAppendFacts.add(transaction);
		}
		this.clearPendingIndexFlushTimer();
	}

	private async deleteNativeCommittedAppendFactsIndexHashes(hashes: string[]) {
		if (hashes.length === 0) {
			return;
		}
		if (hasExactDelete(this.properties.index)) {
			await this.properties.index.delIds(hashes);
			return;
		}
		await this.properties.index.del({
			query: createHashMatchQuery(hashes),
		});
	}

	private async restoreNativeCommittedAppendFactsIndexValue(
		hash: string,
		value: ShallowEntry | undefined,
	) {
		const readCurrent = async () =>
			(await this.properties.index.get(toId(hash)))?.value;
		if (shallowEntryEquals(await readCurrent(), value)) {
			return;
		}
		try {
			if (value) {
				await this.properties.index.put(value);
			} else {
				await this.deleteNativeCommittedAppendFactsIndexHashes([hash]);
			}
		} catch (error) {
			// Index adapters can reject after applying a write. Verify the exact row
			// before recording rollback debt; a matching row is already compensated.
			if (!shallowEntryEquals(await readCurrent(), value)) {
				throw error;
			}
		}
	}

	private rebaseNativeCommittedAppendFactsDependents(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		for (const row of transaction.rows) {
			for (const owner of this.nativeCommittedAppendFactsOwners.get(row.hash) ??
				[]) {
				if (owner === transaction) {
					continue;
				}
				for (const dependent of owner.rows) {
					if (
						dependent.hash === row.hash &&
						dependent.previousGeneration === row.generation
					) {
						dependent.previousPending = row.previousPending;
						dependent.previousGeneration = row.previousGeneration;
					}
				}
			}
		}
	}

	private async performNativeCommittedAppendFactsRollback(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		transaction.state = "rolling-back";
		await transaction.hashLocksReady;
		this.clearPendingIndexFlushTimer();
		try {
			for (let index = transaction.trimRows.length - 1; index >= 0; index--) {
				const row = transaction.trimRows[index]!;
				if (!row.indexDeleteAttempted) {
					continue;
				}
				await this.restoreNativeCommittedAppendFactsIndexValue(
					row.hash,
					row.previousIndex,
				);
			}

			const restoredAppendHashes = new Set<string>();
			for (let index = transaction.rows.length - 1; index >= 0; index--) {
				const row = transaction.rows[index]!;
				if (
					!row.indexWriteAttempted ||
					!row.indexSnapshotTaken ||
					restoredAppendHashes.has(row.hash)
				) {
					continue;
				}
				restoredAppendHashes.add(row.hash);
				await this.restoreNativeCommittedAppendFactsIndexValue(
					row.hash,
					row.indexValueBefore,
				);
			}
			for (let index = transaction.headRows.length - 1; index >= 0; index--) {
				const row = transaction.headRows[index]!;
				if (!row.indexWriteAttempted || row.coveredByAppend) {
					continue;
				}
				await this.restoreNativeCommittedAppendFactsIndexValue(
					row.hash,
					row.previousIndex,
				);
			}
		} catch (error) {
			transaction.state = "rollback-failed";
			this.failedNativeCommittedAppendFactsRollbacks.add(transaction);
			this.nativeCommittedAppendFactsRollbackFailure = error;
			throw new Error(
				"Failed to restore the entry index after a native transaction",
				{ cause: error },
			);
		}

		for (let index = transaction.trimRows.length - 1; index >= 0; index--) {
			const row = transaction.trimRows[index]!;
			const ownsCurrentPending =
				row.previousGeneration !== undefined &&
				this.pendingIndexWriteGenerations.get(row.hash) ===
					row.previousGeneration;
			if (
				row.pendingRemoved &&
				!ownsCurrentPending &&
				!this.pendingIndexWrites.has(row.hash) &&
				row.previousPending !== undefined &&
				row.previousGeneration !== undefined
			) {
				this.restorePendingIndexWrite(
					row.hash,
					row.previousPending,
					row.previousGeneration,
				);
			}
		}
		for (let index = transaction.headRows.length - 1; index >= 0; index--) {
			const row = transaction.headRows[index]!;
			if (
				!row.coveredByAppend &&
				row.pendingRemoved &&
				!this.pendingIndexWrites.has(row.hash) &&
				row.previousPending !== undefined &&
				row.previousGeneration !== undefined
			) {
				this.restorePendingIndexWrite(
					row.hash,
					row.previousPending,
					row.previousGeneration,
				);
			}
		}

		this.rebaseNativeCommittedAppendFactsDependents(transaction);
		for (let index = transaction.rows.length - 1; index >= 0; index--) {
			const row = transaction.rows[index]!;
			const ownsCurrentPending =
				this.pendingIndexWriteGenerations.get(row.hash) === row.generation;
			const removedOwnPendingWithoutReplacement =
				!this.pendingIndexWrites.has(row.hash) &&
				row.pendingRemovedByFlush &&
				!row.hasNewerPendingWrite;
			if (ownsCurrentPending || removedOwnPendingWithoutReplacement) {
				if (
					row.previousPending !== undefined &&
					row.previousGeneration !== undefined
				) {
					this.restorePendingIndexWrite(
						row.hash,
						row.previousPending,
						row.previousGeneration,
					);
				} else {
					this.deletePendingIndexWrite(row.hash, row.generation);
				}
			}
		}

		transaction.state = "rolled-back";
		this.failedNativeCommittedAppendFactsRollbacks.delete(transaction);
		if (this.failedNativeCommittedAppendFactsRollbacks.size === 0) {
			this.nativeCommittedAppendFactsRollbackFailure = undefined;
		}
		this.releaseNativeCommittedAppendFactsTransaction(transaction);
		this.releaseNativeCommittedAppendFactsHashLocks(transaction);
		if (this.pendingIndexWrites.size > 0) {
			this.schedulePendingIndexWriteFlush();
		}
	}

	/** @internal */
	async rollbackNativeCommittedAppendFacts(
		transaction: NativeCommittedAppendFactsTransaction,
	) {
		if (
			transaction.state === "acknowledged" ||
			transaction.state === "rolled-back"
		) {
			return;
		}
		if (transaction.rollbackPromise) {
			return transaction.rollbackPromise;
		}
		const rollbackPromise =
			this.performNativeCommittedAppendFactsRollback(transaction);
		transaction.rollbackPromise = rollbackPromise;
		try {
			await rollbackPromise;
		} finally {
			if (transaction.rollbackPromise === rollbackPromise) {
				transaction.rollbackPromise = undefined;
			}
		}
	}

	/** Retry an incomplete idempotent compensation before accepting more work. */
	async retryFailedNativeCommittedAppendFactsRollbacks() {
		for (const transaction of [
			...this.failedNativeCommittedAppendFactsRollbacks,
		]) {
			await this.rollbackNativeCommittedAppendFacts(transaction);
		}
	}

	getHeads<R extends MaybeResolveOptions = false>(
		gid?: string,
		resolve: R = false as R,
	): ResultsIterator<ReturnTypeFromResolveOptions<R, T>> {
		if (this.properties.nativeGraph?.useHeads) {
			const shape = getResolveShape(resolve);
			if (shape && isHeadHashOnlyShape(shape)) {
				return this.iterateNativeProjected(
					() =>
						this.properties
							.nativeGraph!.graph.heads(gid)
							.map((hash) => ({ hash })),
					shape,
				) as ResultsIterator<ReturnTypeFromResolveOptions<R, T>>;
			}
			if (shape && isHeadDataShape(shape)) {
				return this.iterateNativeProjected(
					() => this.properties.nativeGraph!.graph.headDataEntries(gid),
					shape,
				) as ResultsIterator<ReturnTypeFromResolveOptions<R, T>>;
			}
			return this.iterateNativeHashes(
				() => this.properties.nativeGraph!.graph.heads(gid),
				resolve,
			);
		}

		const query: Query[] = [];
		query.push(new BoolQuery({ key: "head", value: true }));
		if (gid) {
			query.push(
				new StringMatch({
					key: ["meta", "gid"],
					value: gid,
					caseInsensitive: false,
					method: StringMatchMethod.exact,
				}),
			);
		}
		return this.iterate(query, undefined, resolve);
	}

	getHeadsForAppend(gid?: string): SortableEntry[] | undefined {
		if (!this.properties.nativeGraph?.useHeads) {
			return undefined;
		}
		return this.properties.nativeGraph.graph.headEntries(gid);
	}

	async hasHead(gid?: string): Promise<boolean | undefined> {
		if (!this.properties.nativeGraph?.useHeads) {
			return undefined;
		}
		return this.properties.nativeGraph.graph.hasHead(gid);
	}

	async hasAnyHead(gids: Iterable<string>): Promise<boolean | undefined> {
		if (!this.properties.nativeGraph?.useHeads) {
			return undefined;
		}
		const uniqueGids = new Set([...gids].filter(Boolean));
		if (uniqueGids.size === 0) {
			return false;
		}
		return this.properties.nativeGraph.graph.hasAnyHead(uniqueGids);
	}

	async hasAnyHeadBatch(
		gidSets: Iterable<Iterable<string>>,
	): Promise<boolean[] | undefined> {
		if (!this.properties.nativeGraph?.useHeads) {
			return undefined;
		}
		const normalized = [...gidSets].map(
			(gids) => new Set([...gids].filter(Boolean)),
		);
		if (normalized.length === 0) {
			return [];
		}
		return this.properties.nativeGraph.graph.hasAnyHeadBatch(normalized);
	}

	async getMaxHeadDataU32(gid?: string): Promise<number | undefined> {
		if (!this.properties.nativeGraph?.useHeads) {
			return undefined;
		}
		return this.properties.nativeGraph.graph.maxHeadDataU32(gid);
	}

	async getMaxHeadDataU32Batch(
		gids: Iterable<string>,
	): Promise<Array<number | undefined> | undefined> {
		if (!this.properties.nativeGraph?.useHeads) {
			return undefined;
		}
		const normalized = [...gids];
		if (normalized.length === 0) {
			return [];
		}
		return this.properties.nativeGraph.graph.maxHeadDataU32Batch?.(normalized);
	}

	getJoinHeads(gid?: string): Promise<NativeLogJoinEntry[]> {
		if (this.properties.nativeGraph?.useHeads) {
			return Promise.resolve(
				this.properties.nativeGraph.graph.joinHeadEntries(gid),
			);
		}
		return this.getHeads(gid, {
			type: "shape",
			shape: {
				hash: true,
				meta: { type: true, next: true, gid: true, clock: true },
			},
		}).all() as Promise<NativeLogJoinEntry[]>;
	}

	getJoinChildren(next: string): Promise<NativeLogJoinEntry[]> {
		if (this.properties.nativeGraph) {
			return Promise.resolve(
				this.properties.nativeGraph.graph.childJoinEntries(next),
			);
		}
		return this.getHasNext(next, {
			type: "shape",
			shape: {
				hash: true,
				meta: { type: true, next: true, gid: true, clock: true },
			},
		}).all() as Promise<NativeLogJoinEntry[]>;
	}

	getUniqueReferenceGids(hash: string): string[] | undefined {
		if (!this.properties.nativeGraph) {
			return undefined;
		}
		return this.properties.nativeGraph.graph.uniqueReferenceGids(hash);
	}

	getUniqueReferenceGidRowsBatch(
		hashes: Iterable<string>,
	): Array<Array<[string, string]> | undefined> | undefined {
		if (!this.properties.nativeGraph) {
			return undefined;
		}
		const normalized = [...hashes];
		if (normalized.length === 0) {
			return [];
		}
		return this.properties.nativeGraph.graph.uniqueReferenceGidRowsBatch?.(
			normalized,
		);
	}

	getUniqueReferenceGidRowsFlatBatch(
		hashes: Iterable<string>,
	): Array<[number, string, string]> | undefined {
		if (!this.properties.nativeGraph) {
			return undefined;
		}
		const normalized = [...hashes];
		if (normalized.length === 0) {
			return [];
		}
		return this.properties.nativeGraph.graph.uniqueReferenceGidRowsFlatBatch?.(
			normalized,
		);
	}

	planDeleteRecursively(
		from: Iterable<{ hash: string }>,
		skipFirst = false,
	): string[] | undefined {
		if (!this.properties.nativeGraph) {
			return undefined;
		}
		return this.properties.nativeGraph.graph.planDeleteRecursively(
			[...from].map((entry) => entry.hash),
			skipFirst,
		);
	}

	getHasNext<R extends MaybeResolveOptions>(
		next: string,
		resolve?: R,
	): ResultsIterator<ReturnTypeFromResolveOptions<R, T>> {
		const query: Query[] = [
			new StringMatch({
				key: ["meta", "next"],
				value: next,
				caseInsensitive: false,
				method: StringMatchMethod.exact,
			}),
		];
		return this.iterate(query, undefined, resolve);
	}

	countHasNext(next: string, excludeHash: string | undefined = undefined) {
		return this._countHasNext(next, excludeHash);
	}

	private async _countHasNext(
		next: string,
		excludeHash: string | undefined = undefined,
		locked = false,
	) {
		if (this.properties.nativeGraph) {
			return this.properties.nativeGraph.graph.countHasNext(next, excludeHash);
		}
		if (!locked) {
			await this.flushPendingWrites();
		}
		// Under the predecessor lease, pending children cannot be created/deleted,
		// but a background flush may move them into SQL. Exclude the captured set
		// from the one count query, then add it once, without reacquiring its locks.
		const pending = locked
			? [...this.pendingIndexWrites].flatMap(([hash, write]) =>
					hash !== excludeHash &&
					this.materializePendingIndexWrite(hash, write).meta.next.includes(
						next,
					)
						? [hash]
						: [],
				)
			: [];
		const query: Query[] = [
			new StringMatch({
				key: ["meta", "next"],
				value: next,
				caseInsensitive: false,
				method: StringMatchMethod.exact,
			}),
		];
		if (excludeHash) {
			query.push(
				new Not(
					new StringMatch({
						key: ["hash"],
						value: excludeHash,
						caseInsensitive: false,
						method: StringMatchMethod.exact,
					}),
				),
			);
		}
		if (pending.length > 0) {
			query.push(new Not(createHashMatchQuery(pending)));
		}
		return (await this.properties.index.count({ query })) + pending.length;
	}

	private iterateNativeHashes<R extends MaybeResolveOptions>(
		hashes: () => string[],
		options?: R,
	): ResultsIterator<ReturnTypeFromResolveOptions<R, T>> {
		const resolveInFull = options
			? options === true
				? true
				: options.type === "full"
			: false;
		const requestedResolveOptions: ResolveFullyOptions | undefined =
			resolveInFull ? (options as ResolveFullyOptions) : undefined;
		// The native graph can list a HEAD whose block is not materialized in the
		// store: pruning a child promotes its (possibly block-less) parent to a head
		// (rust `LogGraphIndex.delete` -> `set_head`, which only consults the graph's
		// entry map, never the block store). Resolving such a head in full would
		// otherwise throw "Failed to load entry from head". Mirror the tolerance the
		// non-full path already has (a block-less head yields no shallow entry and is
		// filtered out) and `resolveMany`'s own `ignoreMissing` branch: default
		// `ignoreMissing` to true here so a block-less head is SKIPPED rather than
		// crashing. A block-less head is left non-authoritative (not materialized);
		// callers that explicitly set `ignoreMissing: false` still opt out.
		const resolveInFullOptions: ResolveFullyOptions | undefined = resolveInFull
			? typeof requestedResolveOptions === "object"
				? requestedResolveOptions.ignoreMissing === undefined
					? { ...requestedResolveOptions, ignoreMissing: true }
					: requestedResolveOptions
				: { type: "full", ignoreMissing: true }
			: undefined;
		const shape = !resolveInFull
			? ((options as { shape?: Shape } | undefined)?.shape as Shape | undefined)
			: undefined;

		let hashPromise: Promise<string[]> | undefined;
		let offset = 0;
		let complete = false;

		const getHashes = async () => {
			if (!hashPromise) {
				hashPromise = Promise.resolve(hashes());
			}
			return hashPromise;
		};

		const coerce = async (
			hashes: string[],
		): Promise<ReturnTypeFromResolveOptions<R, T>[]> => {
			if (resolveInFull) {
				const resolved = await this.resolveMany(hashes, resolveInFullOptions);
				return resolved.filter(
					(entry) => !!entry,
				) as ReturnTypeFromResolveOptions<R, T>[];
			}

			const shallow = await Promise.all(
				hashes.map((hash) => this.getShallow(hash)),
			);
			return shallow
				.filter((entry) => !!entry)
				.map((entry) =>
					shape ? projectShape(entry.value, shape) : entry.value,
				) as ReturnTypeFromResolveOptions<R, T>[];
		};

		return {
			close: () => undefined,
			done: () => complete,
			next: async (amount: number) => {
				const all = await getHashes();
				const batch = all.slice(offset, offset + amount);
				offset += batch.length;
				complete = offset >= all.length;
				return coerce(batch);
			},
			all: async () => {
				const all = await getHashes();
				const remaining = all.slice(offset);
				offset = all.length;
				complete = true;
				return coerce(remaining);
			},
		};
	}

	private iterateNativeProjected<TValue>(
		values: () => TValue[],
		shape: Shape,
	): ResultsIterator<unknown> {
		let valuesPromise: Promise<TValue[]> | undefined;
		let offset = 0;
		let complete = false;

		const getValues = async () => {
			if (!valuesPromise) {
				valuesPromise = Promise.resolve(values());
			}
			return valuesPromise;
		};

		const coerce = (values: TValue[]) =>
			values.map((value) => projectShape(value, shape));

		return {
			close: () => undefined,
			done: () => complete,
			next: async (amount: number) => {
				const all = await getValues();
				const batch = all.slice(offset, offset + amount);
				offset += batch.length;
				complete = offset >= all.length;
				return coerce(batch);
			},
			all: async () => {
				const all = await getValues();
				const remaining = all.slice(offset);
				offset = all.length;
				complete = true;
				return coerce(remaining);
			},
		};
	}

	iterate<R extends MaybeResolveOptions>(
		query: Query[],
		sort = this.properties.sort.sort,
		options?: R,
	): ResultsIterator<ReturnTypeFromResolveOptions<R, T>> {
		let resolveInFull = options
			? options === true
				? true
				: options.type === "full"
			: false;
		let resolveInFullOptions: ResolveFullyOptions | undefined = resolveInFull
			? (options as ResolveFullyOptions)
			: undefined;

		let nextShape = resolveInFull
			? ({ hash: true } as const)
			: ((options as { shape: Shape })?.shape as Shape);

		let iteratorRef:
			| ReturnType<typeof this.properties.index.iterate>
			| undefined;
		let iteratorPromise:
			| Promise<ReturnType<typeof this.properties.index.iterate>>
			| undefined;

		const getIterator = async () => {
			await this.flushPendingWrites();
			if (!iteratorPromise) {
				iteratorRef = this.properties.index.iterate(
					{ query, sort },
					{ shape: nextShape },
				);
				iteratorPromise = Promise.resolve(iteratorRef);
			}
			return iteratorPromise;
		};

		const next = async (
			amount: number,
		): Promise<ReturnTypeFromResolveOptions<R, T>[]> => {
			const results = await (await getIterator()).next(amount);
			return coerce(results);
		};

		const all = async (): Promise<ReturnTypeFromResolveOptions<R, T>[]> => {
			const results = await (await getIterator()).all();
			return coerce(results);
		};

		const coerce = async (
			results: IndexedResults<{
				[x: string]: any;
			}>,
		): Promise<ReturnTypeFromResolveOptions<R, T>[]> => {
			if (resolveInFull) {
				const maybeResolved = await this.resolveMany(
					results.map((x) => x.value.hash),
					resolveInFullOptions,
				);
				return maybeResolved.filter((x) => !!x) as ReturnTypeFromResolveOptions<
					R,
					T
				>[];
			} else {
				return results.map((x) => x.value) as ReturnTypeFromResolveOptions<
					R,
					T
				>[];
			}
		};

		return {
			close: async () => iteratorRef?.close(),
			done: () => iteratorRef?.done(),
			next,
			all,
		};
	}

	async getOldest<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(resolve?: T): Promise<R | undefined> {
		const nativeHash = this.getNativeTimestampOrderedHash("oldest");
		if (nativeHash) {
			const nativeResult = resolve
				? await this.resolve(nativeHash)
				: (await this.getShallow(nativeHash))?.value;
			if (nativeResult) {
				return nativeResult as R;
			}
		}
		const iterator = this.iterate([], this.properties.sort.sort, resolve);
		const results = await iterator.next(1);
		await iterator.close();
		return results[0] as R;
	}

	async getOldestMany<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(limit: number, resolve?: T): Promise<R[]> {
		return this.getOldestManyMaybe(limit, resolve);
	}

	getOldestManyMaybe<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(limit: number, resolve?: T): MaybePromise<R[]> {
		if (limit <= 0) {
			return [];
		}
		const nativeEntries = this.getNativeOldestEntries(limit, resolve);
		if (nativeEntries) {
			return nativeEntries as R[];
		}
		return this.getOldestManyFromIterator(limit, resolve);
	}

	private async getOldestManyFromIterator<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(limit: number, resolve?: T): Promise<R[]> {
		const iterator = this.iterate([], this.properties.sort.sort, resolve);
		try {
			return (await iterator.next(limit)) as R[];
		} finally {
			await iterator.close();
		}
	}

	private getNativeOldestEntries<T extends boolean>(
		limit: number,
		resolve?: T,
	): ShallowEntry[] | undefined {
		if (resolve || limit <= 0) {
			return;
		}
		const graph = this.properties.nativeGraph?.graph;
		if (!graph?.oldestEntries) {
			return;
		}
		const direction = timestampSortDirection(this.properties.sort.sort);
		if (direction !== SortDirection.ASC) {
			return;
		}
		return graph
			.oldestEntries(limit)
			.map((entry) => this.nativeLogEntryToShallowEntry(entry));
	}

	async getNewest<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(resolve?: T): Promise<R | undefined> {
		const nativeHash = this.getNativeTimestampOrderedHash("newest");
		if (nativeHash) {
			const nativeResult = resolve
				? await this.resolve(nativeHash)
				: (await this.getShallow(nativeHash))?.value;
			if (nativeResult) {
				return nativeResult as R;
			}
		}
		const iterator = this.iterate([], this.sortReversed, resolve);
		const results = await iterator.next(1);
		await iterator.close();
		return results[0] as R;
	}

	private getNativeTimestampOrderedHash(
		position: "oldest" | "newest",
	): string | undefined {
		const graph = this.properties.nativeGraph?.graph;
		if (!graph?.oldestHash || !graph.newestHash) {
			return;
		}
		const direction = timestampSortDirection(this.properties.sort.sort);
		if (direction == null) {
			return;
		}
		const useNewest =
			direction === SortDirection.ASC
				? position === "newest"
				: position === "oldest";
		return useNewest ? graph.newestHash() : graph.oldestHash();
	}

	async getBefore<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(before: ShallowOrFullEntry<any>, resolve?: T): Promise<R | undefined> {
		const iterator = this.iterate(
			this.properties.sort.before(before),
			this.sortReversed,
			resolve,
		);
		const results = await iterator.next(1);
		await iterator.close();
		return results[0] as R;
	}
	async getAfter<
		T extends boolean,
		R = T extends true ? Entry<any> : ShallowEntry,
	>(before: ShallowOrFullEntry<any>, resolve?: T): Promise<R | undefined> {
		const iterator = this.iterate(
			this.properties.sort.after(before),
			this.properties.sort.sort,
			resolve,
		);
		const results = await iterator.next(1);
		await iterator.close();

		return results[0] as R;
	}

	async get(k: string, options?: ResolveFullyOptions) {
		return this.resolve(k, options);
	}

	async getMany(k: string[], options?: ResolveFullyOptions) {
		return this.resolveMany(k, options);
	}

	async planJoin(
		entry: Pick<Entry<T>, "hash" | "meta">,
		reset?: boolean,
	): Promise<JoinPlan> {
		if (this.properties.nativeGraph) {
			const cutCheck = this.properties.nativeGraph.useHeads
				? {
						gid: entry.meta.gid,
						wallTime: entry.meta.clock.timestamp.wallTime,
						logical: entry.meta.clock.timestamp.logical,
					}
				: undefined;
			return this.properties.nativeGraph.graph.planJoin(
				entry.hash,
				entry.meta.next,
				entry.meta.type,
				reset === true,
				cutCheck,
			);
		}
		if (!reset && (await this.getShallow(entry.hash)) != null) {
			return {
				skip: true,
				missingParents: [],
				cutChecked: false,
				coveredByCut: false,
			};
		}
		if (entry.meta.type === EntryType.CUT) {
			return {
				skip: false,
				missingParents: [],
				cutChecked: false,
				coveredByCut: false,
			};
		}

		const missingParents: string[] = [];
		for (const next of entry.meta.next) {
			if (reset || (await this.getShallow(next)) == null) {
				missingParents.push(next);
			}
		}
		return {
			skip: false,
			missingParents,
			cutChecked: false,
			coveredByCut: false,
		};
	}

	async planJoinBatch(
		entries: Array<Pick<Entry<T>, "hash" | "meta">>,
		reset?: boolean,
		profile?: EntryIndexProfileSink,
	): Promise<JoinPlan[]> {
		if (entries.length === 0) {
			return [];
		}
		if (this.properties.nativeGraph?.graph.planJoinBatch) {
			const prepareStartedAt = entryIndexProfileStart(profile);
			const nativeInputs = entries.map((entry) => ({
				hash: entry.hash,
				next: entry.meta.next,
				type: entry.meta.type,
				cutCheck: this.properties.nativeGraph!.useHeads
					? {
							gid: entry.meta.gid,
							wallTime: entry.meta.clock.timestamp.wallTime,
							logical: entry.meta.clock.timestamp.logical,
						}
					: undefined,
			}));
			emitEntryIndexProfileDuration(profile, prepareStartedAt, {
				name: "log.entryIndex.planJoinBatch.prepareNative",
				component: "log",
				entries: entries.length,
				messages: 1,
				details: {
					cutChecks: nativeInputs.reduce(
						(sum, input) => sum + (input.cutCheck ? 1 : 0),
						0,
					),
				},
			});
			const nativeStartedAt = entryIndexProfileStart(profile);
			const plans = this.properties.nativeGraph.graph.planJoinBatch(
				nativeInputs,
				reset === true,
			);
			emitEntryIndexProfileDuration(profile, nativeStartedAt, {
				name: "log.entryIndex.planJoinBatch.nativeGraph",
				component: "log",
				entries: entries.length,
				messages: 1,
			});
			return plans;
		}

		const fallbackStartedAt = entryIndexProfileStart(profile);
		const plans: JoinPlan[] = [];
		for (const entry of entries) {
			plans.push(await this.planJoin(entry, reset));
		}
		emitEntryIndexProfileDuration(profile, fallbackStartedAt, {
			name: "log.entryIndex.planJoinBatch.fallback",
			component: "log",
			entries: entries.length,
			messages: 1,
		});
		return plans;
	}

	async getShallow(k: string) {
		const pending = this.getPendingIndexWrite(k);
		if (pending) {
			return { id: toId(k), value: pending };
		}
		return this.properties.index.get(toId(k));
	}

	getNativeEntryMetadataBatch(
		hashes: Iterable<string>,
	): Array<NativeLogEntryMetadata | undefined> | undefined {
		if (!this.properties.nativeGraph) {
			return undefined;
		}
		const normalized = [...hashes];
		if (normalized.length === 0) {
			return [];
		}
		return this.properties.nativeGraph.graph.entryMetadataBatch?.(normalized);
	}

	getNativeEntryMetadataHintsBatch(
		hashes: Iterable<string>,
	): Array<NativeLogEntryMetadata | undefined> | undefined {
		if (!this.properties.nativeGraph) {
			return undefined;
		}
		const normalized = [...hashes];
		if (normalized.length === 0) {
			return [];
		}
		return (
			this.properties.nativeGraph.graph.entryMetadataHintsBatch?.(normalized) ??
			this.properties.nativeGraph.graph.entryMetadataBatch?.(normalized)
		);
	}

	async has(k: string) {
		if (this.properties.nativeGraph) {
			return this.properties.nativeGraph.graph.has(k);
		}
		return this.hasShallowRow(k);
	}

	/**
	 * Membership in the same pending or indexed rows as getShallow, without
	 * materializing metadata. A native graph vertex alone is not a row.
	 */
	hasShallowRow(k: string): MaybePromise<boolean> {
		if (this.pendingIndexWrites.has(k)) {
			return true;
		}
		return mapMaybePromise(
			this.properties.index.get(toId(k), { shape: { hash: true } }),
			(row) => row != null,
		);
	}

	async hasMany(hashes: Iterable<string>) {
		if (this.properties.nativeGraph) {
			return this.properties.nativeGraph.graph.hasMany(
				new Set([...hashes].filter(Boolean)),
			);
		}
		const batchSize = 64;
		const existing = new Set<string>();
		const missing: string[] = [];
		for (const hash of new Set([...hashes].filter(Boolean))) {
			if (this.pendingIndexWrites.has(hash)) {
				existing.add(hash);
				continue;
			}
			missing.push(hash);
		}

		if (missing.length === 0) {
			return existing;
		}

		for (let i = 0; i < missing.length; i += batchSize) {
			const batch = missing.slice(i, i + batchSize);
			const iterator = this.properties.index.iterate(
				{
					query:
						batch.length === 1
							? new StringMatch({
									key: "hash",
									value: batch[0]!,
								})
							: new Or(
									batch.map(
										(hash) =>
											new StringMatch({
												key: "hash",
												value: hash,
											}),
									),
								),
				},
				{
					shape: { hash: true },
				},
			);
			try {
				const indexed = await iterator.all();
				for (const entry of indexed) {
					existing.add(entry.value.hash);
				}
			} finally {
				await iterator.close();
			}
		}

		return existing;
	}

	private async hasExactRow(expected: ShallowEntry) {
		try {
			const row = await this.properties.index.get(toId(expected.hash));
			return shallowEntryEquals(row?.value, expected);
		} catch {
			// A failed read cannot establish admission.
			return false;
		}
	}

	async put(
		entry: Entry<any>,
		properties: {
			unique: boolean;
			isHead: boolean;
			toMultiHash: boolean;
			deferIndexWrite?: boolean;
			hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
		},
	) {
		if (properties.toMultiHash) {
			const existingHash = entry.hash;
			const preparedBlock = Entry.takePreparedBlock(entry);
			try {
				let hash: string;
				if (preparedBlock) {
					hash = await putPreparedEntryBlock(
						this.properties.store,
						preparedBlock,
					);
					entry.size = preparedBlock.block.bytes.length;
				} else {
					entry.hash = undefined as any;
					hash = await Entry.toMultihash(this.properties.store, entry);
				}
				entry.hash = existingHash;
				if (entry.hash === undefined) {
					entry.hash = hash; // can happen if you sync entries that you load directly from ipfs
				} else if (existingHash !== entry.hash) {
					log.error("Head hash didn't match the contents");
					throw new Error("Head hash didn't match the contents");
				}
			} catch (error) {
				log.error(error);
				throw error;
			}
		} else {
			if (!entry.hash) {
				throw new Error("Missing hash");
			}
		}
		const hashMutationLockOwner =
			properties.hashMutationLockOwner ??
			(await this.acquireHashMutationLocks([entry.hash, ...entry.meta.next]));
		this.assertHashMutationLocks(hashMutationLockOwner, [
			entry.hash,
			...entry.meta.next,
		]);
		let notifyShadowedGids: (() => void) | undefined;
		let appliedFailure: EntryIndexPostCommitError | undefined;

		try {
			const existingPromise = this.insertionPromises.get(entry.hash);
			if (existingPromise) {
				return await existingPromise;
			} else {
				const fn = async () => {
					let admitted = false;
					try {
						const isNew =
							properties.unique === true || !(await this.has(entry.hash));
						const shallowEntry =
							Entry.takePreparedShallowEntry(entry, properties.isHead) ??
							entry.toShallow(properties.isHead);
						const nativeEntry =
							Entry.takePreparedNativeLogEntry(entry, properties.isHead) ??
							toNativeLogEntry(shallowEntry);
						const shouldDeferIndexWrite =
							properties.deferIndexWrite === true &&
							properties.isHead &&
							entry.meta.type !== EntryType.CUT &&
							entry.meta.next.length === 0;

						if (shouldDeferIndexWrite) {
							this.setPendingIndexWrite(entry.hash, shallowEntry);
							this.schedulePendingIndexWriteFlush();
						} else {
							await this.flushPendingWrites(
								entry.meta.next,
								hashMutationLockOwner,
							);
							try {
								await this.properties.index.put(shallowEntry);
							} catch (error) {
								// An adapter may reject after applying the row. Finish
								// graph and head updates only on exact evidence under lock.
								if (!isNew || !(await this.hasExactRow(shallowEntry)))
									throw error;
								appliedFailure = new EntryIndexPostCommitError(
									entry.hash,
									error,
								);
							}
						}
						admitted = true;
						if (isNew) this._length++;
						this.cache.add(entry.hash, entry);
						this.properties.nativeGraph?.graph.put(nativeEntry);

						// check if gids has been shadowed, by query all nexts that have a different gid
						notifyShadowedGids =
							await this.prepareShadowedGidNotification(entry);

						// mark all next entries as not heads
						await this.privateUpdateNextHeadProperty(
							entry,
							false,
							hashMutationLockOwner,
						);
					} catch (error) {
						if (admitted) {
							throw new EntryIndexPostCommitError(entry.hash, error);
						}
						throw error;
					}
				};
				const promise = fn().finally(() => {
					this.insertionPromises.delete(entry.hash);
				});
				this.insertionPromises.set(entry.hash, promise);
				await promise;
			}
		} finally {
			if (hashMutationLockOwner && !properties.hashMutationLockOwner) {
				this.releaseHashMutationLocks(hashMutationLockOwner);
			}
		}
		if (notifyShadowedGids) {
			try {
				notifyShadowedGids();
			} catch (error) {
				throw new EntryIndexPostCommitError(entry.hash, error);
			}
		}
		if (appliedFailure) throw appliedFailure;
	}

	async putAppendBatch(
		entries: Entry<any>[],
		properties: {
			unique: boolean;
			externalNextHashes?: string[];
			prepared?: {
				shallowEntries: ShallowEntry[];
				nativeEntries?: NativeLogEntry[];
				nativeGraphUpdated?: boolean;
				nativeBlocksCommitted?: boolean;
			};
			heads?: boolean[];
			deferIndexWrite?: boolean;
			profile?: EntryIndexProfileSink;
			hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
		},
	) {
		if (entries.length === 0) {
			return;
		}
		if (
			entries.length === 1 &&
			properties.prepared?.nativeGraphUpdated !== true
		) {
			return this.put(entries[0], {
				unique: properties.unique,
				isHead: true,
				toMultiHash: false,
				deferIndexWrite: properties.deferIndexWrite,
				hashMutationLockOwner: properties.hashMutationLockOwner,
			});
		}

		for (const entry of entries) {
			if (!entry.hash) {
				throw new Error("Missing hash");
			}
			const existingPromise = this.insertionPromises.get(entry.hash);
			if (existingPromise) {
				await existingPromise;
			}
		}
		const affectedHashes = [
			...entries.flatMap((entry) => [entry.hash, ...entry.meta.next]),
			...(properties.externalNextHashes ?? []),
		];
		const hashMutationLockOwner =
			properties.hashMutationLockOwner ??
			(await this.acquireHashMutationLocks(affectedHashes));
		this.assertHashMutationLocks(hashMutationLockOwner, affectedHashes);
		const shadowedGidNotifications: Array<() => void> = [];

		try {
			let transaction: NativeCommittedAppendFactsTransaction | undefined;
			const promise = (async () => {
				const profile = properties.profile;
				const prepareStartedAt = entryIndexProfileStart(profile);
				const externalNexts = new Set<string>(
					properties.externalNextHashes ?? [],
				);
				const shouldDiscoverExternalNexts = !properties.externalNextHashes;
				const batchHashes = shouldDiscoverExternalNexts
					? new Set(entries.map((entry) => entry.hash))
					: undefined;
				const putBatch =
					!this.properties.onGidRemoved && this.properties.index.putBatch;
				const shallowEntries: ShallowEntry[] = [];
				const nativeGraphUpdated =
					properties.prepared?.nativeGraphUpdated === true;
				const nativeCommitOwnsHotIndex =
					nativeGraphUpdated &&
					properties.prepared?.nativeBlocksCommitted === true &&
					!this.properties.onGidRemoved;
				const nativeGraphPutAppendChain =
					!nativeGraphUpdated &&
					!this.properties.onGidRemoved &&
					!properties.heads &&
					properties.externalNextHashes &&
					this.properties.nativeGraph?.graph.putAppendChain
						? this.properties.nativeGraph.graph.putAppendChain.bind(
								this.properties.nativeGraph.graph,
							)
						: undefined;
				const nativeGraphPutBatch =
					!nativeGraphUpdated &&
					!this.properties.onGidRemoved &&
					this.properties.nativeGraph?.graph.putBatch
						? this.properties.nativeGraph.graph.putBatch.bind(
								this.properties.nativeGraph.graph,
							)
						: undefined;
				const deferBatchIndexWrite =
					properties.deferIndexWrite === true &&
					!!putBatch &&
					!!this.properties.nativeGraph &&
					!this.properties.onGidRemoved &&
					entries.every((entry) => entry.meta.type !== EntryType.CUT);
				if (putBatch && !nativeGraphUpdated && !deferBatchIndexWrite) {
					transaction = await this.snapshotAppendBatch(
						affectedHashes,
						hashMutationLockOwner,
					);
				}
				const nativeEntries: NativeLogEntry[] = [];
				for (let i = 0; i < entries.length; i++) {
					const entry = entries[i];
					const isHead = properties.heads?.[i] ?? i === entries.length - 1;
					if (!transaction) {
						if (properties.unique === true || !(await this.has(entry.hash))) {
							this._length++;
						}
						this.cache.add(entry.hash, entry);
					}
					const preparedShallowEntry = properties.prepared?.shallowEntries[i];
					if (preparedShallowEntry) {
						preparedShallowEntry.head = isHead;
					}
					const shallowEntry =
						preparedShallowEntry ??
						Entry.takePreparedShallowEntry(entry, isHead) ??
						entry.toShallow(isHead);
					if (nativeCommitOwnsHotIndex) {
						this.setPendingIndexWrite(entry.hash, shallowEntry);
						if (batchHashes) {
							for (const next of entry.meta.next) {
								if (!batchHashes.has(next)) {
									externalNexts.add(next);
								}
							}
						}
						continue;
					}
					const preparedNativeEntry = properties.prepared?.nativeEntries?.[i];
					if (preparedNativeEntry) {
						preparedNativeEntry.head = isHead;
					}
					const nativeEntry =
						!nativeGraphUpdated &&
						this.properties.nativeGraph &&
						(preparedNativeEntry ??
							Entry.takePreparedNativeLogEntry(entry, isHead) ??
							toNativeLogEntry(shallowEntry));
					if (putBatch) {
						shallowEntries.push(shallowEntry);
						nativeEntry && nativeEntries.push(nativeEntry);
					} else {
						await this.properties.index.put(shallowEntry);
						if (nativeGraphPutAppendChain || nativeGraphPutBatch) {
							nativeEntry && nativeEntries.push(nativeEntry);
						} else {
							if (nativeEntry) {
								this.properties.nativeGraph?.graph.put(nativeEntry);
								const notify = await this.prepareShadowedGidNotification(entry);
								if (notify) shadowedGidNotifications.push(notify);
							}
						}
					}

					if (batchHashes) {
						for (const next of entry.meta.next) {
							if (!batchHashes.has(next)) {
								externalNexts.add(next);
							}
						}
					}
				}
				emitEntryIndexProfileDuration(profile, prepareStartedAt, {
					name: "log.entryIndex.putAppendBatch.prepare",
					component: "log",
					entries: entries.length,
					messages: 1,
					details: {
						unique: properties.unique,
						usedPreparedShallowEntries:
							properties.prepared?.shallowEntries.length ?? 0,
						usedPreparedNativeEntries:
							properties.prepared?.nativeEntries?.length ?? 0,
						nativeEntries: nativeEntries.length,
						discoverExternalNexts: shouldDiscoverExternalNexts,
					},
				});

				const putNativeEntries = (allowLoopFallback: boolean) => {
					if (nativeEntries.length === 0) {
						return;
					}
					if (nativeGraphPutAppendChain) {
						const nativePutStartedAt = entryIndexProfileStart(profile);
						nativeGraphPutAppendChain(nativeEntries);
						emitEntryIndexProfileDuration(profile, nativePutStartedAt, {
							name: "log.entryIndex.putAppendBatch.nativeGraphPut",
							component: "log",
							entries: nativeEntries.length,
							messages: 1,
							details: { method: "putAppendChain" },
						});
					} else if (nativeGraphPutBatch) {
						const nativePutStartedAt = entryIndexProfileStart(profile);
						nativeGraphPutBatch(nativeEntries);
						emitEntryIndexProfileDuration(profile, nativePutStartedAt, {
							name: "log.entryIndex.putAppendBatch.nativeGraphPut",
							component: "log",
							entries: nativeEntries.length,
							messages: 1,
							details: { method: "putBatch" },
						});
					} else if (allowLoopFallback) {
						const nativePutStartedAt = entryIndexProfileStart(profile);
						for (const nativeEntry of nativeEntries) {
							this.properties.nativeGraph?.graph.put(nativeEntry);
						}
						emitEntryIndexProfileDuration(profile, nativePutStartedAt, {
							name: "log.entryIndex.putAppendBatch.nativeGraphPut",
							component: "log",
							entries: nativeEntries.length,
							messages: 1,
							details: { method: "putLoop" },
						});
					}
				};

				if (nativeCommitOwnsHotIndex) {
					this.schedulePendingIndexWriteFlush();
				} else if (deferBatchIndexWrite) {
					const indexPutStartedAt = entryIndexProfileStart(profile);
					for (const shallowEntry of shallowEntries) {
						this.setPendingIndexWrite(shallowEntry.hash, shallowEntry);
					}
					this.schedulePendingIndexWriteFlush();
					emitEntryIndexProfileDuration(profile, indexPutStartedAt, {
						name: "log.entryIndex.putAppendBatch.indexPut",
						component: "log",
						entries: shallowEntries.length,
						messages: 1,
						details: { deferred: true },
					});
					putNativeEntries(true);
				} else if (putBatch) {
					const indexPutStartedAt = entryIndexProfileStart(profile);
					for (const row of transaction?.headRows ?? []) {
						row.indexWriteAttempted = true;
					}
					await putBatch.call(this.properties.index, shallowEntries);
					emitEntryIndexProfileDuration(profile, indexPutStartedAt, {
						name: "log.entryIndex.putAppendBatch.indexPut",
						component: "log",
						entries: shallowEntries.length,
						messages: 1,
					});
					if (!transaction) {
						putNativeEntries(true);
					}
				} else if (nativeEntries.length > 0) {
					putNativeEntries(false);
				}

				if (externalNexts.size > 0) {
					const externalNextStartedAt = entryIndexProfileStart(profile);
					await this.privateUpdateNextHeadHashes(
						[...externalNexts],
						false,
						hashMutationLockOwner,
					);
					emitEntryIndexProfileDuration(profile, externalNextStartedAt, {
						name: "log.entryIndex.putAppendBatch.externalNexts",
						component: "log",
						entries: externalNexts.size,
						messages: 1,
					});
				}
				if (transaction) {
					this.acknowledgeNativeCommittedAppendFacts(transaction);
					const appendedHashes = new Set(entries.map((entry) => entry.hash));
					this._length += transaction.headRows.filter(
						(row) => !row.previousIndex && appendedHashes.has(row.hash),
					).length;
					for (const entry of entries) {
						this.cache.add(entry.hash, entry);
					}
					putNativeEntries(true);
				}
			})()
				.catch(async (error) => {
					if (transaction?.state === "open") {
						try {
							const appendedHashes = new Set(
								entries.map((entry) => entry.hash),
							);
							await this.withCacheInvalidation(
								transaction.headRows
									.filter(
										(row) => !row.previousIndex && appendedHashes.has(row.hash),
									)
									.map((row) => row.hash),
								() => this.rollbackNativeCommittedAppendFacts(transaction!),
							);
						} catch (rollbackError) {
							throw new AggregateError(
								[error, rollbackError],
								"Append batch failed and entry-index compensation is incomplete",
								{ cause: error },
							);
						}
					}
					throw error;
				})
				.finally(() => {
					for (const entry of entries) {
						this.insertionPromises.delete(entry.hash);
					}
				});

			for (const entry of entries) {
				this.insertionPromises.set(entry.hash, promise);
			}

			await promise;
		} finally {
			if (hashMutationLockOwner && !properties.hashMutationLockOwner) {
				this.releaseHashMutationLocks(hashMutationLockOwner);
			}
		}
		for (const notify of shadowedGidNotifications) notify();
	}

	// Internal trusted receive path for callers that can supply prepared append facts.
	async putAppendFactsBatch(
		entries: PreparedAppendIndexFacts[],
		properties: {
			unique: boolean;
			externalNextHashes?: string[];
			heads?: boolean[];
			deferIndexWrite?: boolean;
			nativeGraphUpdated?: boolean;
			profile?: EntryIndexProfileSink;
			hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
		},
	) {
		if (entries.length === 0) {
			return;
		}
		if (this.properties.onGidRemoved) {
			throw new Error(
				"Prepared append facts batch requires no onGidRemoved hook",
			);
		}

		for (const entry of entries) {
			if (!entry.hash) {
				throw new Error("Missing hash");
			}
			const existingPromise = this.insertionPromises.get(entry.hash);
			if (existingPromise) {
				await existingPromise;
			}
		}
		const hashMutationLockOwner =
			properties.hashMutationLockOwner ??
			(await this.acquireHashMutationLocks([
				...entries.flatMap((entry) => [entry.hash, ...entry.meta.next]),
				...(properties.externalNextHashes ?? []),
			]));
		this.assertHashMutationLocks(hashMutationLockOwner, [
			...entries.flatMap((entry) => [entry.hash, ...entry.meta.next]),
			...(properties.externalNextHashes ?? []),
		]);

		try {
			const promise = (async () => {
				const profile = properties.profile;
				const prepareStartedAt = entryIndexProfileStart(profile);
				const externalNexts = new Set<string>(
					properties.externalNextHashes ?? [],
				);
				const shouldDiscoverExternalNexts = !properties.externalNextHashes;
				const batchHashes = shouldDiscoverExternalNexts
					? new Set(entries.map((entry) => entry.hash))
					: undefined;
				const putBatch = this.properties.index.putBatch;
				const shallowEntries: ShallowEntry[] = [];
				const nativeEntries: NativeLogEntry[] = [];
				const nativeGraphUpdated = properties.nativeGraphUpdated === true;
				const nativeGraphPutAppendChain =
					!nativeGraphUpdated &&
					(!properties.heads ||
						(entries.length === 1 && properties.heads[0] === true)) &&
					properties.externalNextHashes &&
					this.properties.nativeGraph?.graph.putAppendChain
						? this.properties.nativeGraph.graph.putAppendChain.bind(
								this.properties.nativeGraph.graph,
							)
						: undefined;
				const nativeGraphPutBatch =
					!nativeGraphUpdated && this.properties.nativeGraph?.graph.putBatch
						? this.properties.nativeGraph.graph.putBatch.bind(
								this.properties.nativeGraph.graph,
							)
						: undefined;
				const deferBatchIndexWrite =
					properties.deferIndexWrite === true &&
					!!this.properties.nativeGraph &&
					entries.every((entry) => entry.meta.type !== EntryType.CUT);
				const lazyNativeGraphUpdatedDeferredIndexWrite =
					nativeGraphUpdated && deferBatchIndexWrite;

				for (let i = 0; i < entries.length; i++) {
					const entry = entries[i]!;
					const isHead = properties.heads?.[i] ?? i === entries.length - 1;
					if (properties.unique === true || !(await this.has(entry.hash))) {
						this._length++;
					}

					let shallowEntry: ShallowEntry | undefined;
					if (lazyNativeGraphUpdatedDeferredIndexWrite) {
						this.setPendingIndexWrite(entry.hash, () =>
							materializePreparedAppendShallowEntry(entry, isHead),
						);
					} else {
						shallowEntry = materializePreparedAppendShallowEntry(entry, isHead);
					}
					const nativeEntry =
						!nativeGraphUpdated &&
						this.properties.nativeGraph &&
						(entry.nativeEntry ??
							toNativeLogEntry(
								shallowEntry ??
									materializePreparedAppendShallowEntry(entry, isHead),
							));
					if (nativeEntry) {
						nativeEntry.head = isHead;
					}
					if (lazyNativeGraphUpdatedDeferredIndexWrite) {
						// The native commit already updated blocks/graph; keep the JS
						// compatibility index write lazy for later flushes.
					} else if (deferBatchIndexWrite || putBatch) {
						shallowEntries.push(shallowEntry!);
						nativeEntry && nativeEntries.push(nativeEntry);
					} else {
						await this.properties.index.put(shallowEntry!);
						nativeEntry && nativeEntries.push(nativeEntry);
					}

					if (batchHashes) {
						for (const next of entry.meta.next) {
							if (!batchHashes.has(next)) {
								externalNexts.add(next);
							}
						}
					}
				}
				emitEntryIndexProfileDuration(profile, prepareStartedAt, {
					name: "log.entryIndex.putAppendFactsBatch.prepare",
					component: "log",
					entries: entries.length,
					messages: 1,
					details: {
						unique: properties.unique,
						nativeEntries: nativeEntries.length,
						discoverExternalNexts: shouldDiscoverExternalNexts,
						nativeGraphUpdated,
					},
				});

				const putNativeEntries = (allowLoopFallback: boolean) => {
					if (nativeEntries.length === 0) {
						return;
					}
					if (nativeGraphPutAppendChain) {
						const nativePutStartedAt = entryIndexProfileStart(profile);
						nativeGraphPutAppendChain(nativeEntries);
						emitEntryIndexProfileDuration(profile, nativePutStartedAt, {
							name: "log.entryIndex.putAppendFactsBatch.nativeGraphPut",
							component: "log",
							entries: nativeEntries.length,
							messages: 1,
							details: { method: "putAppendChain" },
						});
					} else if (nativeGraphPutBatch) {
						const nativePutStartedAt = entryIndexProfileStart(profile);
						nativeGraphPutBatch(nativeEntries);
						emitEntryIndexProfileDuration(profile, nativePutStartedAt, {
							name: "log.entryIndex.putAppendFactsBatch.nativeGraphPut",
							component: "log",
							entries: nativeEntries.length,
							messages: 1,
							details: { method: "putBatch" },
						});
					} else if (allowLoopFallback) {
						const nativePutStartedAt = entryIndexProfileStart(profile);
						for (const nativeEntry of nativeEntries) {
							this.properties.nativeGraph?.graph.put(nativeEntry);
						}
						emitEntryIndexProfileDuration(profile, nativePutStartedAt, {
							name: "log.entryIndex.putAppendFactsBatch.nativeGraphPut",
							component: "log",
							entries: nativeEntries.length,
							messages: 1,
							details: { method: "putLoop" },
						});
					}
				};

				if (deferBatchIndexWrite) {
					const indexPutStartedAt = entryIndexProfileStart(profile);
					if (!lazyNativeGraphUpdatedDeferredIndexWrite) {
						for (const shallowEntry of shallowEntries) {
							this.setPendingIndexWrite(shallowEntry.hash, shallowEntry);
						}
					}
					this.schedulePendingIndexWriteFlush();
					emitEntryIndexProfileDuration(profile, indexPutStartedAt, {
						name: "log.entryIndex.putAppendFactsBatch.indexPut",
						component: "log",
						entries: lazyNativeGraphUpdatedDeferredIndexWrite
							? entries.length
							: shallowEntries.length,
						messages: 1,
						details: {
							deferred: true,
							lazy: lazyNativeGraphUpdatedDeferredIndexWrite,
						},
					});
					putNativeEntries(true);
				} else if (putBatch) {
					const indexPutStartedAt = entryIndexProfileStart(profile);
					await putBatch.call(this.properties.index, shallowEntries);
					emitEntryIndexProfileDuration(profile, indexPutStartedAt, {
						name: "log.entryIndex.putAppendFactsBatch.indexPut",
						component: "log",
						entries: shallowEntries.length,
						messages: 1,
					});
					putNativeEntries(true);
				} else if (nativeEntries.length > 0) {
					putNativeEntries(true);
				}

				if (externalNexts.size > 0) {
					const externalNextStartedAt = entryIndexProfileStart(profile);
					await this.privateUpdateNextHeadHashes(
						[...externalNexts],
						false,
						hashMutationLockOwner,
					);
					emitEntryIndexProfileDuration(profile, externalNextStartedAt, {
						name: "log.entryIndex.putAppendFactsBatch.externalNexts",
						component: "log",
						entries: externalNexts.size,
						messages: 1,
					});
				}
			})().finally(() => {
				for (const entry of entries) {
					this.insertionPromises.delete(entry.hash);
				}
			});

			for (const entry of entries) {
				this.insertionPromises.set(entry.hash, promise);
			}

			return await promise;
		} finally {
			if (hashMutationLockOwner && !properties.hashMutationLockOwner) {
				this.releaseHashMutationLocks(hashMutationLockOwner);
			}
		}
	}

	/** @internal */
	async putNativeCommittedAppend(
		entry: Entry<any>,
		properties: {
			unique: boolean;
			externalNextHashes: string[];
			shallowEntry?: ShallowEntry;
			isHead?: boolean;
			hashMutationLockOwner?: EntryIndexHashMutationLockOwner;
		},
	) {
		if (!entry.hash) {
			throw new Error("Missing hash");
		}
		const hashMutationLockOwner =
			properties.hashMutationLockOwner ??
			(await this.acquireHashMutationLocks([
				entry.hash,
				...properties.externalNextHashes,
			]));
		this.assertHashMutationLocks(hashMutationLockOwner, [
			entry.hash,
			...properties.externalNextHashes,
		]);
		try {
			const existingPromise = this.insertionPromises.get(entry.hash);
			if (existingPromise) {
				await existingPromise;
			}

			const promise = (async () => {
				const isHead = properties.isHead ?? true;
				if (properties.unique === true || !(await this.has(entry.hash))) {
					this._length++;
				}

				this.cache.add(entry.hash, entry);
				const shallowEntry =
					properties.shallowEntry ??
					Entry.takePreparedShallowEntry(entry, isHead) ??
					entry.toShallow(isHead);
				shallowEntry.head = isHead;
				this.setPendingIndexWrite(entry.hash, shallowEntry);
				this.schedulePendingIndexWriteFlush();

				if (properties.externalNextHashes.length > 0) {
					await this.privateUpdateNextHeadHashes(
						properties.externalNextHashes,
						false,
						hashMutationLockOwner,
					);
				}
			})().finally(() => {
				this.insertionPromises.delete(entry.hash);
			});

			this.insertionPromises.set(entry.hash, promise);
			return await promise;
		} finally {
			if (hashMutationLockOwner && !properties.hashMutationLockOwner) {
				this.releaseHashMutationLocks(hashMutationLockOwner);
			}
		}
	}

	/** @internal */
	putNativeCommittedAppendFacts(
		properties: {
			hash: string;
			unique: boolean;
			externalNextHashes: string[];
			shallowEntry?: ShallowEntry;
			getShallowEntry?: () => ShallowEntry;
			isHead?: boolean;
		},
		transaction?: NativeCommittedAppendFactsTransaction,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	): Promise<void> | void {
		if (!properties.hash) {
			throw new Error("Missing hash");
		}
		if (!properties.shallowEntry && !properties.getShallowEntry) {
			throw new Error("Missing shallow entry");
		}
		if (!transaction && hashMutationLockOwner) {
			this.assertHashMutationLocks(hashMutationLockOwner, [
				properties.hash,
				...properties.externalNextHashes,
			]);
		}
		if (!transaction && this.properties.nativeGraph && !hashMutationLockOwner) {
			return this.withHashMutationLocks(
				[properties.hash, ...properties.externalNextHashes],
				(owner) =>
					this.putNativeCommittedAppendFactsLocked(
						properties,
						undefined,
						owner,
					),
			);
		}
		return this.putNativeCommittedAppendFactsLocked(
			properties,
			transaction,
			hashMutationLockOwner,
		);
	}

	private putNativeCommittedAppendFactsLocked(
		properties: {
			hash: string;
			unique: boolean;
			externalNextHashes: string[];
			shallowEntry?: ShallowEntry;
			getShallowEntry?: () => ShallowEntry;
			isHead?: boolean;
		},
		transaction?: NativeCommittedAppendFactsTransaction,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	): Promise<void> | void {
		if (transaction) {
			this.stageNativeCommittedAppendExternalNextHashes(
				transaction,
				properties.externalNextHashes,
			);
		}
		const existingPromise = this.insertionPromises.get(properties.hash);
		if (
			!existingPromise &&
			properties.unique === true &&
			(properties.externalNextHashes.length === 0 || transaction !== undefined)
		) {
			const isHead = properties.isHead ?? true;
			if (!transaction) {
				this._length++;
			}
			const pending =
				properties.shallowEntry ??
				(() => {
					const shallowEntry = properties.getShallowEntry!();
					shallowEntry.head = isHead;
					return shallowEntry;
				});
			if (properties.shallowEntry) {
				properties.shallowEntry.head = isHead;
			}
			if (transaction) {
				return this.stageNativeCommittedAppendFact(
					transaction,
					properties.hash,
					pending,
					true,
				);
			} else {
				this.setPendingIndexWrite(properties.hash, pending);
				this.schedulePendingIndexWriteFlush();
			}
			return;
		}

		return this.putNativeCommittedAppendFactsAsync(
			properties,
			existingPromise,
			transaction,
			hashMutationLockOwner,
		);
	}

	/** @internal */
	putNativeCommittedAppendFactsBatch(
		rows: Array<{
			hash: string;
			unique: boolean;
			externalNextHashes: string[];
			shallowEntry?: ShallowEntry;
			getShallowEntry?: () => ShallowEntry;
			isHead?: boolean;
		}>,
		transaction?: NativeCommittedAppendFactsTransaction,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	): Promise<void> | void {
		if (rows.length === 0) {
			return;
		}
		if (!transaction && hashMutationLockOwner) {
			this.assertHashMutationLocks(
				hashMutationLockOwner,
				rows.flatMap((row) => [row.hash, ...row.externalNextHashes]),
			);
		}
		if (!transaction && this.properties.nativeGraph && !hashMutationLockOwner) {
			return this.withHashMutationLocks(
				rows.flatMap((row) => [row.hash, ...row.externalNextHashes]),
				(owner) =>
					this.putNativeCommittedAppendFactsBatchLocked(rows, undefined, owner),
			);
		}
		return this.putNativeCommittedAppendFactsBatchLocked(
			rows,
			transaction,
			hashMutationLockOwner,
		);
	}

	private putNativeCommittedAppendFactsBatchLocked(
		rows: Array<{
			hash: string;
			unique: boolean;
			externalNextHashes: string[];
			shallowEntry?: ShallowEntry;
			getShallowEntry?: () => ShallowEntry;
			isHead?: boolean;
		}>,
		transaction?: NativeCommittedAppendFactsTransaction,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	): Promise<void> | void {
		const asyncRows: typeof rows = [];
		const externalNextHashes: string[] = [];
		const stagedRows: Promise<void>[] = [];
		let scheduledPendingFlush = false;
		for (const row of rows) {
			if (!row.hash) {
				throw new Error("Missing hash");
			}
			if (transaction) {
				this.stageNativeCommittedAppendExternalNextHashes(
					transaction,
					row.externalNextHashes,
				);
			}
			const existingPromise = this.insertionPromises.get(row.hash);
			if (!existingPromise && row.unique === true) {
				const isHead = row.isHead ?? true;
				if (!row.shallowEntry && !row.getShallowEntry) {
					throw new Error("Missing shallow entry");
				}
				if (!transaction) {
					this._length++;
				}
				const pending =
					row.shallowEntry ??
					(() => {
						const shallowEntry = row.getShallowEntry!();
						shallowEntry.head = isHead;
						return shallowEntry;
					});
				if (row.shallowEntry) {
					row.shallowEntry.head = isHead;
				}
				if (transaction) {
					const staged = this.stageNativeCommittedAppendFact(
						transaction,
						row.hash,
						pending,
						true,
					);
					if (staged) {
						stagedRows.push(staged);
					}
				} else {
					this.setPendingIndexWrite(row.hash, pending);
				}
				if (!transaction && row.externalNextHashes.length > 0) {
					externalNextHashes.push(...row.externalNextHashes);
				}
				scheduledPendingFlush ||= transaction === undefined;
			} else {
				asyncRows.push(row);
			}
		}
		if (scheduledPendingFlush) {
			this.schedulePendingIndexWriteFlush();
		}
		const batchedNextUpdate =
			externalNextHashes.length > 0
				? this.privateUpdateNextHeadHashes(
						externalNextHashes,
						false,
						hashMutationLockOwner,
					)
				: undefined;
		if (asyncRows.length > 0 || batchedNextUpdate || stagedRows.length > 0) {
			return Promise.all([
				batchedNextUpdate,
				...stagedRows,
				...asyncRows.map((row) =>
					this.putNativeCommittedAppendFactsLocked(
						row,
						transaction,
						hashMutationLockOwner,
					),
				),
			]).then(() => undefined);
		}
	}

	private async putNativeCommittedAppendFactsAsync(
		properties: {
			hash: string;
			unique: boolean;
			externalNextHashes: string[];
			shallowEntry?: ShallowEntry;
			getShallowEntry?: () => ShallowEntry;
			isHead?: boolean;
		},
		existingPromise?: Promise<void>,
		transaction?: NativeCommittedAppendFactsTransaction,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	) {
		if (existingPromise) {
			await existingPromise;
		}
		const promise = (async () => {
			const isHead = properties.isHead ?? true;
			let lengthIncremented = false;
			if (properties.unique === true || !(await this.has(properties.hash))) {
				if (!transaction) {
					this._length++;
				}
				lengthIncremented = true;
			}

			const pending =
				properties.shallowEntry ??
				(() => {
					const shallowEntry = properties.getShallowEntry!();
					shallowEntry.head = isHead;
					return shallowEntry;
				});
			if (properties.shallowEntry) {
				properties.shallowEntry.head = isHead;
			}
			if (transaction) {
				await this.stageNativeCommittedAppendFact(
					transaction,
					properties.hash,
					pending,
					lengthIncremented,
				);
			} else {
				this.setPendingIndexWrite(properties.hash, pending);
				this.schedulePendingIndexWriteFlush();
			}

			if (!transaction && properties.externalNextHashes.length > 0) {
				await this.privateUpdateNextHeadHashes(
					properties.externalNextHashes,
					false,
					hashMutationLockOwner,
				);
			}
		})().finally(() => {
			this.insertionPromises.delete(properties.hash);
		});

		this.insertionPromises.set(properties.hash, promise);
		return promise;
	}

	async delete(k: string, from?: Entry<any> | ShallowEntry) {
		if (from && from.hash !== k) {
			throw new Error("Shallow hash doesn't match the key");
		}
		let hashMutationLockOwner: EntryIndexHashMutationLockOwner | undefined;
		try {
			if (from) {
				hashMutationLockOwner = await this.acquireHashMutationLocks([
					k,
					...from.meta.next,
				]);
			} else {
				// First lock the content-addressed row before inspecting its immutable
				// `next` set, then reacquire the complete sorted set in one lease.
				hashMutationLockOwner = await this.acquireHashMutationLocks([k]);
				const snapshot =
					this.getPendingIndexWrite(k) ?? (await this.getShallow(k))?.value;
				const nexts = snapshot?.meta.next ?? [];
				if (nexts.length > 0) {
					this.releaseHashMutationLocks(hashMutationLockOwner);
					hashMutationLockOwner = undefined;
					hashMutationLockOwner = await this.acquireHashMutationLocks([
						k,
						...nexts,
					]);
				}
			}
			return await this.withDeleteCompletion(() =>
				this.withCacheInvalidation([k], async () => {
					const pending = this.getPendingIndexWrite(k);
					from = from || pending || (await this.getShallow(k))?.value;
					if (!from) {
						return; // already deleted
					}
					if (pending) {
						this.deletePendingIndexWrite(k);
						await this.properties.store.rm(k);
						this._length--;
						this.properties.nativeGraph?.graph.delete(k);
						await this.privateUpdateNextHeadProperty(
							from,
							true,
							hashMutationLockOwner,
						);
						if (hashMutationLockOwner) {
							await this.properties.onDeleteCommitted?.(
								[from],
								hashMutationLockOwner,
							);
						}
						return from;
					}

					let deleted = await this.properties.index.del({ query: { hash: k } });
					await this.properties.store.rm(k);

					if (deleted.length > 0) {
						this._length -= deleted.length;
						this.properties.nativeGraph?.graph.delete(k);

						// mark all next entries as new heads
						await this.privateUpdateNextHeadProperty(
							from,
							true,
							hashMutationLockOwner,
						);
						if (hashMutationLockOwner) {
							await this.properties.onDeleteCommitted?.(
								[from],
								hashMutationLockOwner,
							);
						}
						return from;
					}
				}),
			);
		} finally {
			if (hashMutationLockOwner) {
				this.releaseHashMutationLocks(hashMutationLockOwner);
			}
		}
	}

	private withDeleteCompletion<TValue>(
		operation: () => MaybePromise<TValue>,
		completion?: EntryIndexDeleteOptions["onDeleteCommitted"],
	): MaybePromise<TValue> {
		if (!completion && !this.properties.onDeleteCommitted) return operation();
		const fail = (error: unknown): never => {
			// Lower deletion can have applied before a backend rejection prevents
			// mandatory coupled metadata completion. Preserve the failure and stop writes.
			this.poisonNativeDurableTransactionMutations(error);
			throw error;
		};
		let result: MaybePromise<TValue>;
		try {
			result = operation();
		} catch (error) {
			return fail(error);
		}
		return isPromiseLike(result) ? result.catch(fail) : result;
	}

	canDeleteMany(): boolean {
		return (
			!!this.properties.nativeGraph?.graph.deleteMany ||
			hasRmMany(this.properties.store)
		);
	}

	async deleteMany(
		from: ShallowEntry[],
		options?: EntryIndexDeleteOptions,
	): Promise<ShallowEntry[]> {
		return this.deleteManyMaybe(from, options);
	}

	deleteManyMaybe(
		from: ShallowEntry[],
		options?: EntryIndexDeleteOptions,
	): MaybePromise<ShallowEntry[]> {
		if (from.length === 0) {
			return [];
		}
		const hashes = [
			...from.flatMap((node) => [node.hash, ...node.meta.next]),
			...(options?.mutationHashes ?? []),
		];
		const run = (hashMutationLockOwner?: EntryIndexHashMutationLockOwner) =>
			this.withDeleteCompletion(
				() =>
					this.withCacheInvalidation(
						from.map((node) => node.hash),
						() =>
							this.deleteManyWithInvalidation(from, {
								...options,
								hashMutationLockOwner,
							}),
					),
				options?.onDeleteCommitted,
			);
		return this.withHashMutationLocks(
			hashes,
			(owner) => run(owner),
			options?.hashMutationLockOwner,
		);
	}

	private deleteManyWithInvalidation(
		from: ShallowEntry[],
		options?: EntryIndexDeleteOptions,
	): MaybePromise<ShallowEntry[]> {
		if (from.length === 1) {
			return this.deleteSingleMaybe(from[0]!, options);
		}
		const nodes: ShallowEntry[] = [];
		const seen = new Set<string>();
		for (const node of from) {
			if (seen.has(node.hash)) {
				continue;
			}
			seen.add(node.hash);
			nodes.push(node);
		}

		const indexedByHash = new Map(nodes.map((node) => [node.hash, node]));
		const deletedByHash = new Map<string, ShallowEntry>();
		const indexedHashes: string[] = [];
		const storeHashes: string[] = [];

		for (const node of nodes) {
			const pending = this.getPendingIndexWrite(node.hash);
			if (pending) {
				this.deletePendingIndexWrite(node.hash);
				deletedByHash.set(node.hash, pending);
				storeHashes.push(node.hash);
			} else {
				indexedHashes.push(node.hash);
			}
		}

		const exactDeleteIndex: IndexWithExactDelete | undefined = hasExactDelete(
			this.properties.index,
		)
			? (this.properties.index as IndexWithExactDelete)
			: undefined;
		if (indexedHashes.length > 0 && exactDeleteIndex) {
			return mapMaybePromise(
				exactDeleteIndex.delIds(indexedHashes),
				(deleted) => {
					for (const id of deleted) {
						const hash = String(id.primitive);
						const node = indexedByHash.get(hash);
						if (!node || deletedByHash.has(hash)) {
							continue;
						}
						deletedByHash.set(hash, node);
						storeHashes.push(hash);
					}
					return this.finishDeleteMany(
						deletedByHash,
						nodes,
						storeHashes,
						options,
					);
				},
			);
		}
		if (indexedHashes.length > 0) {
			return this.deleteManyByQuery(
				indexedHashes,
				indexedByHash,
				deletedByHash,
				nodes,
				storeHashes,
				options,
			);
		}
		return this.finishDeleteMany(deletedByHash, nodes, storeHashes, options);
	}

	consumeNativeTrimmedEntriesMaybe(
		from: ShallowEntry[],
		options?: NativeTrimConsumeOptions,
	): MaybePromise<ShallowEntry[]> {
		if (from.length === 0) {
			return [];
		}

		const nodes: ShallowEntry[] = [];
		const seen = new Set<string>();
		for (const node of from) {
			if (seen.has(node.hash)) {
				continue;
			}
			seen.add(node.hash);
			nodes.push(node);
		}

		return this.consumeNativeTrimmedEntryNodesMaybe(nodes, options);
	}

	consumeNativeTrimmedEntryHashesMaybe(
		hashes: string[],
		options?: NativeTrimConsumeOptions,
	): MaybePromise<ShallowEntry[]> {
		if (hashes.length === 0) {
			return [];
		}

		const nodes: ShallowEntry[] = [];
		const seen = new Set<string>();
		for (const hash of hashes) {
			if (seen.has(hash)) {
				continue;
			}
			seen.add(hash);
			nodes.push(this.nativeTrimmedHashToShallowEntry(hash));
		}

		return this.consumeNativeTrimmedEntryNodesMaybe(nodes, options);
	}

	consumeNativeTrimmedEntryHashesNoReturnMaybe(
		hashes: string[],
		options?: NativeTrimConsumeOptions,
	): MaybePromise<boolean> | undefined {
		if (
			!options?.skipNextHeadUpdates ||
			options.deleteBlocks !== false ||
			hashes.length === 0
		) {
			return undefined;
		}
		const run = (hashMutationLockOwner?: EntryIndexHashMutationLockOwner) =>
			this.withCacheInvalidation(hashes, () =>
				this.consumeNativeTrimmedEntryHashesNoReturnWithInvalidation(hashes, {
					...options,
					hashMutationLockOwner,
				}),
			);
		if (options.nativeCommittedAppendFactsTransaction) {
			return run(
				options.nativeCommittedAppendFactsTransaction.hashMutationLockOwner,
			);
		}
		return this.properties.nativeGraph
			? this.withHashMutationLocks(
					hashes,
					(owner) => this.withDeleteCompletion(() => run(owner)),
					options.hashMutationLockOwner,
				)
			: this.withDeleteCompletion(() => run());
	}

	private consumeNativeTrimmedEntryHashesNoReturnWithInvalidation(
		hashes: string[],
		options: NativeTrimConsumeOptions,
	): MaybePromise<boolean> {
		if (options.nativeCommittedAppendFactsTransaction) {
			return this.consumeNativeTrimmedEntriesInTransaction(
				hashes,
				undefined,
				options,
			).then(() => true);
		}
		const indexedHashes: string[] = [];
		let pendingDeleted = 0;
		const seen = new Set<string>();
		for (const hash of hashes) {
			if (seen.has(hash)) {
				continue;
			}
			seen.add(hash);
			if (this.deletePendingIndexWrite(hash)) {
				pendingDeleted++;
			} else {
				indexedHashes.push(hash);
			}
		}

		const finish = (indexedDeleted: number): MaybePromise<boolean> => {
			const afterNativeDeleteMirror = () => {
				this._length -= pendingDeleted + indexedDeleted;
				return true;
			};
			const store = this.properties.store;
			if (
				options.nativeBlocksDeleted === true &&
				hasNativeDeleteMirror(store)
			) {
				return mapMaybePromise(
					mirrorNativeDelete(
						store,
						[...seen],
						options.nativeDeleteCleanupToken,
					),
					afterNativeDeleteMirror,
				);
			}
			return afterNativeDeleteMirror();
		};
		if (indexedHashes.length === 0) {
			return finish(0);
		}
		const exactDeleteCountIndex = hasExactDeleteCount(this.properties.index)
			? this.properties.index
			: undefined;
		if (exactDeleteCountIndex) {
			return mapMaybePromise(
				exactDeleteCountIndex.delIdsCount(indexedHashes),
				finish,
			);
		}
		const exactDeleteIndex = hasExactDelete(this.properties.index)
			? this.properties.index
			: undefined;
		if (exactDeleteIndex) {
			return mapMaybePromise(
				exactDeleteIndex.delIds(indexedHashes),
				(deleted) => finish(deleted.length),
			);
		}
		return this.consumeNativeTrimmedEntryHashesNoReturnByQuery(
			indexedHashes,
			finish,
		);
	}

	private async consumeNativeTrimmedEntryHashesNoReturnByQuery(
		indexedHashes: string[],
		finish: (indexedDeleted: number) => MaybePromise<boolean>,
	): Promise<boolean> {
		const batchSize = 64;
		let deletedCount = 0;
		for (let i = 0; i < indexedHashes.length; i += batchSize) {
			const hashes = indexedHashes.slice(i, i + batchSize);
			const deleted = await this.properties.index.del({
				query: createHashMatchQuery(hashes),
			});
			deletedCount += deleted.length;
		}
		return finish(deletedCount);
	}

	private consumeNativeTrimmedEntryNodesMaybe(
		nodes: ShallowEntry[],
		options?: NativeTrimConsumeOptions,
	): MaybePromise<ShallowEntry[]> {
		const hashes = nodes.flatMap((node) => [node.hash, ...node.meta.next]);
		const run = (hashMutationLockOwner?: EntryIndexHashMutationLockOwner) =>
			this.withCacheInvalidation(
				nodes.map((node) => node.hash),
				() =>
					this.consumeNativeTrimmedEntryNodesWithInvalidation(nodes, {
						...options,
						hashMutationLockOwner,
					}),
			);
		if (options?.nativeCommittedAppendFactsTransaction) {
			return run(
				options.nativeCommittedAppendFactsTransaction.hashMutationLockOwner,
			);
		}
		return this.properties.nativeGraph
			? this.withHashMutationLocks(
					hashes,
					(owner) => this.withDeleteCompletion(() => run(owner)),
					options?.hashMutationLockOwner,
				)
			: this.withDeleteCompletion(() => run());
	}

	private consumeNativeTrimmedEntryNodesWithInvalidation(
		nodes: ShallowEntry[],
		options?: NativeTrimConsumeOptions,
	): MaybePromise<ShallowEntry[]> {
		if (options?.nativeCommittedAppendFactsTransaction) {
			return this.consumeNativeTrimmedEntriesInTransaction(
				nodes.map((node) => node.hash),
				new Map(nodes.map((node) => [node.hash, node])),
				options,
			);
		}
		const indexedByHash = new Map(nodes.map((node) => [node.hash, node]));
		const deletedByHash = new Map<string, ShallowEntry>();
		const indexedHashes: string[] = [];
		for (const node of nodes) {
			const pending = this.getPendingIndexWrite(node.hash);
			if (pending) {
				this.deletePendingIndexWrite(node.hash);
				deletedByHash.set(node.hash, pending);
			} else {
				indexedHashes.push(node.hash);
			}
		}

		const finish = (): MaybePromise<ShallowEntry[]> =>
			this.finishConsumeNativeTrimmedEntries(deletedByHash, nodes, options);

		const exactDeleteIndex: IndexWithExactDelete | undefined = hasExactDelete(
			this.properties.index,
		)
			? (this.properties.index as IndexWithExactDelete)
			: undefined;
		if (indexedHashes.length > 0 && exactDeleteIndex) {
			return mapMaybePromise(
				exactDeleteIndex.delIds(indexedHashes),
				(deleted) => {
					for (const id of deleted) {
						const hash = String(id.primitive);
						const node = indexedByHash.get(hash);
						if (!node || deletedByHash.has(hash)) {
							continue;
						}
						deletedByHash.set(hash, node);
					}
					return finish();
				},
			);
		}
		if (indexedHashes.length > 0) {
			return this.consumeNativeTrimmedEntriesByQuery(
				indexedHashes,
				indexedByHash,
				deletedByHash,
				nodes,
				options,
			);
		}
		return finish();
	}

	private async consumeNativeTrimmedEntriesInTransaction(
		hashes: string[],
		nodesByHash: Map<string, ShallowEntry> | undefined,
		options: NativeTrimConsumeOptions,
	): Promise<ShallowEntry[]> {
		const transaction = options.nativeCommittedAppendFactsTransaction;
		if (!transaction) {
			throw new Error("Missing native append-facts transaction");
		}
		if (transaction.state !== "open") {
			throw new Error("Native append-facts transaction is not open");
		}
		const uniqueHashes = [...new Set(hashes.filter(Boolean))];
		this.reserveNativeCommittedAppendFactsHashLocks(transaction, uniqueHashes);
		await transaction.hashLocksReady;
		this.throwIfNativeCommittedAppendFactsRollbackFailed();

		const operationRows: NativeCommittedAppendFactsTrimTransactionRow[] = [];
		const removed: ShallowEntry[] = [];
		for (const hash of uniqueHashes) {
			const previousPending = this.pendingIndexWrites.get(hash);
			const previousGeneration = this.pendingIndexWriteGenerations.get(hash);
			const previousIndex = (await this.properties.index.get(toId(hash)))
				?.value;
			const row: NativeCommittedAppendFactsTrimTransactionRow = {
				hash,
				previousPending,
				previousGeneration,
				previousIndex,
				pendingRemoved: false,
				indexDeleteAttempted: false,
				lengthDecremented: false,
			};
			transaction.trimRows.push(row);
			operationRows.push(row);
			if (previousPending) {
				removed.push(this.materializePendingIndexWrite(hash, previousPending));
			} else if (previousIndex) {
				removed.push(previousIndex);
			} else if (nodesByHash?.has(hash)) {
				// A native graph may have removed the durable row before returning its
				// trim set. The supplied node is useful to callers, but it must not
				// affect length unless this transaction owned an index fact.
				removed.push(nodesByHash.get(hash)!);
			}
		}

		transaction.trimBatches.push({
			rows: operationRows,
			nativeBlocksDeleted: options.nativeBlocksDeleted === true,
			nativeDeleteCleanupToken: options.nativeDeleteCleanupToken,
		});
		return removed;
	}

	private deleteSingleMaybe(
		node: ShallowEntry,
		options?: EntryIndexDeleteOptions,
	): MaybePromise<ShallowEntry[]> {
		const pending = this.getPendingIndexWrite(node.hash);
		if (pending) {
			this.deletePendingIndexWrite(node.hash);
			return this.finishDeleteSingle(pending, options);
		}

		const exactDeleteIndex: IndexWithExactDelete | undefined = hasExactDelete(
			this.properties.index,
		)
			? (this.properties.index as IndexWithExactDelete)
			: undefined;
		if (exactDeleteIndex) {
			return mapMaybePromise(exactDeleteIndex.delIds([node.hash]), (deleted) =>
				deleted.some((id) => String(id.primitive) === node.hash)
					? this.finishDeleteSingle(node, options)
					: [],
			);
		}
		return mapMaybePromise(
			this.properties.index.del({ query: createHashMatchQuery([node.hash]) }),
			(deleted) =>
				deleted.some((id) => String(id.primitive) === node.hash)
					? this.finishDeleteSingle(node, options)
					: [],
		);
	}

	private finishDeleteSingle(
		node: ShallowEntry,
		options?: EntryIndexDeleteOptions,
	): MaybePromise<ShallowEntry[]> {
		const finish = () => this.completeDeletedEntries([node], options);
		const afterStoreDelete = (): MaybePromise<ShallowEntry[]> => {
			this._length--;
			this.properties.nativeGraph?.graph.delete(node.hash);
			if (!options?.skipNextHeadUpdates && node.meta.type !== EntryType.CUT) {
				return mapMaybePromise(
					this.privateUpdateNextHeadHashes(
						node.meta.next,
						true,
						options?.hashMutationLockOwner,
					),
					finish,
				);
			}
			return finish();
		};
		return mapMaybePromise(
			this.properties.store.rm(node.hash),
			afterStoreDelete,
		);
	}

	private async deleteManyByQuery(
		indexedHashes: string[],
		indexedByHash: Map<string, ShallowEntry>,
		deletedByHash: Map<string, ShallowEntry>,
		nodes: ShallowEntry[],
		storeHashes: string[],
		options?: EntryIndexDeleteOptions,
	): Promise<ShallowEntry[]> {
		const batchSize = 64;
		for (let i = 0; i < indexedHashes.length; i += batchSize) {
			const hashes = indexedHashes.slice(i, i + batchSize);
			const deleted = await this.properties.index.del({
				query: createHashMatchQuery(hashes),
			});
			for (const id of deleted) {
				const hash = String(id.primitive);
				const node = indexedByHash.get(hash);
				if (!node || deletedByHash.has(hash)) {
					continue;
				}
				deletedByHash.set(hash, node);
				storeHashes.push(hash);
			}
		}
		return this.finishDeleteMany(deletedByHash, nodes, storeHashes, options);
	}

	private async consumeNativeTrimmedEntriesByQuery(
		indexedHashes: string[],
		indexedByHash: Map<string, ShallowEntry>,
		deletedByHash: Map<string, ShallowEntry>,
		nodes: ShallowEntry[],
		options?: NativeTrimConsumeOptions,
	): Promise<ShallowEntry[]> {
		const batchSize = 64;
		for (let i = 0; i < indexedHashes.length; i += batchSize) {
			const hashes = indexedHashes.slice(i, i + batchSize);
			const deleted = await this.properties.index.del({
				query: createHashMatchQuery(hashes),
			});
			for (const id of deleted) {
				const hash = String(id.primitive);
				const node = indexedByHash.get(hash);
				if (!node || deletedByHash.has(hash)) {
					continue;
				}
				deletedByHash.set(hash, node);
			}
		}
		return this.finishConsumeNativeTrimmedEntries(
			deletedByHash,
			nodes,
			options,
		);
	}

	private finishConsumeNativeTrimmedEntries(
		deletedByHash: Map<string, ShallowEntry>,
		nodes: ShallowEntry[],
		options?: NativeTrimConsumeOptions,
	): MaybePromise<ShallowEntry[]> {
		const deleted = nodes
			.map((node) => deletedByHash.get(node.hash))
			.filter((node): node is ShallowEntry => !!node);

		const afterStoreDelete = () => {
			if (deleted.length === 0) {
				return [];
			}
			this._length -= deleted.length;
			if (!options?.skipNextHeadUpdates) {
				const deletedNexts: string[] = [];
				for (const node of deleted) {
					if (node.meta.type !== EntryType.CUT) {
						deletedNexts.push(...node.meta.next);
					}
				}
				return mapMaybePromise(
					this.privateUpdateNextHeadHashes(
						deletedNexts,
						true,
						options?.hashMutationLockOwner,
					),
					() => deleted,
				);
			}
			return deleted;
		};

		const store = this.properties.store;
		if (options?.deleteBlocks) {
			const hashes = deleted.map((node) => node.hash);
			const deleteResult =
				hasRmMany(store) && store.rmMany
					? store.rmMany(hashes)
					: Promise.all(hashes.map((hash) => store.rm(hash))).then(() => {});
			return mapMaybePromise(deleteResult, afterStoreDelete);
		}
		if (options?.nativeBlocksDeleted === true && hasNativeDeleteMirror(store)) {
			return mapMaybePromise(
				mirrorNativeDelete(
					store,
					nodes.map((node) => node.hash),
					options.nativeDeleteCleanupToken,
				),
				afterStoreDelete,
			);
		}
		return afterStoreDelete();
	}

	private finishDeleteMany(
		deletedByHash: Map<string, ShallowEntry>,
		nodes: ShallowEntry[],
		storeHashes: string[],
		options?: EntryIndexDeleteOptions,
	): MaybePromise<ShallowEntry[]> {
		const deleted = nodes
			.map((node) => deletedByHash.get(node.hash))
			.filter((node): node is ShallowEntry => !!node);
		if (deleted.length === 0) {
			return [];
		}
		const finish = () => this.completeDeletedEntries(deleted, options);

		const store = this.properties.store;
		const afterStoreDelete = () => {
			this._length -= deleted.length;
			const graph = this.properties.nativeGraph?.graph;
			if (graph?.deleteMany) {
				graph.deleteMany(storeHashes);
			} else {
				for (const hash of storeHashes) {
					graph?.delete(hash);
				}
			}
			if (!options?.skipNextHeadUpdates) {
				const deletedNexts: string[] = [];
				for (const node of deleted) {
					if (node.meta.type !== EntryType.CUT) {
						deletedNexts.push(...node.meta.next);
					}
				}
				return mapMaybePromise(
					this.privateUpdateNextHeadHashes(
						deletedNexts,
						true,
						options?.hashMutationLockOwner,
					),
					finish,
				);
			}
			return finish();
		};
		if (hasRmMany(store) && store.rmMany) {
			return mapMaybePromise(store.rmMany(storeHashes), afterStoreDelete);
		}
		return Promise.all(storeHashes.map((hash) => store.rm(hash))).then(
			afterStoreDelete,
		);
	}

	private completeDeletedEntries(
		deleted: ShallowEntry[],
		options?: EntryIndexDeleteOptions,
	): MaybePromise<ShallowEntry[]> {
		const owner = options?.hashMutationLockOwner;
		if (!owner) return deleted;
		const fallback = () =>
			this.properties.onDeleteCommitted
				? mapMaybePromise(
						this.properties.onDeleteCommitted(deleted, owner),
						() => deleted,
					)
				: deleted;
		return options?.onDeleteCommitted
			? mapMaybePromise(options.onDeleteCommitted(deleted, owner), (handled) =>
					handled === true ? deleted : fallback(),
				)
			: fallback();
	}

	private nativeLogEntryToShallowEntry(entry: NativeLogEntry): ShallowEntry {
		return new ShallowEntry({
			hash: entry.hash,
			head: entry.head ?? false,
			payloadSize: entry.payloadSize ?? 0,
			meta: new ShallowMeta({
				gid: entry.gid,
				next: entry.next,
				type: entry.type,
				data: entry.data,
				clock: new Clock({
					id: this.properties.publicKey.bytes,
					timestamp: new Timestamp({
						wallTime: BigInt(entry.clock.timestamp.wallTime),
						logical: entry.clock.timestamp.logical ?? 0,
					}),
				}),
			}),
		});
	}

	private nativeTrimmedHashToShallowEntry(hash: string): ShallowEntry {
		return new ShallowEntry({
			hash,
			head: false,
			payloadSize: 0,
			meta: new ShallowMeta({
				gid: "",
				next: [],
				type: EntryType.APPEND,
				clock: new Clock({
					id: this.properties.publicKey.bytes,
					timestamp: new Timestamp({
						wallTime: 0n,
						logical: 0,
					}),
				}),
			}),
		});
	}

	nativeLogEntriesToShallowEntries(entries: NativeLogEntry[]): ShallowEntry[] {
		return entries.map((entry) => this.nativeLogEntryToShallowEntry(entry));
	}

	/** Republish authoritative lower index facts without clearing concurrent rows. */
	async restoreNativeGraphFromIndex() {
		const graph = this.properties.nativeGraph?.graph;
		if (!graph) {
			return;
		}
		const iterator = this.properties.index.iterate(
			{ query: [] },
			{
				shape: {
					hash: true,
					meta: { clock: true, gid: true, next: true, type: true },
					payloadSize: true,
					head: true,
				},
			},
		);
		try {
			while (!iterator.done()) {
				const results = await iterator.next(NATIVE_GRAPH_REBUILD_BATCH_SIZE);
				for (const result of results) {
					graph.put(toNativeLogEntry(result.value));
				}
			}
		} finally {
			await iterator.close();
		}
		for (const [hash, pending] of this.pendingIndexWrites) {
			graph.put(
				toNativeLogEntry(this.materializePendingIndexWrite(hash, pending)),
			);
		}
	}

	async getMemoryUsage() {
		if (this.properties.nativeGraph) {
			return this.properties.nativeGraph.graph.payloadSizeSum();
		}
		const indexed =
			(await this.properties.index.sum({ key: "payloadSize" })) || 0;
		let pending = 0;
		for (const [hash, write] of this.pendingIndexWrites) {
			pending +=
				this.materializePendingIndexWrite(hash, write).payloadSize || 0;
		}
		return typeof indexed === "bigint"
			? indexed + BigInt(pending)
			: indexed + pending;
	}

	private async privateUpdateNextHeadProperty(
		from: ShallowEntry | Entry<any>,
		isHead: boolean,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	) {
		if (from.meta.type === EntryType.CUT) {
			// if the next is a cut, we can't update it, since it's not in the index
			return;
		}

		await this.privateUpdateNextHeadHashes(
			from.meta.next,
			isHead,
			hashMutationLockOwner,
		);
	}

	private async privateUpdateNextHeadHashes(
		nexts: string[],
		isHead: boolean,
		hashMutationLockOwner?: EntryIndexHashMutationLockOwner,
	) {
		const hashes = [...new Set(nexts.filter(Boolean))];
		if (hashes.length === 0) {
			return;
		}
		return this.withHashMutationLocks(
			hashes,
			() => this.privateUpdateNextHeadHashesLocked(hashes, isHead),
			hashMutationLockOwner,
		);
	}

	private async privateUpdateNextHeadHashesLocked(
		hashes: string[],
		isHead: boolean,
	) {
		const existingNexts =
			isHead && this.properties.nativeGraph
				? this.properties.nativeGraph.graph.hasMany(hashes)
				: undefined;
		for (const next of hashes) {
			const pending = this.getPendingIndexWrite(next);
			if (!pending && existingNexts && !existingNexts.has(next)) {
				continue;
			}
			const indexedEntry = pending
				? { id: toId(next), value: pending }
				: await this.properties.index.get(toId(next));

			if (!indexedEntry) {
				continue; // we could end up here because another entry with same next ref is of CUT and has removed it from the index
			}

			if (isHead) {
				const noPointersToNext =
					(await this._countHasNext(next, undefined, true)) === 0;
				if (noPointersToNext) {
					indexedEntry.value.head = true;
					if (pending) {
						this.pendingIndexWrites.set(next, indexedEntry.value);
					} else {
						await this.properties.index.put(indexedEntry.value);
					}
				}
			} else {
				indexedEntry.value.head = false;
				if (pending) {
					this.pendingIndexWrites.set(next, indexedEntry.value);
				} else {
					await this.properties.index.put(indexedEntry.value);
				}
			}
		}
	}

	private async prepareShadowedGidNotification(
		entry: Entry<any>,
	): Promise<(() => void) | undefined> {
		if (!this.properties.onGidRemoved || entry.meta.next.length === 0) {
			return;
		}
		const shadowedGids: Set<string> = this.properties.nativeGraph
			? new Set<string>(
					this.properties.nativeGraph.graph.shadowedGids(
						entry.meta.gid,
						entry.meta.next,
						entry.hash,
					),
				)
			: await this.findShadowedGids(entry);

		if (shadowedGids.size > 0) {
			const gids = [...shadowedGids];
			return () => {
				this.properties.onGidRemoved?.(gids);
			};
		}
	}

	/** Preserve block identities across indexer shutdown so close followed by drop
	 * can still erase an ephemeral indexer's blocks after its database is gone. */
	async retainBlockHashesForDrop() {
		await this.flushPendingWrites();
		const iterator = this.iterate([], undefined, false);
		try {
			while (!iterator.done()) {
				const results = await iterator.next(100);
				for (const result of results) {
					this.retainedBlockHashesForDrop.add(result.hash);
				}
			}
		} finally {
			await iterator.close();
		}
	}

	async clear() {
		this.clearPendingIndexFlushTimer();
		if (this.clearIndexAmbiguousDropRestartPending) {
			await this.properties.index.start();
			this.clearIndexAmbiguousDropRestartPending = false;
			// The prior drop rejected, so its effect is unknown. Re-run the full
			// idempotent clear/drop sequence after reopening instead of assuming it
			// applied.
		}
		if (this.clearIndexRestartPending) {
			await this.properties.index.start();
			this.clearIndexRestartPending = false;
			this.properties.nativeGraph?.graph.clear();
			this.cache.clear();
			this._length = 0;
			return;
		}
		const hashes = new Set<string>([
			...this.retainedBlockHashesForDrop,
			...this.pendingIndexWrites.keys(),
		]);
		const iterator = this.iterate([], undefined, false);
		try {
			while (!iterator.done()) {
				const results = await iterator.next(100);
				for (const result of results) {
					hashes.add(result.hash);
				}
			}
		} finally {
			await iterator.close();
		}
		for (const hash of hashes) {
			await this.properties.store.rm(hash);
		}
		this.retainedBlockHashesForDrop.clear();
		// Keep pending-only rows discoverable until every block was erased. A
		// failed rm can then retry the complete erase instead of leaking bytes.
		this.pendingIndexWrites.clear();
		this.pendingIndexWriteGenerations.clear();
		this.nativeCommittedAppendFactsOwners.clear();
		this.retainedNativeCommittedAppendFacts.clear();
		try {
			await this.properties.index.drop();
		} catch (error) {
			// A backend can reject after applying drop. Re-open it before surfacing
			// the failure so a retry can deterministically finish the clear stage.
			try {
				await this.properties.index.start();
			} catch (restartError) {
				this.clearIndexAmbiguousDropRestartPending = true;
				throw new AggregateError(
					[error, restartError],
					"Entry index drop and restart both failed",
				);
			}
			throw error;
		}
		this.clearIndexRestartPending = true;
		await this.properties.index.start();
		this.clearIndexRestartPending = false;
		this.properties.nativeGraph?.graph.clear();
		this.cache.clear();
		this._length = 0;
	}

	get length() {
		if (!this.initialied) {
			throw new Error("Not initialized");
		}
		return this._length;
	}

	async init() {
		this.mutationGeneration = Symbol();
		this.clearPendingIndexFlushTimer();
		this.clearIndexRestartPending = false;
		this.pendingIndexWrites.clear();
		this.pendingIndexWriteGenerations.clear();
		this.nativeCommittedAppendFactsOwners.clear();
		this.retainedNativeCommittedAppendFacts.clear();
		this._length = await this.properties.index.getSize();
		await this.rebuildNativeGraph();
		this.initialied = true;
	}

	private async rebuildNativeGraph() {
		if (!this.properties.nativeGraph) {
			return;
		}
		const graph = this.properties.nativeGraph.graph;
		graph.clear();
		const iterator = this.properties.index.iterate(
			{ query: [] },
			{
				shape: {
					hash: true,
					meta: { clock: true, gid: true, next: true, type: true },
					payloadSize: true,
					head: true,
				},
			},
		);
		try {
			while (!iterator.done()) {
				const results = await iterator.next(NATIVE_GRAPH_REBUILD_BATCH_SIZE);
				for (const result of results) {
					graph.put(toNativeLogEntry(result.value));
				}
			}
		} finally {
			await iterator.close();
		}
	}

	private async findShadowedGids(entry: Entry<any>) {
		const shadowedGids = new Set<string>();
		// The caller owns these predecessor hashes. Avoid the general iterator's
		// global pending flush, which would try to acquire the same lease again.
		for (const hash of new Set(entry.meta.next)) {
			const next = (await this.getShallow(hash))?.value;
			if (!next || next.meta.gid === entry.meta.gid) {
				continue;
			}
			// check that this entry is not referenced by other
			const nexts = await this._countHasNext(next.hash, entry.hash, true);
			if (nexts > 0) {
				continue;
			}
			shadowedGids.add(next.meta.gid);
		}
		return shadowedGids;
	}

	/**
	 * A cache hit is a read boundary: the caller is about to consume the
	 * entry's contents. Lazy wrapper entries (e.g. the native shared log's
	 * stash-backed head, whose fields stay hollow and whose `instanceof
	 * EntryV0` is false) must be replaced by their fully-materialized entry
	 * here so field consumers and `EntryV0.equals` see the canonical entry.
	 * Native local append can also cache a concrete EntryV0 whose required
	 * storage bytes remain only in the block store; returning undefined for that
	 * case makes resolve/resolveMany reuse their existing store-backed path.
	 * The materialized entry is written back into the cache so the hot head is
	 * not re-decoded on subsequent reads. Complete concrete entries return
	 * `this` at zero cost, so the default backend is unaffected. This runs only
	 * on the read path — never on the wire/sync fusion path, which caches heads
	 * via `put` but never resolves them — so entry laziness on the wire is
	 * preserved.
	 */
	private materializeCached(k: string, mem: Entry<T>): Entry<T> | undefined {
		const materialized = mem.toMaterialized();
		if (isStorageHollowEntryV0(materialized)) {
			// Signal resolve/resolveMany to use their existing store-backed path.
			// Cache misses already deserialize a complete entry, and resolveMany
			// keeps these reloads batched through store.getMany.
			return undefined;
		}
		if (materialized !== mem) {
			this.cache.add(k, materialized);
		}
		return materialized;
	}

	private async resolve(
		k: string,
		options?: ResolveFullyOptions,
	): Promise<Entry<T> | undefined> {
		let coercedOptions = typeof options === "object" ? options : undefined;
		/* if (await this.has(k)) { */
		const cached = this.cache.get(k);
		let mem = cached;
		if (mem) {
			mem = this.materializeCached(k, mem);
		}
		if (mem === undefined) {
			const cachePublication = this.beginCachePublication(k);
			try {
				mem = await this.resolveFromStore(k, coercedOptions);
				if (mem) {
					this.properties.init(mem);
					mem.hash = k;
					if (cached?.createdLocally !== undefined) {
						mem.createdLocally = cached.createdLocally;
					}
				} else if (coercedOptions?.ignoreMissing !== true) {
					throw new Error("Failed to load entry from head with hash: " + k);
				}
				if (mem && !cachePublication.invalidated) {
					this.cache.add(k, mem);
				}
			} finally {
				this.endCachePublication(k, cachePublication);
			}
		}
		return mem ? mem : undefined;
		/* }
			return undefined; */
	}

	private async resolveMany(
		hashes: string[],
		options?: ResolveFullyOptions,
	): Promise<Array<Entry<T> | undefined>> {
		if (hashes.length === 0) {
			return [];
		}
		if (!canBatchResolveFromStore(this.properties.store, options)) {
			return Promise.all(hashes.map((hash) => this.resolve(hash, options)));
		}

		const coercedOptions = typeof options === "object" ? options : undefined;
		const resolved: Array<Entry<T> | undefined> = new Array(hashes.length);
		const missingHashes: string[] = [];
		const missingPositions: number[] = [];
		const missingCreatedLocally: Array<boolean | undefined> = [];

		for (let i = 0; i < hashes.length; i++) {
			const hash = hashes[i]!;
			const mem = this.cache.get(hash);
			if (mem !== undefined) {
				if (!mem) {
					resolved[i] = undefined;
					continue;
				}
				const materialized = this.materializeCached(hash, mem);
				if (materialized) {
					resolved[i] = materialized;
					continue;
				}
				missingCreatedLocally.push(mem.createdLocally);
			} else {
				missingCreatedLocally.push(undefined);
			}
			missingHashes.push(hash);
			missingPositions.push(i);
		}

		if (missingHashes.length === 0) {
			return resolved;
		}

		const cachePublications = missingHashes.map((hash) =>
			this.beginCachePublication(hash),
		);
		try {
			const values = await this.properties.store.getMany!(
				missingHashes,
				withDefaultRemoteReadPriority(coercedOptions),
			);
			for (let i = 0; i < values.length; i++) {
				const hash = missingHashes[i]!;
				const value = values[i];
				if (!value) {
					if (coercedOptions?.ignoreMissing !== true) {
						throw new Error(
							"Failed to load entry from head with hash: " + hash,
						);
					}
					continue;
				}

				const entry = deserialize(value, Entry) as Entry<T>;
				this.properties.init(entry);
				entry.hash = hash;
				entry.size = value.length;
				if (missingCreatedLocally[i] !== undefined) {
					entry.createdLocally = missingCreatedLocally[i];
				}
				if (!cachePublications[i]!.invalidated) {
					this.cache.add(hash, entry);
				}
				resolved[missingPositions[i]!] = entry;
			}
		} finally {
			for (let i = 0; i < cachePublications.length; i++) {
				this.endCachePublication(missingHashes[i]!, cachePublications[i]!);
			}
		}

		return resolved;
	}

	private async resolveFromStore(
		k: string,
		options?: {
			remote?:
				| {
						signal?: AbortSignal;
						replicate?: boolean;
						timeout?: number;
						from?: string[];
						priority?: number;
				  }
				| boolean;
		},
	): Promise<Entry<T> | null> {
		let coercedOptions = options;
		const remote = coercedOptions?.remote;

		if (this.properties.resolveRemotePeers) {
			if (remote === true) {
				try {
					const from = await this.properties.resolveRemotePeers(k);
					if (from && from.length > 0) {
						coercedOptions = { ...coercedOptions, remote: { from } };
					}
				} catch {
					// Best-effort only; fall back to the store's default remote strategy.
				}
			} else if (remote && typeof remote === "object" && remote.from == null) {
				try {
					const from = await this.properties.resolveRemotePeers(k, {
						signal: remote.signal,
					});
					if (from && from.length > 0) {
						coercedOptions = {
							...coercedOptions,
							remote: { ...remote, from },
						};
					}
				} catch {
					// Best-effort only; fall back to the store's default remote strategy.
				}
			}
		}

		const value = await this.properties.store.get(
			k,
			withDefaultRemoteReadPriority(coercedOptions),
		);
		if (value) {
			const entry = deserialize(value, Entry);
			entry.size = value.length;
			return entry;
		}
		return null;
	}
}

const createHashMatchQuery = (hashes: string[]): Query =>
	hashes.length === 1
		? new StringMatch({
				key: "hash",
				value: hashes[0]!,
				caseInsensitive: false,
				method: StringMatchMethod.exact,
			})
		: new Or(
				hashes.map(
					(hash) =>
						new StringMatch({
							key: "hash",
							value: hash,
							caseInsensitive: false,
							method: StringMatchMethod.exact,
						}),
				),
			);

const toNativeLogEntry = (entry: ShallowEntry): NativeLogEntry => ({
	hash: entry.hash,
	gid: entry.meta.gid,
	next: entry.meta.next,
	type: entry.meta.type,
	head: entry.head,
	payloadSize: entry.payloadSize,
	data: entry.meta.data,
	clock: {
		timestamp: {
			wallTime: entry.meta.clock.timestamp.wallTime,
			logical: entry.meta.clock.timestamp.logical,
		},
	},
});

const getResolveShape = (options: MaybeResolveOptions | undefined) =>
	options && options !== true && options.type === "shape"
		? options.shape
		: undefined;

const isHeadHashOnlyShape = (shape: Shape) => {
	const keys = Object.keys(shape);
	return keys.length === 1 && shape.hash === true;
};

const isHeadDataShape = (shape: Shape) => {
	const keys = Object.keys(shape);
	if (keys.some((key) => key !== "hash" && key !== "meta")) {
		return false;
	}
	if (shape.hash !== undefined && shape.hash !== true) {
		return false;
	}
	const meta = shape.meta as Shape | undefined;
	if (!meta || typeof meta !== "object") {
		return false;
	}
	const metaKeys = Object.keys(meta);
	return metaKeys.length === 1 && meta.data === true;
};

const projectShape = (value: any, shape: Shape): any => {
	const out: any = {};
	for (const [key, selector] of Object.entries(shape)) {
		if (selector === true) {
			out[key] = value?.[key];
		} else if (selector && typeof selector === "object") {
			out[key] = projectShape(value?.[key], selector as Shape);
		}
	}
	return out;
};
