import {
	type AbstractType,
	FixedArrayKind,
	field,
	getSchema,
	serialize,
	variant,
} from "@dao-xyz/borsh";
import type { PeerId, TypedEventTarget } from "@libp2p/interface";
import type { Multiaddr } from "@multiformats/multiaddr";
import { Cache } from "@peerbit/cache";
import {
	type MaybePromise,
	PublicSignKey,
	sha256Base64Sync,
} from "@peerbit/crypto";
import {
	type DiagnosticSink,
	createDiagnosticTrace,
} from "@peerbit/diagnostics";
import * as types from "@peerbit/document-interface";
import { CachedIndex, type QueryCacheOptions } from "@peerbit/indexer-cache";
import * as indexerTypes from "@peerbit/indexer-interface";
import { HashmapIndex } from "@peerbit/indexer-simple";
import { BORSH_ENCODING, type Encoding, Entry } from "@peerbit/log";
import { logger as loggerFn } from "@peerbit/logger";
import { ClosedError, Program } from "@peerbit/program";
import {
	MissingResponsesError,
	RPC,
	type RPCRequestAllOptions,
	type RPCResponse,
	queryAll,
} from "@peerbit/rpc";
import {
	type CoverRange,
	type ReplicationDomain,
	SharedLog,
} from "@peerbit/shared-log";
import {
	DataMessage,
	FOREGROUND_READ_MESSAGE_PRIORITY,
	type PeerRef,
	type PeerRefs,
	SilentDelivery,
} from "@peerbit/stream-interface";
import { AbortError, TimeoutError, waitFor } from "@peerbit/time";
import pDefer, { type DeferredPromise } from "p-defer";
import { concat, equals, fromString } from "uint8arrays";
import { copySerialization } from "./borsh.js";
import { detachPublicKeysForCallback } from "./callback-detachment.js";
import { MAX_BATCH_SIZE } from "./constants.js";
import type { DocumentEvents, DocumentsChange } from "./events.js";
import type { QueryPredictor } from "./most-common-query-predictor.js";
import MostCommonQueryPredictor, {
	idAgnosticQueryKey,
} from "./most-common-query-predictor.js";
import {
	type SimpleDocumentFieldExtractionPlan,
	type SimpleDocumentProjectionContext,
	type SimpleDocumentProjectionPlan,
	tryProjectDocumentIndexSimple,
} from "./native-rust.js";
import { type Operation, isPutOperation } from "./operation.js";
import { Prefetch } from "./prefetch.js";
import type { ExtractArgs } from "./program.js";
import {
	initializeResultType,
	isResultIndexedValue,
	isResultValue,
	isResults,
} from "./result-shape.js";
import { ResumableIterators } from "./resumable-iterator.js";
import {
	type DocumentTransformDescriptor,
	type DocumentTransformFacts,
	type DocumentTransformer,
	canPrepareDocumentTransformBeforeAppend,
	canPrepareDocumentTransformWithAppendFacts,
	documentTransformPreservesFieldPath,
	getDocumentTransformDescriptor,
	isBuiltInDocumentTransformer,
} from "./transform.js";

const WARNING_WHEN_ITERATING_FOR_MORE_THAN = 1e5;
const QUERY_PROFILE_TARGET_LIMIT = 16;
type QueryProfile = {
	trace: NonNullable<ReturnType<typeof createDiagnosticTrace>>;
	missingGroups: number;
};

const logger = loggerFn("peerbit:program:document:search");
const warn = logger.newScope("warn");
const documentIndexLogger = loggerFn("peerbit:document:index");
const indexLifecycleLogger = documentIndexLogger.newScope("lifecycle");
const indexRpcLogger = documentIndexLogger.newScope("rpc");
const indexCacheLogger = documentIndexLogger.newScope("cache");
const indexPrefetchLogger = documentIndexLogger.newScope("prefetch");
const indexIteratorLogger = documentIndexLogger.newScope("iterate");

const isPromiseLike = <T>(value: MaybePromise<T>): value is Promise<T> =>
	!!value && typeof (value as Promise<T>).then === "function";

const schemaVariant = (
	schema: ReturnType<typeof getSchema>,
): { type?: "u8" | "string"; value?: string } | undefined => {
	const variant = schema?.variant;
	if (variant == null) {
		return {};
	}
	if (typeof variant === "number") {
		return { type: "u8", value: String(variant) };
	}
	if (typeof variant === "string") {
		return { type: "string", value: variant };
	}
	return;
};

const schemaTypeName = (type: unknown): string | undefined => {
	if (typeof type === "string") {
		switch (type) {
			case "string":
			case "u8":
			case "u32":
			case "u64":
			case "bool":
				return type;
			default:
				return;
		}
	}
	if (type === Uint8Array) {
		return "bytes";
	}
	if (type === PublicSignKey) {
		return "publicsignkey";
	}
	if (type instanceof FixedArrayKind && type.elementType === "u8") {
		return `fixedbytes:${type.length}`;
	}
	const kind = type as {
		constructor?: { name?: string };
		elementType?: unknown;
		sizeEncoding?: string;
	};
	if (kind.constructor?.name === "OptionKind") {
		const element = schemaTypeName(kind.elementType);
		return element ? `option:${element}` : undefined;
	}
	if (kind.constructor?.name === "VecKind") {
		const element = schemaTypeName(kind.elementType);
		return kind.sizeEncoding === "u32" && element
			? `vec:${element}`
			: undefined;
	}
	return;
};

const schemaFieldPlan = (
	schema: ReturnType<typeof getSchema>,
): { names: string[]; types: string[] } | undefined => {
	if (!schema?.fields) {
		return;
	}
	const names: string[] = [];
	const types: string[] = [];
	for (const field of schema.fields) {
		const type = schemaTypeName(field.type);
		if (!type) {
			return;
		}
		names.push(field.key);
		types.push(type);
	}
	return { names, types };
};

const asSingleFieldPath = (
	path: string | readonly string[],
): string | undefined =>
	typeof path === "string" ? path : path.length === 1 ? path[0] : undefined;

const createSimpleProjectionPlan = (
	documentSchema: ReturnType<typeof getSchema>,
	indexedSchema: ReturnType<typeof getSchema>,
	descriptor: DocumentTransformDescriptor | undefined,
): SimpleDocumentProjectionPlan | undefined => {
	if (!descriptor || descriptor.kind === "identity") {
		return;
	}
	const documentVariant = schemaVariant(documentSchema);
	const outputVariant = schemaVariant(indexedSchema);
	const documentFields = schemaFieldPlan(documentSchema);
	const outputFields = schemaFieldPlan(indexedSchema);
	if (!documentVariant || !outputVariant || !documentFields || !outputFields) {
		return;
	}
	const sources = new Map<string, { kind: string; value: string }>();
	if (descriptor.kind === "pick") {
		for (const field of descriptor.fields) {
			const name = asSingleFieldPath(field);
			if (!name) {
				return;
			}
			sources.set(name, { kind: "field", value: name });
		}
	} else {
		for (const field of descriptor.fields) {
			const target = asSingleFieldPath(field.target);
			if (!target) {
				return;
			}
			switch (field.source.kind) {
				case "field": {
					const source = asSingleFieldPath(field.source.path);
					if (!source) {
						return;
					}
					sources.set(target, { kind: "field", value: source });
					break;
				}
				case "context":
					sources.set(target, {
						kind: "context",
						value: field.source.field,
					});
					break;
				case "entryFirstSignerPublicKey":
					sources.set(target, {
						kind: "entryFirstSignerPublicKey",
						value: "",
					});
					break;
			}
		}
	}
	const sourceKinds: string[] = [];
	const sourceValues: string[] = [];
	for (const field of outputFields.names) {
		const source = sources.get(field);
		if (!source) {
			return;
		}
		sourceKinds.push(source.kind);
		sourceValues.push(source.value);
	}
	return {
		documentVariantType: documentVariant.type,
		documentVariantValue: documentVariant.value,
		documentFieldNames: documentFields.names,
		documentFieldTypes: documentFields.types,
		outputVariantType: outputVariant.type,
		outputVariantValue: outputVariant.value,
		outputFieldTypes: outputFields.types,
		sourceKinds,
		sourceValues,
	};
};

const createSimpleFieldExtractionPlan = (
	documentSchema: ReturnType<typeof getSchema>,
	path: string | readonly string[],
): SimpleDocumentFieldExtractionPlan | undefined => {
	const fieldName = asSingleFieldPath(path);
	if (!fieldName) {
		return;
	}
	const documentVariant = schemaVariant(documentSchema);
	const documentFields = schemaFieldPlan(documentSchema);
	if (!documentVariant || !documentFields) {
		return;
	}
	if (!documentFields.names.includes(fieldName)) {
		return;
	}
	return {
		documentVariantType: documentVariant.type,
		documentVariantValue: documentVariant.value,
		documentFieldNames: documentFields.names,
		documentFieldTypes: documentFields.types,
		fieldName,
	};
};

type BufferedResult<T, I extends Record<string, any>> = {
	value: T;
	indexed: WithContext<I>;
	context: types.Context;
	from: PublicSignKey;
};

export type UpdateMergeStrategy<
	T,
	I,
	Resolve extends boolean | undefined,
	_RT = ValueTypeFromRequest<Resolve, T, I>,
> =
	| boolean
	| {
			filter?: (
				evt: DocumentsChange<T, I>,
			) => MaybePromise<DocumentsChange<T, I> | void>;
	  };
export type UpdateReason = "initial" | "manual" | "join" | "change" | "push";

export type UpdateCallbacks<
	T,
	I,
	Resolve extends boolean | undefined,
	RT = ValueTypeFromRequest<Resolve, T, I>,
> = {
	/**
	 * Fires whenever the iterator detects new work (e.g. push, join, change).
	 * Ideal for reactive consumers that need to call `next()` or trigger UI work.
	 */
	notify?: (reason: UpdateReason) => void | Promise<void>;

	/**
	 * Fires whenever the iterator yields a batch to the consumer.
	 * Good for external sync (e.g. React state).
	 */
	onBatch?: (
		batch: RT[],
		meta: { reason: UpdateReason },
	) => void | Promise<void>;
};

/**
 * Unified update options for iterate()/search()/get() and hooks.
 * If you pass `true`, defaults to `{ merge: "sorted" }`.
 */
export type UpdateModeShortcut = "local" | "remote" | "all";

export type UpdateOptions<T, I, Resolve extends boolean | undefined> =
	| boolean
	| UpdateModeShortcut
	| ({
			/** Live update behavior. Only sorted merging is supported; optional filter can mutate/ignore events. */
			merge?: UpdateMergeStrategy<T, I, Resolve>;
			/** Request push-style notifications backed by the prefetch channel. */
			push?: boolean | types.PushUpdatesMode;
	  } & UpdateCallbacks<T, I, Resolve>);

export type JoiningTargets = {
	/** Specific peers you care about */
	peers?: Array<PublicSignKey | PeerId | string>; // string = hash or peer id

	/** Multiaddrs you care about */
	multiaddrs?: (string | Multiaddr)[];

	/**
	 * From the previous cover set (what you "knew" about earlier).
	 * - "any": wait until at least 1 of the known peers is ready
	 * - "all": wait until all known peers are ready
	 * - number: wait until N known peers are ready
	 */
	known?: "any" | "all" | number;
};

export type JoiningTimeoutPolicy = "proceed" | "error";

export type JoiningOnMissedResults = (evt: {
	/** How many items should have preceded the current frontier. */
	amount: number;

	/** The peer whose arrival triggered the gap calculation. */
	peer: PublicSignKey;
}) => void | Promise<void>;

export type OutOfOrderMode = "drop" | "queue";

export type LateResultsItem = {
	indexed: WithContext<any>;
	context: types.Context;
	from: PublicSignKey;
	value?: any;
};

export type LateResultsEvent<
	M extends OutOfOrderMode = "drop",
	Item = LateResultsItem,
> = {
	/** Count of items that should have appeared earlier than the current frontier */
	amount: number;

	/** If attributable, the peer that produced the late items */
	peer?: PublicSignKey;
} & (M extends "queue" ? { items: Item[] } : { items?: undefined });

export type LateResultsHelpers<
	M extends OutOfOrderMode = "drop",
	Item = LateResultsItem,
> = {
	/** Collect concrete late items if available for the chosen mode */
	collect: () => Promise<M extends "queue" ? Item[] : Item[] | undefined>;
};

export type WaitBehavior =
	| "block" // hold the *first* fetch until readiness condition is met or timeout
	| "keep-open"; // return immediately; iterator stays open listening for late peers

export type WaitPolicy = {
	timeout: number; // max time to wait
	until?: "any"; // readiness condition, TODO more options like "cover" (to wait for this.log.watiForReplicators)
	onTimeout?: "proceed" | "error"; // proceed = continue with whoever's ready
	behavior?: WaitBehavior; // default: "keep-open"
};

export type ReachScope = {
	/** who to consider for readiness */
	eager?: boolean; // not yet matured
	discover?: PublicSignKey[]; // wait for these peers to be ready, assumes they are already in the dialqueue or connected, but not actively subscribing yet
};

export type RemoteQueryOptions<Q, R, D> = RPCRequestAllOptions<Q, R> & {
	replicate?: boolean;
	from?: string[]; // if specified, only query these peers
	minAge?: number;
	/**
	 * Reject missing responses, query-level denials and page-processing errors.
	 * A replicator outside `from` or `reach.discover` that a join adds is still
	 * asked, best-effort.
	 */
	throwOnMissing?: boolean;
	retryMissingResponses?: boolean;
	strategy?: "fallback";
	domain?:
		| {
				args: ExtractArgs<D>;
		  }
		| {
				range: CoverRange<number | bigint>;
		  };
	/** WHO can answer? How do we grow the candidate set? */
	reach?: ReachScope;
	/** WHEN are we allowed to proceed? Quorum semantics over a chosen group. */
	wait?: WaitPolicy;
};

const getRemoteQueryPriority = (
	remote?: boolean | { priority?: number },
): number =>
	typeof remote === "object" && remote.priority != null
		? remote.priority
		: FOREGROUND_READ_MESSAGE_PRIORITY;

export type QueryOptions<T, I, D, Resolve extends boolean | undefined> = {
	remote?:
		| boolean
		| RemoteQueryOptions<
				types.AbstractSearchRequest,
				types.AbstractSearchResult,
				D
		  >;
	local?: boolean;
	resolve?: Resolve;
	signal?: AbortSignal;
	updates?: UpdateOptions<T, I, Resolve>;
	outOfOrder?:
		| {
				mode?: "drop";
				handle?: (
					evt: LateResultsEvent<"drop">,
					helpers: LateResultsHelpers<"drop">,
				) => void | Promise<void>;
		  }
		| {
				mode: "queue";
				handle?: (
					evt: LateResultsEvent<"queue">,
					helpers: LateResultsHelpers<"queue">,
				) => void | Promise<void>;
		  };
	/**
	 * Controls iterator liveness after batches are consumed.
	 * - 'onEmpty' (default): close when no more results
	 * - 'manual': keep open until iterator.close() or program close; good for live updates
	 */
	closePolicy?: "onEmpty" | "manual";
};

export type GetOptions<_T, _I, D, Resolve extends boolean | undefined> = {
	remote?:
		| boolean
		| RemoteQueryOptions<
				types.AbstractSearchRequest,
				types.AbstractSearchResult,
				D
		  >;
	local?: boolean;
	resolve?: Resolve;
	signal?: AbortSignal;
	waitFor?: number; // how long to wait for a non-empty result set
};

export type SearchOptions<
	T,
	I,
	D,
	Resolve extends boolean | undefined,
> = QueryOptions<T, I, D, Resolve>;

type Transformer<T, I> = (
	obj: T,
	context: types.Context,
	facts?: DocumentTransformFacts,
) => MaybePromise<I>;

export type ResultsIterator<T> = {
	close: () => Promise<void>;
	next: (number: number) => Promise<T[]>;
	done: () => boolean;
	all: () => Promise<T[]>;
	pending: () => MaybePromise<number | undefined>;
	first: () => Promise<T | undefined>;
	[Symbol.asyncIterator]: () => AsyncIterator<T>;
};

type QueryDetailedOptions<
	T,
	I,
	D,
	Resolve extends boolean | undefined,
> = QueryOptions<T, I, D, Resolve> & {
	onResponse?: (
		response: types.AbstractSearchResult,
		from: PublicSignKey,
	) => void | Promise<void>;
	onMissingResponses?: (error: MissingResponsesError) => void | Promise<void>;
	onRemoteTargets?: (targets: string[]) => void;
	remote?: {
		from?: string[]; // if specified, only query these peers
	};
	fetchFirstForRemote?: Set<string>;
};

type QueryLike = {
	query?: indexerTypes.Query[] | indexerTypes.QueryLike;
	sort?: indexerTypes.Sort[] | indexerTypes.Sort | indexerTypes.SortLike;
};

type ExtractResolveFromOptions<O> =
	O extends QueryOptions<any, any, any, infer X>
		? X extends boolean // if X is a boolean (true or false)
			? X
			: true // else default to true
		: true; // if R isn't QueryLike at all, default to true

const coerceQuery = <Resolve extends boolean | undefined>(
	query:
		| types.SearchRequest
		| types.SearchRequestIndexed
		| types.IterationRequest
		| QueryLike,
	options?: QueryOptions<any, any, any, Resolve>,
):
	| types.SearchRequest
	| types.SearchRequestIndexed
	| types.IterationRequest => {
	const replicate =
		typeof options?.remote !== "boolean" ? options?.remote?.replicate : false;
	const shouldResolve = options?.resolve !== false;

	if (
		query instanceof types.SearchRequestIndexed &&
		query.replicate === false &&
		replicate
	) {
		query.replicate = true;
		return query;
	}

	if (
		query instanceof types.SearchRequest ||
		query instanceof types.SearchRequestIndexed
	) {
		return query;
	}

	if (query instanceof types.IterationRequest) {
		return query;
	}

	const queryObject = query as QueryLike;

	return new types.IterationRequest({
		query: indexerTypes.toQuery(queryObject.query),
		sort: indexerTypes.toSort(queryObject.sort),
		fetch: 10,
		resolve: shouldResolve,
		replicate: shouldResolve ? false : replicate,
	});
};

/**
 * A query-level denial (`NoAccess`) from a remote responder, raised when
 * `remote.throwOnMissing` is true. `peers` holds the first denying responder
 * processed, not necessarily every peer that denied.
 */
export class AccessDeniedError extends Error {
	readonly peers: string[];

	constructor(peers: string[]) {
		super(`Remote query access denied by: ${peers.join(", ")}`);
		this.name = "AccessDeniedError";
		this.peers = [...peers];
	}
}

/**
 * Whether the caller's remote options ask for `hash`: always, unless `from`
 * or `reach.discover` is set and leaves the peer out. A replicator that joins
 * while a query waits can be asked even when it is left out.
 */
const isRequestedRemotePeer = (
	remote: RemoteQueryOptions<any, any, any> | undefined,
	hash: string,
) =>
	(!remote?.from || remote.from.includes(hash)) &&
	(!remote?.reach?.discover ||
		remote.reach.discover.some((key) => key.hashcode() === hash));

const introduceEntries = async <
	T,
	I,
	D,
	R extends
		| types.SearchRequest
		| types.SearchRequestIndexed
		| types.IterationRequest,
>(
	queryRequest: R,
	responses: { response: types.AbstractSearchResult; from?: PublicSignKey }[],
	documentType: AbstractType<T>,
	indexedType: AbstractType<I>,
	sync: (request: R, response: types.Results<any>) => Promise<void>,
	options?: QueryDetailedOptions<T, I, D, any>,
): Promise<
	RPCResponse<types.Results<types.ResultTypeFromRequest<R, T, I>>>[]
> => {
	const results: RPCResponse<types.Results<any>>[] = [];
	const replicatedHeads = new Set<string>();
	for (const response of responses) {
		if (!response.from) {
			logger.error("Missing from for response");
		}

		if (isResults(response.response)) {
			response.response.results.forEach((r) =>
				initializeResultType(r, documentType, indexedType),
			);
			if (typeof options?.remote !== "boolean" && options?.remote?.replicate) {
				const uniqueResults = response.response.results.filter((result) => {
					const resultWithContext = result as
						| types.ResultValue<T>
						| types.ResultIndexedValue<I>;
					const head =
						isResultIndexedValue(resultWithContext) &&
						resultWithContext.entries.length > 0
							? resultWithContext.entries[0]!.hash
							: resultWithContext.context.head;
					if (replicatedHeads.has(head)) {
						return false;
					}
					replicatedHeads.add(head);
					return true;
				});
				if (uniqueResults.length > 0) {
					await sync(
						queryRequest,
						new types.Results({
							results: uniqueResults,
							kept: response.response.kept,
						}),
					);
				}
			}
			options?.onResponse &&
				(await options.onResponse(response.response, response.from!)); // TODO fix types
			results.push(response as RPCResponse<types.Results<any>>);
		} else if (response.response instanceof types.NoAccess) {
			if (
				typeof options?.remote === "object" &&
				options.remote.throwOnMissing
			) {
				throw new AccessDeniedError(
					response.from ? [response.from.hashcode()] : [],
				);
			}
			logger.error("Search resulted in access error");
		} else {
			throw new Error("Unsupported");
		}
	}
	return results;
};

const dedup = <T>(
	allResult: T[],
	dedupBy: (obj: any) => string | Uint8Array | number | bigint,
) => {
	const unique: Set<indexerTypes.IdPrimitive> = new Set();
	const dedup: T[] = [];
	for (const result of allResult) {
		const key = indexerTypes.toId(dedupBy(result));
		const primitive = key.primitive;
		if (unique.has(primitive)) {
			continue;
		}
		unique.add(primitive);
		dedup.push(result);
	}
	return dedup;
};

type AnyIterationRequest =
	| types.SearchRequest
	| types.SearchRequestIndexed
	| types.IterationRequest;

const resolvesDocuments = (req?: AnyIterationRequest) => {
	if (!req) {
		return true;
	}
	if (req instanceof types.SearchRequestIndexed) {
		return false;
	}
	if (req instanceof types.IterationRequest) {
		return req.resolve !== false;
	}
	return true;
};

const replicatesIndex = (req?: AnyIterationRequest) => {
	if (!req) {
		return false;
	}
	if (req instanceof types.SearchRequestIndexed) {
		return req.replicate === true;
	}
	if (req instanceof types.IterationRequest) {
		return req.replicate === true;
	}
	return false;
};

function isSubclassOf(
	SubClass: AbstractType<any>,
	SuperClass: AbstractType<any>,
) {
	// Start with the immediate parent of SubClass
	let proto = Object.getPrototypeOf(SubClass);

	while (proto) {
		if (proto === SuperClass) {
			return true;
		}
		proto = Object.getPrototypeOf(proto);
	}

	return false;
}

const DEFAULT_TIMEOUT = 1e4;
const DEFAULT_KEEP_REMOTE_ITERATOR_TIMEOUT = 3e5;
const DISCOVER_TIMEOUT_FALLBACK = 500;
const CLOSE_ITERATOR_REQUEST_TIMEOUT = 5e3;

const DEFAULT_INDEX_BY = "id";

export type CanSearch = (
	request:
		| types.SearchRequest
		| types.SearchRequestIndexed
		| types.IterationRequest
		| types.CollectNextRequest,
	from: PublicSignKey,
) => Promise<boolean> | boolean;

export type CanRead<T> = (
	result: T,
	from: PublicSignKey,
) => Promise<boolean> | boolean;

export type CanReadIndexed<I> = (
	result: I,
	from: PublicSignKey,
) => Promise<boolean> | boolean;

export type WithContext<I> = {
	__context: types.Context;
} & I;

export type DocumentIndexWriteSession<I extends Record<string, any>> =
	indexerTypes.OrderedIndexWriteSession<WithContext<I>>;

export const INDEX_CONTEXT_SHAPE = {
	__context: {
		created: true,
		modified: true,
		head: true,
		gid: true,
		size: true,
	},
} as const;

export type IndexedContextOnly<I extends Record<string, any>> =
	indexerTypes.ReturnTypeFromShape<WithContext<I>, typeof INDEX_CONTEXT_SHAPE>;

export type WithIndexed<T, I> = {
	// experimental, used to quickly get the indexed representation
	__indexed: I;
} & T;

export type WithIndexedContext<T, I> = WithContext<WithIndexed<T, I>>;

export type ValueTypeFromRequest<
	Resolve extends boolean | undefined,
	T,
	I,
> = Resolve extends false ? WithContext<I> : WithIndexedContext<T, I>;

export type TransformerAsConstructor<T, I> = {
	type?: new (arg: T, context: types.Context) => I;
};

export type TransformerAsFunction<T, I> = {
	type: AbstractType<I>;
	transform: DocumentTransformer<T, I>;
};
export type TransformOptions<T, I> =
	| TransformerAsConstructor<T, I>
	| TransformerAsFunction<T, I>;

const isTransformerWithFunction = <T, I>(
	options: TransformOptions<T, I>,
): options is TransformerAsFunction<T, I> => {
	return (options as TransformerAsFunction<T, I>).transform != null;
};

export type PrefetchOptions = {
	predictor?: QueryPredictor;
	ttl: number;
	accumulator: Prefetch;

	/* When `true` we assume every peer supports prefetch routing,
	 * so it is safe to drop SearchRequests that the predictor marks
	 * as `ignore === true`.
	 *
	 * Default: `false` – be conservative.
	 */
	strict?: boolean;
};
export type OpenOptions<
	T,
	I,
	D extends ReplicationDomain<any, Operation, any>,
> = {
	documentEvents: TypedEventTarget<DocumentEvents<T, I>>;
	documentType: AbstractType<T>;
	dbType: AbstractType<types.IDocumentStore<T>>;
	log: SharedLog<Operation, D, any>;
	canRead?: CanRead<I>;
	canSearch?: CanSearch;
	replicate: (
		request:
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest,
		results: types.Results<
			types.ResultTypeFromRequest<
				| types.SearchRequest
				| types.SearchRequestIndexed
				| types.IterationRequest,
				T,
				I
			>
		>,
	) => Promise<void>;
	indexBy?: string | string[];
	transform?: TransformOptions<T, I>;
	cache?: {
		resolver?: number;
		query?: QueryCacheOptions;
	};
	maybeOpen: (value: T & Program) => Promise<T & Program>;
	prefetch?: boolean | Partial<PrefetchOptions>;
	includeIndexed?: boolean; // if true, indexed representations will always be included in the search results
	immutable?: boolean; // conflict rule of the owning store: oldest version wins when true (mirrors Documents "immutable")
	/** Advisory query timing; no effect on coverage, authorization or deadlines. */
	profile?: DiagnosticSink;
};

type IndexableClass<I> = new (
	value: I,
	context: types.Context,
) => WithContext<I>;

type ContextualPutOptions = {
	replace?: boolean;
	encodedValue?: Uint8Array;
	encodedValueParts?: {
		prefix: Uint8Array;
		suffix: Uint8Array;
	};
	transformFacts?: DocumentTransformFacts;
};

const stripEncodedValue = (
	options: ContextualPutOptions | undefined,
): { replace?: boolean } | undefined =>
	options?.encodedValue || options?.encodedValueParts || options?.transformFacts
		? { replace: options.replace }
		: options;

const writeU32Le = (target: Uint8Array, offset: number, value: number) => {
	target[offset] = value & 0xff;
	target[offset + 1] = (value >>> 8) & 0xff;
	target[offset + 2] = (value >>> 16) & 0xff;
	target[offset + 3] = (value >>> 24) & 0xff;
	return offset + 4;
};

const writeU64Le = (target: Uint8Array, offset: number, value: bigint) => {
	let remaining = value;
	for (let i = 0; i < 8; i++) {
		target[offset + i] = Number(remaining & 0xffn);
		remaining >>= 8n;
	}
	return offset + 8;
};

export const encodeContextSuffix = (context: types.Context): Uint8Array => {
	const head = fromString(context.head);
	const gid = fromString(context.gid);
	const encoded = new Uint8Array(
		1 + 8 + 8 + 4 + head.byteLength + 4 + gid.byteLength + 4,
	);
	let offset = 0;
	// Context is @variant(0); keep this byte-for-byte aligned with Borsh.
	encoded[offset++] = 0;
	offset = writeU64Le(encoded, offset, context.created);
	offset = writeU64Le(encoded, offset, context.modified);
	offset = writeU32Le(encoded, offset, head.byteLength);
	encoded.set(head, offset);
	offset += head.byteLength;
	offset = writeU32Le(encoded, offset, gid.byteLength);
	encoded.set(gid, offset);
	offset += gid.byteLength;
	writeU32Le(encoded, offset, context.size);
	return encoded;
};

type ContextualIndexPut<I> = {
	putWithContext?: (
		value: I,
		id: indexerTypes.IdKey,
		context: types.Context,
		options?: ContextualPutOptions,
	) => Promise<void> | void;
	putStoredContextualEncodedValue?: (
		id: indexerTypes.IdKey,
		encodedValueParts: {
			prefix: Uint8Array;
			suffix: Uint8Array;
		},
		options?: { replace?: boolean },
	) => Promise<void> | void | false;
	persistStoredContextualEncodedValue?: (
		id: indexerTypes.IdKey,
		encodedValueParts: {
			prefix: Uint8Array;
			suffix: Uint8Array;
		},
		options?: { replace?: boolean },
	) => Promise<void> | void | false;
	putStoredContextualEncodedValueBatch?: (
		values: Array<{
			id: indexerTypes.IdKey;
			encodedValueParts: {
				prefix: Uint8Array;
				suffix: Uint8Array;
			};
			options?: { replace?: boolean };
		}>,
	) => Promise<boolean> | boolean;
	putWithContextBatch?: (
		values: Array<{
			value: I;
			id: indexerTypes.IdKey;
			context: types.Context;
			options?: ContextualPutOptions;
		}>,
	) => Promise<void> | void;
};

type ContextHeadIndex<I> = {
	getByContextHead?: (
		head: string,
	) => indexerTypes.IndexedResult<WithContext<I>> | undefined;
	getByContextHeadBatch?: (
		heads: string[],
	) => Array<indexerTypes.IndexedResult<WithContext<I>> | undefined>;
	getIdByContextHead?: (head: string) => indexerTypes.IdKey | undefined;
};

type ExactDeleteIndex = {
	delIdsNoReturn?: (
		deleteIds: Array<indexerTypes.IdKey | indexerTypes.Ideable>,
	) => Promise<void> | void;
	delIds?: (
		deleteIds: Array<indexerTypes.IdKey | indexerTypes.Ideable>,
	) => Promise<indexerTypes.IdKey[]> | indexerTypes.IdKey[];
};

type ContextHeadDeleteIndex = {
	// undefined: the index keeps no document context to check.
	delIdIfContextHead?: (
		deleteId: indexerTypes.IdKey,
		head: string,
	) => Promise<boolean> | boolean | undefined;
};

type NativeBackboneDocumentIndex = {
	attachNativeBackboneDocumentIndex?: (
		backbone: unknown,
		options?: { preserveExisting?: boolean },
	) => boolean | void;
};

type NativeBackboneDocumentProjection = {
	projectDocumentIndexSimple?: (
		encodedDocument: Uint8Array,
		plan: SimpleDocumentProjectionPlan,
		context: SimpleDocumentProjectionContext,
	) => Uint8Array | undefined;
};

type NativeBackboneDocumentIndexCommit<I> = {
	valuePrefixBytes?: Uint8Array;
	usePlainPutPayload?: boolean;
	projection?: {
		encodedDocument: Uint8Array;
		plan: SimpleDocumentProjectionPlan;
		signer?: Uint8Array;
	};
	indexable?: I;
	getIndexable?: () => I;
	setContext?: (context: types.Context) => void;
};

export const coerceWithContext = <T>(
	value: T | WithContext<T>,
	context: types.Context,
): WithContext<T> => {
	let valueWithContext: WithContext<T> = value as any;
	valueWithContext.__context = context;
	return valueWithContext;
};

export const coerceWithIndexed = <T, I>(
	value: T | WithIndexed<T, I>,
	indexed: I,
): WithIndexed<T, I> => {
	let valueWithContext: WithIndexed<T, I> = value as any;
	valueWithContext.__indexed = indexed;
	return valueWithContext;
};

export const coerceWithLazyIndexed = <T, I>(
	value: T | WithIndexedContext<T, I>,
	getIndexable: () => I,
): WithIndexedContext<T, I> => {
	let cached: I | undefined;
	let hasCached = false;
	Object.defineProperty(value, "__indexed", {
		configurable: true,
		enumerable: true,
		get() {
			if (!hasCached) {
				cached = getIndexable();
				hasCached = true;
				Object.defineProperty(value, "__indexed", {
					configurable: true,
					enumerable: true,
					writable: true,
					value: cached,
				});
			}
			return cached;
		},
		set(indexed: I) {
			cached = indexed;
			hasCached = true;
		},
	});
	return value as WithIndexedContext<T, I>;
};

@variant("documents_index")
export class DocumentIndex<
	T,
	I extends Record<string, any>,
	D extends ReplicationDomain<any, Operation, any>,
> extends Program<OpenOptions<T, I, D>> {
	@field({ type: RPC })
	_query: RPC<types.AbstractSearchRequest, types.AbstractSearchResult>;

	// Original document representation
	documentType: AbstractType<T>;

	// transform options
	transformer: Transformer<T, I>;
	private transformerIsIdentity = false;
	private detachTransformerFacts = false;
	private nativeTransformDescriptor?: DocumentTransformDescriptor;
	private nativeTransformProjectionPlan?: SimpleDocumentProjectionPlan;
	private nativeBackboneDocumentProjection?: NativeBackboneDocumentProjection;

	// The indexed document wrapped in a context
	wrappedIndexedType: IndexableClass<I>;
	indexedType: AbstractType<I>;

	// The database type, for recursive indexing
	dbType: AbstractType<types.IDocumentStore<T>>;
	indexedTypeIsDocumentType: boolean;

	// Index key
	private indexBy: string[];
	private indexByResolver: (obj: any) => string | Uint8Array;
	index: indexerTypes.Index<WithContext<I>>;
	private _resumableIterators: ResumableIterators<WithContext<I>>;
	private _prefetch?: PrefetchOptions | undefined;
	private includeIndexed: boolean | undefined = undefined;
	private immutable: boolean = false;

	// Transformation, indexer
	/* fields: IndexableFields<T, I>; */

	private _valueEncoding: Encoding<T>;

	private _sync: <V extends types.ResultValue<T> | types.ResultIndexedValue<I>>(
		request:
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest,
		results: types.Results<V>,
	) => Promise<void>;

	private _log: SharedLog<Operation, D, any>;
	private _queryProfile?: DiagnosticSink;

	private _resolverProgramCache?: Map<string | number | bigint, T>;
	private _resolverCache?: Cache<{ head: string; value: T }>;
	private isProgramValued: boolean;
	private _maybeOpen: (value: T & Program) => Promise<T & Program>;
	private canSearch?: CanSearch;
	private canRead?: CanRead<I>;

	private documentEvents: TypedEventTarget<DocumentEvents<T, I>>;

	private _joinListener?: (e: { detail: PublicSignKey }) => Promise<void>;

	private _resultQueue: Map<
		string,
		{
			from: PublicSignKey;
			keptInIndex: number;
			timeout: ReturnType<typeof setTimeout>;
			queue: indexerTypes.IndexedResult<WithContext<I>>[];
			fromQuery:
				| types.SearchRequest
				| types.SearchRequestIndexed
				| types.IterationRequest;
			resolveResults?: boolean;
			pushMode?: types.PushUpdatesMode;
			pushInFlight?: boolean;
			pendingAdded?: WithIndexedContext<T, I>[];
		}
	>;
	private iteratorKeepAliveTimers?: Map<string, ReturnType<typeof setTimeout>>;

	private deleteResolvedCacheForKey(key: indexerTypes.IdKey): void {
		if (this.isProgramValued) {
			this._resolverProgramCache!.delete(key.primitive);
			indexCacheLogger("cache:del:program", { id: key.primitive });
		} else if (this._resolverCache?.del(key.primitive)) {
			indexCacheLogger("cache:del:value", { id: key.primitive });
		}
	}

	constructor(properties?: {
		query?: RPC<types.AbstractSearchRequest, types.AbstractSearchResult>;
	}) {
		super();
		this._query = properties?.query || new RPC();
		this._resultQueue = new Map();
		this.iteratorKeepAliveTimers = new Map();
	}

	get valueEncoding() {
		return this._valueEncoding;
	}

	public canUseOrderedWriteSession(): boolean {
		return (
			!this.isProgramValued &&
			typeof this.index.withOrderedWriteSession === "function"
		);
	}

	public async withOrderedWriteSession<R>(
		operation: (session: DocumentIndexWriteSession<I>) => MaybePromise<R>,
	): Promise<R> {
		const withSession = this.index.withOrderedWriteSession;
		if (!withSession) {
			throw new Error("Backing index does not support ordered write sessions");
		}
		return withSession.call(this.index, operation) as MaybePromise<R>;
	}

	private ensurePrefetchAccumulator() {
		if (!this._prefetch) {
			this._prefetch = {
				accumulator: new Prefetch(),
				ttl: 5e3,
			};
			return;
		}
		if (!this._prefetch.accumulator) {
			this._prefetch.accumulator = new Prefetch();
		}
	}

	/**
	 * Resolve documents without bypassing the resolver/program caches. Cache and
	 * identity-index hits are collected first; only the remaining heads cross the
	 * log read boundary, and those reads stay aligned in one batch.
	 */
	private async resolveDocumentsWithBatchedHeads(
		values: Array<{
			id?: indexerTypes.IdPrimitive;
			indexed: I;
			head: string;
		}>,
	): Promise<{
		resolved: Array<{ value: T } | undefined>;
		heads: Array<Entry<Operation> | undefined>;
	}> {
		const resolved: Array<{ value: T } | undefined> = new Array(values.length);
		const heads: Array<Entry<Operation> | undefined> = new Array(values.length);
		const unresolvedPositions: number[] = [];

		for (let i = 0; i < values.length; i++) {
			const value = values[i]!;
			const cached = await this.resolveDocument({
				...value,
				headEntry: null,
			});
			if (cached) {
				resolved[i] = cached;
			} else {
				unresolvedPositions.push(i);
			}
		}

		if (unresolvedPositions.length === 0) {
			return { resolved, heads };
		}

		const unresolvedHeads = await this._log.log.getMany(
			unresolvedPositions.map((position) => values[position]!.head),
		);
		for (let i = 0; i < unresolvedPositions.length; i++) {
			const position = unresolvedPositions[i]!;
			const head = unresolvedHeads[i];
			heads[position] = head;
			resolved[position] = await this.resolveDocument({
				...values[position]!,
				headEntry: head ?? null,
			});
		}

		return { resolved, heads };
	}

	/**
	 * Return a head that the local document-interface Entry schema can encode.
	 * Consumers can install the same @peerbit/log version at more than one
	 * physical path, giving its Entry class more than one runtime identity.
	 * Rehydrate only foreign or hollow entries through this log's block store;
	 * the normal colocated path preserves the existing Entry object.
	 */
	private getSerializableHead(
		head: Entry<Operation> | undefined,
	): MaybePromise<Entry<Operation> | undefined> {
		const hash = head?.hash;
		if (!hash) {
			return head;
		}
		if (head instanceof Entry) {
			try {
				head.getStorageBytes();
				return head;
			} catch {
				// A native-backed head may be hollow until read from the block store.
			}
			return Entry.fromMultihash<Operation>(this._log.log.blocks, hash).catch(
				() => head,
			);
		}
		return Entry.fromMultihash<Operation>(this._log.log.blocks, hash);
	}

	private async wrapPushResults(
		matches: Array<WithContext<T> | WithContext<I>>,
		resolve: boolean,
	): Promise<types.Result[]> {
		if (!matches.length) return [];
		const headsByMatch: Array<Entry<Operation> | undefined> = [];
		const resolvedByMatch: Array<{ value: T } | undefined> = [];
		if (!resolve) {
			headsByMatch.push(
				...(await this._log.log.getMany(
					matches.map((match) => match.__context.head),
				)),
			);
		} else {
			const indexedPositions: number[] = [];
			for (let i = 0; i < matches.length; i++) {
				if (!(matches[i] instanceof this.documentType)) {
					indexedPositions.push(i);
				}
			}
			const indexedBatch = indexedPositions.length
				? await this.resolveDocumentsWithBatchedHeads(
						indexedPositions.map((position) => {
							const indexed = matches[position] as WithContext<I>;
							return {
								indexed,
								head: indexed.__context.head,
							};
						}),
					)
				: { resolved: [], heads: [] };
			for (let i = 0; i < indexedPositions.length; i++) {
				const position = indexedPositions[i]!;
				resolvedByMatch[position] = indexedBatch.resolved[i];
				headsByMatch[position] = indexedBatch.heads[i];
			}
		}
		const serializableHeads = await Promise.all(
			headsByMatch.map((head) => this.getSerializableHead(head)),
		);
		const results: types.Result[] = [];
		for (let i = 0; i < matches.length; i++) {
			const match = matches[i]!;
			if (resolve) {
				if (match instanceof this.documentType) {
					const doc = match as WithContext<T>;
					const indexedValue = await this.transformer(doc as T, doc.__context);
					const wrappedIndexed = coerceWithContext(indexedValue, doc.__context);
					results.push(
						new types.ResultValue({
							context: doc.__context,
							value: doc as T,
							source: serialize(doc as T),
							indexed: wrappedIndexed,
						}),
					);
					continue;
				}

				const indexed = match as WithContext<I>;
				const resolved = resolvedByMatch[i];

				if (resolved) {
					results.push(
						new types.ResultValue({
							context: indexed.__context,
							value: resolved.value,
							source: serialize(resolved.value),
							indexed,
						}),
					);
					continue;
				}

				const head = serializableHeads[i];
				results.push(
					new types.ResultIndexedValue({
						context: indexed.__context,
						source: serialize(indexed as I),
						indexed: indexed as I,
						entries: head ? [head] : [],
					}),
				);
			} else {
				const indexed = match as WithContext<I>;
				const head = serializableHeads[i];
				results.push(
					new types.ResultIndexedValue({
						context: indexed.__context,
						source: serialize(indexed as I),
						indexed: indexed as I,
						entries: head ? [head] : [],
					}),
				);
			}
		}
		return results;
	}

	private async drainQueuedResults(
		queueEntries: indexerTypes.IndexedResult<WithContext<I>>[],
		resolve: boolean,
	): Promise<types.Result[]> {
		if (!queueEntries.length) {
			return [];
		}
		const drained = queueEntries.splice(0);
		const resolvedBatch = resolve
			? await this.resolveDocumentsWithBatchedHeads(
					drained.map((entry) => ({
						indexed: entry.value,
						head: entry.value.__context.head,
					})),
				)
			: undefined;
		const heads = resolvedBatch
			? resolvedBatch.heads
			: await this._log.log.getMany(
					drained.map((entry) => entry.value.__context.head),
				);
		const serializableHeads = await Promise.all(
			heads.map((head) => this.getSerializableHead(head)),
		);
		const results: types.Result[] = [];
		for (let i = 0; i < drained.length; i++) {
			const entry = drained[i]!;
			const indexedUnwrapped = Object.assign(
				Object.create(this.indexedType.prototype),
				entry.value,
			);
			if (resolve) {
				const value = resolvedBatch!.resolved[i];
				if (value) {
					results.push(
						new types.ResultValue({
							context: entry.value.__context,
							value: value.value,
							source: serialize(value.value),
							indexed: indexedUnwrapped,
						}),
					);
					continue;
				}

				const head = serializableHeads[i];
				results.push(
					new types.ResultIndexedValue({
						context: entry.value.__context,
						source: serialize(indexedUnwrapped),
						indexed: indexedUnwrapped,
						entries: head ? [head] : [],
					}),
				);
			} else {
				const head = serializableHeads[i];
				results.push(
					new types.ResultIndexedValue({
						context: entry.value.__context,
						source: serialize(indexedUnwrapped),
						indexed: indexedUnwrapped,
						entries: head ? [head] : [],
					}),
				);
			}
		}
		return results;
	}

	// Bound in open(). Deserialized instances skip constructor/field initializers
	// (borsh creates objects via Object.create), so this must not rely on a field
	// initializer to exist.
	private handleDocumentChange?: (
		event: CustomEvent<DocumentsChange<T, I>>,
	) => Promise<void>;

	private async onDocumentChange(
		event: CustomEvent<DocumentsChange<T, I>>,
	): Promise<void> {
		const added = event.detail.added;
		if (!added.length) {
			return;
		}

		for (const [_iteratorId, queue] of this._resultQueue) {
			if (!queue.pushMode || queue.pushMode !== types.PushUpdatesMode.STREAM) {
				continue;
			}
			if (!(queue.fromQuery instanceof types.IterationRequest)) {
				continue;
			}
			if (queue.pushInFlight) {
				queue.pendingAdded = queue.pendingAdded
					? [...queue.pendingAdded, ...added]
					: [...added];
				continue;
			}
			queue.pushInFlight = true;
			try {
				const resolveFlag =
					queue.resolveResults ??
					resolvesDocuments(queue.fromQuery as AnyIterationRequest);
				let pendingAdded = added;
				do {
					const batches: types.Result[] = [];
					let claimedIds: indexerTypes.IdKey[] = [];
					const queued = await this.drainQueuedResults(
						queue.queue,
						resolveFlag,
					);
					if (queued.length) {
						batches.push(...queued);
					}
					// TODO drain only up to the changed document instead of flushing the entire queue
					const matches = await this.updateResults(
						[],
						{ added: pendingAdded },
						{
							query: queue.fromQuery.query,
							sort: queue.fromQuery.sort,
						},
						false,
					);
					if (matches.length) {
						const wrapped = await this.wrapPushResults(matches, resolveFlag);
						if (wrapped.length) {
							batches.push(...wrapped);
							claimedIds = wrapped
								.map((result) =>
									result instanceof types.ResultValue && result.indexed
										? indexerTypes.toId(this.indexByResolver(result.indexed))
										: result instanceof types.ResultIndexedValue
											? indexerTypes.toId(this.indexByResolver(result.value))
											: undefined,
								)
								.filter((id): id is indexerTypes.IdKey => id !== undefined);
						}
					}
					if (batches.length) {
						const pushMessage = new types.PredictedSearchRequest({
							id: queue.fromQuery.id,
							request: queue.fromQuery,
							results: new types.Results({
								results: batches,
								kept: 0n,
							}),
						});
						await this._query.send(pushMessage, {
							mode: new SilentDelivery({
								to: [queue.from],
								redundancy: 1,
							}),
						});
						if (claimedIds.length) {
							await this._resumableIterators.markYielded(
								_iteratorId,
								claimedIds,
							);
						}
					}
					pendingAdded = queue.pendingAdded ?? [];
					queue.pendingAdded = undefined;
				} while (pendingAdded.length > 0);
			} catch (error) {
				logger.error("Failed to push iterator update", error);
			} finally {
				queue.pushInFlight = false;
			}
		}
	}

	private get nestedProperties() {
		return {
			match: (obj: any): obj is types.IDocumentStore<any> =>
				obj instanceof this.dbType,
			iterate: async (
				obj: types.IDocumentStore<any>,
				query: indexerTypes.IterateOptions,
			) => obj.index.search(query),
		};
	}
	async open(properties: OpenOptions<T, I, D>) {
		this._log = properties.log;
		this._queryProfile = properties.profile;
		// Allow reopening with partial options (tests override the index transform)
		const previousEvents = this.documentEvents;
		this.documentEvents =
			properties.documentEvents ?? previousEvents ?? (this.events as any);

		let prefectOptions =
			typeof properties.prefetch === "object"
				? properties.prefetch
				: properties.prefetch
					? {}
					: undefined;
		this._prefetch = prefectOptions
			? {
					...prefectOptions,
					predictor:
						prefectOptions.predictor || new MostCommonQueryPredictor(3),
					ttl: prefectOptions.ttl ?? 5e3,
					accumulator: prefectOptions.accumulator || new Prefetch(),
				}
			: undefined;

		this.documentType = properties.documentType;
		this.indexedTypeIsDocumentType =
			!properties.transform?.type ||
			properties.transform?.type === properties.documentType;
		this.canRead = properties.canRead;
		this.canSearch = properties.canSearch;
		this.includeIndexed = properties.includeIndexed;
		this.immutable = properties.immutable ?? false;

		@variant(0)
		class IndexedClassWithContext {
			@field({ type: types.Context })
			__context: types.Context;

			constructor(value: I, context: types.Context) {
				Object.assign(this, value);
				this.__context = context;
			}
		}

		// copy all prototype values from indexedType to IndexedClassWithContext
		this.indexedType = (properties.transform?.type || properties.documentType)!;
		const indexedSchema = getSchema(this.indexedType);
		if (!indexedSchema || indexedSchema.variant == null) {
			const indexedName = this.indexedType?.name || "<anonymous>";
			throw new Error(
				`Indexed type ${indexedName} is missing @variant(...). This is required for stable local index schemas.`,
			);
		}
		copySerialization(this.indexedType, IndexedClassWithContext);

		this.wrappedIndexedType = IndexedClassWithContext as new (
			value: I,
			context: types.Context,
		) => WithContext<I>;

		// if this.type is a class that extends Program we want to do special functionality
		this.isProgramValued = isSubclassOf(this.documentType, Program);
		this.dbType = properties.dbType;
		this._resultQueue = new Map();
		const replicateFn =
			properties.replicate ?? this._sync ?? (() => Promise.resolve());
		this._sync = (request, results) => {
			let rq:
				| types.SearchRequest
				| types.SearchRequestIndexed
				| types.IterationRequest;
			let rs: types.Results<
				types.ResultTypeFromRequest<
					| types.SearchRequest
					| types.SearchRequestIndexed
					| types.IterationRequest,
					T,
					I
				>
			>;
			if (request instanceof types.PredictedSearchRequest) {
				// TODO is this codepath even reachable?
				throw new Error("Unexpected PredictedSearchRequest in sync operation");
			} else {
				rq = request;
				rs = results as types.Results<
					types.ResultTypeFromRequest<
						| types.SearchRequest
						| types.SearchRequestIndexed
						| types.IterationRequest,
						T,
						I
					>
				>;
			}
			return replicateFn(rq, rs);
		};

		const transformOptions = properties.transform;
		const hasTransformFunction =
			transformOptions != null && isTransformerWithFunction(transformOptions);
		this.nativeTransformDescriptor = hasTransformFunction
			? getDocumentTransformDescriptor(transformOptions.transform)
			: undefined;
		this.detachTransformerFacts =
			hasTransformFunction &&
			!isBuiltInDocumentTransformer(transformOptions.transform);
		this.nativeTransformProjectionPlan = createSimpleProjectionPlan(
			getSchema(this.documentType),
			indexedSchema,
			this.nativeTransformDescriptor,
		);
		this.transformerIsIdentity =
			transformOptions == null ||
			(!hasTransformFunction && transformOptions.type == null) ||
			(this.nativeTransformDescriptor?.kind === "identity" &&
				this.indexedTypeIsDocumentType);
		this.transformer = transformOptions
			? hasTransformFunction
				? (obj, context, facts) =>
						transformOptions.transform(obj, context, facts)
				: transformOptions.type
					? (obj, context) => new transformOptions.type!(obj, context)
					: (obj) => obj as any as I
			: (obj) => obj as any as I; // TODO types

		const maybeArr = properties.indexBy || DEFAULT_INDEX_BY;
		this.indexBy = Array.isArray(maybeArr) ? maybeArr : [maybeArr];
		this.indexByResolver = (obj: any) =>
			indexerTypes.extractFieldValue(obj, this.indexBy);

		this._valueEncoding = BORSH_ENCODING(this.documentType);

		this._resolverCache =
			properties.cache?.resolver === 0
				? undefined
				: new Cache({ max: properties.cache?.resolver ?? 100 }); // TODO choose limit better by default (adaptive)

		this.index =
			(await (
				await this.node.indexer.scope(
					sha256Base64Sync(
						concat([this._log.log.id, fromString("/document-index")]),
					),
				)
			).init({
				indexBy: this.indexBy,
				schema: this.wrappedIndexedType,
				nested: this.nestedProperties,
				/* maxBatchSize: MAX_BATCH_SIZE */
			})) || new HashmapIndex<WithContext<I>>();

		if (properties.cache?.query) {
			this.index = new CachedIndex(this.index, properties.cache.query);
		}

		indexLifecycleLogger("opened document index", {
			peer: this.node.identity.publicKey.hashcode(),
			indexBy: this.indexBy,
			includeIndexed: this.includeIndexed === true,
			cacheResolver: Boolean(this._resolverCache),
			prefetch: Boolean(this.prefetch),
		});

		this._resumableIterators = new ResumableIterators(this.index);
		this._maybeOpen = properties.maybeOpen;
		if (this.isProgramValued) {
			this._resolverProgramCache = new Map();
		}

		if (this.prefetch?.predictor) {
			indexPrefetchLogger("prefetch predictor enabled", {
				peer: this.node.identity.publicKey.hashcode(),
				strict: Boolean(this.prefetch?.strict),
			});
			const predictor = this.prefetch.predictor;
			this._joinListener = async (e: { detail: PublicSignKey }) => {
				// on join we emit predicted search results before peers query us (to save latency but for the price of errornous bandwidth usage)

				if ((await this._log.isReplicating()) === false) {
					return;
				}

				indexPrefetchLogger("peer join triggered predictor", {
					target: e.detail.hashcode(),
				});

				// TODO
				// it only makes sense for use to return predicted results if the peer is to choose us as a replicator
				// so we need to calculate the cover set from the peers perspective

				// create an iterator and send the peer the results
				let request = predictor.predictedQuery(e.detail);

				if (!request) {
					indexPrefetchLogger("predictor had no cached query", {
						target: e.detail.hashcode(),
					});
					return;
				}
				indexPrefetchLogger("sending predicted results", {
					target: e.detail.hashcode(),
					request: request.idString,
				});
				const results = await this.handleSearchRequest(request, {
					from: e.detail,
				});

				if (results instanceof types.AbstractSearchResult) {
					// start a resumable iterator for the peer
					const query = new types.PredictedSearchRequest({
						id: request.id,
						request,
						results,
					});
					await this._query.send(query, {
						mode: new SilentDelivery({ to: [e.detail], redundancy: 1 }),
					});
				}
			};

			// we do this before _query.open so that we can receive the join event, even immediate ones
			if (this._joinListener) {
				this._query.events.addEventListener("join", this._joinListener);
			}
		}

		await this._query.open({
			topic: sha256Base64Sync(
				concat([this._log.log.id, fromString("/document")]),
			),
			responseHandler: this.queryRPCResponseHandler.bind(this),
			responseType: types.AbstractSearchResult,
			queryType: types.AbstractSearchRequest,
		});
		this.handleDocumentChange ??= (event) => this.onDocumentChange(event);
		this.documentEvents.addEventListener("change", this.handleDocumentChange);
	}

	private attachNativeBackboneDocumentIndex(
		backbone: unknown,
		options?: { preserveExisting?: boolean },
	): boolean {
		this.nativeBackboneDocumentProjection = undefined;
		if (
			!backbone ||
			this.isProgramValued ||
			!this.canUseNativeBackboneDocumentIndex()
		) {
			return false;
		}
		const attach = (this.index as NativeBackboneDocumentIndex)
			.attachNativeBackboneDocumentIndex;
		const attached =
			typeof attach === "function" &&
			attach.call(this.index, backbone, options) === true;
		if (attached) {
			const projection = backbone as NativeBackboneDocumentProjection;
			if (typeof projection.projectDocumentIndexSimple === "function") {
				this.nativeBackboneDocumentProjection = projection;
			}
		}
		return attached;
	}

	private canUseNativeBackboneDocumentIndex(): boolean {
		return (
			(this.transformerIsIdentity && this.indexedTypeIsDocumentType) ||
			this.nativeTransformDescriptor != null
		);
	}

	private getNativeDocumentFieldExtractionPlan(
		path: string | readonly string[],
	): SimpleDocumentFieldExtractionPlan | undefined {
		return createSimpleFieldExtractionPlan(getSchema(this.documentType), path);
	}

	private canPrepareNativeBackboneDocumentIndexCommit(): boolean {
		return (
			(this.transformerIsIdentity && this.indexedTypeIsDocumentType) ||
			canPrepareDocumentTransformBeforeAppend(this.nativeTransformDescriptor)
		);
	}

	private canPrepareNativeBackboneDocumentIndexCommitWithAppendFacts(): boolean {
		return (
			this.canPrepareNativeBackboneDocumentIndexCommit() ||
			!!this.nativeTransformProjectionPlan ||
			canPrepareDocumentTransformWithAppendFacts(this.nativeTransformDescriptor)
		);
	}

	private canUseNativeBackboneContextualBatch(): boolean {
		return (
			!this.isProgramValued &&
			typeof (this.index as ContextualIndexPut<I>).putWithContextBatch ===
				"function" &&
			((this.transformerIsIdentity && this.indexedTypeIsDocumentType) ||
				this.canPrepareNativeBackboneDocumentIndexCommitWithAppendFacts())
		);
	}

	private transformWithDetachedFacts(
		value: T,
		context: types.Context,
		facts?: DocumentTransformFacts,
	): MaybePromise<I> {
		let callbackFacts = facts;
		if (facts?.entryPublicKeys && this.detachTransformerFacts) {
			const sourceKeys = facts.entryPublicKeys;
			let callbackKeys: readonly PublicSignKey[] | undefined;
			let resolved = false;
			callbackFacts = { ...facts };
			Object.defineProperty(callbackFacts, "entryPublicKeys", {
				configurable: true,
				enumerable: true,
				get: () => {
					if (!resolved) {
						callbackKeys = detachPublicKeysForCallback(sourceKeys);
						resolved = true;
					}
					return callbackKeys;
				},
				set: (value: readonly PublicSignKey[] | undefined) => {
					callbackKeys = value;
					resolved = true;
				},
			});
		}
		return this.transformer(value, context, callbackFacts);
	}

	private prepareNativeBackboneDocumentIndexCommit(
		value: T,
		encodedDocument: Uint8Array,
		transformFacts?: DocumentTransformFacts,
	): MaybePromise<NativeBackboneDocumentIndexCommit<I> | undefined> {
		if (this.transformerIsIdentity && this.indexedTypeIsDocumentType) {
			return {
				valuePrefixBytes: encodedDocument,
				usePlainPutPayload: true,
				indexable: value as any as I,
			};
		}
		if (this.nativeTransformProjectionPlan) {
			let projectionContext: types.Context | undefined;
			let cached: I | undefined;
			let hasCached = false;
			return {
				projection: {
					encodedDocument,
					plan: this.nativeTransformProjectionPlan,
					signer: transformFacts?.entryPublicKeys?.[0]?.bytes,
				},
				getIndexable: () => {
					if (!hasCached) {
						const transformed = this.transformWithDetachedFacts(
							value,
							projectionContext as types.Context,
							transformFacts,
						);
						if (isPromiseLike(transformed)) {
							throw new Error(
								"Native descriptor transform unexpectedly returned a promise",
							);
						}
						cached = transformed;
						hasCached = true;
					}
					return cached!;
				},
				setContext: (context) => {
					projectionContext = context;
					hasCached = false;
					cached = undefined;
				},
			};
		}
		if (
			!canPrepareDocumentTransformBeforeAppend(this.nativeTransformDescriptor)
		) {
			return;
		}
		const transformed = this.transformWithDetachedFacts(
			value,
			undefined as unknown as types.Context,
			transformFacts,
		);
		const finish = (indexable: I): NativeBackboneDocumentIndexCommit<I> => ({
			valuePrefixBytes: serialize(this.asIndexedTypeValue(indexable)),
			indexable,
		});
		return isPromiseLike(transformed)
			? transformed.then(finish)
			: finish(transformed);
	}

	private prepareNativeBackboneDocumentIndexCommitWithAppendFacts(
		value: T,
		encodedDocument: Uint8Array,
		context: types.Context,
		transformFacts?: DocumentTransformFacts,
	): NativeBackboneDocumentIndexCommit<I> | undefined {
		if (this.transformerIsIdentity && this.indexedTypeIsDocumentType) {
			return {
				valuePrefixBytes: encodedDocument,
				usePlainPutPayload: true,
				indexable: value as any as I,
			};
		}
		if (this.nativeTransformProjectionPlan) {
			let projectionContext = {
				created: context.created,
				modified: context.modified,
				head: context.head,
				gid: context.gid,
				size: context.size,
				signer: transformFacts?.entryPublicKeys?.[0]?.bytes,
			};
			let cached: I | undefined;
			let hasCached = false;
			return {
				projection: {
					encodedDocument,
					plan: this.nativeTransformProjectionPlan,
					signer: projectionContext.signer,
				},
				getIndexable: () => {
					if (!hasCached) {
						const transformed = this.transformWithDetachedFacts(
							value,
							projectionContext as types.Context,
							transformFacts,
						);
						if (isPromiseLike(transformed)) {
							throw new Error(
								"Native descriptor transform unexpectedly returned a promise",
							);
						}
						cached = transformed;
						hasCached = true;
					}
					return cached!;
				},
				setContext: (nextContext) => {
					projectionContext = {
						created: nextContext.created,
						modified: nextContext.modified,
						head: nextContext.head,
						gid: nextContext.gid,
						size: nextContext.size,
						signer: transformFacts?.entryPublicKeys?.[0]?.bytes,
					};
					hasCached = false;
					cached = undefined;
				},
			};
		}
		if (
			!canPrepareDocumentTransformWithAppendFacts(
				this.nativeTransformDescriptor,
			) &&
			!canPrepareDocumentTransformBeforeAppend(this.nativeTransformDescriptor)
		) {
			return;
		}
		const transformed = this.transformWithDetachedFacts(
			value,
			context,
			transformFacts,
		);
		if (isPromiseLike(transformed)) {
			return;
		}
		const indexable = transformed;
		return {
			valuePrefixBytes: serialize(this.asIndexedTypeValue(indexable)),
			indexable,
		};
	}

	private prepareNativeBackboneDocumentIndexStoredCommitWithAppendFacts(
		encodedDocument: Uint8Array,
		context: types.Context,
		transformFacts?: DocumentTransformFacts,
	): NativeBackboneDocumentIndexCommit<I> | undefined {
		if (this.transformerIsIdentity && this.indexedTypeIsDocumentType) {
			return {
				valuePrefixBytes: encodedDocument,
				usePlainPutPayload: true,
			};
		}
		if (this.nativeTransformProjectionPlan) {
			return {
				projection: {
					encodedDocument,
					plan: this.nativeTransformProjectionPlan,
					signer: transformFacts?.entryPublicKeys?.[0]?.bytes,
				},
			};
		}
		if (
			!canPrepareDocumentTransformWithAppendFacts(
				this.nativeTransformDescriptor,
			) &&
			!canPrepareDocumentTransformBeforeAppend(this.nativeTransformDescriptor)
		) {
			return;
		}
		return;
	}

	private nativeBackboneDocumentIndexValuePrefixBytes(
		nativeDocumentIndex: NativeBackboneDocumentIndexCommit<I>,
		context: types.Context,
	): Uint8Array | undefined {
		return (
			nativeDocumentIndex.valuePrefixBytes ??
			(nativeDocumentIndex.projection
				? (this.nativeBackboneDocumentProjection?.projectDocumentIndexSimple?.(
						nativeDocumentIndex.projection.encodedDocument,
						nativeDocumentIndex.projection.plan,
						{
							created: context.created,
							modified: context.modified,
							head: context.head,
							gid: context.gid,
							size: context.size,
							signer: nativeDocumentIndex.projection.signer,
						},
					) ??
					tryProjectDocumentIndexSimple(
						nativeDocumentIndex.projection.encodedDocument,
						nativeDocumentIndex.projection.plan,
						{
							created: context.created,
							modified: context.modified,
							head: context.head,
							gid: context.gid,
							size: context.size,
							signer: nativeDocumentIndex.projection.signer,
						},
					))
				: undefined)
		);
	}

	private asIndexedTypeValue(value: I): I {
		if (
			value &&
			Object.getPrototypeOf(value) ===
				(this.indexedType as { prototype: object }).prototype
		) {
			return value;
		}
		return Object.assign(
			Object.create((this.indexedType as { prototype: object }).prototype),
			value,
		);
	}

	get prefetch() {
		return this._prefetch;
	}

	private async queryRPCResponseHandler(
		query: types.AbstractSearchRequest,
		ctx: { from?: PublicSignKey; message: DataMessage },
	) {
		if (!ctx.from) {
			logger("receieved query without from");
			return;
		}
		indexRpcLogger("received request", {
			type: query.constructor.name,
			from: ctx.from.hashcode(),
			id: (query as { idString?: string }).idString,
		});
		if (query instanceof types.PredictedSearchRequest) {
			// put results in a waiting cache so that we eventually in the future will query a matching thing, we already have results available
			const replaced = this._prefetch?.accumulator.add(
				{
					message: ctx.message,
					response: query,
					from: ctx.from,
				},
				ctx.from!.hashcode(),
			);
			if (replaced) {
				try {
					await this._query.send(
						new types.CloseIteratorRequest({ id: replaced.response.request.id }),
						{
							signal: AbortSignal.timeout(CLOSE_ITERATOR_REQUEST_TIMEOUT),
							mode: new SilentDelivery({ to: [ctx.from], redundancy: 1 }),
						},
					);
				} catch (error) {
					warn("Failed to close replaced prediction", error);
				}
			}
			indexPrefetchLogger("cached predicted results", {
				from: ctx.from.hashcode(),
				request: query.idString,
			});
			return;
		}

		if (
			this.prefetch?.predictor &&
			(query instanceof types.SearchRequest ||
				query instanceof types.SearchRequestIndexed ||
				query instanceof types.IterationRequest)
		) {
			const { ignore } = this.prefetch.predictor.onRequest(query, {
				from: ctx.from!,
			});

			if (ignore) {
				indexPrefetchLogger("predictor ignored request", {
					from: ctx.from!.hashcode(),
					request: (query as { idString?: string }).idString,
					strict: Boolean(this.prefetch?.strict),
				});
				if (this.prefetch.strict) {
					return;
				}
			}
		}

		try {
			const out = await this.handleSearchRequest(
				query as
					| types.SearchRequest
					| types.SearchRequestIndexed
					| types.IterationRequest
					| types.CollectNextRequest,
				{
					from: ctx.from!,
				},
			);
			return out;
		} catch (error) {
			throw error;
		}
	}
	private async handleSearchRequest(
		query:
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest
			| types.CollectNextRequest,
		ctx: { from: PublicSignKey },
	) {
		indexRpcLogger("handling query", {
			type: query.constructor.name,
			id: (query as { idString?: string }).idString,
			from: ctx.from.hashcode(),
		});
		if (
			this.canSearch &&
			(query instanceof types.SearchRequest ||
				query instanceof types.SearchRequestIndexed ||
				query instanceof types.IterationRequest ||
				query instanceof types.CollectNextRequest) &&
			!(await this.canSearch(query, ctx.from))
		) {
			indexRpcLogger("denied query", {
				id: (query as { idString?: string }).idString,
				from: ctx.from.hashcode(),
			});
			return new types.NoAccess();
		}

		if (query instanceof types.CloseIteratorRequest) {
			this.processCloseIteratorRequest(query, ctx.from);
		} else {
			const fromQueued =
				query instanceof types.CollectNextRequest
					? this._resultQueue.get(query.idString)?.fromQuery
					: undefined;
			const queryResolvesDocuments =
				query instanceof types.CollectNextRequest
					? resolvesDocuments(fromQueued)
					: resolvesDocuments(query as AnyIterationRequest);

			const shouldIncludedIndexedResults =
				this.includeIndexed && queryResolvesDocuments;

			const results = await this.processQuery(
				query as
					| types.SearchRequest
					| types.SearchRequestIndexed
					| types.IterationRequest
					| types.CollectNextRequest,
				ctx.from,
				false,
				{
					canRead: this.canRead,
				},
			);
			indexRpcLogger("query results ready", {
				id: (query as { idString?: string }).idString,
				from: ctx.from.hashcode(),
				count: results.results.length,
				kept: results.kept,
				includeIndexed: shouldIncludedIndexedResults,
			});

			if (shouldIncludedIndexedResults) {
				let resultsWithIndexed: (
					| types.ResultValue<T>
					| types.ResultIndexedValue<I>
				)[] = results.results;

				let fromLength = results.results.length;
				for (let i = 0; i < fromLength; i++) {
					let result = results.results[i];
					resultsWithIndexed.push(
						new types.ResultIndexedValue<I>({
							source: serialize(result.indexed),
							indexed: result.indexed as I,
							context: result.context,
							entries: [],
						}),
					);
				}

				return new types.Results({
					// Even if results might have length 0, respond, because then we now at least there are no matching results
					results: resultsWithIndexed,
					kept: results.kept,
				});
			}

			return new types.Results({
				// Even if results might have length 0, respond, because then we now at least there are no matching results
				results: results.results,
				kept: results.kept,
			});
		}
	}

	async afterOpen(): Promise<void> {
		if (this.isProgramValued) {
			// re-open the program cache
			for (const { id, value } of await this.index.iterate().all()) {
				const programValue = await this.resolveDocument({
					indexed: value,
					head: value.__context.head,
				});
				if (!programValue) {
					logger.error(
						"Missing program value after re-opening the document index. Hash: " +
							value.__context.head,
					);
					continue;
				}
				programValue.value = await this._maybeOpen(
					programValue.value as Program & T,
				);
				this._resolverProgramCache!.set(id.primitive, programValue.value as T);
			}
		}

		return super.afterOpen();
	}
	async getPending(cursorId: string): Promise<number | undefined> {
		const queue = this._resultQueue.get(cursorId);
		if (queue) {
			return queue.queue.length + queue.keptInIndex;
		}

		return this._resumableIterators.getPending(cursorId);
	}

	get hasPending() {
		if (this._resultQueue.size > 0) {
			return true;
		}
		return false;
	}

	private releaseClosedResolverCache(): void {
		if (this.closed) {
			this._resolverCache?.clear();
			// Late projection work must not retain values again after shutdown.
			this._resolverCache = undefined;
		}
	}

	async close(from?: Program): Promise<boolean> {
		let closed: boolean;
		try {
			closed = await super.close(from);
		} finally {
			// A terminal callback can reject after the closed state has committed.
			this.releaseClosedResolverCache();
		}
		if (closed) {
			this._queryProfile = undefined;
			if (this._joinListener) {
				this._query.events.removeEventListener("join", this._joinListener);
			}
			if (this.handleDocumentChange && this.documentEvents) {
				this.documentEvents.removeEventListener(
					"change",
					this.handleDocumentChange,
				);
			}
			this.clearAllResultQueues();
			await this._resumableIterators?.clearAll();
			if (this.iteratorKeepAliveTimers) {
				for (const timer of this.iteratorKeepAliveTimers.values()) {
					clearTimeout(timer);
				}
				this.iteratorKeepAliveTimers.clear();
			}
			try {
				await this.index?.stop?.();
			} catch (error) {
				// Be defensive during teardown: stopping an already-stopped index shouldn't
				// prevent closing the program and releasing timers/iterators.
				if (error instanceof indexerTypes.NotStartedError) {
					return closed;
				}
				throw error;
			}
		}
		return closed;
	}

	async drop(from?: Program): Promise<boolean> {
		let dropped: boolean;
		try {
			dropped = await super.drop(from);
		} finally {
			this.releaseClosedResolverCache();
		}
		if (dropped) {
			this._queryProfile = undefined;
			this.documentEvents?.removeEventListener(
				"change",
				this.handleDocumentChange,
			);
			this.clearAllResultQueues();
			await this._resumableIterators?.clearAll();
			if (this.iteratorKeepAliveTimers) {
				for (const timer of this.iteratorKeepAliveTimers.values()) {
					clearTimeout(timer);
				}
				this.iteratorKeepAliveTimers.clear();
			}
			try {
				await this.index?.drop?.();
			} catch (error) {
				if (!(error instanceof indexerTypes.NotStartedError)) {
					throw error;
				}
			}
			try {
				await this.index?.stop?.();
			} catch (error) {
				if (!(error instanceof indexerTypes.NotStartedError)) {
					throw error;
				}
			}
		}
		return dropped;
	}

	public async get<Options extends GetOptions<T, I, D, true | undefined>>(
		key: indexerTypes.Ideable | indexerTypes.IdKey,
		options?: Options,
	): Promise<WithIndexedContext<T, I>>;

	public async get<Options extends GetOptions<T, I, D, false>>(
		key: indexerTypes.Ideable | indexerTypes.IdKey,
		options?: Options,
	): Promise<WithContext<I>>;

	public async get<
		Options extends GetOptions<T, I, D, Resolve>,
		Resolve extends boolean | undefined = ExtractResolveFromOptions<Options>,
	>(key: indexerTypes.Ideable | indexerTypes.IdKey, options?: Options) {
		let deferred:
			| DeferredPromise<WithIndexedContext<T, I> | WithContext<I>>
			| undefined;
		// Under remote.throwOnMissing: the first failure of a query that a
		// joining peer triggered while this call waited for it.
		let joinFailure: { error: unknown } | undefined;
		let baseRemote:
			| RemoteQueryOptions<
					types.AbstractSearchRequest,
					types.AbstractSearchResult,
					D
			  >
			| undefined;

		// Normalize the id key early so listeners can use it
		let idKey =
			key instanceof indexerTypes.IdKey ? key : indexerTypes.toId(key);

		if (options?.waitFor) {
			// add change listener before query because we might get a concurrent change that matches the query,
			// that will not be included in the query result
			deferred = pDefer<WithIndexedContext<T, I> | WithContext<I>>();

			const listener = (evt: CustomEvent<DocumentsChange<T, I>>) => {
				for (const added of evt.detail.added) {
					const id = indexerTypes.toId(
						this.indexByResolver(added.__indexed),
					).primitive;
					if (id === idKey.primitive) {
						deferred!.resolve(added);
					}
				}
			};
			let cleanedUp = false;
			let cleanup = () => {
				if (cleanedUp) return;
				cleanedUp = true;
				this.documentEvents.removeEventListener("change", listener);
				clearTimeout(timeout);
				this.events.removeEventListener("close", resolveUndefined);
				joinListener?.();
			};

			let resolveUndefined = () => {
				deferred!.resolve(undefined);
			};

			let timeout = setTimeout(resolveUndefined, options.waitFor);
			this.events.addEventListener("close", resolveUndefined);
			this.documentEvents.addEventListener("change", listener);
			deferred.promise.then(cleanup, cleanup);

			// Prepare remote options without mutating caller options
			baseRemote =
				options?.remote === false
					? undefined
					: typeof options?.remote === "object"
						? { ...options.remote }
						: {};
			if (baseRemote) {
				const waitPolicy = baseRemote.wait;
				if (
					!waitPolicy ||
					(typeof waitPolicy === "object" &&
						(waitPolicy.timeout || 0) < options.waitFor)
				) {
					baseRemote.wait = {
						...(typeof waitPolicy === "object" ? waitPolicy : {}),
						timeout: options.waitFor,
					};
				}
			}

			// Re-query on peer joins (like iterate), scoped to the joining peer
			let joinListener: (() => void) | undefined;
			if (baseRemote) {
				joinListener = this.createReplicatorJoinListener({
					eager: baseRemote.reach?.eager,
					onPeer: async (pk) => {
						if (cleanedUp) return;
						const hash = pk.hashcode();
						// Under remote.throwOnMissing only a peer the caller asked
						// for can fail get(); others are asked best-effort.
						const strict =
							!!baseRemote?.throwOnMissing &&
							isRequestedRemotePeer(baseRemote, hash);
						const requeryOptions: QueryOptions<T, I, D, Resolve> = {
							...(options as any),
							remote: {
								...(baseRemote || {}),
								from: [hash],
								throwOnMissing: strict,
							},
						};
						try {
							const re = await this.getDetailed(idKey, requeryOptions as any);
							const first = re?.[0]?.results[0];
							if (first) {
								deferred!.resolve(first.value as any);
							}
						} catch (error) {
							// This query runs detached from the caller. Under
							// remote.throwOnMissing it fails get() while get() still
							// waits; otherwise it is logged instead of leaking.
							if (cleanedUp || this.closed) {
								return;
							}
							if (!strict) {
								warn("Failed to query joining peer", error);
								return;
							}
							joinFailure ??= { error };
							deferred!.reject(error);
						}
					},
				});
			}
		}

		const initialOptions = baseRemote
			? ({ ...(options as any), remote: baseRemote } as Options)
			: options;
		const result = (await this.getDetailed(idKey, initialOptions))?.[0]
			?.results[0];

		// if no results, and we have remote joining options, we wait for the timout and if there are joining peers we re-query
		if (!result) {
			return deferred?.promise;
		} else if (deferred) {
			deferred.resolve(undefined);
			if (joinFailure) {
				throw joinFailure.error;
			}
		}
		return result?.value;
	}

	public async getFromGid(gid: string) {
		const iterator = this.index.iterate({ query: { gid } });
		const one = await iterator.next(1);
		await iterator.close();
		return one[0];
	}

	public async getFromHash(hash: string) {
		const iterator = this.index.iterate({ query: { hash } });
		const one = await iterator.next(1);
		await iterator.close();
		return one[0];
	}

	public async getIdentityIndexedByHead(
		head: string,
	): Promise<indexerTypes.IndexedResult<WithContext<I>> | undefined> {
		if (!this.canGetIdentityIndexedByHead()) {
			return;
		}
		return (this.index as ContextHeadIndex<I>).getByContextHead?.(head);
	}

	public async getIdentityIndexedKeyByHead(
		head: string,
	): Promise<indexerTypes.IdKey | undefined> {
		const key = this.getIndexedKeyByHead(head);
		if (key) {
			return key;
		}
		const indexed = await this.getIdentityIndexedByHead(head);
		return indexed?.id;
	}

	private getIndexedKeyByHead(head: string): indexerTypes.IdKey | undefined {
		const getIdByHead = (this.index as ContextHeadIndex<I>).getIdByContextHead;
		return typeof getIdByHead === "function"
			? getIdByHead.call(this.index, head)
			: undefined;
	}

	public getIndexedKeysByHeads(
		heads: string[],
	): Array<indexerTypes.IdKey | undefined> | undefined {
		const getIdByHead = (this.index as ContextHeadIndex<I>).getIdByContextHead;
		if (typeof getIdByHead !== "function") {
			return;
		}
		return heads.map((head) => getIdByHead.call(this.index, head));
	}

	public tryGetIdentityIndexedKeyByHead(head: string): {
		supported: boolean;
		key?: indexerTypes.IdKey;
	} {
		const getIdByHead = (this.index as ContextHeadIndex<I>).getIdByContextHead;
		if (typeof getIdByHead !== "function") {
			return { supported: false };
		}
		return {
			supported: true,
			key: getIdByHead.call(this.index, head),
		};
	}

	public async getIdentityIndexedByHeads(
		heads: string[],
	): Promise<
		Array<indexerTypes.IndexedResult<WithContext<I>> | undefined> | undefined
	> {
		if (!this.canGetIdentityIndexedByHead()) {
			return;
		}
		const batch = (this.index as ContextHeadIndex<I>).getByContextHeadBatch;
		if (batch) {
			return batch.call(this.index, heads);
		}
		return Promise.all(
			heads.map((head) => this.getIdentityIndexedByHead(head)),
		);
	}

	public canGetIdentityIndexedByHead(): boolean {
		return (
			this.transformerIsIdentity &&
			this.indexedTypeIsDocumentType &&
			!this.isProgramValued &&
			typeof (this.index as ContextHeadIndex<I>).getByContextHead === "function"
		);
	}

	public canGetIndexedKeyByHead(): boolean {
		return (
			!this.isProgramValued &&
			typeof (this.index as ContextHeadIndex<I>).getIdByContextHead ===
				"function"
		);
	}

	public canReadOriginalFieldPathsFromIndexedValue(
		paths: readonly (string | readonly string[])[],
	): boolean {
		return (
			!this.isProgramValued &&
			paths.every((path) =>
				this.transformerIsIdentity && this.indexedTypeIsDocumentType
					? true
					: documentTransformPreservesFieldPath(
							this.nativeTransformDescriptor,
							path,
						),
			)
		);
	}

	public canReadNativeIndexedFieldValues(
		paths: readonly (string | readonly string[])[],
	): boolean {
		return (
			this.canReadOriginalFieldPathsFromIndexedValue(paths) &&
			typeof (
				this.index as {
					getNativeIndexedFieldValue?: (
						id: indexerTypes.IdKey,
						path: readonly string[],
					) => unknown;
				}
			).getNativeIndexedFieldValue === "function"
		);
	}

	public getNativeIndexedFieldValue(
		id: indexerTypes.IdKey,
		path: string | readonly string[],
	): unknown {
		const read = (
			this.index as {
				getNativeIndexedFieldValue?: (
					id: indexerTypes.IdKey,
					path: readonly string[],
				) => unknown;
			}
		).getNativeIndexedFieldValue;
		if (typeof read !== "function") {
			return undefined;
		}
		return read.call(this.index, id, typeof path === "string" ? [path] : path);
	}

	public _putIdentityWithContext(
		value: T,
		id: indexerTypes.IdKey,
		context: types.Context,
		options?: ContextualPutOptions,
	): MaybePromise<WithIndexedContext<T, I> | undefined> {
		const contextualPut = this.transformerIsIdentity
			? (this.index as ContextualIndexPut<I>).putWithContext
			: undefined;
		if (!contextualPut || this.isProgramValued) {
			return;
		}
		const indexable = value as any as I;
		const indexedValue = coerceWithIndexed(
			coerceWithContext(value, context),
			indexable,
		);
		this.cacheResolvedValue(id.primitive, value, context.head);
		const handleError = (error: unknown) => {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return indexedValue;
			}
			throw error;
		};
		try {
			const putResult = contextualPut.call(
				this.index,
				indexable,
				id,
				context,
				this.withContextualEncodedValue(options, context),
			);
			return isPromiseLike(putResult)
				? putResult.then(() => indexedValue, handleError)
				: indexedValue;
		} catch (error) {
			return handleError(error);
		}
	}

	public _putStoredIdentityWithContext(
		value: T,
		id: indexerTypes.IdKey,
		context: types.Context,
		encodedValueParts: NonNullable<ContextualPutOptions["encodedValueParts"]>,
		options?: { replace?: boolean },
	): MaybePromise<WithIndexedContext<T, I> | undefined> {
		const contextualStoredPut = this.transformerIsIdentity
			? (this.index as ContextualIndexPut<I>).putStoredContextualEncodedValue
			: undefined;
		if (
			!contextualStoredPut ||
			this.isProgramValued ||
			!this.indexedTypeIsDocumentType
		) {
			return;
		}
		const indexable = value as any as I;
		const indexedValue = coerceWithIndexed(
			coerceWithContext(value, context),
			indexable,
		);
		this.cacheResolvedValue(id.primitive, value, context.head);
		const handleError = (error: unknown) => {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return indexedValue;
			}
			throw error;
		};
		try {
			const putResult = contextualStoredPut.call(
				this.index,
				id,
				encodedValueParts,
				options,
			);
			if (putResult === false) {
				return;
			}
			return isPromiseLike(putResult)
				? putResult.then(() => indexedValue, handleError)
				: indexedValue;
		} catch (error) {
			return handleError(error);
		}
	}

	private _putPreparedNativeBackboneDocumentIndexWithContext(
		value: T,
		id: indexerTypes.IdKey,
		context: types.Context,
		nativeDocumentIndex: NativeBackboneDocumentIndexCommit<I>,
		options?: { replace?: boolean },
	): MaybePromise<WithIndexedContext<T, I> | undefined> {
		const contextualStoredPut = (this.index as ContextualIndexPut<I>)
			.putStoredContextualEncodedValue;
		if (!contextualStoredPut || this.isProgramValued) {
			return;
		}
		nativeDocumentIndex.setContext?.(context);
		const valueWithContext = coerceWithContext(value, context);
		const indexedValue = nativeDocumentIndex.indexable
			? coerceWithIndexed(valueWithContext, nativeDocumentIndex.indexable)
			: nativeDocumentIndex.getIndexable
				? coerceWithLazyIndexed(
						valueWithContext,
						nativeDocumentIndex.getIndexable,
					)
				: undefined;
		if (!indexedValue) {
			return;
		}
		this.cacheResolvedValue(id.primitive, value, context.head);
		const valuePrefixBytes = this.nativeBackboneDocumentIndexValuePrefixBytes(
			nativeDocumentIndex,
			context,
		);
		if (!valuePrefixBytes) {
			return;
		}
		const encodedValueParts = {
			prefix: valuePrefixBytes,
			suffix: encodeContextSuffix(context),
		};
		const handleError = (error: unknown) => {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return indexedValue;
			}
			throw error;
		};
		try {
			const putResult = contextualStoredPut.call(
				this.index,
				id,
				encodedValueParts,
				options,
			);
			if (putResult === false) {
				return;
			}
			return isPromiseLike(putResult)
				? putResult.then(() => indexedValue, handleError)
				: indexedValue;
		} catch (error) {
			return handleError(error);
		}
	}

	private _putPreparedNativeBackboneDocumentIndexStoredWithContext(
		id: indexerTypes.IdKey,
		context: types.Context,
		nativeDocumentIndex: NativeBackboneDocumentIndexCommit<I>,
		options?: { replace?: boolean },
	): MaybePromise<boolean | undefined> {
		const contextualStoredPut = (this.index as ContextualIndexPut<I>)
			.putStoredContextualEncodedValue;
		if (!contextualStoredPut || this.isProgramValued) {
			return;
		}
		nativeDocumentIndex.setContext?.(context);
		const valuePrefixBytes = this.nativeBackboneDocumentIndexValuePrefixBytes(
			nativeDocumentIndex,
			context,
		);
		if (!valuePrefixBytes) {
			return;
		}
		const encodedValueParts = {
			prefix: valuePrefixBytes,
			suffix: encodeContextSuffix(context),
		};
		const handleError = (error: unknown) => {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return true;
			}
			throw error;
		};
		try {
			const putResult = contextualStoredPut.call(
				this.index,
				id,
				encodedValueParts,
				options,
			);
			if (putResult === false) {
				return false;
			}
			return isPromiseLike(putResult)
				? putResult.then(() => true, handleError)
				: true;
		} catch (error) {
			return handleError(error);
		}
	}

	private _persistPreparedNativeBackboneDocumentIndexStoredWithContext(
		id: indexerTypes.IdKey,
		context: types.Context,
		nativeDocumentIndex?: NativeBackboneDocumentIndexCommit<I>,
		encodedValueParts?: NonNullable<ContextualPutOptions["encodedValueParts"]>,
		options?: { replace?: boolean },
	): MaybePromise<boolean | undefined> {
		const persistStoredPut = (this.index as ContextualIndexPut<I>)
			.persistStoredContextualEncodedValue;
		if (!persistStoredPut || this.isProgramValued) {
			return;
		}
		let storedParts:
			| NonNullable<ContextualPutOptions["encodedValueParts"]>
			| undefined;
		if (
			this.transformerIsIdentity &&
			this.indexedTypeIsDocumentType &&
			encodedValueParts
		) {
			storedParts = encodedValueParts;
		} else if (nativeDocumentIndex) {
			nativeDocumentIndex.setContext?.(context);
			const valuePrefixBytes =
				nativeDocumentIndex.valuePrefixBytes ??
				this.nativeBackboneDocumentIndexValuePrefixBytes(
					nativeDocumentIndex,
					context,
				);
			if (!valuePrefixBytes) {
				return;
			}
			storedParts = {
				prefix: valuePrefixBytes,
				suffix: encodeContextSuffix(context),
			};
		} else {
			return;
		}
		try {
			const persistResult = persistStoredPut.call(
				this.index,
				id,
				storedParts,
				options,
			);
			if (persistResult === false) {
				return false;
			}
			return isPromiseLike(persistResult)
				? persistResult.then(
						() => true,
						(error: unknown) => {
							if (
								error instanceof indexerTypes.NotStartedError &&
								this.closed
							) {
								return true;
							}
							throw error;
						},
					)
				: true;
		} catch (error) {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return true;
			}
			throw error;
		}
	}

	private async _putManyPreparedNativeBackboneDocumentIndexWithContext(
		values: Array<{
			value: T;
			id: indexerTypes.IdKey;
			context: types.Context;
			nativeDocumentIndex?: NativeBackboneDocumentIndexCommit<I>;
			options?: { replace?: boolean };
		}>,
	): Promise<WithIndexedContext<T, I>[] | undefined> {
		if (values.length === 0) {
			return [];
		}
		const contextualBatchPut = (this.index as ContextualIndexPut<I>)
			.putWithContextBatch;
		if (!contextualBatchPut || this.isProgramValued) {
			return;
		}
		const indexedValues: WithIndexedContext<T, I>[] = [];
		const batchValues: Array<{
			value: I;
			id: indexerTypes.IdKey;
			context: types.Context;
			options: ContextualPutOptions;
		}> = [];
		for (const item of values) {
			if (!item.nativeDocumentIndex) {
				return;
			}
			item.nativeDocumentIndex.setContext?.(item.context);
			const valueWithContext = coerceWithContext(item.value, item.context);
			const indexedValue = item.nativeDocumentIndex.indexable
				? coerceWithIndexed(
						valueWithContext,
						item.nativeDocumentIndex.indexable,
					)
				: item.nativeDocumentIndex.getIndexable
					? coerceWithLazyIndexed(
							valueWithContext,
							item.nativeDocumentIndex.getIndexable,
						)
					: undefined;
			if (!indexedValue) {
				return;
			}
			const valuePrefixBytes = this.nativeBackboneDocumentIndexValuePrefixBytes(
				item.nativeDocumentIndex,
				item.context,
			);
			if (!valuePrefixBytes) {
				return;
			}
			this.cacheResolvedValue(item.id.primitive, item.value, item.context.head);
			indexedValues.push(indexedValue);
			batchValues.push({
				// Encoded native batches store from encodedValueParts; descriptor
				// projections keep the JS indexable lazy for event consumers.
				value:
					item.nativeDocumentIndex.indexable ?? (undefined as unknown as I),
				id: item.id,
				context: item.context,
				options: {
					replace: item.options?.replace,
					encodedValueParts: {
						prefix: valuePrefixBytes,
						suffix: encodeContextSuffix(item.context),
					},
				},
			});
		}
		const handleError = (error: unknown) => {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return indexedValues;
			}
			throw error;
		};
		try {
			const putResult = contextualBatchPut.call(this.index, batchValues);
			return isPromiseLike(putResult)
				? putResult.then(() => indexedValues, handleError)
				: indexedValues;
		} catch (error) {
			return handleError(error);
		}
	}

	private async _putManyPreparedNativeBackboneDocumentIndexStored(
		values: Array<{
			value: T;
			id: indexerTypes.IdKey;
			context: types.Context;
			encodedValueParts?: NonNullable<
				ContextualPutOptions["encodedValueParts"]
			>;
			nativeDocumentIndex?: NativeBackboneDocumentIndexCommit<I>;
			options?: { replace?: boolean };
		}>,
	): Promise<boolean | undefined> {
		if (values.length === 0) {
			return true;
		}
		if (this.isProgramValued) {
			return;
		}
		const storedBatchPut = (this.index as ContextualIndexPut<I>)
			.putStoredContextualEncodedValueBatch;
		if (!storedBatchPut) {
			return;
		}
		const batchValues: Array<{
			id: indexerTypes.IdKey;
			encodedValueParts: NonNullable<ContextualPutOptions["encodedValueParts"]>;
			options?: { replace?: boolean };
		}> = [];
		for (const item of values) {
			let encodedValueParts:
				| NonNullable<ContextualPutOptions["encodedValueParts"]>
				| undefined;
			if (
				this.transformerIsIdentity &&
				this.indexedTypeIsDocumentType &&
				item.encodedValueParts
			) {
				encodedValueParts = item.encodedValueParts;
			} else if (item.nativeDocumentIndex) {
				item.nativeDocumentIndex.setContext?.(item.context);
				const valuePrefixBytes =
					item.nativeDocumentIndex.valuePrefixBytes ??
					this.nativeBackboneDocumentIndexValuePrefixBytes(
						item.nativeDocumentIndex,
						item.context,
					);
				if (!valuePrefixBytes) {
					return;
				}
				encodedValueParts = {
					prefix: valuePrefixBytes,
					suffix: encodeContextSuffix(item.context),
				};
			} else {
				return;
			}
			this.cacheResolvedValue(item.id.primitive, item.value, item.context.head);
			batchValues.push({
				id: item.id,
				encodedValueParts,
				options: item.options,
			});
		}
		const handleError = (error: unknown) => {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return true;
			}
			throw error;
		};
		try {
			return await storedBatchPut.call(this.index, batchValues);
		} catch (error) {
			return handleError(error);
		}
	}

	public async _putManyIdentityWithContext(
		values: Array<{
			value: T;
			id: indexerTypes.IdKey;
			context: types.Context;
			options?: ContextualPutOptions;
		}>,
	): Promise<WithIndexedContext<T, I>[] | undefined> {
		if (values.length === 0) {
			return [];
		}
		const contextualPut = this.transformerIsIdentity
			? (this.index as ContextualIndexPut<I>).putWithContext
			: undefined;
		const contextualBatchPut = this.transformerIsIdentity
			? (this.index as ContextualIndexPut<I>).putWithContextBatch
			: undefined;
		if ((!contextualBatchPut && !contextualPut) || this.isProgramValued) {
			return;
		}

		const indexedValues = values.map((item) => {
			const indexable = item.value as any as I;
			this.cacheResolvedValue(item.id.primitive, item.value, item.context.head);
			return {
				indexable,
				value: coerceWithIndexed(
					coerceWithContext(item.value, item.context),
					indexable,
				),
			};
		});

		try {
			if (contextualBatchPut) {
				await contextualBatchPut.call(
					this.index,
					values.map((item, index) => ({
						value: indexedValues[index]!.indexable,
						id: item.id,
						context: item.context,
						options: this.withContextualEncodedValue(
							item.options,
							item.context,
						),
					})),
				);
			} else {
				for (let i = 0; i < values.length; i++) {
					const item = values[i]!;
					await contextualPut!.call(
						this.index,
						indexedValues[i]!.indexable,
						item.id,
						item.context,
						this.withContextualEncodedValue(item.options, item.context),
					);
				}
			}
		} catch (error) {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return indexedValues.map((item) => item.value);
			}
			throw error;
		}
		return indexedValues.map((item) => item.value);
	}

	public async put(
		value: T,
		id: indexerTypes.IdKey,
		entry: Entry<Operation>,
		existing:
			| indexerTypes.IndexedResult<WithContext<I>>
			| indexerTypes.IndexedResult<IndexedContextOnly<I>>
			| null
			| undefined,
		orderedSession?: DocumentIndexWriteSession<I>,
	): Promise<{ context: types.Context; indexable: I }> {
		const existingDefined =
			existing === undefined
				? await (orderedSession ?? this.index).get(id, {
						shape: INDEX_CONTEXT_SHAPE,
					})
				: existing;
		const context = new types.Context({
			created:
				existingDefined?.value.__context.created ||
				entry.meta.clock.timestamp.wallTime,
			modified: entry.meta.clock.timestamp.wallTime,
			head: entry.hash,
			gid: entry.meta.gid,
			size: entry.payload.byteLength,
		});
		return this.putWithContext(
			value,
			id,
			context,
			{
				replace: existingDefined != null,
				transformFacts: { entryPublicKeys: entry.publicKeys },
			},
			orderedSession,
		);
	}

	public async putWithContext(
		value: T,
		id: indexerTypes.IdKey,
		context: types.Context,
		options?: ContextualPutOptions,
		orderedSession?: DocumentIndexWriteSession<I>,
	): Promise<{ context: types.Context; indexable: I }> {
		const idString = id.primitive;
		this.cacheResolvedValue(idString, value, context.head);
		const valueToIndex = this.transformerIsIdentity
			? (value as any as I)
			: await this.transformWithDetachedFacts(
					value,
					context,
					options?.transformFacts,
				);

		coerceWithIndexed(value, valueToIndex);

		coerceWithContext(value, context);

		try {
			const contextualPut =
				!orderedSession && this.transformerIsIdentity
					? (this.index as ContextualIndexPut<I>).putWithContext
					: undefined;
			if (orderedSession) {
				await orderedSession.put(
					new this.wrappedIndexedType(valueToIndex, context),
					id,
					stripEncodedValue(options),
				);
			} else if (contextualPut) {
				const encodedValueParts = this.encodeContextualIndexedValueParts(
					options?.encodedValue,
					context,
				);
				await contextualPut.call(
					this.index,
					valueToIndex,
					id,
					context,
					encodedValueParts
						? { ...options, encodedValue: undefined, encodedValueParts }
						: options?.encodedValue
							? { ...options, encodedValue: undefined }
							: options,
				);
			} else {
				const wrappedValueToIndex = new this.wrappedIndexedType(
					valueToIndex as I,
					context,
				);
				await this.index.put(
					wrappedValueToIndex,
					id,
					stripEncodedValue(options),
				);
			}
		} catch (error) {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return { context, indexable: valueToIndex };
			}
			throw error;
		}
		return { context, indexable: valueToIndex };
	}

	public async putManyWithContext(
		values: Array<{
			value: T;
			id: indexerTypes.IdKey;
			context: types.Context;
			options?: ContextualPutOptions;
		}>,
	): Promise<Array<{ context: types.Context; indexable: I }>> {
		if (values.length === 0) {
			return [];
		}
		let transformed: Array<
			(typeof values)[number] & {
				indexable: I;
			}
		>;
		if (this.transformerIsIdentity) {
			transformed = new Array(values.length);
			for (let i = 0; i < values.length; i++) {
				const item = values[i]!;
				this.cacheResolvedValue(
					item.id.primitive,
					item.value,
					item.context.head,
				);
				const indexable = item.value as any as I;
				coerceWithIndexed(item.value, indexable);
				coerceWithContext(item.value, item.context);
				transformed[i] = { ...item, indexable };
			}
		} else {
			transformed = await Promise.all(
				values.map(async (item) => {
					this.cacheResolvedValue(
						item.id.primitive,
						item.value,
						item.context.head,
					);
					const indexable = await this.transformer(item.value, item.context);
					coerceWithIndexed(item.value, indexable);
					coerceWithContext(item.value, item.context);
					return { ...item, indexable };
				}),
			);
		}

		try {
			const contextualBatchPut = this.transformerIsIdentity
				? (this.index as ContextualIndexPut<I>).putWithContextBatch
				: undefined;
			if (contextualBatchPut) {
				await contextualBatchPut.call(
					this.index,
					transformed.map((item) => ({
						value: item.indexable,
						id: item.id,
						context: item.context,
						options: this.withContextualEncodedValue(
							item.options,
							item.context,
						),
					})),
				);
			} else if (
				transformed.every((item) => item.options?.replace !== true) &&
				this.index.putBatch
			) {
				await this.index.putBatch(
					transformed.map(
						(item) => new this.wrappedIndexedType(item.indexable, item.context),
					),
				);
			} else {
				const contextualPut = this.transformerIsIdentity
					? (this.index as ContextualIndexPut<I>).putWithContext
					: undefined;
				for (const item of transformed) {
					if (contextualPut) {
						await contextualPut.call(
							this.index,
							item.indexable,
							item.id,
							item.context,
							this.withContextualEncodedValue(item.options, item.context),
						);
					} else {
						await this.index.put(
							new this.wrappedIndexedType(item.indexable, item.context),
							item.id,
							stripEncodedValue(item.options),
						);
					}
				}
			}
		} catch (error) {
			if (error instanceof indexerTypes.NotStartedError && this.closed) {
				return transformed.map((item) => ({
					context: item.context,
					indexable: item.indexable,
				}));
			}
			throw error;
		}

		return transformed.map((item) => ({
			context: item.context,
			indexable: item.indexable,
		}));
	}

	public _cacheResolvedIdentityValue(
		id: string | number | bigint,
		value: T,
		head?: string,
	): void {
		this.cacheResolvedValue(id, value, head);
	}

	private cacheResolvedValue(
		id: string | number | bigint,
		value: T,
		head: string | undefined,
	): void {
		if (this.isProgramValued) {
			this._resolverProgramCache!.set(id, value);
			indexCacheLogger("cache:set:program", { id });
		} else if (this._resolverCache && head != null) {
			// A transform may fail before the candidate's mutable __context is set.
			this._resolverCache.add(id, { head, value });
			indexCacheLogger("cache:set:value", { id });
		}
	}

	private withContextualEncodedValue(
		options: ContextualPutOptions | undefined,
		context: types.Context,
	): ContextualPutOptions | undefined {
		if (!options?.encodedValue) {
			return options;
		}
		const encodedValueParts = this.encodeContextualIndexedValueParts(
			options.encodedValue,
			context,
		);
		return encodedValueParts
			? { ...options, encodedValue: undefined, encodedValueParts }
			: options;
	}

	private encodeContextualIndexedValueParts(
		encodedValue: Uint8Array | undefined,
		context: types.Context,
	): ContextualPutOptions["encodedValueParts"] | undefined {
		if (
			!encodedValue ||
			!this.transformerIsIdentity ||
			!this.indexedTypeIsDocumentType
		) {
			return;
		}
		return {
			prefix: encodedValue,
			suffix: encodeContextSuffix(context),
		};
	}

	public del(key: indexerTypes.IdKey) {
		this.deleteResolvedCacheForKey(key);
		return this.index.del({
			query: [indexerTypes.getMatcher(this.indexBy, key.key)],
		});
	}

	/**
	 * Remove `key`'s row only while its `__context.head` is `head`.
	 *
	 * The head check and the removal are one indexer call, so a version indexed
	 * after the caller read `head` is never removed. An index that keeps native
	 * document contexts checks the head where it removes the row; any other index
	 * runs one delete that matches both the id and the head. Engines must evaluate
	 * every predicate of a delete at the moment they remove the row.
	 *
	 * @returns whether a row was removed.
	 */
	public async delIfHead(
		key: indexerTypes.IdKey,
		head: string,
	): Promise<boolean> {
		let removed: boolean;
		try {
			removed = await this.removeIfHead(key, head);
		} catch (error) {
			this.recoverClosedRemoval(error);
			return false;
		}
		if (!removed) {
			return false;
		}
		this.deleteResolvedCacheForKey(key);
		return true;
	}

	private async removeIfHead(
		key: indexerTypes.IdKey,
		head: string,
	): Promise<boolean> {
		const delIdIfContextHead = (this.index as ContextHeadDeleteIndex)
			.delIdIfContextHead;
		const removed = delIdIfContextHead?.call(this.index, key, head);
		if (removed !== undefined) {
			return removed;
		}
		const deleted = await this.index.del({
			query: [
				indexerTypes.getMatcher(this.indexBy, key.key),
				new indexerTypes.StringMatch({
					key: ["__context", "head"],
					value: head,
				}),
			],
		});
		return deleted.length > 0;
	}

	/**
	 * The removal counterpart of `putWithContext`'s guard. Once this index is
	 * closed there is nothing left to remove from, so a `NotStartedError` marks
	 * the teardown window rather than a failure.
	 *
	 * This exists because the guard used to be one-legged: the read leg
	 * (`Documents.getLocalIndexedContextForChange`) tolerated a closed index while
	 * the remove leg did not, so a DELETE-carrying change still threw out of a
	 * join in exactly the window the read guard was written for. A guard that
	 * covers one direction of the same operation is worse than none, because it
	 * reads as covered.
	 *
	 * Narrow in the same way as the read leg: only `NotStartedError`, and only
	 * once this index is actually closed. An indexer that breaks while open still
	 * throws.
	 */
	private recoverClosedRemoval(error: unknown): void {
		if (error instanceof indexerTypes.NotStartedError && this.closed) {
			return;
		}
		throw error;
	}

	public async delMany(keys: indexerTypes.IdKey[]): Promise<void> {
		if (keys.length === 0) {
			return;
		}
		for (const key of keys) {
			this.deleteResolvedCacheForKey(key);
		}
		try {
			const delIdsNoReturn = (this.index as ExactDeleteIndex).delIdsNoReturn;
			if (delIdsNoReturn) {
				await delIdsNoReturn.call(this.index, keys);
				return;
			}
			const delIds = (this.index as ExactDeleteIndex).delIds;
			if (delIds) {
				await delIds.call(this.index, keys);
				return;
			}
			await Promise.all(keys.map((key) => this.del(key)));
		} catch (error) {
			this.recoverClosedRemoval(error);
		}
	}

	public clearResolvedCacheForKeys(keys: indexerTypes.IdKey[]): void {
		for (const key of keys) {
			this.deleteResolvedCacheForKey(key);
		}
	}

	public delManyMaybe(keys: indexerTypes.IdKey[]): MaybePromise<void> {
		if (keys.length === 0) {
			return;
		}
		for (const key of keys) {
			this.deleteResolvedCacheForKey(key);
		}
		// The native index answers synchronously and may throw synchronously, so
		// both shapes need the guard - see recoverClosedRemoval.
		const guard = (result: MaybePromise<unknown>): MaybePromise<void> =>
			isPromiseLike(result)
				? result.then(
						() => undefined,
						(error: unknown) => this.recoverClosedRemoval(error),
					)
				: undefined;
		try {
			const delIdsNoReturn = (this.index as ExactDeleteIndex).delIdsNoReturn;
			if (delIdsNoReturn) {
				return guard(delIdsNoReturn.call(this.index, keys));
			}
			const delIds = (this.index as ExactDeleteIndex).delIds;
			if (delIds) {
				return guard(delIds.call(this.index, keys));
			}
			return guard(Promise.all(keys.map((key) => this.del(key))));
		} catch (error) {
			return this.recoverClosedRemoval(error);
		}
	}

	public async getDetailed<
		Options extends QueryOptions<T, I, D, Resolve>,
		Resolve extends boolean | undefined = ExtractResolveFromOptions<Options>,
		RT extends types.Result = Resolve extends true
			? types.ResultValue<WithIndexedContext<T, I>>
			: types.ResultIndexedValue<WithContext<I>>,
	>(
		key: indexerTypes.IdKey | indexerTypes.IdPrimitive,
		options?: QueryOptions<T, I, D, Resolve>,
	): Promise<types.Results<RT>[] | undefined> {
		let coercedOptions = options;
		if (options?.remote && typeof options.remote !== "boolean") {
			coercedOptions = {
				...options,
				remote: {
					...options.remote,
					strategy: options.remote?.strategy ?? "fallback",
				},
			};
		} else if (options?.remote === undefined) {
			coercedOptions = {
				...options,
				remote: {
					strategy: "fallback",
				},
			};
		}

		let results:
			| types.Results<
					| types.ResultValue<WithContext<T>>
					| types.ResultIndexedValue<WithContext<I>>
			  >[]
			| undefined;

		const runAndClose = async (
			req: types.SearchRequest | types.SearchRequestIndexed,
		): Promise<typeof results> => {
			const response = await this.queryCommence(
				req,
				coercedOptions as QueryDetailedOptions<T, I, D, boolean | undefined>,
			);
			this._resumableIterators.close({ idString: req.idString });
			this.cancelIteratorKeepAlive(req.idString);
			return response as typeof results;
		};
		const resolve = coercedOptions?.resolve || coercedOptions?.resolve == null;
		let requestClazz = resolve
			? types.SearchRequest
			: types.SearchRequestIndexed;
		const wantsReplication =
			coercedOptions?.remote &&
			typeof coercedOptions.remote !== "boolean" &&
			coercedOptions.remote.replicate;
		if (resolve && wantsReplication) {
			// SearchRequest cannot carry entries, so a replicated resolved get would
			// fetch the value and then fetch the entry again during sync.
			requestClazz = types.SearchRequestIndexed;
		}
		if (key instanceof Uint8Array) {
			const request = new requestClazz({
				query: [
					new indexerTypes.ByteMatchQuery({ key: this.indexBy, value: key }),
				],
			});
			results = await runAndClose(request);
		} else {
			const indexableKey = indexerTypes.toIdeable(key);

			if (
				typeof indexableKey === "number" ||
				typeof indexableKey === "bigint"
			) {
				const request = new requestClazz({
					query: [
						new indexerTypes.IntegerCompare({
							key: this.indexBy,
							compare: indexerTypes.Compare.Equal,
							value: indexableKey,
						}),
					],
				});
				results = await runAndClose(request);
			} else if (typeof indexableKey === "string") {
				const request = new requestClazz({
					query: [
						new indexerTypes.StringMatch({
							key: this.indexBy,
							value: indexableKey,
						}),
					],
				});
				results = await runAndClose(request);
			} else if (indexableKey instanceof Uint8Array) {
				const request = new requestClazz({
					query: [
						new indexerTypes.ByteMatchQuery({
							key: this.indexBy,
							value: indexableKey,
						}),
					],
				});
				results = await runAndClose(request);
			} else if ((indexableKey as any) instanceof ArrayBuffer) {
				const request = new requestClazz({
					query: [
						new indexerTypes.ByteMatchQuery({
							key: this.indexBy,
							value: new Uint8Array(indexableKey),
						}),
					],
				});
				results = await runAndClose(request);
			} else {
				throw new Error("Unsupported key type");
			}
		}

		// if we are to resolve the document we need to go through all results and replace the results with the resolved values
		const shouldResolve =
			resolve &&
			requestClazz === types.SearchRequestIndexed &&
			!this.canResolveFromIndex &&
			results;

		if (results) {
			for (const set of results) {
				let missingValues = false;
				for (let i = 0; i < set.results.length; i++) {
					let value = set.results[i];
					let resolved: T | undefined;
					if (shouldResolve) {
						resolved = isResultIndexedValue(value)
							? (
									await this.resolveDocument({
										indexed: value.value,
										head: value.context.head,
									})
								)?.value
							: value.value;
					} else {
						resolved = value.value as T;
					}
					if (resolved) {
						let indexed = await this.resolveIndexed<any>(
							set.results[i],
							set.results,
						);
						let valueWithWindexed = coerceWithIndexed(resolved, indexed);
						set.results[i]._value = coerceWithContext(
							valueWithWindexed,
							set.results[i].context,
						);
					} else {
						missingValues = true;
						set.results[i] = undefined as any;
					}
				}

				if (missingValues) {
					set.results = set.results.filter((x) => !!x);
				}
			}
		}

		return results as any as types.Results<RT>[];
	}

	getSize(): Promise<number> | number {
		return this.index.getSize();
	}

	private get canResolveFromIndex() {
		return (
			this.indexedTypeIsDocumentType &&
			(this.transformerIsIdentity || this.isProgramValued)
		);
	}

	private async resolveDocument(value: {
		id?: indexerTypes.IdPrimitive;
		indexed: I;
		head: string;
		headEntry?: Entry<Operation> | null;
	}): Promise<{ value: T } | undefined> {
		const id =
			value.id ??
			indexerTypes.toId(this.indexByResolver(value.indexed)).primitive;

		const cached = this._resolverCache?.get(id);
		if (cached && cached.head === value.head) {
			return cached;
		}
		const program = this._resolverProgramCache?.get(id);
		if (program != null) {
			return { value: program };
		}

		if (this.canResolveFromIndex) {
			// cast value to T, i.e. convert the class but keep all properties except the __context
			const obj = Object.assign(
				Object.create(this.documentType.prototype),
				value.indexed,
			);
			delete obj.__context;
			return { value: obj as T };
		}

		const head =
			value.headEntry === undefined
				? await this._log.log.get(value.head)
				: (value.headEntry ?? undefined);
		if (!head) {
			return undefined; // we could end up here if we recently pruned the document and other peers never persisted the entry
			// TODO update changes in index before removing entries from log entry storage
		}
		const payloadValue = await head.getPayloadValue();
		if (isPutOperation(payloadValue)) {
			return {
				value: this.valueEncoding.decoder(payloadValue.data),
				/* size: payloadValue.data.byteLength */
			};
		}

		throw new Error(
			"Unexpected value type when getting document: " +
				payloadValue?.constructor?.name || typeof payloadValue,
		);
	}

	async processQuery<
		R extends
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest
			| types.CollectNextRequest,
	>(
		query: R,
		from: PublicSignKey,
		isLocal: boolean,
		options?: {
			canRead?: CanRead<I>;
		},
	): Promise<types.Results<types.ResultTypeFromRequest<R, T, I>>> {
		// We do special case for querying the id as we can do it faster than iterating

		let prevQueued = isLocal
			? undefined
			: this._resultQueue.get(query.idString);
		if (prevQueued && !from.equals(prevQueued.from)) {
			throw new Error("Different from in queued results");
		}

		let indexedResult: indexerTypes.IndexedResults<WithContext<I>> | undefined =
			undefined;

		let fromQuery:
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest
			| undefined;
		let keepAliveRequest: types.IterationRequest | undefined;
		if (
			query instanceof types.SearchRequest ||
			query instanceof types.SearchRequestIndexed ||
			query instanceof types.IterationRequest
		) {
			fromQuery = query;
			if (
				!isLocal &&
				query instanceof types.IterationRequest &&
				query.keepAliveTtl != null
			) {
				keepAliveRequest = query;
			}
			indexedResult = await this._resumableIterators.iterateAndFetch(query, {
				keepAlive: keepAliveRequest !== undefined,
			});
		} else if (query instanceof types.CollectNextRequest) {
			const cachedRequest =
				prevQueued?.fromQuery ||
				this._resumableIterators.queues.get(query.idString)?.request;
			fromQuery = cachedRequest;
			if (
				!isLocal &&
				cachedRequest instanceof types.IterationRequest &&
				cachedRequest.keepAliveTtl != null
			) {
				keepAliveRequest = cachedRequest;
			}
			const hasResumable = this._resumableIterators.has(query.idString);
			indexedResult = hasResumable
				? await this._resumableIterators.next(query, {
						keepAlive: keepAliveRequest !== undefined,
					})
				: [];
		} else {
			throw new Error("Unsupported");
		}

		if (!isLocal && keepAliveRequest) {
			this.scheduleIteratorKeepAlive(
				query.idString,
				keepAliveRequest.keepAliveTtl,
			);
		}

		let resultSize = 0;

		let toIterate = prevQueued
			? [...prevQueued.queue, ...indexedResult]
			: indexedResult;

		if (prevQueued) {
			this._resultQueue.delete(query.idString);
			clearTimeout(prevQueued.timeout);
			prevQueued = undefined;
		}

		let kept = (await this._resumableIterators.getPending(query.idString)) ?? 0;

		if (!isLocal) {
			const resolveFlag = resolvesDocuments(
				(fromQuery || query) as AnyIterationRequest,
			);
			prevQueued = {
				from,
				queue: [],
				timeout: setTimeout(() => {
					this._resultQueue.delete(query.idString);
				}, 6e4),
				keptInIndex: kept,
				fromQuery: (fromQuery || query) as
					| types.SearchRequest
					| types.SearchRequestIndexed
					| types.IterationRequest,
				resolveResults: resolveFlag,
			};
			// Don't keep Node alive just to GC old remote iterator state.
			prevQueued.timeout.unref?.();
			if (
				fromQuery instanceof types.IterationRequest &&
				fromQuery.pushUpdates
			) {
				prevQueued.pushMode = fromQuery.pushUpdates;
			}
			this._resultQueue.set(query.idString, prevQueued);
		}

		const candidates: Array<{
			result: indexerTypes.IndexedResult<WithContext<I>>;
			indexed: I;
		}> = [];
		const resolveDocumentsFlag = resolvesDocuments(fromQuery);
		const replicateIndexFlag = replicatesIndex(fromQuery);
		for (const result of toIterate) {
			if (!isLocal) {
				resultSize += result.value.__context.size;
				if (resultSize > MAX_BATCH_SIZE) {
					prevQueued!.queue.push(result);
					continue;
				}
			}
			const indexedUnwrapped = Object.assign(
				Object.create(this.indexedType.prototype),
				result.value,
			);

			if (
				options?.canRead &&
				!(await options.canRead(indexedUnwrapped, from))
			) {
				continue;
			}
			candidates.push({ result, indexed: indexedUnwrapped });
		}

		const resolvedBatch = resolveDocumentsFlag
			? await this.resolveDocumentsWithBatchedHeads(
					candidates.map(({ result }) => ({
						indexed: result.value,
						head: result.value.__context.head,
					})),
				)
			: undefined;
		const heads = resolvedBatch
			? resolvedBatch.heads
			: candidates.length > 0
				? await this._log.log.getMany(
						candidates.map(({ result }) => result.value.__context.head),
					)
				: [];
		const serializableHeads = resolveDocumentsFlag
			? heads
			: await Promise.all(heads.map((head) => this.getSerializableHead(head)));
		const filteredResults: types.Result[] = [];
		for (let i = 0; i < candidates.length; i++) {
			const { result, indexed: indexedUnwrapped } = candidates[i]!;
			if (resolveDocumentsFlag) {
				const value = resolvedBatch!.resolved[i];

				if (!value) {
					continue;
				}

				filteredResults.push(
					new types.ResultValue({
						context: result.value.__context,
						value: value.value,
						source: serialize(value.value),
						indexed: indexedUnwrapped,
					}),
				);
			} else {
				const context = result.value.__context;
				const head = serializableHeads[i];
				if (replicateIndexFlag) {
					if (!head) {
						continue;
					}
					// assume remote peer will start to replicate (TODO is this ideal?)
					this._log.addPeersToGidPeerHistory(context.gid, [from.hashcode()]);
				}

				filteredResults.push(
					new types.ResultIndexedValue({
						context,
						source: serialize(indexedUnwrapped),
						indexed: indexedUnwrapped,
						entries: head ? [head] : [],
					}),
				);
			}
		}

		const results: types.Results<any> = new types.Results<any>({
			results: filteredResults,
			kept: BigInt(kept + (prevQueued?.queue.length || 0)),
		});
		const keepAliveActive = keepAliveRequest !== undefined;
		const pushActive =
			fromQuery instanceof types.IterationRequest &&
			Boolean(fromQuery.pushUpdates);

		if (!isLocal && results.kept === 0n && !keepAliveActive && !pushActive) {
			this.clearResultsQueue(query);
		}

		return results;
	}

	private scheduleIteratorKeepAlive(idString: string, ttl?: bigint) {
		if (ttl == null) {
			return;
		}
		const ttlNumber = Number(ttl);
		if (!Number.isFinite(ttlNumber) || ttlNumber <= 0) {
			return;
		}

		// Cap max timeout to 1 day	(TODO make configurable?)
		const delay = Math.max(1, Math.min(ttlNumber, 86400000));
		this.cancelIteratorKeepAlive(idString);
		const timers =
			this.iteratorKeepAliveTimers ??
			(this.iteratorKeepAliveTimers = new Map<
				string,
				ReturnType<typeof setTimeout>
			>());
		const timer = setTimeout(() => {
			timers.delete(idString);
			const queued = this._resultQueue.get(idString);
			if (queued) {
				clearTimeout(queued.timeout);
				this._resultQueue.delete(idString);
			}
			this._resumableIterators.close({ idString });
		}, delay);
		// This is a best-effort cleanup timer; it should not keep Node alive.
		timer.unref?.();
		timers.set(idString, timer);
	}

	private cancelIteratorKeepAlive(idString: string) {
		const timers = this.iteratorKeepAliveTimers;
		if (!timers) {
			return;
		}
		const timer = timers.get(idString);
		if (timer) {
			clearTimeout(timer);
			timers.delete(idString);
		}
	}

	private clearResultsQueue(
		query:
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest
			| types.CollectNextRequest
			| types.CloseIteratorRequest,
	) {
		const queue = this._resultQueue.get(query.idString);
		if (queue) {
			clearTimeout(queue.timeout);
			this._resultQueue.delete(query.idString);
		}
	}

	get countIteratorsInProgress() {
		return this._resumableIterators?.queues.size ?? 0;
	}

	private clearAllResultQueues() {
		if (!this._resultQueue) {
			return;
		}
		for (const [key, queue] of this._resultQueue) {
			clearTimeout(queue.timeout);
			this._resultQueue.delete(key);
			this.cancelIteratorKeepAlive(key);
			this._resumableIterators?.close({ idString: key });
		}
	}

	private async waitForCoverReady(params: {
		domain?: { args?: ExtractArgs<D> } | { range: CoverRange<number | bigint> };
		eager?: boolean;
		settle: "any";
		timeout: number;
		signal?: AbortSignal;
		onTimeout?: "proceed" | "error";
	}) {
		const {
			domain,
			eager,
			settle,
			timeout,
			signal,
			onTimeout = "proceed",
		} = params;

		if (settle !== "any") {
			return;
		}

		const properties =
			domain && "range" in domain
				? { range: domain.range }
				: { args: domain?.args };
		const selfHash = this.node.identity.publicKey.hashcode();

		const ready = async () => {
			const cover = await this._log.getCover(properties, { eager, signal });
			return cover.some((hash) => hash !== selfHash);
		};

		const deferred = pDefer<void>();
		let settled = false;
		let cleaned = false;
		let timer: ReturnType<typeof setTimeout> | undefined;
		let checking = false;
		let checkRequested = false;

		const cleanup = () => {
			if (cleaned) {
				return;
			}
			cleaned = true;
			this._log.events.removeEventListener("replicator:join", onEvent);
			this._log.events.removeEventListener("replication:change", onEvent);
			this._log.events.removeEventListener("replicator:mature", onEvent);
			signal?.removeEventListener("abort", onAbort);
			if (timer != null) {
				clearTimeout(timer);
				timer = undefined;
			}
		};

		const resolve = () => {
			if (settled) {
				return;
			}
			settled = true;
			cleanup();
			deferred.resolve();
		};

		const reject = (error: Error) => {
			if (settled) {
				return;
			}
			settled = true;
			cleanup();
			deferred.reject(error);
		};

		const onAbort = () => reject(new AbortError());

		const onEvent = async () => {
			if (settled) return;
			checkRequested = true;
			if (checking) {
				return;
			}
			checking = true;
			try {
				while (checkRequested && !settled) {
					checkRequested = false;
					const isReady = await ready();
					if (settled) return;
					if (isReady) {
						resolve();
					}
				}
			} catch (error) {
				reject(error instanceof Error ? error : new Error(String(error)));
			} finally {
				checking = false;
			}
		};

		if (signal) {
			signal.addEventListener("abort", onAbort);
		}

		if (timeout > 0) {
			timer = setTimeout(() => {
				if (onTimeout === "error") {
					reject(
						new TimeoutError("Timeout waiting for participating replicator"),
					);
				} else {
					resolve();
				}
			}, timeout);
		}

		this._log.events.addEventListener("replicator:join", onEvent);
		this._log.events.addEventListener("replication:change", onEvent);
		this._log.events.addEventListener("replicator:mature", onEvent);

		// Listen before checking, and bound the initial read by the same deadline.
		if (signal?.aborted) onAbort();
		else void onEvent();

		try {
			await deferred.promise;
		} finally {
			cleanup();
		}
	}

	// Utility: attach a join listener that waits until a peer is a replicator,
	// then invokes the provided callback. Returns a detach function.
	private createReplicatorJoinListener(params: {
		signal?: AbortSignal;
		eager?: boolean;
		onPeer: (pk: PublicSignKey) => Promise<void> | void;
	}): () => void {
		const active = new Set<string>();
		const handlePeer = async (pk: PublicSignKey) => {
			const hash = pk.hashcode();
			if (hash === this.node.identity.publicKey.hashcode()) return;
			if (params.signal?.aborted) return;
			if (active.has(hash)) return;
			active.add(hash);
			try {
				const isReplicator = await this._log
					.waitForReplicator(pk, {
						signal: params.signal,
						eager: params.eager,
					})
					.then(() => true)
					.catch(() => false);
				if (!isReplicator || params.signal?.aborted) return;
				indexIteratorLogger.trace("peer joined as replicator", { peer: hash });
				await params.onPeer(pk);
			} catch (error) {
				// Join events start this detached from any caller; callers report
				// their own failures, so never let one escape as unhandled.
				warn("Failed to handle a joining replicator", error);
			} finally {
				active.delete(hash);
			}
		};

		const onQueryJoin = (e: { detail: PublicSignKey }) => {
			void handlePeer(e.detail);
		};
		const onReplicatorEvent = (e: { detail: { publicKey: PublicSignKey } }) => {
			void handlePeer(e.detail.publicKey);
		};

		this._query.events.addEventListener("join", onQueryJoin);
		this._log?.events?.addEventListener("replicator:join", onReplicatorEvent);
		this._log?.events?.addEventListener("replicator:mature", onReplicatorEvent);
		this._log?.events?.addEventListener(
			"replication:change",
			onReplicatorEvent,
		);

		return () => {
			this._query.events.removeEventListener("join", onQueryJoin);
			this._log?.events?.removeEventListener(
				"replicator:join",
				onReplicatorEvent,
			);
			this._log?.events?.removeEventListener(
				"replicator:mature",
				onReplicatorEvent,
			);
			this._log?.events?.removeEventListener(
				"replication:change",
				onReplicatorEvent,
			);
		};
	}

	processCloseIteratorRequest(
		query: types.CloseIteratorRequest,
		publicKey: PublicSignKey,
	): void {
		indexIteratorLogger.trace("close request", {
			id: query.idString,
			from: publicKey.hashcode(),
		});
		const queueData = this._resultQueue.get(query.idString);
		if (queueData && !queueData.from.equals(publicKey)) {
			indexIteratorLogger.trace(
				"Ignoring close iterator request from different peer",
			);
			return;
		}
		this.cancelIteratorKeepAlive(query.idString);
		this.clearResultsQueue(query);
		return this._resumableIterators.close(query);
	}

	/**
	 * Query and retrieve results with most details
	 * @param queryRequest
	 * @param options
	 * @returns
	 */
	private queryCommence<
		R extends
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest,
		RT extends types.Result = types.ResultTypeFromRequest<R, T, I>,
	>(
		queryRequest: R,
		options?: QueryDetailedOptions<T, I, D, boolean | undefined>,
		fetchFirstForRemote?: Set<string>,
	): Promise<types.Results<RT>[]> {
		const trace = createDiagnosticTrace(
			this._queryProfile,
			"document",
			"query",
		);
		if (!trace) {
			return this.queryCommenceWithProfile<R, RT>(
				queryRequest,
				options,
				fetchFirstForRemote,
			);
		}
		const profile: QueryProfile = { trace, missingGroups: 0 };
		let outcome = "rejected";
		trace.emit({
			name: "documents.query.start",
			details: { immutable: this.immutable },
		});
		return (async () => {
			try {
				const results = await this.queryCommenceWithProfile<R, RT>(
					queryRequest,
					options,
					fetchFirstForRemote,
					profile,
				);
				outcome = "fulfilled";
				return results;
			} finally {
				trace.finish({
					name: "documents.query.settle",
					details: { outcome, missingGroups: profile.missingGroups },
				});
			}
		})();
	}

	private async queryCommenceWithProfile<
		R extends
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest,
		RT extends types.Result = types.ResultTypeFromRequest<R, T, I>,
	>(
		queryRequest: R,
		options?: QueryDetailedOptions<T, I, D, boolean | undefined>,
		fetchFirstForRemote?: Set<string>,
		profile?: QueryProfile,
	): Promise<types.Results<RT>[]> {
		const trace = profile?.trace;
		const local = typeof options?.local === "boolean" ? options?.local : true;
		let remote:
			| RemoteQueryOptions<
					types.AbstractSearchRequest,
					types.AbstractSearchResult,
					D
			  >
			| undefined = undefined;
		if (typeof options?.remote === "boolean") {
			remote = options.remote ? {} : undefined;
		} else {
			remote = options?.remote || {};
		}
		if (remote && remote.priority == null) {
			// give queries higher priority than other "normal" data activities
			// without this, we might have a scenario that a peer joina  network with large amount of data to be synced, but can not query anything before that is done
			// this will lead to bad UX as you usually want to list/expore whats going on before doing any replication work
			remote.priority = getRemoteQueryPriority(options?.remote);
		}
		if (remote && remote.timeout == null && options?.remote) {
			const waitPolicy =
				typeof options.remote === "object" ? options.remote.wait : undefined;
			const waitTimeout =
				typeof waitPolicy === "object" ? waitPolicy.timeout : undefined;
			if (waitTimeout != null) {
				remote.timeout = waitTimeout;
			}
		}

		if (!local && !remote) {
			throw new Error(
				"Expecting either 'options.remote' or 'options.local' to be true",
			);
		}
		const allResults: types.Results<types.ResultTypeFromRequest<R, T, I>>[] =
			[];

		if (local) {
			const startedAt = trace?.now();
			trace?.emit({
				name: "documents.query.local",
				details: { edge: "start" },
			});
			const results = await this.processQuery(
				queryRequest,
				this.node.identity.publicKey,
				true,
			);
			trace?.emit({
				name: "documents.query.local",
				durationMs: trace.now() - startedAt!,
				entries: results.results.length,
				details: { edge: "end" },
			});
			if (results.results.length > 0 || results.kept > 0n) {
				options?.onResponse &&
					(await options.onResponse(results, this.node.identity.publicKey));
			}
			// A pending local cursor must not suppress remote fallback.
			if (results.results.length > 0) {
				allResults.push(results);
			}
		}

		let resolved: types.Results<types.ResultTypeFromRequest<R, T, I>>[] = [];
		if (remote && (remote.strategy !== "fallback" || allResults.length === 0)) {
			if (queryRequest instanceof types.CloseIteratorRequest) {
				// don't wait for responses
				throw new Error("Unexpected");
			}

			const coverProps = remote.domain ?? { args: undefined };
			const isDefaultDomainArgs =
				!("range" in coverProps) &&
				(!("args" in coverProps) || (coverProps as any).args == null);
			const remoteWasExplicit = options?.remote != null;

			const coverStartedAt = trace?.now();
			trace?.emit({
				name: "documents.query.cover",
				details: { edge: "start" },
			});
			let replicatorGroups = options?.remote?.from
				? options?.remote?.from
				: await this._log.getCover(coverProps, {
						roleAge: remote.minAge,
						eager: remote.reach?.eager,
						reachableOnly: !!remote.wait, // when we want to merge joining we can ignore pending to be online peers and instead consider them once they become online
						signal: options?.signal,
					});
			trace?.emit({
				name: "documents.query.cover",
				durationMs: trace.now() - coverStartedAt!,
				targets: replicatorGroups.length,
				details: {
					edge: "end",
					explicit: !!options?.remote?.from,
					reachableOnly: !!remote.wait,
				},
			});

			// Cold start: cover can be temporarily self-only or empty while
			// replication metadata converges. For explicit bounded remote searches,
			// query bounded connected peers instead of waiting for replicator
			// metadata to catch up.
			if (!options?.remote?.from && isDefaultDomainArgs && remoteWasExplicit) {
				const selfHash = this.node.identity.publicKey.hashcode();
				const remoteCount = replicatorGroups.filter(
					(h) => h !== selfHash,
				).length;
				if (remoteCount === 0) {
					const waitEnabled = Boolean(remote.wait);
					const coverIsSelfOnly =
						replicatorGroups.length === 1 && replicatorGroups[0] === selfHash;
					const coverIsColdEmpty =
						replicatorGroups.length === 0 && remote.timeout != null;

					// If the cover is explicitly empty (no shards), don't override it
					// unless the caller requested waiting for joins (e.g. get(waitFor))
					// or bounded the remote query with a timeout.
					if (waitEnabled || coverIsSelfOnly || coverIsColdEmpty) {
						const extra: string[] = [];
						const addExtra = (hash: string | undefined) => {
							if (!hash || hash === selfHash || extra.includes(hash)) {
								return;
							}
							extra.push(hash);
						};

						const peerMap: Map<string, unknown> | undefined = (
							this.node.services.pubsub as any
						)?.peers;

						// Only consider replicators that are currently reachable.
						// The replicator index can contain stale (offline) peers, e.g.
						// persisted replicators after a restart; querying those would
						// block the first batch for the full wait timeout instead of
						// letting joining peers be merged as they arrive.
						if (peerMap?.has) {
							try {
								for (const hash of await this._log.getReplicators()) {
									if (peerMap.has(hash)) {
										addExtra(hash);
									}
									if (extra.length >= 8) break;
								}
							} catch {
								// Fall through to connected peers when the local replicator
								// index is not ready yet.
							}
						}

						if (peerMap?.keys) {
							for (const hash of peerMap.keys()) {
								addExtra(hash);
								if (extra.length >= 8) break;
							}
						}

						if (extra.length > 0) {
							replicatorGroups = [...new Set([...replicatorGroups, ...extra])];
						}
					}
				}
			}

			if (replicatorGroups) {
				const responseHandler = async (
					results: {
						response: types.AbstractSearchResult;
						from?: PublicSignKey;
					}[],
				) => {
					const startedAt = trace?.now();
					trace?.emit({
						name: "documents.query.introduce",
						details: { edge: "start" },
					});
					const resultInitialized = await introduceEntries(
						queryRequest,
						results,
						this.documentType,
						this.indexedType,
						this._sync,
						options,
					);
					trace?.emit({
						name: "documents.query.introduce",
						durationMs: trace.now() - startedAt!,
						count: resultInitialized.length,
						details: { edge: "end" },
					});
					for (const r of resultInitialized) {
						resolved.push(r.response);
					}
				};

				let extraPromises: Promise<void>[] | undefined = undefined;

				const seenRemoteHashes = new Set<string>();
				const selectedRemoteHashes: string[] = [];
				const groupHashes: string[][] = replicatorGroups
					.filter((hash) => {
						if (hash === this.node.identity.publicKey.hashcode()) {
							return false;
						}

						if (seenRemoteHashes.has(hash)) {
							return false;
						}
						seenRemoteHashes.add(hash);

						if (fetchFirstForRemote?.has(hash)) {
							// we already fetched this one for remote, no need to do it again
							return false;
						}
						fetchFirstForRemote?.add(hash);
						selectedRemoteHashes.push(hash);

						const resultAlready = this._prefetch?.accumulator.consume(
							queryRequest,
							hash,
						);
						if (resultAlready) {
							(extraPromises || (extraPromises = [])).push(
								(async () => {
									let from = await this.node.services.pubsub.getPublicKey(hash);
									if (from) {
										return responseHandler([
											{
												response: resultAlready.response.results,
												from,
											},
										]);
									}
								})(),
							);
							return false;
						}
						return true;
					})
					.map((x) => [x]);

				options?.onRemoteTargets?.(selectedRemoteHashes);
				if (trace) {
					trace.emit({
						name: "documents.query.targets",
						targets: selectedRemoteHashes.length,
						details: {
							requestTargets: groupHashes.length,
							sampledTargets: Math.min(
								QUERY_PROFILE_TARGET_LIMIT,
								selectedRemoteHashes.length,
							),
						},
					});
					for (
						let i = 0;
						i <
						Math.min(QUERY_PROFILE_TARGET_LIMIT, selectedRemoteHashes.length);
						i++
					) {
						const hash = selectedRemoteHashes[i];
						// Presence is only local direct-peer evidence, not reachability,
						// subscriber readiness, authority or receipt eligibility.
						const peers = (
							this.node.services.pubsub as { peers?: Map<string, unknown> }
						).peers;
						trace.emit({
							name: "documents.query.target",
							peer: hash,
							details: {
								index: i,
								directPeerPresent:
									peers instanceof Map ? peers.has(hash) : undefined,
							},
						});
					}
				}
				extraPromises && (await Promise.all(extraPromises));
				let tearDown: (() => void) | undefined = undefined;
				const search = this;
				const requestOptions = trace
					? {
							...remote,
							profile: (event: Parameters<DiagnosticSink>[0]) =>
								trace.emit({
									...event,
									details: { ...event.details, requestTraceId: event.traceId },
								}),
						}
					: remote;

				try {
					groupHashes.length > 0 &&
						(await queryAll(
							this._query,
							groupHashes,
							queryRequest,
							responseHandler,
							search._prefetch?.accumulator
								? {
										...requestOptions,
										responseInterceptor(fn) {
											const listener = (evt: {
												detail: {
													consumable: RPCResponse<
														types.PredictedSearchRequest<any>
													>;
												};
											}) => {
												const consumable =
													search._prefetch?.accumulator.consume(
														queryRequest,
														evt.detail.consumable.from!.hashcode(),
													);

												if (consumable) {
													fn({
														message: consumable.message,
														response: consumable.response.results,
														from: consumable.from,
													});
												}
											};

											for (const groups of groupHashes) {
												for (const hash of groups) {
													const consumable =
														search._prefetch?.accumulator.consume(
															queryRequest,
															hash,
														);
													if (consumable) {
														fn({
															message: consumable.message,
															response: consumable.response.results,
															from: consumable.from,
														});
													}
												}
											}
											search.prefetch?.accumulator.addEventListener(
												"add",
												listener,
											);
											tearDown = () => {
												search.prefetch?.accumulator.removeEventListener(
													"add",
													listener,
												);
											};
										},
									}
								: requestOptions,
						));
				} catch (error) {
					if (error instanceof MissingResponsesError) {
						if (profile) {
							profile.missingGroups = error.missingGroups.length;
							trace!.emit({
								name: "documents.query.missing",
								count: error.missingGroups.length,
								details: { tolerated: !remote.throwOnMissing },
							});
						}
						warn("Did not reciveve responses from all shard");
						if (options?.onMissingResponses) {
							await options.onMissingResponses(error);
						}
						if (remote?.throwOnMissing) {
							throw error;
						}
					} else {
						throw error;
					}
				} finally {
					tearDown && (tearDown as any)();
				}
			} else {
				// TODO send without direction out to the world? or just assume we can insert?
				/* 	promises.push(
						this._query
							.request(queryRequest, remote)
							.then((results) => introduceEntries(results, this.type, this._sync, options).then(x => x.map(y => y.response)))
					); */
				/* throw new Error(
					"Missing remote replicator info for performing distributed document query"
				); */
			}
		}
		for (const r of resolved) {
			if (r) {
				if (r instanceof Array) {
					allResults.push(...r);
				} else {
					allResults.push(r);
				}
			}
		}
		return allResults as any; // TODO types
	}

	public search(
		queryRequest: QueryLike,
		options?: SearchOptions<T, I, D, true>,
	): Promise<ValueTypeFromRequest<true, T, I>[]>;
	public search(
		queryRequest: QueryLike,
		options?: SearchOptions<T, I, D, false>,
	): Promise<ValueTypeFromRequest<false, T, I>[]>;

	/**
	 * Query and retrieve results
	 * @param queryRequest
	 * @param options
	 * @returns
	 */
	public async search<
		R extends
			| types.SearchRequest
			| types.SearchRequestIndexed
			| types.IterationRequest
			| QueryLike,
		O extends SearchOptions<T, I, D, Resolve>,
		Resolve extends boolean = ExtractResolveFromOptions<O>,
	>(
		queryRequest: R,
		options?: O,
	): Promise<ValueTypeFromRequest<Resolve, T, I>[]> {
		// Set fetch to search size, or max value (default to max u32 (4294967295))
		const coercedRequest = coerceQuery(queryRequest, options);
		coercedRequest.fetch = coercedRequest.fetch ?? 0xffffffff;

		const searchOptions =
			typeof options?.remote === "object" &&
			options.remote.retryMissingResponses === undefined
				? ({
						...options,
						remote: {
							...options.remote,
							retryMissingResponses: false,
						},
					} as O)
				: options;

		// Use an iterator so large results respect message size limits.
		const iterator = this.iterate<Resolve>(coercedRequest, searchOptions);

		const allResults: ValueTypeFromRequest<Resolve, T, I>[] = [];

		try {
			while (
				iterator.done() !== true &&
				coercedRequest.fetch > allResults.length
			) {
				// We might need to pull .next multiple time due to data message size limitations

				for (const result of await iterator.next(
					coercedRequest.fetch - allResults.length,
				)) {
					allResults.push(result as ValueTypeFromRequest<Resolve, T, I>);
				}
			}

			// Deduplicate and return values directly
			return dedup(allResults, this.indexByResolver);
		} finally {
			await iterator.close();
		}
	}

	private resolveIndexed<R>(
		result: types.ResultValue<T> | types.ResultIndexedValue<I>,
		results: types.ResultTypeFromRequest<R, T, I>[],
	) {
		if (isResultIndexedValue(result)) {
			return coerceWithContext(result.value as I, result.context);
		}

		let resolveIndexedDefault = async (result: types.ResultValue<T>) =>
			coerceWithContext(
				(result.indexed as I) ||
					(await this.transformer(result.value, result.context)),
				result.context,
			);

		let resolveIndexed = this.includeIndexed
			? (
					result: types.ResultValue<T>,
					results: types.ResultTypeFromRequest<R, T, I>[],
				) => {
					// look through the search results and see if we can find the indexed representation
					for (const otherResult of results) {
						if (isResultIndexedValue(otherResult)) {
							if (otherResult.context.head === result.context.head) {
								otherResult.init(this.indexedType);
								return coerceWithContext(
									otherResult.value,
									otherResult.context,
								);
							}
						}
					}
					return resolveIndexedDefault(result);
				}
			: (result: types.ResultValue<T>) => resolveIndexedDefault(result);

		return resolveIndexed(result, results);
	}

	public iterate(
		query?: QueryLike,
		options?: QueryOptions<T, I, D, undefined>,
	): ResultsIterator<ValueTypeFromRequest<true, T, I>>;
	public iterate<Resolve extends boolean>(
		query?: QueryLike,
		options?: QueryOptions<T, I, D, Resolve>,
	): ResultsIterator<ValueTypeFromRequest<Resolve, T, I>>;

	/**
	 * Query and retrieve documents in a iterator
	 * @param queryRequest
	 * @param optionsArg
	 * @returns
	 */
	public iterate<
		R extends types.SearchRequest | types.SearchRequestIndexed | QueryLike,
		O extends SearchOptions<T, I, D, Resolve>,
		Resolve extends boolean | undefined = ExtractResolveFromOptions<O>,
	>(
		queryRequest?: R,
		optionsArg?: QueryOptions<T, I, D, Resolve>,
	): ResultsIterator<ValueTypeFromRequest<Resolve, T, I>> {
		let options = optionsArg;
		if (
			queryRequest instanceof types.SearchRequest &&
			options?.resolve === false
		) {
			throw new Error("Cannot use resolve=false with SearchRequest"); // TODO make this work
		}

		let queryRequestCoerced = coerceQuery(queryRequest ?? {}, options);

		const self = this;
		function normalizeUpdatesOption(u?: UpdateOptions<T, I, Resolve>): {
			mergePolicy?: {
				merge?:
					| {
							filter?: (
								evt: DocumentsChange<T, I>,
							) => MaybePromise<DocumentsChange<T, I> | void>;
					  }
					| undefined;
			};
			push?: types.PushUpdatesMode;
			callbacks?: UpdateCallbacks<T, I, Resolve>;
		} {
			const identityFilter = (evt: DocumentsChange<T, I>) => evt;
			const buildMergePolicy = (
				merge: UpdateMergeStrategy<T, I, Resolve> | undefined,
				defaultEnabled: boolean,
			) => {
				const effective =
					merge === undefined ? (defaultEnabled ? true : undefined) : merge;
				if (effective === undefined || effective === false) {
					return undefined;
				}
				if (effective === true) {
					return {
						merge: {
							filter: identityFilter,
						},
					};
				}
				return {
					merge: {
						filter: effective.filter ?? identityFilter,
					},
				};
			};

			if (u == null || u === false) {
				return {};
			}

			if (u === true) {
				return {
					mergePolicy: buildMergePolicy(true, true),
					push: undefined,
				};
			}

			if (typeof u === "string") {
				if (u === "remote") {
					self.ensurePrefetchAccumulator();
					return { push: types.PushUpdatesMode.STREAM };
				}
				if (u === "local") {
					return {
						mergePolicy: buildMergePolicy(true, true),
						push: undefined,
					};
				}
				if (u === "all") {
					self.ensurePrefetchAccumulator();
					return {
						mergePolicy: buildMergePolicy(true, true),
						push: types.PushUpdatesMode.STREAM,
					};
				}
			}

			if (typeof u === "object") {
				const hasMergeProp = Object.prototype.hasOwnProperty.call(u, "merge");
				const mergeValue = hasMergeProp ? u.merge : undefined;
				if (u.push) {
					self.ensurePrefetchAccumulator();
				}
				const callbacks =
					u.notify || u.onBatch
						? {
								notify: u.notify,
								onBatch: u.onBatch,
							}
						: undefined;
				return {
					mergePolicy: buildMergePolicy(
						mergeValue,
						!hasMergeProp || mergeValue === undefined,
					),
					push:
						typeof u.push === "number"
							? u.push
							: u.push
								? types.PushUpdatesMode.STREAM
								: undefined,
					callbacks,
				};
			}

			return {};
		}

		const {
			mergePolicy,
			push: pushUpdates,
			callbacks: updateCallbacksRaw,
		} = normalizeUpdatesOption(options?.updates);
		const hasLiveUpdates = mergePolicy !== undefined;
		const originalRemote = options?.remote;
		let remoteOptions =
			typeof originalRemote === "boolean"
				? originalRemote
				: originalRemote
					? { ...originalRemote }
					: undefined;
		if (pushUpdates && remoteOptions !== false) {
			if (typeof remoteOptions === "object") {
				if (remoteOptions.replicate !== true) {
					remoteOptions.replicate = true;
				}
			} else if (remoteOptions === undefined || remoteOptions === true) {
				remoteOptions = { replicate: true };
			}
		}
		if (remoteOptions !== originalRemote) {
			options = Object.assign({}, options, { remote: remoteOptions });
		}
		const outOfOrderMode: OutOfOrderMode = options?.outOfOrder?.mode ?? "drop";

		let resolve = options?.resolve !== false;
		const wantsReplication =
			options?.remote &&
			typeof options.remote !== "boolean" &&
			options.remote.replicate;

		if (
			!(queryRequestCoerced instanceof types.IterationRequest) &&
			pushUpdates
		) {
			// Push streaming only works on IterationRequest; upgrade other callers.
			queryRequestCoerced = new types.IterationRequest({
				query: queryRequestCoerced.query,
				sort: queryRequestCoerced.sort,
				fetch: queryRequestCoerced.fetch,
				resolve,
				pushUpdates,
				mergeUpdates: mergePolicy?.merge ? true : undefined,
			});
			resolve =
				(queryRequestCoerced as types.IterationRequest).resolve !== false;
		} else if (
			!(queryRequestCoerced instanceof types.IterationRequest) &&
			wantsReplication &&
			options?.resolve !== false
		) {
			// Legacy requests can't carry replicate=true; swap to indexed search so replication intent is preserved.
			if (queryRequest instanceof types.SearchRequestIndexed === false) {
				queryRequestCoerced = new types.SearchRequestIndexed({
					query: queryRequestCoerced.query,
					fetch: queryRequestCoerced.fetch,
					sort: queryRequestCoerced.sort,
				});
				resolve = true;
			}
		}

		let replicate =
			options?.remote &&
			typeof options.remote !== "boolean" &&
			(options.remote.replicate || pushUpdates);
		if (
			replicate &&
			queryRequestCoerced instanceof types.SearchRequestIndexed
		) {
			queryRequestCoerced.replicate = true;
		}
		const retryMissingResponseGroups =
			typeof options?.remote === "object"
				? (options.remote.retryMissingResponses ?? true)
				: true;

		indexIteratorLogger.trace("Iterate with options", {
			query: queryRequestCoerced,
			options,
		});

		let fetchPromise: Promise<any> | undefined = undefined;
		let fetchesInFlight = 0;
		const trackFetch = <T>(promise: Promise<T>): Promise<T> => {
			fetchesInFlight++;
			return promise.finally(() => {
				fetchesInFlight--;
			});
		};
		const setFetchPromise = <T>(promise: Promise<T>): Promise<T> => {
			const tracked = trackFetch(promise);
			fetchPromise = tracked;
			return tracked;
		};
		const peerBufferMap: Map<
			string,
			{
				kept: number;
				buffer: BufferedResult<types.ResultTypeFromRequest<R, T, I> | I, I>[];
			}
		> = new Map();
		const remoteIteratorPeersToClose = new Set<string>();
		const staleRemoteIteratorIdsToClose = new Map<string, Uint8Array[]>();
		const retiredRemoteIteratorPeers = new Set<string>();
		const pendingMissingResponseRetryPeers = new Set<string>();
		const missingResponseRetryAttempts = new Map<string, number>();
		const maxMissingResponseRetryAttempts = 2;
		const retireRemoteIteratorPeer = (peer: string) => {
			remoteIteratorPeersToClose.add(peer);
			retiredRemoteIteratorPeers.add(peer);
			const peerBuffer = peerBufferMap.get(peer);
			if (!peerBuffer || peerBuffer.buffer.length === 0) {
				peerBufferMap.delete(peer);
			} else {
				// Keep already-received values available to the caller, but do not
				// issue another CollectNextRequest until a fresh iteration succeeds.
				peerBuffer.kept = 0;
			}
		};
		const recordMissingResponseGroups = (missingGroups: string[][]) => {
			const selfHash = this.node.identity.publicKey.hashcode();
			for (const group of missingGroups) {
				for (const hash of group) {
					if (hash && hash !== selfHash) {
						retireRemoteIteratorPeer(hash);
					}
				}

				if (!retryMissingResponseGroups) {
					continue;
				}

				const target = group.find((hash) => {
					if (!hash || hash === selfHash) return false;
					const attempts = missingResponseRetryAttempts.get(hash) ?? 0;
					return attempts < maxMissingResponseRetryAttempts;
				});
				if (!target) continue;
				pendingMissingResponseRetryPeers.add(target);
				missingResponseRetryAttempts.set(
					target,
					(missingResponseRetryAttempts.get(target) ?? 0) + 1,
				);
			}
		};
		const visited = new Set<indexerTypes.IdPrimitive>();
		let indexedPlaceholders:
			| Map<
					indexerTypes.IdPrimitive,
					BufferedResult<types.ResultTypeFromRequest<R, T, I> | I, I>
			  >
			| undefined;
		const ensureIndexedPlaceholders = () => {
			if (!indexedPlaceholders) {
				indexedPlaceholders = new Map<
					string | number | bigint,
					BufferedResult<types.ResultTypeFromRequest<R, T, I> | I, I>
				>();
			}
			return indexedPlaceholders;
		};

		// The `visited` set prevents re-emitting the same document across pages
		// and sources, but different sources can return different versions of the
		// same document (e.g. a stale local head merged before a newer remote
		// head arrives). Plain id-based dedupe would let the first-seen, stale
		// version permanently shadow the newer one. If the id is still buffered
		// (not yet handed to the consumer) and the incoming result is strictly
		// preferred by the store's conflict rule, evict the stale buffered entry
		// so the caller can buffer the preferred result in its place. Returns
		// true when the caller should proceed to buffer the incoming result.
		// Results that were already emitted to the consumer cannot be retracted
		// here; those are only corrected via live updates/replication.
		// The preference direction mirrors the index merge rule in program.ts:
		// newest wins for mutable stores, oldest wins for immutable stores.
		const isPreferredContext = (
			incoming: types.Context,
			existing: types.Context,
		): boolean =>
			incoming.head !== existing.head &&
			(this.immutable
				? incoming.modified < existing.modified
				: incoming.modified > existing.modified);

		const evictStaleBuffered = (
			indexKey: indexerTypes.IdPrimitive,
			incomingContext: types.Context,
		): boolean => {
			for (const peerBuffer of peerBufferMap.values()) {
				for (let i = 0; i < peerBuffer.buffer.length; i++) {
					const existing = peerBuffer.buffer[i];
					const existingKey = indexerTypes.toId(
						this.indexByResolver(existing.indexed),
					).primitive;
					if (existingKey !== indexKey) {
						continue;
					}
					if (!isPreferredContext(incomingContext, existing.context)) {
						// same or non-preferred version: keep normal dedupe behavior
						return false;
					}
					peerBuffer.buffer.splice(i, 1);
					indexedPlaceholders?.delete(indexKey);
					return true;
				}
			}
			return false; // not buffered (already emitted): skip incoming
		};

		let done = false;
		let drain = false; // if true, close on empty once (overrides manual)
		let first = false;

		// TODO handle join/leave while iterating
		let controller: AbortController | undefined = undefined;
		const ensureController = () => {
			if (!controller) {
				return (controller = new AbortController());
			}
			return controller;
		};
		let totalFetchedCounter = 0;
		let lastDeliveredIndexed: WithContext<I> | undefined;

		const peerBuffers = (): {
			indexed: WithContext<I>;
			value: types.ResultTypeFromRequest<R, T, I> | I;
			from: PublicSignKey;
			context: types.Context;
		}[] => {
			return [...peerBufferMap.values()].map((x) => x.buffer).flat();
		};

		const toIndexedForOrdering = (
			value:
				| ValueTypeFromRequest<Resolve, T, I>
				| WithContext<I>
				| WithIndexedContext<T, I>,
		): WithContext<I> | undefined => {
			const candidate = value as any;
			if (candidate && typeof candidate === "object") {
				if ("__indexed" in candidate && candidate.__indexed) {
					return coerceWithContext(candidate.__indexed, candidate.__context);
				}
				if ("__context" in candidate) {
					return candidate as WithContext<I>;
				}
			}
			return undefined;
		};

		const updateLastDelivered = (
			batch: ValueTypeFromRequest<Resolve, T, I>[],
		) => {
			if (!batch.length) {
				return;
			}
			const indexed = toIndexedForOrdering(batch[batch.length - 1]);
			if (indexed) {
				lastDeliveredIndexed = indexed;
			}
		};

		const compareIndexed = (a: WithContext<I>, b: WithContext<I>): number => {
			return indexerTypes.extractSortCompare(a, b, queryRequestCoerced.sort);
		};

		const isLateResult = (indexed: WithContext<I>) => {
			if (!lastDeliveredIndexed) {
				return false;
			}
			return compareIndexed(indexed, lastDeliveredIndexed) < 0;
		};

		let maybeSetDone = () => {
			cleanup();
			done = true;
		};
		let unsetDone = () => {
			done = false;
		};
		let cleanup = () => {
			this.clearResultsQueue(queryRequestCoerced);
		};

		let warmupPromise: Promise<any> | undefined = undefined;

		let discoveredTargetHashes: string[] | undefined;

		if (typeof options?.remote === "object") {
			let waitForTime: number | undefined = undefined;
			const waitPolicy =
				typeof options.remote.wait === "object"
					? options.remote.wait
					: undefined;
			const waitBehavior: WaitBehavior = waitPolicy?.behavior ?? "keep-open";
			if (options.remote.wait) {
				waitForTime =
					typeof options.remote.wait === "boolean"
						? DEFAULT_TIMEOUT
						: (options.remote.wait.timeout ?? DEFAULT_TIMEOUT);
				if (waitBehavior === "keep-open") {
					let t0 = +new Date();
					let setDoneIfTimeout = false;
					maybeSetDone = () => {
						if (t0 + waitForTime! < +new Date()) {
							cleanup();
							done = true;
						} else {
							setDoneIfTimeout = true;
						}
					};
					unsetDone = () => {
						setDoneIfTimeout = false;
						done = false;
					};
					let timeout = setTimeout(() => {
						if (setDoneIfTimeout) {
							cleanup();
							done = true;
						}
					}, waitForTime);

					cleanup = () => {
						this.clearResultsQueue(queryRequestCoerced);
						clearTimeout(timeout);
					};
				}
			}

			if (options.remote.reach?.discover) {
				const discoverTimeout =
					waitForTime ??
					(options.remote.wait ? DEFAULT_TIMEOUT : DISCOVER_TIMEOUT_FALLBACK);
				const discoverPromise = this.waitFor(options.remote.reach.discover, {
					signal: ensureController().signal,
					seek: "present",
					timeout: discoverTimeout,
				})
					.then((hashes) => {
						discoveredTargetHashes = hashes;
					})
					.catch((error) => {
						if (error instanceof TimeoutError || error instanceof AbortError) {
							discoveredTargetHashes = [];
							return;
						}
						throw error;
					});
				const prior = warmupPromise ?? Promise.resolve();
				warmupPromise = prior.then(() => discoverPromise);
				options.remote.reach.eager = true; // include the results from the discovered peer even if it is not mature
			}

			if (
				waitPolicy?.behavior === "block" &&
				(waitPolicy.until ?? "any") === "any"
			) {
				const blockPromise = this.waitForCoverReady({
					domain: options.remote.domain,
					eager: options.remote.reach?.eager,
					settle: "any",
					timeout: waitPolicy.timeout ?? DEFAULT_TIMEOUT,
					signal: ensureController().signal,
					onTimeout: waitPolicy.onTimeout,
				});
				warmupPromise = warmupPromise
					? Promise.all([warmupPromise, blockPromise]).then(() => undefined)
					: blockPromise;
			}
		}

		// Warmup starts eagerly; keep its rejection observed even before next().
		// Retain the original promise so fetchFirst still propagates the error.
		void warmupPromise?.catch(() => {});

		// Under remote.throwOnMissing, failures of the peers the caller asked for
		// reject reads. Joins and discovery can add peers outside remote.from or
		// reach.discover; those are asked best-effort, as without the option.
		const isStrictPeer = (hash: string) =>
			typeof options?.remote === "object" &&
			!!options.remote.throwOnMissing &&
			isRequestedRemotePeer(options.remote, hash);
		const bestEffortOptions = () =>
			typeof options?.remote === "object" && options.remote.throwOnMissing
				? { ...options, remote: { ...options.remote, throwOnMissing: false } }
				: options;

		const fetchFirst = async (
			n: number,
			fetchOptions?: {
				from?: string[];
				fetchedFirstForRemote?: Set<string>;
				bestEffort?: boolean;
			},
		): Promise<boolean> => {
			const remoteRequestOptions =
				typeof options?.remote === "object" ? options.remote : undefined;
			const fetchSignals = [
				options?.signal,
				remoteRequestOptions?.signal,
				ensureController().signal,
			].filter((signal): signal is AbortSignal => signal != null);
			const fetchSignal =
				fetchSignals.length === 1
					? fetchSignals[0]
					: AbortSignal.any(fetchSignals);
			await warmupPromise;
			let hasMore = false;
			let missingResponses = false;
			const discoverTargets =
				typeof options?.remote === "object"
					? options.remote.reach?.discover
					: undefined;
			const initialRemoteTargets =
				discoveredTargetHashes !== undefined
					? discoveredTargetHashes
					: discoverTargets?.map((pk) => pk.hashcode().toString());
			const skipRemoteDueToDiscovery =
				typeof options?.remote === "object" &&
				options.remote.reach?.discover &&
				discoveredTargetHashes?.length === 0;
			const queryRemote =
				options?.remote !== false && !skipRemoteDueToDiscovery;
			const remoteFrom =
				fetchOptions?.from ??
				initialRemoteTargets ??
				remoteRequestOptions?.from;
			if (queryRemote) {
				const selfHash = this.node.identity.publicKey.hashcode();
				for (const peer of remoteFrom ?? []) {
					if (peer !== selfHash) {
						remoteIteratorPeersToClose.add(peer);
					}
				}
			}

			queryRequestCoerced.fetch = n;
			await this.queryCommence(
				queryRequestCoerced,
				{
					local: fetchOptions?.from != null ? false : options?.local,
					remote: queryRemote
						? {
								...remoteRequestOptions,
								...(fetchOptions?.bestEffort ? { throwOnMissing: false } : {}),
								from: remoteFrom,
								signal: fetchSignal,
							}
						: false,
					resolve,
					signal: fetchSignal,
					onResponse: async (response, from) => {
						if (closeStarted) return;
						if (!from) {
							logger.error("Missing response from");
							return;
						}
						const fromHash = from.hashcode();
						remoteIteratorPeersToClose.add(fromHash);
						retiredRemoteIteratorPeers.delete(fromHash);
						if (response instanceof types.NoAccess) {
							logger.error("Dont have access");
							return;
						} else if (isResults(response)) {
							const results = response as types.Results<
								types.ResultTypeFromRequest<R, T, I>
							>;

							const existingBuffer = peerBufferMap.get(fromHash);
							const buffer: BufferedResult<
								types.ResultTypeFromRequest<R, T, I> | I,
								I
							>[] = existingBuffer?.buffer || [];

							if (results.kept === 0n && results.results.length === 0) {
								if (keepRemoteAlive) {
									peerBufferMap.set(fromHash, {
										buffer,
										kept: 0,
									});
								} else {
									remoteIteratorPeersToClose.delete(fromHash);
								}
								return;
							}

							const reqFetch = queryRequestCoerced.fetch ?? 0;
							const inferredMore =
								reqFetch > 0 && results.results.length > reqFetch;
							const effectiveKept = Math.max(
								Number(results.kept),
								inferredMore ? 1 : 0,
							);

							if (effectiveKept > 0) {
								hasMore = true;
							} else if (!keepRemoteAlive) {
								remoteIteratorPeersToClose.delete(fromHash);
							}

							for (const result of results.results) {
								const indexKey = indexerTypes.toId(
									this.indexByResolver(result.value),
								).primitive;
								if (isResultValue(result)) {
									const existingIndexed = indexedPlaceholders?.get(indexKey);
									if (existingIndexed) {
										existingIndexed.value =
											result.value as types.ResultTypeFromRequest<R, T, I>;
										existingIndexed.context = result.context;
										existingIndexed.from = from!;
										existingIndexed.indexed = await this.resolveIndexed<R>(
											result,
											results.results,
										);
										indexedPlaceholders?.delete(indexKey);
										continue;
									}
									if (
										visited.has(indexKey) &&
										!evictStaleBuffered(indexKey, result.context)
									) {
										continue;
									}
									visited.add(indexKey);

									buffer.push({
										value: result.value as types.ResultTypeFromRequest<R, T, I>,
										context: result.context,
										from,
										indexed: await this.resolveIndexed<R>(
											result,
											results.results,
										),
									});
								} else {
									const indexedResult =
										result as unknown as types.ResultIndexedValue<I>;
									if (
										visited.has(indexKey) &&
										!indexedPlaceholders?.has(indexKey) &&
										!evictStaleBuffered(indexKey, indexedResult.context)
									) {
										continue;
									}
									visited.add(indexKey);
									const indexed = coerceWithContext(
										indexedResult.indexed || indexedResult.value,
										indexedResult.context,
									);
									const placeholder = {
										value: indexedResult.value,
										context: indexedResult.context,
										from,
										indexed,
									};
									buffer.push(placeholder);
									ensureIndexedPlaceholders().set(indexKey, placeholder);
								}
							}

							peerBufferMap.set(fromHash, {
								buffer,
								kept: effectiveKept,
							});
						} else {
							throw new Error(
								"Unsupported result type: " + response?.constructor?.name,
							);
						}
					},
					onMissingResponses: (error) => {
						missingResponses = true;
						const missingGroups = (
							error as MissingResponsesError & {
								missingGroups?: string[][];
							}
						).missingGroups;
						if (!missingGroups?.length) {
							return;
						}
						recordMissingResponseGroups(missingGroups);
					},
					onRemoteTargets: (targets) => {
						for (const peer of targets) {
							remoteIteratorPeersToClose.add(peer);
						}
					},
				},
				fetchOptions?.fetchedFirstForRemote,
			);

			if (
				missingResponses &&
				retryMissingResponseGroups &&
				pendingMissingResponseRetryPeers.size > 0
			) {
				hasMore = true;
				unsetDone();
			}
			if (!hasMore) {
				maybeSetDone();
			}

			return !hasMore;
		};

		// First pages from peers that a join, discovery or retry adds. Peers
		// outside the caller's request are fetched apart from the others and
		// best-effort; `onStrictFailure` sees a failure of the others. Resolves
		// true when none of the fetched peers has more results.
		const fetchFirstFrom = async (
			n: number,
			from: string[],
			fetchedFirstForRemote: Set<string> | undefined,
			onStrictFailure?: (error: unknown) => void,
		): Promise<boolean> => {
			const strictPeers = from.filter(isStrictPeer);
			const otherPeers = from.filter((hash) => !isStrictPeer(hash));
			const fetches: Promise<boolean>[] = [];
			if (strictPeers.length > 0) {
				fetches.push(
					fetchFirst(n, { from: strictPeers, fetchedFirstForRemote }).catch(
						(error: unknown) => {
							onStrictFailure?.(error);
							throw error;
						},
					),
				);
			}
			if (otherPeers.length > 0) {
				fetches.push(
					fetchFirst(n, {
						from: otherPeers,
						fetchedFirstForRemote,
						bestEffort: true,
					}),
				);
			}
			return (await Promise.all(fetches)).every(Boolean);
		};

		const fetchAtLeast = async (n: number) => {
			if (done && first) {
				return;
			}

			if (this.closed) {
				throw new ClosedError();
			}

			await fetchPromise;

			totalFetchedCounter += n;

			if (!first) {
				first = true;
				return setFetchPromise(fetchFirst(n));
			}

			if (pendingMissingResponseRetryPeers.size > 0) {
				const retryTargets = [...pendingMissingResponseRetryPeers];
				pendingMissingResponseRetryPeers.clear();
				const idTranslation =
					this._prefetch?.accumulator.getTranslationMap(queryRequestCoerced);
				for (const peer of retryTargets) {
					const staleRemoteIteratorId = idTranslation?.get(peer);
					if (staleRemoteIteratorId) {
						const staleIds = staleRemoteIteratorIdsToClose.get(peer) ?? [];
						if (!staleIds.some((id) => equals(id, staleRemoteIteratorId))) {
							staleIds.push(staleRemoteIteratorId);
							staleRemoteIteratorIdsToClose.set(peer, staleIds);
						}
						idTranslation!.delete(peer);
					}
				}
				return setFetchPromise(
					// retries for missing groups should not be suppressed by first-fetch dedupe
					fetchFirstFrom(n, retryTargets, undefined),
				);
			}

			const promises: Promise<any>[] = [];
			let resultsLeft = 0;

			for (const [peer, buffer] of peerBufferMap) {
				if (retiredRemoteIteratorPeers.has(peer)) {
					if (buffer.buffer.length === 0) {
						peerBufferMap.delete(peer);
					}
					continue;
				}
				if (buffer.buffer.length < n) {
					const hasExistingRemoteResults = buffer.kept > 0;
					if (!hasExistingRemoteResults && !keepRemoteAlive) {
						if (peerBufferMap.get(peer)?.buffer.length === 0) {
							peerBufferMap.delete(peer); // No more results
						}
						continue;
					}

					// TODO buffer more than deleted?
					// TODO batch to multiple 'to's

					const lacking = n - buffer.buffer.length;
					const amount = lacking > 0 ? lacking : keepRemoteAlive ? 1 : 0;

					if (amount <= 0) {
						continue;
					}

					const collectRequest = new types.CollectNextRequest({
						id: queryRequestCoerced.id,
						amount,
					});
					// Fetch locally?
					if (peer === this.node.identity.publicKey.hashcode()) {
						if (!this._resumableIterators.has(queryRequestCoerced.idString)) {
							continue; // no more results
						}
						promises.push(
							this.processQuery(
								collectRequest,
								this.node.identity.publicKey,
								true,
							)
								.then(async (results) => {
									const peerBuffer = peerBufferMap.get(peer);
									if (!peerBuffer) {
										return;
									}
									peerBuffer.kept = Number(results.kept);
									resultsLeft += Number(results.kept);

									if (results.results.length === 0) {
										if (
											!keepRemoteAlive &&
											results.kept === 0n &&
											peerBuffer.buffer.length === 0
										) {
											peerBufferMap.delete(peer); // No more results
										}
									} else {
										for (const result of results.results) {
											const keyPrimitive = indexerTypes.toId(
												this.indexByResolver(result.value),
											).primitive;
											if (isResultValue(result)) {
												const existingIndexed =
													indexedPlaceholders?.get(keyPrimitive);
												if (existingIndexed) {
													existingIndexed.value =
														result.value as types.ResultTypeFromRequest<
															R,
															T,
															I
														>;
													existingIndexed.context = result.context;
													existingIndexed.from = this.node.identity.publicKey;
													existingIndexed.indexed =
														await this.resolveIndexed<R>(
															result,
															results.results as types.ResultTypeFromRequest<
																R,
																T,
																I
															>[],
														);
													indexedPlaceholders?.delete(keyPrimitive);
													continue;
												}
												if (
													visited.has(keyPrimitive) &&
													!evictStaleBuffered(keyPrimitive, result.context)
												) {
													continue;
												}
												visited.add(keyPrimitive);
												const indexed = await this.resolveIndexed<R>(
													result,
													results.results as types.ResultTypeFromRequest<
														R,
														T,
														I
													>[],
												);
												peerBuffer.buffer.push({
													value: result.value as types.ResultTypeFromRequest<
														R,
														T,
														I
													>,
													context: result.context,
													from: this.node.identity.publicKey,
													indexed,
												});
											} else {
												const indexedResult =
													result as unknown as types.ResultIndexedValue<I>;
												if (
													visited.has(keyPrimitive) &&
													!indexedPlaceholders?.has(keyPrimitive) &&
													!evictStaleBuffered(
														keyPrimitive,
														indexedResult.context,
													)
												) {
													continue;
												}
												visited.add(keyPrimitive);
												const indexed = coerceWithContext(
													indexedResult.indexed || indexedResult.value,
													indexedResult.context,
												);
												const placeholder = {
													value: indexedResult.value,
													context: indexedResult.context,
													from: this.node.identity.publicKey,
													indexed,
												};
												peerBuffer.buffer.push(placeholder);
												ensureIndexedPlaceholders().set(
													keyPrimitive,
													placeholder,
												);
											}
										}
									}
								})
								.catch((e) => {
									logger.error(
										"Failed to collect sorted results from self. " + e?.message,
									);
									peerBufferMap.delete(peer);
									// Under remote.throwOnMissing a failed local page rejects
									// the read instead of ending the local rows early.
									if (
										typeof options?.remote === "object" &&
										options.remote.throwOnMissing
									) {
										throw e;
									}
								}),
						);
					} else {
						// Fetch remotely
						remoteIteratorPeersToClose.add(peer);
						const idTranslation =
							this._prefetch?.accumulator.getTranslationMap(
								queryRequestCoerced,
							);
						let remoteCollectRequest: types.CollectNextRequest = collectRequest;
						if (idTranslation) {
							remoteCollectRequest = new types.CollectNextRequest({
								id: idTranslation.get(peer) || collectRequest.id,
								amount: collectRequest.amount,
							});
						}
						const remoteRequestOptions =
							typeof options?.remote === "object" ? options.remote : undefined;
						const strictPeer = isStrictPeer(peer);
						const collectSignals = [
							options?.signal,
							remoteRequestOptions?.signal,
							ensureController().signal,
						].filter((signal): signal is AbortSignal => signal != null);
						const collectSignal =
							collectSignals.length === 1
								? collectSignals[0]
								: AbortSignal.any(collectSignals);

						promises.push(
							this._query
								.request(remoteCollectRequest, {
									...options,
									...remoteRequestOptions,
									signal: collectSignal,
									priority: getRemoteQueryPriority(options?.remote),
									mode: new SilentDelivery({ to: [peer], redundancy: 1 }),
								})
								.then((response) => {
									if (
										!response.some((result) => result.from?.hashcode() === peer)
									) {
										const missingGroups = [[peer]];
										if (strictPeer) {
											retireRemoteIteratorPeer(peer);
											throw new MissingResponsesError(
												"Did not receive responses from all shards: " +
													JSON.stringify(missingGroups),
												missingGroups,
											);
										}
										recordMissingResponseGroups(missingGroups);
										return;
									}

									return introduceEntries(
										queryRequestCoerced,
										response,
										this.documentType,
										this.indexedType,
										this._sync,
										(strictPeer
											? options
											: bestEffortOptions()) as QueryDetailedOptions<
											T,
											I,
											D,
											any
										>,
									)
										.then(async (responses) => {
											return Promise.all(
												responses.map(async (response, i) => {
													resultsLeft += Number(response.response.kept);
													const from = responses[i].from;
													if (!from) {
														logger.error("Missing from for sorted query");
														return;
													}
													if (
														!keepRemoteAlive &&
														response.response.kept === 0n
													) {
														remoteIteratorPeersToClose.delete(peer);
													}

													if (response.response.results.length === 0) {
														if (
															!keepRemoteAlive &&
															peerBufferMap.get(peer)?.buffer.length === 0
														) {
															peerBufferMap.delete(peer); // No more results
														}
													} else {
														const peerBuffer = peerBufferMap.get(peer);
														if (!peerBuffer) {
															return;
														}
														peerBuffer.kept = Number(response.response.kept);
														for (const result of (
															response as RPCResponse<
																types.Results<
																	types.ResultTypeFromRequest<R, T, I>
																>
															>
														).response.results) {
															const indexKey = indexerTypes.toId(
																this.indexByResolver(result.value),
															).primitive;
															if (isResultValue(result)) {
																const existingIndexed =
																	indexedPlaceholders?.get(indexKey);
																if (existingIndexed) {
																	existingIndexed.value =
																		result.value as types.ResultTypeFromRequest<
																			R,
																			T,
																			I
																		>;
																	existingIndexed.context = result.context;
																	existingIndexed.from = from!;
																	existingIndexed.indexed =
																		await this.resolveIndexed(
																			result,
																			response.response
																				.results as types.ResultTypeFromRequest<
																				R,
																				T,
																				I
																			>[],
																		);
																	indexedPlaceholders?.delete(indexKey);
																	continue;
																}
																if (
																	visited.has(indexKey) &&
																	!evictStaleBuffered(indexKey, result.context)
																) {
																	continue;
																}
																visited.add(indexKey);

																const indexed = await this.resolveIndexed(
																	result,
																	response.response
																		.results as types.ResultTypeFromRequest<
																		R,
																		T,
																		I
																	>[],
																);
																peerBuffer.buffer.push({
																	value:
																		result.value as types.ResultTypeFromRequest<
																			R,
																			T,
																			I
																		>,
																	context: result.context,
																	from: from!,
																	indexed,
																});
															} else {
																const indexedResult =
																	result as unknown as types.ResultIndexedValue<I>;
																if (
																	visited.has(indexKey) &&
																	!indexedPlaceholders?.has(indexKey) &&
																	!evictStaleBuffered(
																		indexKey,
																		indexedResult.context,
																	)
																) {
																	continue;
																}
																visited.add(indexKey);
																const indexed = coerceWithContext(
																	indexedResult.value,
																	indexedResult.context,
																);
																const placeholder = {
																	value: indexedResult.value,
																	context: indexedResult.context,
																	from: from!,
																	indexed,
																};
																peerBuffer.buffer.push(placeholder);
																ensureIndexedPlaceholders().set(
																	indexKey,
																	placeholder,
																);
															}
														}
													}
												}),
											);
										})
										.catch((e) => {
											logger.error(
												"Failed to collect sorted results from: " +
													peer +
													". " +
													e?.message,
											);
											peerBufferMap.delete(peer);
											if (strictPeer) {
												throw e;
											}
										});
								}),
						);
					}
				} else {
					resultsLeft += peerBufferMap.get(peer)?.kept || 0;
				}
			}
			return setFetchPromise(
				Promise.all(promises).then(async () => {
					if (keepRemoteWaitOpen && resultsLeft === 0) {
						const bufferedAfterCollect = peerBuffers().length;
						const hasObservedResults = visited.size > 0;
						// When the initial cover drains before satisfying the requested batch,
						// probe any already-known replicators we have not queried yet instead of
						// waiting only for a future join/update event.
						if (
							hasObservedResults &&
							bufferedAfterCollect < n &&
							joinFetchesInFlight === 0
						) {
							const recoveredLatePeers = await fetchLateJoinPeers();
							if (recoveredLatePeers) {
								return false;
							}
						}
					}
					return (
						resultsLeft === 0 && pendingMissingResponseRetryPeers.size === 0
					); // 0 results left to fetch and 0 pending results
				}),
			);
		};

		// Under remote.throwOnMissing: the first failure of work that may run
		// outside any read, such as a fetch for a late joining peer or merging a
		// pushed page. It rejects every read until close().
		let detachedFailure: { error: unknown } | undefined;
		const throwDetachedFailure = () => {
			if (detachedFailure && !closeStarted) {
				throw detachedFailure.error;
			}
		};

		const next = async (n: number) => {
			if (n < 0) {
				throw new Error("Expecting to fetch a positive amount of element");
			}

			if (n === 0) {
				return [];
			}

			throwDetachedFailure();
			await pendingUpdateProcessing;

			const bufferedBeforeFetch = peerBuffers().length;
			const localHash = this.node.identity.publicKey.hashcode();
			const hasBufferedRemoteResults = [...peerBufferMap.entries()].some(
				([peerHash, peerBuffer]) =>
					peerHash !== localHash && peerBuffer.buffer.length > 0,
			);
			const preferBufferedResults =
				bufferedBeforeFetch > 0 &&
				pushUpdates !== undefined &&
				hasBufferedRemoteResults;

			// In live-update mode, returning already-buffered results is better than
			// blocking on an eager remote top-up for the full requested batch size.
			// This keeps `next(n)` responsive when a late push/update arrives while a
			// remote iterator has no more immediate items to collect.
			const fetchedAll = preferBufferedResults ? false : await fetchAtLeast(n);
			// Detached work may have failed while this read waited.
			throwDetachedFailure();

			// get n next top entries, shift and pull more results
			const peerBuffersArr = peerBuffers();
			const results = peerBuffersArr.sort((a, b) =>
				indexerTypes.extractSortCompare(
					a.indexed,
					b.indexed,
					queryRequestCoerced.sort,
				),
			);

			const pendingMoreResults = n < results.length; // check if there are more results to fetch, before splicing
			const batch = results.splice(0, n);
			const hasMore = !fetchedAll || pendingMoreResults;

			for (const result of batch) {
				const arr = peerBufferMap.get(result.from.hashcode());
				if (!arr) {
					logger.error("Unexpected empty result buffer");
					continue;
				}
				const idx = arr.buffer.findIndex((x) => x.value === result.value);
				if (idx >= 0) {
					arr.buffer.splice(idx, 1);
					const consumedId = indexerTypes.toId(
						this.indexByResolver(result.indexed),
					).primitive;
					indexedPlaceholders?.delete(consumedId);
				}
			}

			if (hasMore) {
				unsetDone();
			} else {
				maybeSetDone();
			}

			let coercedBatch: ValueTypeFromRequest<Resolve, T, I>[];
			if (resolve) {
				coercedBatch = (
					await Promise.all(
						batch.map(async (x) => {
							const resolved =
								x.value instanceof this.documentType
									? x.value
									: (
											await this.resolveDocument({
												head: x.context.head,
												indexed: x.indexed,
											})
										)?.value;
							if (!resolved) {
								return undefined;
							}
							const withContext = coerceWithContext(resolved, x.context);
							const withIndexed = coerceWithIndexed(withContext, x.indexed);
							return withIndexed;
						}),
					)
				).filter((x) => !!x) as ValueTypeFromRequest<Resolve, T, I>[];
			} else {
				coercedBatch = batch.map((x) =>
					coerceWithContext(coerceWithIndexed(x.value, x.indexed), x.context),
				) as ValueTypeFromRequest<Resolve, T, I>[];
			}

			// no extra queued-first/last in simplified API

			const deduped = dedup(coercedBatch, this.indexByResolver);
			const fallbackReason = hasDeliveredResults ? "manual" : "initial";
			updateLastDelivered(deduped);
			await emitOnBatch(deduped, fallbackReason);
			return deduped;
		};

		let cleanupAndDone = () => {
			cleanup();
			(controller as AbortController | undefined)?.abort(
				new AbortError("Iterator closed"),
			);
			controller = undefined;
			this.prefetch?.accumulator.clear(queryRequestCoerced);
			this.processCloseIteratorRequest(
				queryRequestCoerced,
				this.node.identity.publicKey,
			);
			done = true;
		};

		const outerSignal = options?.signal;
		let outerAbortListener: (() => void) | undefined;
		let closeStarted = false;
		let closePromise: Promise<void> | undefined;
		const performClose = async () => {
			const idTranslation =
				this._prefetch?.accumulator.getTranslationMap(queryRequestCoerced);
			const remoteIteratorIds = idTranslation
				? new Map(idTranslation)
				: undefined;
			cleanupAndDone();

			// Keep-open iterators can still have active remote state even when
			// their pending count has already drained to zero.
			const selfHash = this.node.identity.publicKey.hashcode();
			const activeRemotePeers = new Set(
				keepRemoteAlive
					? [...peerBufferMap.keys()].filter((peer) => peer !== selfHash)
					: [...peerBufferMap.entries()]
							.filter(([peer, buffer]) => peer !== selfHash && buffer.kept > 0)
							.map(([peer]) => peer),
			);
			for (const peer of remoteIteratorPeersToClose) {
				if (peer !== selfHash) {
					activeRemotePeers.add(peer);
				}
			}
			const staleRemoteIteratorIds = new Map(
				[...staleRemoteIteratorIdsToClose].map(([peer, ids]) => [
					peer,
					[...ids],
				]),
			);
			const remotePeers = new Set([
				...activeRemotePeers,
				...staleRemoteIteratorIds.keys(),
			]);
			peerBufferMap.clear();
			retiredRemoteIteratorPeers.clear();
			remoteIteratorPeersToClose.clear();
			staleRemoteIteratorIdsToClose.clear();
			if (remotePeers.size === 0) {
				return;
			}
			const remoteCloseOptions =
				typeof options?.remote === "object" ? options.remote : undefined;
			const closeSignal = AbortSignal.timeout(CLOSE_ITERATOR_REQUEST_TIMEOUT);
			await Promise.allSettled(
				[...remotePeers].flatMap((peer) => {
					const ids: Uint8Array[] = [];
					if (activeRemotePeers.has(peer)) {
						ids.push(remoteIteratorIds?.get(peer) ?? queryRequestCoerced.id);
					}
					for (const staleRemoteIteratorId of staleRemoteIteratorIds.get(
						peer,
					) ?? []) {
						if (!ids.some((id) => equals(id, staleRemoteIteratorId))) {
							ids.push(staleRemoteIteratorId);
						}
					}
					return ids.map((id) => {
						const closeRequest = new types.CloseIteratorRequest({ id });
						return this._query.send(closeRequest, {
							...remoteCloseOptions,
							signal: closeSignal,
							priority: getRemoteQueryPriority(options?.remote),
							mode: new SilentDelivery({ to: [peer], redundancy: 1 }),
						});
					});
				}),
			);
		};
		const close = () => {
			if (closeStarted) return closePromise!;
			closeStarted = true;
			if (outerAbortListener) {
				outerSignal?.removeEventListener("abort", outerAbortListener);
				outerAbortListener = undefined;
			}
			closePromise = performClose();
			return closePromise;
		};

		let doneFn = () => {
			// Keep read loops going until they surface a recorded failure.
			if (detachedFailure && !closeStarted) {
				return false;
			}
			return done;
		};

		let joinListener: (() => void) | undefined;

		let fetchedFirstForRemote: Set<string> | undefined = undefined;
		let joinFetchesInFlight = 0;

		let updateDeferred: ReturnType<typeof pDefer> | undefined;
		const updateWaiters = new Set<ReturnType<typeof pDefer<void>>>();
		const onLateResultsQueue =
			options?.outOfOrder?.mode === "queue" &&
			typeof options?.outOfOrder?.handle === "function"
				? (options.outOfOrder.handle as (
						evt: LateResultsEvent<"queue">,
						helpers: LateResultsHelpers<"queue">,
					) => void | Promise<void>)
				: undefined;
		const onLateResultsDrop =
			options?.outOfOrder?.mode === "queue"
				? undefined
				: typeof options?.outOfOrder?.handle === "function"
					? (options.outOfOrder.handle as (
							evt: LateResultsEvent<"drop">,
							helpers: LateResultsHelpers<"drop">,
						) => void | Promise<void>)
					: undefined;
		const normalizeLateItems = (
			items?:
				| {
						indexed: WithContext<I>;
						context: types.Context;
						from: PublicSignKey;
						value?: types.ResultTypeFromRequest<R, T, I> | I;
				  }[]
				| undefined,
		): LateResultsItem[] | undefined => {
			if (!items) return undefined;
			return items.map((item) => {
				const ctx = item.context || item.indexed.__context;
				let value = (item.value ?? item.indexed) as any;
				if (value && ctx && value.__context == null) {
					value.__context = ctx;
				}
				if (value && item.indexed && value.__indexed == null) {
					value.__indexed = item.indexed;
				}
				return {
					indexed: item.indexed,
					context: ctx,
					from: item.from,
					value,
				};
			});
		};

		const notifyLateResults =
			onLateResultsQueue || onLateResultsDrop
				? (
						amount: number,
						peer?: PublicSignKey,
						items?: {
							indexed: WithContext<I>;
							context: types.Context;
							from: PublicSignKey;
							value?: types.ResultTypeFromRequest<R, T, I> | I;
						}[],
					) => {
						if (amount <= 0) {
							return;
						}
						unsetDone();
						const payload = items ? normalizeLateItems(items) : undefined;
						if (outOfOrderMode === "queue" && onLateResultsQueue) {
							const normalized =
								payload ??
								([] as LateResultsEvent<"queue", LateResultsItem>["items"]);
							const collector = () =>
								Promise.resolve(
									normalized as LateResultsEvent<
										"queue",
										LateResultsItem
									>["items"],
								);
							onLateResultsQueue(
								{
									amount,
									peer,
									items: normalized as LateResultsEvent<
										"queue",
										LateResultsItem
									>["items"],
								},
								{ collect: collector },
							);
							return;
						}
						if (onLateResultsDrop) {
							const collector = () =>
								Promise.resolve(
									payload as LateResultsEvent<"drop", LateResultsItem>["items"],
								);
							onLateResultsDrop(
								{
									amount,
									peer,
								},
								{ collect: collector },
							);
						}
					}
				: undefined;
		const runNotify = (reason: UpdateReason) => {
			if (!updateCallbacks?.notify) {
				return;
			}
			Promise.resolve(updateCallbacks.notify(reason)).catch((error) => {
				warn("Update notify callback failed", error);
			});
		};
		const signalUpdate = (reason?: UpdateReason) => {
			if (reason) {
				runNotify(reason);
			}
			updateDeferred?.resolve();
			for (const waiter of updateWaiters) {
				waiter.resolve();
			}
			updateWaiters.clear();
		};
		const _waitForUpdate = () =>
			updateDeferred ? updateDeferred.promise : Promise.resolve();
		const waitForAnyUpdate = () => {
			const waiter = pDefer<void>();
			updateWaiters.add(waiter);
			return waiter.promise.finally(() => {
				updateWaiters.delete(waiter);
			});
		};
		const recordDetachedFailure = (error: unknown) => {
			detachedFailure ??= { error };
			signalUpdate(); // wake reads waiting for an update
		};

		// ---------------- Live updates wiring (sorted-only with optional filter) ----------------
		const updateCallbacks = updateCallbacksRaw;
		let pendingBatchReason:
			| Extract<UpdateReason, "join" | "change" | "push">
			| undefined;
		let hasDeliveredResults = false;
		let pendingUpdateProcessing: Promise<void> = Promise.resolve();

		const emitOnBatch = async (
			batch: ValueTypeFromRequest<Resolve, T, I>[],
			defaultReason: Extract<UpdateReason, "initial" | "manual">,
		) => {
			if (!updateCallbacks?.onBatch || batch.length === 0) {
				return;
			}
			let reason: UpdateReason;
			if (pendingBatchReason) {
				reason = pendingBatchReason;
			} else if (!hasDeliveredResults) {
				reason = "initial";
			} else {
				reason = defaultReason;
			}
			pendingBatchReason = undefined;
			hasDeliveredResults = true;
			await updateCallbacks.onBatch(batch, { reason });
		};

		// sorted-only mode: no per-queue handling

		// If live updates enabled, ensure deferred exists so awaiting paths can block until changes
		if (hasLiveUpdates && !updateDeferred) {
			updateDeferred = pDefer<void>();
		}

		const keepOpen =
			options?.closePolicy === "manual" || hasLiveUpdates || pushUpdates;
		const keepRemoteAlive = keepOpen && remoteOptions !== false;

		if (queryRequestCoerced instanceof types.IterationRequest) {
			// If replication is requested, prefer fetching indexed results (with `entries`)
			// even when the caller wants resolved documents. This allows `replicate(...)` to
			// join using the provided `Entry` objects instead of doing per-head block fetches.
			const requestResolve = resolve && !replicate;
			queryRequestCoerced.resolve = requestResolve;
			queryRequestCoerced.fetch = queryRequestCoerced.fetch ?? 10;
			const replicateFlag = !requestResolve && replicate ? true : false;
			queryRequestCoerced.replicate = replicateFlag;
			const ttlSource =
				typeof remoteOptions === "object" &&
				typeof remoteOptions?.wait === "object" &&
				remoteOptions.wait.behavior === "block"
					? (remoteOptions.wait.timeout ?? DEFAULT_KEEP_REMOTE_ITERATOR_TIMEOUT)
					: DEFAULT_KEEP_REMOTE_ITERATOR_TIMEOUT;
			queryRequestCoerced.keepAliveTtl = keepRemoteAlive
				? BigInt(ttlSource)
				: undefined;
			queryRequestCoerced.pushUpdates = pushUpdates;
			queryRequestCoerced.mergeUpdates = mergePolicy?.merge ? true : undefined;
		}

		if (pushUpdates && this.prefetch?.accumulator) {
			const currentPrefetchKey = () => idAgnosticQueryKey(queryRequestCoerced);
			const mergePrefetchedResults = async (
				from: PublicSignKey,
				results: types.Results<types.ResultTypeFromRequest<R, T, I>>,
			) => {
				const peerHash = from.hashcode();
				const existingBuffer = peerBufferMap.get(peerHash);
				const buffer: BufferedResult<
					types.ResultTypeFromRequest<R, T, I> | I,
					I
				>[] = existingBuffer?.buffer || [];

				if (results.kept === 0n && results.results.length === 0) {
					peerBufferMap.set(peerHash, {
						buffer,
						kept: Number(results.kept),
					});
					return;
				}

				const collectLateItems = !!notifyLateResults;
				const lateResults = collectLateItems
					? ([] as {
							indexed: WithContext<I>;
							context: types.Context;
							from: PublicSignKey;
							value?: types.ResultTypeFromRequest<R, T, I> | I;
						}[])
					: undefined;
				let lateCount = 0;

				for (const result of results.results) {
					const indexKey = indexerTypes.toId(
						this.indexByResolver(result.value),
					).primitive;
					if (isResultValue(result)) {
						const existingIndexed = indexedPlaceholders?.get(indexKey);
						if (existingIndexed) {
							existingIndexed.value =
								result.value as types.ResultTypeFromRequest<R, T, I>;
							existingIndexed.context = result.context;
							existingIndexed.from = from;
							existingIndexed.indexed = await this.resolveIndexed<R>(
								result,
								results.results as types.ResultTypeFromRequest<R, T, I>[],
							);
							indexedPlaceholders?.delete(indexKey);
							continue;
						}
						const indexed = await this.resolveIndexed<R>(
							result,
							results.results as types.ResultTypeFromRequest<R, T, I>[],
						);
						const late = isLateResult(indexed);
						if (late) {
							lateCount++;
							lateResults?.push({
								indexed,
								context: result.context,
								from: from!,
								value: result.value as types.ResultTypeFromRequest<R, T, I>,
							});
							if (outOfOrderMode === "drop") {
								visited.add(indexKey);
								continue; // don't buffer late push results
							}
						}
						if (visited.has(indexKey)) {
							continue;
						}
						visited.add(indexKey);
						buffer.push({
							value: result.value as types.ResultTypeFromRequest<R, T, I>,
							context: result.context,
							from,
							indexed,
						});
					} else {
						const indexedResult =
							result as unknown as types.ResultIndexedValue<I>;
						const indexed = coerceWithContext(
							indexedResult.indexed || indexedResult.value,
							indexedResult.context,
						);
						const late = isLateResult(indexed);
						if (late) {
							lateCount++;
							lateResults?.push({
								indexed,
								context: indexedResult.context,
								from: from!,
								value: indexedResult.value,
							});
							if (outOfOrderMode === "drop") {
								visited.add(indexKey);
								continue; // don't buffer late push results
							}
						}
						if (visited.has(indexKey) && !indexedPlaceholders?.has(indexKey)) {
							continue;
						}
						visited.add(indexKey);
						const placeholder = {
							value: indexedResult.value,
							context: indexedResult.context,
							from,
							indexed,
						};
						buffer.push(placeholder);
						ensureIndexedPlaceholders().set(indexKey, placeholder);
					}
				}

				if (lateCount > 0) {
					notifyLateResults?.(lateCount, from, lateResults);
				}

				peerBufferMap.set(peerHash, {
					buffer,
					// Prefetched batches should not claim remote pending counts;
					// we'll collect more explicitly if needed.
					kept: 0,
				});
			};

			const consumePrefetch = async (
				consumable: RPCResponse<types.PredictedSearchRequest<any>>,
			) => {
				const request = consumable.response?.request;
				if (!request) {
					return;
				}
				if (idAgnosticQueryKey(request) !== currentPrefetchKey()) {
					return;
				}
				const strict =
					consumable.from != null && isStrictPeer(consumable.from.hashcode());
				try {
					const prepared = await introduceEntries(
						queryRequestCoerced,
						[
							{
								response: consumable.response.results,
								from: consumable.from,
							},
						],
						this.documentType,
						this.indexedType,
						this._sync,
						(strict ? options : bestEffortOptions()) as QueryDetailedOptions<
							T,
							I,
							D,
							any
						>,
					);

					for (const response of prepared) {
						if (!response.from) {
							continue;
						}
						const payload = response.response;
						if (!isResults(payload)) {
							continue;
						}
						await mergePrefetchedResults(
							response.from,
							payload as types.Results<types.ResultTypeFromRequest<R, T, I>>,
						);
					}

					if (!pendingBatchReason) {
						pendingBatchReason = "push";
					}
					signalUpdate("push");
				} catch (error) {
					// No read awaits this merge. Under remote.throwOnMissing a
					// failure, such as a predicted NoAccess, rejects the next read.
					if (strict) {
						recordDetachedFailure(error);
					} else {
						warn("Failed to merge prefetched results", error);
					}
				}
			};

			const onPrefetchAdd = (
				evt: CustomEvent<{
					consumable: RPCResponse<types.PredictedSearchRequest<any>>;
				}>,
			) => {
				void consumePrefetch(evt.detail.consumable);
			};
			this.prefetch.accumulator.addEventListener(
				"add",
				onPrefetchAdd as EventListener,
			);
			const cleanupDefault = cleanup;
			cleanup = () => {
				this.prefetch?.accumulator.removeEventListener(
					"add",
					onPrefetchAdd as EventListener,
				);
				return cleanupDefault();
			};
		}

		let updatesCleanup: (() => void) | undefined;
		if (hasLiveUpdates) {
			const localHash = this.node.identity.publicKey.hashcode();
			if (mergePolicy?.merge) {
				// Ensure local buffer exists for sorted merging
				if (!peerBufferMap.has(localHash)) {
					peerBufferMap.set(localHash, { kept: 0, buffer: [] });
				}
			}

			const queryFiltersForUpdates = indexerTypes.toQuery(
				queryRequestCoerced.query,
			);
			const hasQueryFiltersForUpdates = queryFiltersForUpdates.length > 0;

			const createUpdateFilterIndex = async () => {
				const index = new HashmapIndex<WithContext<I>>();
				await index.init({
					schema: this.wrappedIndexedType,
					indexBy: this.indexBy,
					nested: this.nestedProperties,
				});
				await index.start();
				return index;
			};

			const toIndexedWithContext = async (
				value: WithContext<T> | WithContext<I>,
			): Promise<WithContext<I>> => {
				const candidate = value as WithContext<I> & Partial<WithIndexed<T, I>>;
				if ("__indexed" in candidate && candidate.__indexed) {
					return coerceWithContext(candidate.__indexed, candidate.__context);
				}

				if (value instanceof this.documentType) {
					const transformed = await this.transformer(
						value as T,
						value.__context,
					);
					return coerceWithContext(transformed, value.__context);
				}

				return value as WithContext<I>;
			};

			const processChange = async (evt: CustomEvent<DocumentsChange<T, I>>) => {
				// Optional filter to mutate/suppress change events
				indexIteratorLogger.trace(
					"processing live update change event",
					evt.detail,
				);
				let filtered: DocumentsChange<T, I> | void = evt.detail;
				if (mergePolicy?.merge?.filter) {
					filtered = await mergePolicy.merge?.filter(evt.detail);
				}
				if (filtered) {
					let hasRelevantChange = false;

					// Remove entries that were deleted from all pending structures
					if (filtered.removed?.length) {
						const removedIds = new Set<string | number | bigint>();
						for (const removed of filtered.removed) {
							const id = indexerTypes.toId(
								this.indexByResolver(removed.__indexed),
							).primitive;
							removedIds.add(id);
						}
						const matchedRemovedIds = new Set<string | number | bigint>();
						for (const [_peer, entry] of peerBufferMap) {
							if (entry.buffer.length === 0) {
								continue;
							}
							entry.buffer = entry.buffer.filter((x) => {
								const id = indexerTypes.toId(
									this.indexByResolver(x.indexed),
								).primitive;
								if (removedIds.has(id)) {
									matchedRemovedIds.add(id);
									indexedPlaceholders?.delete(id);
									return false;
								}
								return true;
							});
						}
						if (matchedRemovedIds.size > 0) {
							hasRelevantChange = true;
						}
					}

					// Add new entries per strategy (sorted-only)
					if (filtered.added?.length) {
						let buf = peerBufferMap.get(localHash);
						if (!buf) {
							const created: {
								kept: number;
								buffer: BufferedResult<
									types.ResultTypeFromRequest<R, T, I> | I,
									I
								>[];
							} = { kept: 0, buffer: [] };
							peerBufferMap.set(localHash, created);
							buf = created;
						}
						const filterIndex = hasQueryFiltersForUpdates
							? await createUpdateFilterIndex()
							: undefined;
						for (const added of filtered.added) {
							const addedValue = added as WithContext<T> &
								Partial<WithIndexed<T, I>>;
							const indexedCandidate = await toIndexedWithContext(addedValue);
							if (filterIndex) {
								await filterIndex.drop();
								await filterIndex.start();
								await filterIndex.put(indexedCandidate);
								const matches =
									(
										await filterIndex
											.iterate(
												{
													query: queryFiltersForUpdates,
													sort: queryRequestCoerced.sort,
												},
												{ reference: true, shape: undefined },
											)
											.next(1)
									).length > 0;
								if (!matches) {
									continue;
								}
							}
							const indexId = indexerTypes.toId(
								this.indexByResolver(indexedCandidate),
							);
							const id = indexId.primitive;
							const existingIndexed = indexedPlaceholders?.get(id);
							if (existingIndexed) {
								if (resolve) {
									existingIndexed.value = added as any;
									existingIndexed.context = added.__context;
									existingIndexed.from = this.node.identity.publicKey;
									existingIndexed.indexed = indexedCandidate;
									indexedPlaceholders?.delete(id);
								}
								continue;
							}
							if (visited.has(id)) continue; // already presented
							const wasLate = isLateResult(indexedCandidate);
							if (wasLate) {
								notifyLateResults?.(1, this.node.identity.publicKey, [
									{
										indexed: indexedCandidate,
										context: added.__context,
										from: this.node.identity.publicKey,
										value: resolve ? (added as any) : indexedCandidate,
									},
								]);
								if (outOfOrderMode === "drop") {
									continue;
								}
							}
							visited.add(id);
							const valueForBuffer = resolve
								? (added as any)
								: indexedCandidate;
							const placeholder = {
								value: valueForBuffer,
								context: added.__context,
								from: this.node.identity.publicKey,
								indexed: indexedCandidate,
							};
							buf.buffer.push(placeholder);
							if (!resolve) {
								ensureIndexedPlaceholders().set(id, placeholder);
							}
							await this._resumableIterators.markYielded(
								queryRequestCoerced.idString,
								[indexId],
							);
							hasRelevantChange = true;
						}
					}

					if (hasRelevantChange) {
						runNotify("change");
						if (!pendingBatchReason) {
							pendingBatchReason = "change";
						}
						signalUpdate();
					}
				}
				signalUpdate();
			};
			const onChange = (evt: CustomEvent<DocumentsChange<T, I>>) => {
				const task = pendingUpdateProcessing.then(() => processChange(evt));
				pendingUpdateProcessing = task.catch((error) => {
					warn("Failed to process iterator update", error);
				});
				return task;
			};

			this.documentEvents.addEventListener("change", onChange);
			updatesCleanup = () => {
				this.documentEvents.removeEventListener("change", onChange);
			};
			const cleanupDefaultUpdates = cleanup;
			cleanup = () => {
				updatesCleanup?.();
				return cleanupDefaultUpdates();
			};
		}

		const remoteConfig =
			options && typeof options.remote === "object"
				? options.remote
				: undefined;
		const remoteWaitPolicy =
			remoteConfig && typeof remoteConfig.wait === "object"
				? remoteConfig.wait
				: undefined;
		const remoteWaitBehavior: WaitBehavior =
			remoteWaitPolicy?.behavior ?? "keep-open";
		const keepRemoteWaitOpen =
			!!remoteConfig?.wait && remoteWaitBehavior === "keep-open";
		let fetchLateJoinPeers = async (
			_candidateHashes?: Iterable<string>,
			_candidateKeys?: Map<string, PublicSignKey>,
		) => false;

		if (keepRemoteWaitOpen) {
			// was used to account for missed results when a peer joins; omitted in this minimal handler

			updateDeferred = pDefer<void>();
			const lateJoinFetchesInFlight = new Set<string>();
			const shouldIgnoreLateJoinFetchError = (error: unknown) => {
				if (
					this.closed ||
					ensureController().signal.aborted ||
					error instanceof ClosedError ||
					error instanceof AbortError
				) {
					return true;
				}
				return (
					error instanceof Error &&
					error.message.trim().toLowerCase() === "closed"
				);
			};

			fetchLateJoinPeers = async (
				candidateHashes?: Iterable<string>,
				candidateKeys?: Map<string, PublicSignKey>,
			) => {
				if (totalFetchedCounter === 0) {
					return false;
				}
				if (this.closed || ensureController().signal.aborted) {
					return false;
				}

				if (done) {
					unsetDone();
				}

				const selfHash = this.node.identity.publicKey.hashcode();
				const knownCandidateKeys = candidateKeys
					? new Map(candidateKeys)
					: new Map<string, PublicSignKey>();
				let hashes: string[];
				try {
					hashes = candidateHashes
						? [...candidateHashes]
						: [...(await this._log.getReplicators()).keys()];
				} catch (error) {
					if (shouldIgnoreLateJoinFetchError(error)) {
						return false;
					}
					throw error;
				}
				let missing = hashes.filter((hash) => {
					if (hash === selfHash) return false;
					if (peerBufferMap.has(hash)) return false;
					if (fetchedFirstForRemote!.has(hash)) return false;
					if (lateJoinFetchesInFlight.has(hash)) return false;
					return true;
				});
				if (missing.length === 0 && !candidateHashes) {
					const connectedPeers = (this.node.services.pubsub as any)?.peers as
						| Map<string, unknown>
						| undefined;
					if (connectedPeers?.size) {
						const connectedCandidates = [...connectedPeers.keys()].filter(
							(hash) =>
								hash !== selfHash &&
								!hashes.includes(hash) &&
								!peerBufferMap.has(hash) &&
								!fetchedFirstForRemote!.has(hash) &&
								!lateJoinFetchesInFlight.has(hash),
						);
						if (connectedCandidates.length > 0) {
							const discovered = await Promise.all(
								connectedCandidates.slice(0, 8).map(async (hash) => {
									const pk = await this.node.services.pubsub.getPublicKey(hash);
									if (!pk) {
										return undefined;
									}
									try {
										await this._log.waitForReplicator(pk, {
											signal: ensureController().signal,
											eager: true,
											timeout: 250,
										});
										knownCandidateKeys.set(hash, pk);
										return hash;
									} catch {
										return undefined;
									}
								}),
							);
							missing = discovered.filter((hash): hash is string => !!hash);
						}
					}
				}
				if (missing.length === 0) {
					return false;
				}

				missing.forEach((hash) => lateJoinFetchesInFlight.add(hash));
				joinFetchesInFlight += missing.length;

				try {
					const unresolved = missing.filter((hash) => {
						if (peerBufferMap.has(hash)) return false;
						if (fetchedFirstForRemote!.has(hash)) return false;
						return true;
					});

					if (unresolved.length === 0) {
						return false;
					}

					const lateJoinFetchPromise = trackFetch(
						fetchFirstFrom(
							totalFetchedCounter,
							unresolved,
							fetchedFirstForRemote,
							(error) => {
								// A failed peer stays marked as fetched, so join handling
								// does not ask it again. Record the failure whichever
								// caller (a join, pending() or next()) started this fetch.
								if (!shouldIgnoreLateJoinFetchError(error)) {
									recordDetachedFailure(error);
								}
							},
						),
					);
					try {
						await lateJoinFetchPromise;
					} catch (error) {
						if (shouldIgnoreLateJoinFetchError(error)) {
							return false;
						}
						throw error;
					}
					for (const hash of unresolved) {
						if (!peerBufferMap.has(hash)) {
							fetchedFirstForRemote?.delete(hash);
						}
					}

					if (onLateResultsQueue || onLateResultsDrop) {
						for (const hash of unresolved) {
							const pending = peerBufferMap.get(hash)?.buffer;
							if (!pending || pending.length === 0) {
								continue;
							}

							const peer = knownCandidateKeys.get(hash);
							if (lastDeliveredIndexed) {
								const delivered = lastDeliveredIndexed;
								const lateItems = pending.filter(
									(item) => compareIndexed(item.indexed, delivered) < 0,
								);
								if (lateItems.length > 0) {
									notifyLateResults?.(lateItems.length, peer, lateItems);
								}
							} else {
								notifyLateResults?.(pending.length, peer, pending);
							}
						}
					}

					if (!pendingBatchReason) {
						pendingBatchReason = "join";
					}
					signalUpdate("join");
					return true;
				} finally {
					missing.forEach((hash) => lateJoinFetchesInFlight.delete(hash));
					joinFetchesInFlight -= missing.length;
				}
			};

			const waitForTime = remoteWaitPolicy?.timeout;

			const prevMaybeSetDone = maybeSetDone;
			maybeSetDone = () => {
				prevMaybeSetDone();
				if (done) signalUpdate(); // break deferred waits
			};

			let joinTimeoutId =
				waitForTime &&
				setTimeout(() => {
					signalUpdate();
				}, waitForTime);
			ensureController().signal.addEventListener("abort", () => signalUpdate());
			fetchedFirstForRemote = new Set<string>();
			joinListener = this.createReplicatorJoinListener({
				signal: ensureController().signal,
				eager: remoteConfig?.reach?.eager,
				onPeer: async (pk) => {
					if (done) return;
					const hash = pk.hashcode();
					try {
						await fetchLateJoinPeers([hash], new Map([[hash, pk]]));
					} catch (error) {
						// No read awaits this fetch: report a strict failure through
						// the next read instead of leaking a rejection.
						if (isStrictPeer(hash)) {
							recordDetachedFailure(error);
						} else {
							warn("Failed to query joining peer", error);
						}
					}
				},
			});
			const cleanupDefault = cleanup;
			cleanup = () => {
				joinListener && joinListener();
				joinTimeoutId && clearTimeout(joinTimeoutId);
				updateDeferred?.resolve();
				updateDeferred = undefined;
				return cleanupDefault();
			};
		}

		if (keepOpen) {
			const prevMaybeSetDone = maybeSetDone;
			maybeSetDone = () => {
				if (drain) {
					prevMaybeSetDone();
				}
			};
		}
		const remoteWaitActive = keepRemoteWaitOpen;

		// While the local cursor still has rows kept, the next collect reads more
		// of them, so a drain loop has nothing to wait for. Waiting anyway can
		// block until a peer joins or the iterator closes, because the join-wait
		// timer resolves only one wait. The cursor must also still exist: the
		// next collect skips a cursor that is gone, so the loop would spin.
		const localCursorHasRows = () =>
			(peerBufferMap.get(this.node.identity.publicKey.hashcode())?.kept ?? 0) >
				0 && this._resumableIterators.has(queryRequestCoerced.idString);

		const waitForUpdateAndResetDeferred = async () => {
			if (remoteWaitActive) {
				if (localCursorHasRows()) {
					return;
				}
				// wait until: join fetch adds results, cleanup runs, or the join-wait times out
				await _waitForUpdate();

				// re-arm the deferred for the next cycle (only if joining is enabled and we're not done)
				if (updateDeferred && !doneFn()) {
					updateDeferred = pDefer<void>();
				}
			}
		};

		if (outerSignal) {
			outerAbortListener = () => {
				void close();
			};
			outerSignal.addEventListener("abort", outerAbortListener, { once: true });
			if (outerSignal.aborted) {
				void close();
			}
		}

		return {
			close,
			next,
			done: doneFn,
			pending: async () => {
				const countPending = () => {
					let total = 0;
					for (const buffer of peerBufferMap.values()) {
						total += buffer.kept + buffer.buffer.length;
					}
					return total;
				};

				try {
					let pendingTotal = countPending();
					if (remoteWaitActive && first) {
						if (pendingTotal === 0) {
							await fetchLateJoinPeers();
							pendingTotal = countPending();
						}

						const shouldPrimePending =
							!done &&
							keepRemoteAlive &&
							(!pushUpdates || !first) &&
							pendingTotal === 0 &&
							joinFetchesInFlight === 0;
						if (shouldPrimePending && fetchesInFlight === 0) {
							const primePending = fetchAtLeast(1).catch((error) => {
								warn("Failed to prime keep-open iterator pending state", error);
							});
							if (remoteWaitActive) {
								await Promise.race([primePending, waitForAnyUpdate()]);
							} else {
								await primePending;
							}
						}
						return countPending();
					}

					await fetchPromise;
					pendingTotal = countPending();
					// In push-update mode, remotes will stream new results proactively.
					// After the iterator has been primed (`first === true`), calling
					// `fetchAtLeast(1)` from `pending()` can double-count by pulling from
					// the remote iterator while we also have pushed results buffered locally.
					//
					// In keep-open remote-wait mode, we also avoid starting another remote
					// collect while a late-join fetch is already in flight or when we already
					// have buffered results to report. This keeps `pending()` observational
					// enough to avoid starving late joins behind unrelated long-poll collects,
					// while preserving the existing "pull one more" behavior when there is
					// nothing buffered yet.
					const shouldPrimePending =
						!done &&
						keepRemoteAlive &&
						(!pushUpdates || !first) &&
						pendingTotal === 0 &&
						!(remoteWaitActive && first && joinFetchesInFlight > 0);
					if (shouldPrimePending) {
						await fetchAtLeast(1);
					}
				} catch (error) {
					warn("Failed to refresh iterator pending state", error);
				}

				return countPending();
			},
			all: async () => {
				drain = true;
				const drainBatchSize = replicate ? 1000 : 100;
				let result: ValueTypeFromRequest<Resolve, T, I>[] = [];
				let c = 0;
				try {
					while (doneFn() !== true) {
						let batch = await next(drainBatchSize);
						c += batch.length;
						if (c > WARNING_WHEN_ITERATING_FOR_MORE_THAN) {
							warn(
								"Iterating for more than " +
									WARNING_WHEN_ITERATING_FOR_MORE_THAN +
									" results",
							);
						}
						if (batch.length > 0) {
							result.push(...batch);
							continue;
						}
						await waitForUpdateAndResetDeferred();
					}
					return result;
				} finally {
					await close();
				}
			},
			first: async () => {
				try {
					if (doneFn()) {
						return undefined;
					}
					let batch = await next(1);
					return batch[0];
				} finally {
					await close();
				}
			},
			[Symbol.asyncIterator]: async function* () {
				drain = true;
				const drainBatchSize = replicate ? 1000 : 100;
				let c = 0;
				try {
					while (doneFn() !== true) {
						const batch = await next(drainBatchSize);
						c += batch.length;
						if (c > WARNING_WHEN_ITERATING_FOR_MORE_THAN) {
							warn(
								"Iterating for more than " +
									WARNING_WHEN_ITERATING_FOR_MORE_THAN +
									" results",
							);
						}
						for (const entry of batch) {
							yield entry;
						}
						await waitForUpdateAndResetDeferred();
					}
				} finally {
					await close();
				}
			},
		};
	}

	public async updateResults<R extends boolean, RT = R extends true ? T : I>(
		into: WithContext<RT>[],
		change: {
			added?: WithContext<T>[] | WithContext<I>[];
			removed?: WithContext<T>[] | WithContext<I>[];
		},
		query: QueryLike,
		resolve: R,
	): Promise<WithContext<RT>[]> {
		let intoIndexable: WithContext<I>[];
		if (into.length > 0) {
			if (resolve && into[0] instanceof this.documentType === false) {
				throw new Error(
					"Expecting 'into' to be of type " + this.documentType.name,
				);
			} else if (!resolve && into[0] instanceof this.indexedType === false) {
				throw new Error(
					"Expecting 'into' to be of type " + this.indexedType.name,
				);
			}

			if (resolve) {
				intoIndexable = await Promise.all(
					into.map(async (x) => {
						const transformed = await this.transformer(x as T, x.__context);
						return coerceWithContext(transformed, x.__context);
					}),
				);
			} else {
				intoIndexable = into as any as WithContext<I>[];
			}
		} else {
			intoIndexable = [];
		}

		const temporaryIndex = new HashmapIndex<WithContext<I>>();
		await temporaryIndex.init({
			schema: this.wrappedIndexedType,
			indexBy: this.indexBy,
			nested: this.nestedProperties,
		});
		await temporaryIndex.start();
		for (const value of intoIndexable) {
			temporaryIndex.put(value);
		}

		let anyChange = false;
		if (change.added && change.added.length > 0) {
			for (const added of change.added) {
				const indexed =
					added instanceof this.documentType
						? coerceWithContext(
								await this.transformer(added as T, added.__context),
								added.__context,
							)
						: (added as WithContext<I>);
				temporaryIndex.put(indexed);
				anyChange = true;
			}
		}
		if (change.removed && change.removed.length > 0) {
			for (const removed of change.removed) {
				const indexed =
					removed instanceof this.documentType
						? await this.transformer(removed as T, removed.__context)
						: (removed as WithContext<I>);
				const id = indexerTypes.toId(this.indexByResolver(indexed)).primitive;
				const deleted = await temporaryIndex.del({
					query: [indexerTypes.getMatcher(this.indexBy, id)],
				});

				if (deleted.length > 0) {
					anyChange = true;
				}
			}
		}

		if (!anyChange) {
			return into;
		}

		let all = await temporaryIndex
			.iterate(
				{
					query: indexerTypes.toQuery(query.query),
					sort: indexerTypes.toSort(query.sort),
				},
				{ reference: true, shape: undefined },
			)
			.all();

		if (resolve) {
			return (
				await Promise.all(
					all.map(async ({ id, value }) => {
						return this.resolveDocument({
							indexed: value,
							head: value.__context.head,
							id: id.primitive,
						}).then((resolved) => {
							if (resolved) {
								return coerceWithContext(resolved.value, value.__context) as RT;
							}
							return undefined;
						});
					}),
				)
			).filter((x) => !!x) as WithContext<RT>[];
		}
		return all.map((x) => x.value) as any as WithContext<RT>[];
	}

	/**
	 * Resolve the primary key for a document or indexed representation using the configured indexBy fields.
	 * Useful when consumers need a stable id without assuming a specific property name exists.
	 */
	public resolveId(
		value:
			| ValueTypeFromRequest<any, T, I>
			| WithContext<I>
			| WithIndexedContext<T, I>
			| WithIndexed<T, I>
			| I,
	): indexerTypes.IdKey {
		let candidate: any = value;
		if (candidate && typeof candidate === "object") {
			if ("__indexed" in candidate && candidate.__indexed) {
				candidate = candidate.__indexed;
			}
		}

		const resolved = this.indexByResolver(candidate);
		return indexerTypes.toId(resolved);
	}

	public async waitFor(
		other: PeerRefs,
		options?: {
			seek?: "any" | "present";
			signal?: AbortSignal;
			timeout?: number;
		},
	): Promise<string[]> {
		// A document index and its SharedLog use separate RPC topics. Establish
		// both before polling the replication index; otherwise a late-connected
		// peer can be ready for queries while its replication-info session has
		// never opened.
		const reusableOther =
			typeof (other as IterableIterator<PeerRef>).next === "function"
				? [...(other as IterableIterator<PeerRef>)]
				: other;
		const waitController = new AbortController();
		const waitOptions = {
			...options,
			signal: options?.signal
				? AbortSignal.any([options.signal, waitController.signal])
				: waitController.signal,
		};
		let hashes: string[];
		try {
			const [logHashes, indexHashes] = await Promise.all([
				this._log.waitFor(reusableOther, waitOptions),
				super.waitFor(reusableOther, waitOptions),
			]);
			const logPeers = new Set(logHashes);
			hashes = indexHashes.filter((hash) => logPeers.has(hash));
		} finally {
			// If either topic wait rejects, retire the sibling's listeners/polling.
			waitController.abort();
		}
		for (const key of hashes) {
			await waitFor(
				async () =>
					(await this._log.replicationIndex.count({ query: { hash: key } })) >
					0,
				options,
			);
		}
		return hashes;
	}
}
