import { deserialize, serialize } from "@dao-xyz/borsh";
import * as types from "@peerbit/indexer-interface";
import { logger as loggerFn } from "@peerbit/logger";
import { equals } from "uint8arrays";

const logger = loggerFn("peerbit:indexer:simple");
const warn = logger.newScope("warn");

const normalizeIteratorAmount = (amount: number) => {
	if (amount === Infinity) {
		return amount;
	}
	return Number.isFinite(amount) ? Math.max(0, Math.floor(amount)) : 0;
};

const getBatchFromResults = <T extends Record<string, any>>(
	results: types.IndexedValue<T>[],
	wantedSize: number,
	/* properties: types.IteratorBatchProperties */
) => {
	const batch: types.IndexedValue<T>[] = [];
	if (wantedSize <= 0) {
		return batch;
	}
	/* let size = 0; */
	for (const result of results) {
		batch.push(result);
		/* 	size += types.extractFieldValue<number>(result, properties.sizeProperty);
			if (size > properties.maxSize) {
				break;
			} */
		if (wantedSize <= batch.length) {
			break;
		}
	}
	results.splice(0, batch.length);
	return batch;
};
const cloneResults = <T>(
	indexed: types.IndexedValue<T>[],
	schema: any,
): types.IndexedValue<T>[] => {
	return indexed.map((x) => {
		return { id: x.id, value: deserialize(serialize(x.value), schema) };
	});
};

export class HashmapIndex<T extends Record<string, any>, NestedType = any>
	implements types.Index<T, NestedType>
{
	private state: "closed" | "open" | "closing" = "closed";
	private _index!: Map<string | bigint | number, types.IndexedValue<T>>;

	private indexByArr!: string[];
	private properties!: types.IndexEngineInitProperties<T, NestedType>;
	private keyScanGeneration: symbol | undefined;
	// Do not reset at init/start: an older asynchronous delete may still settle.
	private keyScanMutations = 0;

	private beginKeyMutation() {
		// Allocate a new token only when a scan starts, not on every write.
		this.keyScanGeneration = undefined;
		this.keyScanMutations++;
	}

	private closedIterator<
		S extends types.Shape | undefined,
	>(): types.IndexIterator<T, S> {
		return {
			all: async () => [],
			next: async () => [],
			done: () => true,
			pending: async () => 0,
			close: async () => undefined,
		};
	}

	private assertOpen() {
		if (this.state !== "open") {
			throw new types.NotStartedError();
		}
	}

	private isClosing() {
		return this.state === "closing";
	}

	init(properties: types.IndexEngineInitProperties<T, NestedType>) {
		this.beginKeyMutation();
		try {
			this.properties = properties;
			this._index = new Map();
			if (properties.indexBy) {
				this.indexByArr = Array.isArray(properties.indexBy)
					? properties.indexBy
					: [properties.indexBy];
			} else {
				const indexBy = types.getIdProperty(properties.schema);

				if (!indexBy) {
					throw new Error(
						"No indexBy property defined nor schema has a property decorated with `id({ type: '...' })`",
					);
				}

				this.indexByArr = indexBy;
			}

			return this;
		} finally {
			this.keyScanMutations--;
		}
	}

	async get(
		id: types.IdKey,
		_options?: { shape: types.Shape },
	): Promise<types.IndexedResult<T> | undefined> {
		if (this.isClosing()) {
			return;
		}
		this.assertOpen();
		const value = this._index.get(id.primitive);
		if (!value) {
			return;
		}
		return {
			id,
			value: value.value,
		};
	}

	getMany(ids: types.IdKey[]) {
		return Promise.all(ids.map((id) => this.get(id)));
	}

	put(value: T, id?: types.IdKey, _options?: { replace?: boolean }): void {
		if (this.isClosing()) {
			return;
		}
		this.assertOpen();
		this.beginKeyMutation();
		try {
			id = id ?? types.toId(types.extractFieldValue(value, this.indexByArr));
			this._index.set(id.primitive, { id, value });
		} finally {
			this.keyScanMutations--;
		}
	}

	putBatch(values: T[]): void {
		this.beginKeyMutation();
		try {
			for (const value of values) {
				const id = types.toId(types.extractFieldValue(value, this.indexByArr));
				this._index.set(id.primitive, { id, value });
			}
		} finally {
			this.keyScanMutations--;
		}
	}

	async del(query: types.DeleteOptions): Promise<types.IdKey[]> {
		if (this.isClosing()) {
			return [];
		}
		this.assertOpen();
		// Reserve before asynchronous predicates, including across stop/start.
		this.beginKeyMutation();
		try {
			const rows = this._index;
			const queryCoerced = types.toQuery(query.query);
			let deleted: types.IdKey[] = [];
			for (const doc of await this.queryAll(query)) {
				// A put can replace a row while the predicates are awaited. Delete a
				// row only while it is the stored value the predicates matched, with
				// no await between that check and the delete, and match a
				// replacement again. `init` replaces the whole map, and a delete that
				// spans it still removes by key, as before.
				let matched = doc;
				while (true) {
					const current = this._index.get(matched.id.primitive);
					if (!current) {
						break;
					}
					if (current === matched || this._index !== rows) {
						this._index.delete(current.id.primitive);
						deleted.push(current.id);
						break;
					}
					if (!(await this.matchesQuery(queryCoerced, current))) {
						break;
					}
					matched = current;
				}
			}
			return deleted;
		} finally {
			this.keyScanMutations--;
		}
	}

	scanKeyPrimitives({
		pageSize,
		signal,
	}: types.IndexKeyScanOptions): types.IndexKeyScan {
		if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > 4096) {
			throw new RangeError(
				"Key scan pageSize must be an integer from 1 to 4096",
			);
		}
		this.assertOpen();
		const generation = (this.keyScanGeneration ??= Symbol());
		let owner: HashmapIndex<T, NestedType> | undefined = this;
		let cursor: MapIterator<types.IdPrimitive> | undefined;
		let remaining = this._index.size;
		let terminal: Exclude<types.IndexKeyScanPage["status"], "more"> | undefined;
		const finish = (status: NonNullable<typeof terminal>) => {
			if (terminal) return;
			terminal = status;
			cursor = undefined;
			owner = undefined;
			signal?.removeEventListener("abort", onAbort);
		};
		const onAbort = () => finish("aborted");
		const checkOwner = () => {
			if (terminal) return;
			// Other listeners may suppress delivery of the shared abort event.
			if (signal?.aborted) finish("aborted");
			else if (owner!.state !== "open") finish("closed");
			else if (
				owner!.keyScanGeneration !== generation ||
				owner!.keyScanMutations
			)
				finish("invalidated");
		};
		if (signal?.aborted) finish("aborted");
		else if (this.keyScanMutations) finish("invalidated");
		else {
			cursor = this._index.keys();
			signal?.addEventListener("abort", onAbort, { once: true });
		}
		return {
			next: () => {
				checkOwner();
				if (terminal) return { status: terminal, keys: [] };
				const keys: types.IdPrimitive[] = [];
				try {
					while (keys.length < pageSize && remaining > 0) {
						const item = cursor!.next();
						if (item.done)
							throw new Error("Key scan ended before its captured size");
						keys.push(item.value);
						remaining--;
					}
					// No awaits or value/IdKey getters: only immutable Map primitives.
					checkOwner();
					if (terminal) return { status: terminal, keys: [] };
					if (remaining === 0) {
						finish("complete");
						return { status: "complete", keys };
					}
					return { status: "more", keys };
				} catch (error) {
					finish("failed");
					throw error;
				}
			},
			close: () => finish("closed"),
		};
	}

	getSize(): number | Promise<number> {
		if (this.isClosing()) {
			return 0;
		}
		this.assertOpen();
		return this._index.size;
	}

	persisted(): boolean {
		return false;
	}

	iterator() {
		if (this.isClosing()) {
			return new Map<
				string | bigint | number,
				types.IndexedValue<T>
			>().entries();
		}
		this.assertOpen();
		// return a iterator if key value pairs, where the value is the indexed record
		return this._index.entries();
	}

	start(): void | Promise<void> {
		if (this.state !== "open") this.keyScanGeneration = undefined;
		this.state = "open";
	}

	stop(): void | Promise<void> {
		if (this.state === "closed") {
			return;
		}
		this.keyScanGeneration = undefined;
		this.state = "closing";
		this.state = "closed";
	}

	drop() {
		this.beginKeyMutation();
		try {
			this.state = "closing";
			this._index.clear();
			this.state = "closed";
		} finally {
			this.keyScanMutations--;
		}
		/* for (const subindex of this.subIndices) {
			subindex[1].clear()
		} */
	}

	/* 	subindex(name: string): types.IndexEngine<any> {
	
			const subIndex = new HashmapIndexEngine();
			this.subIndices.set(name, subIndex);
			return subIndex;
		}
	 */

	async sum(query: types.SumOptions): Promise<number | bigint> {
		if (this.isClosing()) {
			return 0;
		}
		this.assertOpen();
		let sum: undefined | number | bigint = undefined;
		outer: for (const doc of await this.queryAll(query)) {
			let value: any = doc.value;
			for (const path of Array.isArray(query.key) ? query.key : [query.key]) {
				value = value[path];
				if (!value) {
					continue outer;
				}
			}

			if (typeof value === "number") {
				sum = ((sum as unknown as number) || 0) + value;
			} else if (typeof value === "bigint") {
				sum = ((sum as unknown as bigint) || 0n) + value;
			}
		}
		return sum != null ? sum : 0;
	}

	async count(query: types.CountOptions): Promise<number> {
		if (this.isClosing()) {
			return 0;
		}
		this.assertOpen();
		return (await this.queryAll(query)).length;
	}

	private async queryAll(
		query?:
			| types.IterateOptions
			| types.DeleteOptions
			| types.CountOptions
			| types.SumOptions,
	): Promise<types.IndexedValue<T>[]> {
		const queryCoerced = types.toQuery(query?.query);
		const directResults = this.getDirectResults(queryCoerced);
		if (directResults) {
			// The id lookup is the whole query when it is the only predicate.
			if (queryCoerced.length === 1) {
				return directResults;
			}
			const results: types.IndexedValue<T>[] = [];
			for (const doc of directResults) {
				if (await this.matchesQuery(queryCoerced, doc)) {
					results.push(doc);
				}
			}
			return results;
		}

		// Handle query normally
		return this._queryDocuments((doc) => this.matchesQuery(queryCoerced, doc));
	}

	/**
	 * The rows a query can match when one of its predicates matches the id
	 * exactly: at most the row stored under that id. The other predicates are not
	 * evaluated here.
	 */
	private getDirectResults(
		queryCoerced: types.Query[],
	): types.IndexedValue<T>[] | undefined {
		for (const query of queryCoerced) {
			const id = this.getExactId(query);
			if (id !== undefined) {
				const doc = this._index.get(id);
				return doc ? [doc] : [];
			}
		}
	}

	private getExactId(query: types.Query): types.IdPrimitive | undefined {
		if (
			!(
				query instanceof types.ByteMatchQuery ||
				query instanceof types.StringMatch
			) ||
			!types.stringArraysEquals(query.key, this.indexByArr)
		) {
			return;
		}
		if (query instanceof types.ByteMatchQuery) {
			return types.toId(query.value).primitive;
		}
		if (
			query.method === types.StringMatchMethod.exact &&
			query.caseInsensitive === false
		) {
			return query.value;
		}
	}

	private async matchesQuery(
		queryCoerced: types.Query[],
		doc: types.IndexedValue<T>,
	): Promise<boolean> {
		let innerHits = new Map();
		for (const f of queryCoerced) {
			if (!(await this.handleQueryObject(f, doc.value, innerHits))) {
				return false;
			}
		}
		return true;
	}

	iterate<S extends types.Shape | undefined>(
		query?: types.IterateOptions,
		properties?: { shape?: S; reference?: boolean },
	): types.IndexIterator<T, S> {
		if (this.isClosing()) {
			return this.closedIterator<S>();
		}
		this.assertOpen();
		const sort = query?.sort
			? Array.isArray(query.sort)
				? query.sort
				: [query.sort]
			: [];
		return query?.consistency === "weak" && sort.length === 0
			? this.weakUnsortedIterator(query, properties)
			: this.snapshotIterator(query, properties, sort);
	}

	private snapshotIterator<S extends types.Shape | undefined>(
		query: types.IterateOptions | undefined,
		properties: { shape?: S; reference?: boolean } | undefined,
		sort: types.Sort[],
	): types.IndexIterator<T, S> {
		let done: boolean | undefined = undefined;
		let queue:
			| {
					arr: types.IndexedValue<T>[];
					reference: boolean | undefined;
			  }
			| undefined = undefined;
		const fetch = async (
			n: number,
		): Promise<types.IndexedResults<types.ReturnTypeFromShape<T, S>>> => {
			if (this.isClosing()) {
				done = true;
				queue = undefined;
				return [];
			}
			this.assertOpen();
			if (!queue && !done) {
				const indexedDocuments = await this.queryAll(query);
				if (indexedDocuments.length > 1 && sort.length > 0) {
					indexedDocuments.sort((a, b) =>
						types.extractSortCompare(a.value, b.value, sort, undefined, {
							a: a.id,
							b: b.id,
						}),
					);
				}

				if (indexedDocuments.length > 0) {
					queue = {
						arr: indexedDocuments,
						reference: properties?.reference,
					}; // cache resulst not returned
					done = false;
				} else {
					done = true;
				}
			}
			if (queue && queue.arr.length <= n) {
				done = true;
			}

			if (!queue) {
				return [];
			}

			const wantedSize = normalizeIteratorAmount(n);
			const batch = getBatchFromResults<T>(
				queue.arr,
				wantedSize,
				/* this.properties.iterator.batch */
			);
			if (queue.arr.length === 0) {
				done = true;
			}

			return (
				queue.reference ? batch : cloneResults(batch, this.properties.schema)
			) as types.IndexedResults<types.ReturnTypeFromShape<T, S>>;
		};

		// TODO dont leak kept if canRead is defined, or return something random

		/* return {
			kept: indexedDocuments.length,
			results: (properties?.reference
				? batch
				: cloneResults(batch, this.properties.schema)) as any, // TODO fix this type,
		}; */

		return {
			all: async () => {
				const results = await fetch(Infinity);
				return results;
			},
			next: (n: number) => fetch(n),
			done: () => (this.isClosing() ? true : done),
			pending: async () => {
				if (this.isClosing()) {
					done = true;
					queue = undefined;
					return 0;
				}
				this.assertOpen();
				if (done == null) {
					await fetch(0);
				}
				return done ? 0 : (queue?.arr.length ?? 0);
			},
			close: () => {
				done = true;
				queue = undefined;
			},
		};
	}

	private weakUnsortedIterator<S extends types.Shape | undefined>(
		query: types.IterateOptions | undefined,
		properties: { shape?: S; reference?: boolean } | undefined,
	): types.IndexIterator<T, S> {
		const queryCoerced = types.toQuery(query?.query);
		let done: boolean | undefined;
		let closed = false;
		let cursor: Iterator<types.IndexedValue<T>> | undefined;
		let remainingRaw: number | undefined;
		let sourceExhausted = false;
		const buffered: types.IndexedValue<T>[] = [];

		const initialize = () => {
			if (cursor) {
				return;
			}
			const directResults = this.getDirectResults(queryCoerced);
			const source = directResults ?? this._index.values();
			cursor = source[Symbol.iterator]();
			remainingRaw = directResults?.length ?? this._index.size;
			done = false;
		};

		// A forward Map cursor is live under mutation. Cap raw reads at the size
		// observed when iteration starts so appended rows cannot create an
		// unbounded tail. Unvisited deletes can disappear and replacements can be
		// observed. This path is explicit opt-in; the default iterator retains the
		// eager snapshot behavior above.
		const nextSourceMatch = async (): Promise<
			types.IndexedValue<T> | undefined
		> => {
			while (!closed && !sourceExhausted && remainingRaw! > 0) {
				const activeCursor = cursor;
				if (!activeCursor) {
					sourceExhausted = true;
					remainingRaw = 0;
					return;
				}
				const next = activeCursor.next();
				if (next.done) {
					sourceExhausted = true;
					remainingRaw = 0;
					return;
				}
				remainingRaw = remainingRaw! - 1;
				const matches = await this.matchesQuery(queryCoerced, next.value);
				if (remainingRaw === 0) {
					sourceExhausted = true;
				}
				if (closed) {
					return;
				}
				if (matches) {
					return next.value;
				}
			}
			if (!closed) {
				sourceExhausted = true;
			}
		};

		const refreshDone = () => {
			done = sourceExhausted && buffered.length === 0;
		};

		const fetch = async (
			n: number,
		): Promise<types.IndexedResults<types.ReturnTypeFromShape<T, S>>> => {
			if (this.isClosing()) {
				done = true;
				closed = true;
				sourceExhausted = true;
				remainingRaw = 0;
				cursor = undefined;
				buffered.length = 0;
				return [];
			}
			this.assertOpen();
			if (closed || done) {
				return [];
			}

			const wantedSize = normalizeIteratorAmount(n);
			if (wantedSize === 0) {
				return [];
			}
			initialize();

			const batch = getBatchFromResults(buffered, wantedSize);
			while (batch.length < wantedSize) {
				const next = await nextSourceMatch();
				if (closed) {
					return [];
				}
				if (!next) {
					break;
				}
				batch.push(next);
			}
			if (closed) {
				return [];
			}

			refreshDone();

			return (
				properties?.reference
					? batch
					: cloneResults(batch, this.properties.schema)
			) as types.IndexedResults<types.ReturnTypeFromShape<T, S>>;
		};

		const pending = async () => {
			if (this.isClosing()) {
				done = true;
				closed = true;
				sourceExhausted = true;
				remainingRaw = 0;
				cursor = undefined;
				buffered.length = 0;
				return 0;
			}
			this.assertOpen();
			if (closed || done) {
				return 0;
			}
			initialize();
			while (!sourceExhausted) {
				const next = await nextSourceMatch();
				if (closed) {
					return 0;
				}
				if (next) {
					buffered.push(next);
				}
			}
			if (closed) {
				return 0;
			}
			refreshDone();
			return buffered.length;
		};

		return {
			all: () => fetch(Infinity),
			next: fetch,
			done: () => (this.isClosing() ? true : done),
			pending,
			close: () => {
				closed = true;
				done = true;
				sourceExhausted = true;
				remainingRaw = 0;
				cursor = undefined;
				buffered.length = 0;
			},
		};
	}

	private async handleFieldQuery(
		f: types.StateFieldQuery,
		obj: any,
		skipKeys: number,
		innerHits: Map<string, any[] | false>,
		buildInnerHits = true,
	): Promise<boolean | undefined> {
		// this clause is needed if we have a field that is of type [][] (we will recursively go through each subarray)

		const handleArrayResults = async (
			path: string[],
			obj: any[] | Uint8Array,
			skipKeys: number,
		): Promise<boolean> => {
			const pathKey = buildInnerHits ? path.join(".") : undefined;
			const innerHitsValeu = pathKey ? innerHits.get(pathKey) : undefined;
			if (pathKey && innerHitsValeu === false) {
				return false;
			}

			const fromInnerHits = pathKey;
			const objArr =
				fromInnerHits && innerHitsValeu && (innerHitsValeu as []).length > 0
					? (innerHitsValeu as any[])
					: obj; // we already have iterated over this array before, we will just go over the hits from the last iteration
			let newInnerHits: any[] | undefined = fromInnerHits ? [] : undefined;
			for (const element of objArr!) {
				if (await this.handleFieldQuery(f, element, skipKeys, innerHits)) {
					if (!buildInnerHits) {
						return true;
					}
					newInnerHits!.push(element);
				}
			}
			if (!fromInnerHits) {
				return false;
			}

			if (newInnerHits!.length === 0) {
				innerHits.set(pathKey!, false);
				return false;
			}

			innerHits.set(pathKey!, newInnerHits!);
			return true;
		};

		if (
			Array.isArray(obj) ||
			(obj instanceof Uint8Array && f instanceof types.ByteMatchQuery === false)
		) {
			return handleArrayResults(f.key, obj, skipKeys);
		}

		// Resolve the field from the key path. If we reach an array or nested Document store,
		// then do a recursive call or a search to look into them
		for (let i = skipKeys; i < f.key.length; i++) {
			obj = obj[f.key[i]];
			if (
				Array.isArray(obj) ||
				(obj instanceof Uint8Array &&
					f instanceof types.ByteMatchQuery === false)
			) {
				return handleArrayResults(f.key.slice(0, i + 1), obj, i + 1);
			}
			if (this.properties.nested?.match(obj)) {
				const queryCloned = f.clone();
				queryCloned.key.splice(0, i + 1); // remove key path until the document store
				const results = await this.properties.nested.iterate(obj, {
					query: [queryCloned],
				});
				return results.length > 0 ? true : false; // TODO return INNER HITS?
			}
		}

		if (f instanceof types.IsNull) {
			if (obj == null) {
				return true;
			}
			return false;
		}

		if (obj == null) {
			return undefined;
		}

		//  When we reach here, the field value (obj) is comparable
		if (f instanceof types.StringMatch) {
			let compare = f.value;
			if (f.caseInsensitive) {
				compare = compare.toLowerCase();
			}

			if (this.handleStringMatch(f, compare, obj)) {
				return true;
			}
			return false;
		} else if (f instanceof types.ByteMatchQuery) {
			if (obj instanceof Uint8Array === false) {
				if (types.stringArraysEquals(f.key, this.indexByArr)) {
					return f.valueString === obj;
				}
				return false;
			}
			return equals(obj as Uint8Array, f.value);
		} else if (f instanceof types.IntegerCompare) {
			const value: bigint | number = obj as any as bigint | number;

			if (typeof value !== "bigint" && typeof value !== "number") {
				return false;
			}
			return types.compare(value, f.compare, f.value.value);
		} else if (f instanceof types.BoolQuery) {
			return obj === f.value; // true/false
		}
		warn("Unsupported query type: " + f.constructor.name);
		return false;
	}

	private async handleQueryObject(
		f: types.Query,
		value: Record<string, any> | T,
		innerHits: Map<string, any[]>,
		skipKeys = 0,
	): Promise<{ result: true; innerHits: any[] } | boolean | undefined> {
		if (f instanceof types.StateFieldQuery) {
			return this.handleFieldQuery(f, value as T, skipKeys, innerHits);
		} else if (f instanceof types.Nested) {
			// TODO experimental
			// assume field valua is of array type and iterate over each object and match its parts
			let arr = value;

			// we skip the first element as it is the root objec
			for (let i = skipKeys; i < f.path.length; i++) {
				arr = arr[f.path[i]];
			}

			if (!Array.isArray(arr)) {
				throw new Error("Nested field is not an array");
			}

			const newSkipKeys = skipKeys + f.path.length;
			outer: for (const element of arr) {
				for (const query of f.query) {
					if (
						!(await this.handleQueryObject(
							query,
							element,
							innerHits,
							newSkipKeys,
						))
					) {
						continue outer;
					}
				}
				return true;
			}
			return false; // TODO test this codepath
		} else if (f instanceof types.LogicalQuery) {
			if (f instanceof types.And) {
				for (const and of f.and) {
					const ret = await this.handleQueryObject(
						and,
						value,
						innerHits,
						skipKeys,
					);
					if (!ret) {
						return ret;
					}
				}
				return true;
			}

			if (f instanceof types.Or) {
				for (const or of f.or) {
					const innerHits = new Map(); // in an Or context we isolate each nested hits so we can hit against multiple features independently
					const ret = await this.handleQueryObject(
						or,
						value,
						innerHits,
						skipKeys,
					);
					if (ret === true) {
						return true;
					} else if (ret === undefined) {
						return undefined;
					}
				}
				return false;
			}
			if (f instanceof types.Not) {
				const ret = await this.handleQueryObject(
					f.not,
					value,
					innerHits,
					skipKeys,
				);
				if (ret === undefined) {
					return undefined;
				}
				return !ret;
			}
		}

		logger("Unsupported query type: " + f.constructor.name);
		return false;
	}

	private handleStringMatch(f: types.StringMatch, compare: string, fv: string) {
		if (typeof fv !== "string") {
			return false;
		}
		if (f.caseInsensitive) {
			fv = fv.toLowerCase();
		}
		if (f.method === types.StringMatchMethod.exact) {
			return fv === compare;
		}
		if (f.method === types.StringMatchMethod.prefix) {
			return fv.startsWith(compare);
		}
		if (f.method === types.StringMatchMethod.contains) {
			return fv.includes(compare);
		}
		throw new Error("Unsupported");
	}

	private async _queryDocuments(
		filter: (doc: types.IndexedValue<T>) => Promise<boolean>,
	): Promise<types.IndexedValue<T>[]> {
		// Whether we return the full operation data or just the db value
		const results: types.IndexedValue<T>[] = [];
		for (const value of this._index.values()) {
			if (await filter(value)) {
				results.push(value);
			}
		}
		return results;
	}
}

export class HashmapIndices implements types.Indices {
	private scopes: Map<string, types.Indices>;
	private indices: { schema: any; index: HashmapIndex<any, any> }[] = [];
	private closed: boolean;
	constructor() {
		this.scopes = new Map();
		this.closed = true;
	}

	async init<T extends Record<string, any>, NestedType>(
		properties: types.IndexEngineInitProperties<T, any>,
	) {
		const existingIndex = this.indices.find(
			(i) => i.schema === properties.schema,
		);
		if (existingIndex) {
			// This scope is node-cached and outlives a program close, so a prior
			// close may have stopped the cached index. Restart it before handing
			// it back so the next read does not hit assertOpen -> NotStartedError.
			// start() is idempotent (no-op when already open).
			if (!this.closed) {
				await existingIndex.index.start();
			}
			return existingIndex.index as HashmapIndex<T, NestedType>;
		}
		const index = new HashmapIndex<T, NestedType>();
		this.indices.push({ schema: properties.schema, index });
		await index.init(properties);

		if (!this.closed) {
			await index.start();
		}

		return index;
	}

	async scope(name: string): Promise<types.Indices> {
		let scope = this.scopes.get(name);
		if (!scope) {
			scope = new HashmapIndices();
			if (!this.closed) {
				await scope.start();
			}
			this.scopes.set(name, scope);
		}
		return scope;
	}

	persisted(): boolean {
		return false;
	}

	preservesDataOnStop(): boolean {
		return true;
	}

	async start(): Promise<void> {
		this.closed = false;
		for (const scope of this.scopes.values()) {
			await scope.start();
		}

		for (const index of this.indices) {
			await index.index.start();
		}
	}

	async stop(): Promise<void> {
		this.closed = true;
		for (const scope of this.scopes.values()) {
			await scope.stop();
		}

		for (const index of this.indices) {
			await index.index.stop();
		}
	}
	async drop(): Promise<void> {
		for (const scope of this.scopes.values()) {
			await scope.drop();
		}

		for (const index of this.indices) {
			await index.index.drop();
		}

		this.scopes.clear();
	}
}

const create = () => new HashmapIndices();
export { create };
