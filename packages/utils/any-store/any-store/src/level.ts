import {
	type AnyStore,
	type CrashSafeAtomicReplaceDurability,
} from "@peerbit/any-store-interface";
import { type AbstractLevel } from "abstract-level";
import { ClassicLevel } from "classic-level";
import { v4 as uuid } from "uuid";
import { copyExactUint8Array, getExactUint8ArrayByteLength } from "./bytes.js";

/** The value bytes one `putMany` write batch may carry. */
const PUT_MANY_BATCH_VALUE_BYTES = 4 * 1024 * 1024;

type GetFn = (
	key: string,
) => Uint8Array | undefined | Promise<Uint8Array | undefined>;
const getOrGetSync = (level: AbstractLevel<any, any, any>): GetFn => {
	const canGetSync = (level.supports as any)["getSync"] !== false;
	if (!canGetSync) {
		return (key: string): Promise<Uint8Array | undefined> => {
			return level.get(key);
		};
	} else {
		return (key: string): Uint8Array | undefined => {
			return level.getSync(key);
		};
	}
};

export class LevelStore implements AnyStore {
	private getFn: GetFn;
	readonly hasMany?: (keys: string[]) => Promise<boolean[]>;
	private crashSafe = false;
	private _crashSafeDurability?: CrashSafeAtomicReplaceDurability;
	constructor(readonly store: AbstractLevel<any, any, any>) {
		this.getFn = getOrGetSync(store);
		// AbstractLevel exposes hasMany even on drivers that throw
		// LEVEL_NOT_SUPPORTED. Leave those on the block store's get fallback.
		if (store.supports.has === true && typeof store.hasMany === "function") {
			this.hasMany = async (keys) =>
				keys.length === 0 ? [] : store.hasMany(keys);
		}
		if (store instanceof ClassicLevel) {
			this.enableCrashSafeDurability();
		}
	}

	private enableCrashSafeDurability(): void {
		if (this.crashSafe) return;
		this.crashSafe = true;
		const barrierKey = `\0peerbit:durability-barrier:${uuid()}`;
		this._crashSafeDurability = {
			crashSafe: true,
			barrier: async () => {
				// abstract-level elides empty batches. A non-empty atomic put+delete
				// leaves no logical row while forcing LevelDB to fsync this write and
				// all preceding mutations before the promise resolves.
				await this.store.batch(
					[
						{
							type: "put",
							key: barrierKey,
							value: new Uint8Array(0),
							valueEncoding: "view",
						},
						{ type: "del", key: barrierKey },
					],
					{ sync: true } as any,
				);
			},
			atomicReplace: async (key, value) => {
				const byteLength = getExactUint8ArrayByteLength(
					value,
					"Atomic replacement value",
				);
				const valueCopy = copyExactUint8Array(
					value,
					"Atomic replacement value",
					byteLength,
				);
				// A one-operation LevelDB batch is an atomic write batch. `sync: true`
				// additionally fences it to stable storage before acknowledgement.
				await this.store.batch(
					[
						{
							type: "put",
							key,
							value: valueCopy,
							valueEncoding: "view",
						},
					],
					{ sync: true } as any,
				);
			},
		};
	}

	get crashSafeDurability() {
		return this._crashSafeDurability;
	}

	status() {
		return this.store.status;
	}

	async close() {
		if (!this.store) {
			return Promise.reject(new Error("No cache store found to close"));
		}

		if (this.status() !== "closed" && this.status() !== "closing") {
			await this.store.close();
			return Promise.resolve();
		}
	}

	async open() {
		if (!this.store) {
			return Promise.reject(new Error("No cache store found to open"));
		}
		if (this.status() !== "open") {
			await this.store.open();
			return Promise.resolve();
		} else {
			await this.store.open({ passive: true });
		}
	}

	get(key: string) {
		return this.getFn(key);
	}

	async *iterator(): AsyncGenerator<[string, Uint8Array], void, void> {
		const iterator = this.store.iterator<any, Uint8Array>({
			valueEncoding: "view",
		});
		for await (const [key, value] of iterator) {
			yield [key, value];
		}
	}

	async clear(): Promise<void> {
		await this.store.clear();
	}

	async put(key: string, value: Uint8Array) {
		return this.store.put(key, value, {
			valueEncoding: "view",
			sync: true,
		} as any); // sync option to make sure read after write behaves correctly
	}

	/**
	 * Writes the entries as synced LevelDB write batches instead of one synced
	 * write per key. A batch ends before the next value would take it past
	 * 4 MiB of values; a larger value is written in a batch of its own. Each
	 * batch is atomic and on stable storage before the next starts, which is
	 * the guarantee `put` gives one key.
	 *
	 * The values are not copied: a batch holds them until it is written, so
	 * they must not change before `putMany` resolves. An iterable that reuses
	 * one buffer for several entries stores its last bytes under all of them.
	 */
	async putMany(
		entries: Iterable<readonly [string, Uint8Array]>,
	): Promise<void> {
		let operations: {
			type: "put";
			key: string;
			value: Uint8Array;
			valueEncoding: "view";
		}[] = [];
		let valueBytes = 0;
		for (const [key, value] of entries) {
			if (
				operations.length > 0 &&
				valueBytes + value.byteLength > PUT_MANY_BATCH_VALUE_BYTES
			) {
				await this.store.batch(operations, { sync: true } as any);
				operations = [];
				valueBytes = 0;
			}
			operations.push({ type: "put", key, value, valueEncoding: "view" });
			valueBytes += value.byteLength;
		}
		if (operations.length > 0) {
			await this.store.batch(operations, { sync: true } as any);
		}
	}

	// Remove a value and key from the cache
	async del(key: string) {
		if (this.store.status !== "open") {
			throw new Error("Cache store not open: " + this.store.status);
		}

		await this.store.del(key);
	}

	async size(): Promise<number> {
		let size = 0;
		if (this.store instanceof ClassicLevel) {
			const e = this.store.keys({
					limit: 1,
					fillCache: !1,
				}),
				a = await e.next();
			await e.close();
			const t = this.store.keys({
					limit: 1,
					reverse: !0,
					fillCache: !1,
				}),
				s = await t.next();
			return (
				await t.close(),
				this.store.approximateSize(a, s + "\uffff", {
					keyEncoding: "utf8",
				})
			);
		} else {
			for await (const v of this.iterator()) {
				size += v[1].length;
			}
		}
		return size;
	}

	async sublevel(name: string) {
		const sublevel = new LevelStore(
			this.store.sublevel(name, { valueEncoding: "view" }),
		);
		if (this.crashSafe) {
			sublevel.enableCrashSafeDurability();
		}
		return sublevel;
	}

	persisted() {
		return this.crashSafe;
	}
}
