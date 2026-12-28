import { field, variant } from "@dao-xyz/borsh";
import { TimeoutError } from "@peerbit/time";
import { TransportMessage } from "../message.js";

/** An entry in the log. The first 8 bytes of its digest are its key. */
export type HeldEntry = { hash: string; key: bigint };

const toBytes = (values: BigUint64Array) =>
	new Uint8Array(values.buffer, values.byteOffset, values.byteLength);

// Copied, because a number array has to start at a multiple of 8 bytes.
const toNumbers = (bytes: Uint8Array) =>
	new BigUint64Array(new Uint8Array(bytes).buffer, 0, bytes.length >> 3);

/**
 * Asks which buckets hold the same entries at both peers. A bucket is the
 * entries whose position starts with the same `bits` bits.
 */
@variant([4, 0])
export class CompareBuckets extends TransportMessage {
	@field({ type: "u8" })
	bits: number;

	@field({ type: "u32" })
	first: number;

	@field({ type: Uint8Array })
	private _sums: Uint8Array;

	constructor(properties: {
		bits: number;
		first: number;
		sums: BigUint64Array;
	}) {
		super();
		this.bits = properties.bits;
		this.first = properties.first;
		this._sums = toBytes(properties.sums);
	}

	/** The sum of the keys in each bucket, from bucket `first`. */
	get sums(): BigUint64Array {
		return toNumbers(this._sums);
	}
}

/** Asks which of these entries the peer lacks. */
@variant([4, 1])
export class OfferEntries extends TransportMessage {
	@field({ type: Uint8Array })
	private _keys: Uint8Array;

	constructor(properties: { keys: BigUint64Array }) {
		super();
		this._keys = toBytes(properties.keys);
	}

	/** Ordered by position. */
	get keys(): BigUint64Array {
		return toNumbers(this._keys);
	}
}

/** One state for each bucket or entry that was asked about. */
@variant([4, 2])
export class RepairAnswer extends TransportMessage {
	@field({ type: Uint8Array })
	states: Uint8Array;

	constructor(properties: { states: Uint8Array }) {
		super();
		this.states = properties.states;
	}
}

/** Asks to try again later. */
export const NO_ANSWER = new RepairAnswer({ states: new Uint8Array() });

/** The peer has the entry, or the same entries in the bucket. */
export const HELD = 0;
/** The peer lacks the entry, or has other entries in the bucket. */
export const MISSING = 1;
/** The peer lacks the entry, but someone else is sending it. */
export const EXPECTED = 2;

const BUCKETS_PER_PAGE = 256;
const ENTRIES_PER_BUCKET = 32;
const MAX_ROWS_READ = 4 * BUCKETS_PER_PAGE * ENTRIES_PER_BUCKET;
/** Fewer entries than this are offered without comparing buckets first. */
const MIN_COMPARED_ENTRIES = 512;
/** Limits a question, and the entries that are tracked for a peer. */
export const MAX_OFFERED_ENTRIES = 8_192;
const SEND_BATCH_ENTRIES = 256;
const MAX_UNCONFIRMED_ENTRIES = 2_048;
/** A peer that confirms nothing for this long is not receiving what we send. */
const QUIET_MS = 10_000;
/** While a peer confirms entries, others can still be on their way to it. */
const SETTLE_MS = 500;
const MAX_SETTLE_MS = 30_000;
const RETRY_MS = 1_000;
const MAX_RETRY_MS = 60_000;
const MAX_COMPARE_AGAIN_MS = 600_000;
/** Offers that are due at about the same time are made at once. */
const OFFER_INTERVAL_MS = 250;
/** A peer that got an entry this many times does not want it. */
const MAX_SENDS = 5;

export type RepairDeps = {
	/** How many of the high bits of a key are the position of the entry. */
	positionBits: 32 | 64;
	count(): Promise<number>;
	/** Entries with a position in [from, to), ordered by it. */
	held(
		from: bigint,
		to: bigint | undefined,
		limit: number,
	): Promise<HeldEntry[]>;
	/**
	 * Those that `peer` should hold too. `all` says that this is the case for
	 * every entry in the log.
	 */
	heldFor(
		peer: string,
		from: bigint,
		to: bigint | undefined,
	): Promise<{ entries: HeldEntry[]; all: boolean }>;
	keyOf(hash: string): bigint;
	/** Whether the entry is about to be removed from the log. */
	isLeaving(hash: string): boolean;
	/** Those that are still in the log. */
	present(hashes: string[]): Promise<Set<string>>;
	send(peer: string, hashes: string[], signal: AbortSignal): Promise<void>;
	/** The peer's answer, or undefined if it did not answer in time. */
	ask(
		peer: string,
		question: CompareBuckets | OfferEntries,
		signal: AbortSignal,
	): Promise<Uint8Array | undefined>;
	isReady(peer: string): boolean;
	/** When comparisons may start (`Date.now()`). */
	compareAfter(): number;
	onError(error: unknown): void;
};

type PeerState = {
	controller: AbortController;
	/**
	 * Entries that the peer may lack, and when to offer them. If it does lack
	 * one, so may the peers that follow.
	 */
	offers: Map<
		string,
		{ key: bigint; at: number; sent: number; following?: string[] }
	>;
	/** When to compare all entries. */
	compareAt: number;
	/** When to compare them again, once the peer has settled. */
	compareAgainAt: number;
	comparedAgain: number;
	/** Sent, and not confirmed yet. */
	unconfirmed: Set<string>;
	confirmedAt: number;
	/** How often in a row the peer did not answer or confirm. */
	failures: number;
	pausedUntil: number;
	/** What the peer waits for, and until when. */
	waiting?: { for: "work" | "confirmation"; until: number; end: () => void };
};

/** When something that is due at a time can be missing at the peer. */
const settledAt = ({ confirmedAt }: PeerState, at: number) =>
	Math.max(at, Math.min(confirmedAt + SETTLE_MS, at + MAX_SETTLE_MS));

/**
 * Makes sure that peers hold the entries they should.
 *
 * Everything goes through one step: offer entries to a peer, send it those it
 * lacks, and offer them again unless it confirms them. After a peer joined or
 * came back, all entries it should hold are offered to it, except those in
 * buckets that have the same sum at both peers.
 *
 * A peer that lacks an entry asks for it only once at a time, also when many
 * peers offer it.
 */
export class Repair {
	private readonly peers = new Map<string, PeerState>();
	/** What each peer was asked to send and has not sent yet. */
	private readonly expected = new Map<
		string,
		{ keys: Set<bigint>; until: number }
	>();
	/** Peers that did not send in time. No other peer waits for them anymore. */
	private readonly late = new Set<string>();
	private readonly answering = new Set<string>();
	private closed = false;

	constructor(private readonly deps: RepairDeps) {}

	/** The connection to the peer is new: what was on its way may be lost. */
	connected(peer: string) {
		const { offers } = this.peers.get(peer) ?? {};
		this.stop(peer);
		this.compare(peer);
		for (const [hash, { key, following }] of offers ?? []) {
			this.offer(peer, [{ hash, key }], undefined, following);
		}
	}

	/** The peer may lack any entry. */
	compare(peer: string) {
		const state = this.state(peer);
		if (!state) return;
		state.compareAt = 0;
		this.wake(state, 0);
	}

	/**
	 * The peer may lack these entries. With a delay, they are on their way to it
	 * and are only offered if it does not confirm them. Those that it lacks are
	 * offered to the peers that follow, one after the other.
	 */
	offer(
		peer: string,
		entries: Iterable<HeldEntry>,
		delay?: number,
		following?: string[],
	) {
		const state = this.state(peer);
		if (!state) return;
		const at =
			delay === undefined
				? 0
				: Math.ceil((Date.now() + delay) / OFFER_INTERVAL_MS) *
					OFFER_INTERVAL_MS;
		for (const { hash, key } of entries) {
			const known = state.offers.get(hash);
			// One that was just sent is still on its way.
			if (known?.sent === 1) continue;
			state.offers.set(hash, {
				key,
				at,
				sent: 0,
				following: following ?? known?.following,
			});
		}
		if (state.offers.size > MAX_OFFERED_ENTRIES) {
			const others = [...state.offers.values()].flatMap(
				({ following = [] }) => following,
			);
			state.offers.clear();
			this.compareAgain(state);
			for (const other of new Set(others)) {
				const otherState = this.state(other);
				if (otherState) this.compareAgain(otherState);
			}
		}
		this.wake(state, at);
	}

	/** The peer holds these entries. */
	confirm(peer: string, hashes: Iterable<string>) {
		const state = this.peers.get(peer);
		if (!state) return;
		for (const hash of hashes) {
			state.offers.delete(hash);
			state.unconfirmed.delete(hash);
		}
		state.confirmedAt = Date.now();
		state.failures = 0;
		if (state.waiting?.for === "confirmation") state.waiting.end();
	}

	/** Peers for which `isFormer` holds should no longer hold the entry. */
	withdraw(hash: string, isFormer: (peer: string) => boolean) {
		for (const [peer, { offers, unconfirmed }] of this.peers) {
			if ((offers.has(hash) || unconfirmed.has(hash)) && isFormer(peer)) {
				offers.delete(hash);
				unconfirmed.delete(hash);
			}
		}
	}

	/** The peer may be able to answer now. */
	retry(peer: string) {
		const state = this.peers.get(peer);
		if (!state) return;
		state.pausedUntil = 0;
		this.wake(state, 0);
	}

	/** The peer should no longer hold any entry. */
	stop(peer: string) {
		this.peers.get(peer)?.controller.abort();
		this.peers.delete(peer);
	}

	/** The peer left. */
	forget(peer: string) {
		this.stop(peer);
		this.expected.delete(peer);
		this.late.delete(peer);
	}

	/** The peer sent these entries. */
	received(peer: string, hashes: Iterable<string>) {
		this.late.delete(peer);
		const expected = this.expected.get(peer);
		if (!expected) return;
		for (const hash of hashes) expected.keys.delete(this.deps.keyOf(hash));
		expected.until = Date.now() + QUIET_MS;
		if (expected.keys.size === 0) this.expected.delete(peer);
	}

	/** Peers that are sending entries that they were asked for. */
	senders(): string[] {
		const now = Date.now();
		for (const [peer, { until }] of this.expected) {
			if (until > now) continue;
			this.expected.delete(peer);
			this.late.add(peer);
		}
		return [...this.expected.keys()].filter(
			(peer) => !this.late.has(peer) && this.deps.isReady(peer),
		);
	}

	close() {
		this.closed = true;
		for (const peer of [...this.peers.keys()]) this.forget(peer);
		this.expected.clear();
		this.late.clear();
	}

	async answer(
		peer: string,
		question: CompareBuckets | OfferEntries,
	): Promise<RepairAnswer> {
		if (this.closed || this.answering.has(peer)) return NO_ANSWER;
		this.answering.add(peer);
		try {
			const states =
				question instanceof CompareBuckets
					? await this.answerBuckets(question)
					: await this.answerOffer(peer, question.keys);
			return new RepairAnswer({ states });
		} finally {
			this.answering.delete(peer);
		}
	}

	private async answerBuckets({
		bits,
		first,
		sums: theirs,
	}: CompareBuckets): Promise<Uint8Array> {
		const end = first + theirs.length;
		if (bits > 32 || theirs.length > BUCKETS_PER_PAGE || end > 2 ** bits) {
			return new Uint8Array();
		}
		const entries = await this.deps.held(
			this.bucketStart(first, bits)!,
			this.bucketStart(end, bits),
			MAX_ROWS_READ,
		);
		const read =
			entries.length < MAX_ROWS_READ
				? theirs.length
				: this.bucketOf(entries[entries.length - 1]!.key, bits) - first;
		const ours = this.sums(
			entries.filter(({ hash }) => !this.deps.isLeaving(hash)),
			bits,
			first,
			theirs.length,
		);
		return Uint8Array.from(theirs, (sum, i) =>
			i < read && sum === ours[i] ? HELD : MISSING,
		);
	}

	private async answerOffer(
		peer: string,
		keys: BigUint64Array,
	): Promise<Uint8Array> {
		if (keys.length > MAX_OFFERED_ENTRIES) return new Uint8Array();
		const states = new Uint8Array(keys.length).fill(MISSING);
		await this.findHeld(keys, (index) => (states[index] = HELD));

		const others = this.senders()
			.filter((sender) => sender !== peer)
			.map((sender) => this.expected.get(sender)!.keys);
		const asked = this.expected.get(peer)?.keys ?? new Set();
		if (asked.size > MAX_ROWS_READ) asked.clear();
		for (let i = 0; i < keys.length; i++) {
			if (states[i] === HELD) continue;
			if (others.some((expected) => expected.has(keys[i]!))) {
				states[i] = EXPECTED;
			} else {
				asked.add(keys[i]!);
			}
		}
		if (asked.size > 0) {
			this.expected.set(peer, { keys: asked, until: Date.now() + QUIET_MS });
		}
		return states;
	}

	private async findHeld(
		keys: BigUint64Array,
		onHeld: (index: number) => void,
	): Promise<void> {
		let limit = MAX_OFFERED_ENTRIES;
		for (let i = 0; i < keys.length; ) {
			limit = Math.max(16, Math.min(limit, (keys.length - i) * 2));
			const entries = await this.deps.held(
				this.position(keys[i]!),
				undefined,
				limit,
			);
			const start = i;
			for (let next = 0; i < keys.length; i++) {
				const position = this.position(keys[i]!);
				while (
					next < entries.length &&
					this.position(entries[next]!.key) < position
				) {
					next++;
				}
				if (next === entries.length) break;
				for (
					let same = next;
					same < entries.length &&
					this.position(entries[same]!.key) === position;
					same++
				) {
					const { hash, key } = entries[same]!;
					if (key === keys[i] && !this.deps.isLeaving(hash)) onHeld(i);
				}
			}
			if (entries.length < limit) return;
			// Few keys in this read means that they are far apart in this log.
			limit = (i - start) * 2;
		}
	}

	private state(peer: string): PeerState | undefined {
		if (this.closed) return;
		let state = this.peers.get(peer);
		if (!state) {
			state = {
				controller: new AbortController(),
				offers: new Map(),
				compareAt: Number.POSITIVE_INFINITY,
				compareAgainAt: Number.POSITIVE_INFINITY,
				comparedAgain: 0,
				unconfirmed: new Set(),
				confirmedAt: 0,
				failures: 0,
				pausedUntil: 0,
			};
			this.peers.set(peer, state);
			void this.run(peer, state);
		}
		return state;
	}

	private wake({ waiting }: PeerState, at: number) {
		if (waiting?.for === "work" && at < waiting.until) waiting.end();
	}

	private async run(peer: string, state: PeerState) {
		const { signal } = state.controller;
		// Let the caller say first what the peer may lack.
		await Promise.resolve();
		while (!signal.aborted) {
			const offerAt = this.nextOfferAt(state);
			const compareAt = Math.max(
				Math.min(state.compareAt, settledAt(state, state.compareAgainAt)),
				this.deps.compareAfter(),
			);
			const at = Math.max(Math.min(offerAt, compareAt), state.pausedUntil);
			if (at === Number.POSITIVE_INFINITY) break;
			const now = Date.now();
			if (at > now) {
				await this.wait(state, "work", at - now);
				continue;
			}
			if (!this.deps.isReady(peer)) {
				await this.wait(state, "work", RETRY_MS);
				continue;
			}
			try {
				await (compareAt <= offerAt
					? this.compareAll(peer, state)
					: this.offerDue(peer, state));
			} catch (error) {
				if (signal.aborted) return;
				state.pausedUntil =
					Date.now() + Math.min(RETRY_MS * 2 ** state.failures++, MAX_RETRY_MS);
				if (!(error instanceof TimeoutError)) this.deps.onError(error);
			}
		}
		if (this.peers.get(peer) === state) this.peers.delete(peer);
	}

	private async compareAll(peer: string, state: PeerState): Promise<void> {
		// Another change during this comparison needs another one.
		state.compareAt = state.compareAgainAt = Number.POSITIVE_INFINITY;
		try {
			let complete = true;
			let compareSums = true;
			const count = await this.deps.count();
			const bits = Math.max(
				1,
				Math.ceil(Math.log2(Math.max(1, count / ENTRIES_PER_BUCKET))),
			);
			for (let first = 0; first < 2 ** bits; first += BUCKETS_PER_PAGE) {
				const buckets = Math.min(BUCKETS_PER_PAGE, 2 ** bits - first);
				const page = await this.deps.heldFor(
					peer,
					this.bucketStart(first, bits)!,
					this.bucketStart(first + buckets, bits),
				);
				let { entries } = page;
				if (compareSums && page.all && entries.length >= MIN_COMPARED_ENTRIES) {
					const sums = this.sums(entries, bits, first, buckets);
					const states = await this.ask(
						peer,
						state,
						new CompareBuckets({ bits, first, sums }),
						buckets,
					);
					const differ = entries.filter(
						({ key }) => states[this.bucketOf(key, bits) - first] !== HELD,
					);
					// A peer that lacks most entries would only be asked twice.
					compareSums = differ.length * 2 < entries.length;
					entries = differ;
				}
				// Those that were sent already have their own time to be offered.
				entries = entries.filter(({ hash }) => !state.offers.has(hash));
				complete = (await this.offerAll(peer, state, entries)) && complete;
				await this.offerDue(peer, state);
			}
			state.failures = 0;
			if (complete && state.offers.size < MAX_OFFERED_ENTRIES) {
				state.comparedAgain = 0;
			} else {
				this.compareAgain(state);
			}
		} catch (error) {
			state.compareAt = 0;
			throw error;
		}
	}

	private compareAgain(state: PeerState) {
		if (state.compareAgainAt !== Number.POSITIVE_INFINITY) return;
		state.compareAgainAt =
			Date.now() +
			Math.min(RETRY_MS * 2 ** state.comparedAgain++, MAX_COMPARE_AGAIN_MS);
		this.wake(state, state.compareAgainAt);
	}

	private async offerDue(peer: string, state: PeerState): Promise<void> {
		const now = Date.now();
		const due: HeldEntry[] = [];
		for (const [hash, { key, at }] of state.offers) {
			if (settledAt(state, at) <= now) due.push({ hash, key });
		}
		due.sort((a, b) => {
			const [left, right] = [this.position(a.key), this.position(b.key)];
			return left < right ? -1 : left > right ? 1 : 0;
		});
		if (await this.offerAll(peer, state, due)) return;
		for (const { hash } of due) {
			const offer = state.offers.get(hash);
			if (offer && offer.at <= now) offer.at = Date.now() + RETRY_MS;
		}
	}

	/**
	 * Offers entries and sends those that the peer lacks. Returns false if
	 * someone else is sending some of them.
	 */
	private async offerAll(
		peer: string,
		state: PeerState,
		entries: HeldEntry[],
	): Promise<boolean> {
		let complete = true;
		for (let i = 0; i < entries.length; i += MAX_OFFERED_ENTRIES) {
			const offered = entries.slice(i, i + MAX_OFFERED_ENTRIES);
			const states = await this.ask(
				peer,
				state,
				new OfferEntries({
					keys: BigUint64Array.from(offered, ({ key }) => key),
				}),
				offered.length,
			);
			const missing: HeldEntry[] = [];
			offered.forEach((entry, index) => {
				const { sent = 0, following: [next, ...following] = [] } =
					state.offers.get(entry.hash) ?? {};
				if (states[index] === HELD || sent === MAX_SENDS) {
					state.offers.delete(entry.hash);
				} else if (states[index] === MISSING) {
					missing.push(entry);
					if (next) this.offer(next, [entry], undefined, following);
				} else {
					complete = false;
				}
			});
			for (let j = 0; j < missing.length; j += SEND_BATCH_ENTRIES) {
				const batch = missing.slice(j, j + SEND_BATCH_ENTRIES);
				await this.sendAll(peer, state, batch);
			}
		}
		return complete;
	}

	private async sendAll(peer: string, state: PeerState, entries: HeldEntry[]) {
		await this.waitForConfirmations(state);
		const present = await this.deps.present(entries.map(({ hash }) => hash));
		for (const { hash, key } of entries) {
			if (!present.has(hash)) {
				state.offers.delete(hash);
				continue;
			}
			state.unconfirmed.add(hash);
			const sent = state.offers.get(hash)?.sent ?? 0;
			if (sent === 0 && state.offers.size >= MAX_OFFERED_ENTRIES) continue;
			const at = Date.now() + QUIET_MS * 2 ** sent;
			state.offers.set(hash, { key, at, sent: sent + 1 });
		}
		await this.deps.send(peer, [...present], state.controller.signal);
	}

	private async waitForConfirmations(state: PeerState): Promise<void> {
		const startedAt = Date.now();
		while (state.unconfirmed.size > MAX_UNCONFIRMED_ENTRIES) {
			const quiet = Date.now() - Math.max(startedAt, state.confirmedAt);
			if (quiet >= QUIET_MS) {
				state.unconfirmed.clear();
				throw new TimeoutError("The peer does not confirm entries");
			}
			await this.wait(state, "confirmation", QUIET_MS - quiet);
			state.controller.signal.throwIfAborted();
		}
	}

	private async ask(
		peer: string,
		state: PeerState,
		question: CompareBuckets | OfferEntries,
		count: number,
	): Promise<Uint8Array> {
		const { signal } = state.controller;
		const states = await this.deps.ask(peer, question, signal);
		signal.throwIfAborted();
		if (states?.length !== count) {
			throw new TimeoutError("The peer does not answer");
		}
		return states;
	}

	private nextOfferAt(state: PeerState): number {
		let next = Number.POSITIVE_INFINITY;
		for (const { at } of state.offers.values()) next = Math.min(next, at);
		return settledAt(state, next);
	}

	/** Ends when the time has passed, when woken up, or when the peer leaves. */
	private wait(
		state: PeerState,
		reason: "work" | "confirmation",
		ms: number,
	): Promise<void> {
		const { signal } = state.controller;
		return new Promise((resolve) => {
			const end = () => {
				clearTimeout(timer);
				signal.removeEventListener("abort", end);
				state.waiting = undefined;
				resolve();
			};
			const timer = setTimeout(end, ms);
			timer.unref?.();
			signal.addEventListener("abort", end, { once: true });
			state.waiting = { for: reason, until: Date.now() + ms, end };
			if (signal.aborted) end();
		});
	}

	private position(key: bigint): bigint {
		return key >> BigInt(64 - this.deps.positionBits);
	}

	private bucketOf(key: bigint, bits: number): number {
		return Number(this.position(key) >> BigInt(this.deps.positionBits - bits));
	}

	/** The first position in a bucket, or undefined past the last one. */
	private bucketStart(bucket: number, bits: number): bigint | undefined {
		return bucket < 2 ** bits
			? BigInt(bucket) << BigInt(this.deps.positionBits - bits)
			: undefined;
	}

	private sums(
		entries: HeldEntry[],
		bits: number,
		first: number,
		buckets: number,
	): BigUint64Array {
		const sums = new BigUint64Array(buckets);
		for (const { key } of entries) {
			sums[this.bucketOf(key, bits) - first]! += key;
		}
		return sums;
	}
}
