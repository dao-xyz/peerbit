import { type Constructor } from "@dao-xyz/borsh";
import type { PublicSignKey } from "@peerbit/crypto";
import type { Entry } from "@peerbit/log";
import type { ProgramClient } from "@peerbit/program";
import type { TopicControlPlane } from "@peerbit/pubsub";
import { AbortError, delay, waitForResolved } from "@peerbit/time";
import { expect } from "chai";
import {
	EXCHANGE_HEADS_REPAIR_HINT,
	type EntryWithRefs,
	ExchangeHeadsMessage,
	RawExchangeHeadsMessage,
} from "../src/exchange-heads.js";
import {
	type ReplicationDomainHash,
	type SharedLog,
	createReplicationDomainHash,
	maxReplicas,
} from "../src/index.js";
import type { TransportMessage } from "../src/message.js";
import type { ReplicationDomainConstructor } from "../src/replication-domain.js";
import type { SynchronizerConstructor } from "../src/sync/index.js";
import { RatelessIBLTSynchronizer } from "../src/sync/rateless-iblt.js";
import { SimpleSyncronizer } from "../src/sync/simple.js";

export const collectMessages = (log: SharedLog<any, any>) => {
	const messages: [TransportMessage, PublicSignKey][] = [];

	// TODO types
	const onMessage = log.rpc["_responseHandler"];
	log.rpc["_responseHandler"] = (msg: any, ctx: any) => {
		messages.push([msg, ctx.from]);
		return onMessage(msg, ctx);
	};
	return messages;
};

export const collectMessagesFn = (log: SharedLog<any, any>) => {
	const messages: [TransportMessage, PublicSignKey][] = [];
	const onMessageOrg = log.onMessage.bind(log);
	const fn = async (msg: any, ctx: any) => {
		messages.push([msg, ctx.from]);
		return onMessageOrg(msg, ctx);
	};
	return { messages, fn };
};

export const slowDownSend = (
	from: ProgramClient,
	to: ProgramClient,
	ms: number | (() => number) = 3000,
) => {
	const pubsub = from.services.pubsub as TopicControlPlane;
	for (const [_key, peer] of pubsub.peers) {
		if (peer.publicKey.equals(to.identity.publicKey)) {
			const writeFn = peer.write.bind(peer);
			peer.write = async (msg, priority) => {
				await delay(typeof ms === "number" ? ms : ms());
				if (peer.rawOutboundStreams?.length > 0) {
					return writeFn(msg, priority);
				}
			};
			return;
		}
	}
	throw new Error("Could not find peer");
};

export const slowDownMessage = (
	log: SharedLog<any, any>,
	type: Constructor<TransportMessage>,
	tms: number,
	abortSignal?: AbortSignal,
) => {
	// TODO types
	const sendFn = log.rpc.send.bind(log.rpc);
	log.rpc.send = async (msg, options) => {
		if (
			msg.constructor?.name === type?.name &&
			abortSignal &&
			abortSignal.aborted === false
		) {
			try {
				await delay(tms, { signal: abortSignal });
			} catch (error) {
				// dont do anything because we might want to send, but immediately
			}
		}
		return sendFn(msg, options);
	};
};

export const getDeterministicTestSeed = (
	envKey: string,
	fallback: number,
) => {
	const value = process.env[envKey];
	if (value == null || value === "") {
		return fallback;
	}
	const parsed = Number.parseInt(value, 10);
	return Number.isFinite(parsed) ? parsed : fallback;
};

const createSeededRandom = (seed: number) => {
	let state = seed >>> 0;
	return () => {
		state = (state + 0x6d2b79f5) >>> 0;
		let t = Math.imul(state ^ (state >>> 15), 1 | state);
		t ^= t + Math.imul(t ^ (t >>> 7), 61 | t);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

const hashStringToUint32 = (value: string) => {
	// FNV-1a 32-bit
	let hash = 0x811c9dc5;
	for (let index = 0; index < value.length; index++) {
		hash ^= value.charCodeAt(index);
		hash = Math.imul(hash, 0x01000193);
	}
	return hash >>> 0;
};

export type SeededMessageDelayRule = {
	type: Constructor<TransportMessage>;
	minDelayMs: number;
	maxDelayMs?: number;
	probability?: number;
};
export type SeededPubSubWriteDelayOptions = {
	minDelayMs: number;
	maxDelayMs?: number;
	probability?: number;
	matchPeer?: (peer: { publicKey: PublicSignKey }) => boolean;
};


export const slowDownMessagesWithSeed = (
	log: SharedLog<any, any>,
	rules: readonly SeededMessageDelayRule[],
	seed: number,
	abortSignal?: AbortSignal,
) => {
	const random = createSeededRandom(seed);
	const slowDown = async (msg: TransportMessage) => {
		const canDelay = abortSignal ? abortSignal.aborted === false : true;
		if (canDelay) {
			for (const rule of rules) {
				if (msg.constructor?.name !== rule.type?.name) {
					continue;
				}
				if (random() > (rule.probability ?? 1)) {
					break;
				}
				const maxDelayMs = Math.max(rule.maxDelayMs ?? rule.minDelayMs, rule.minDelayMs);
				const delayMs =
					rule.minDelayMs +
					Math.floor(random() * (maxDelayMs - rule.minDelayMs + 1));
				try {
					await delay(delayMs, { signal: abortSignal });
				} catch (error) {
					// Abort just means "stop delaying new messages now".
				}
				break;
			}
		}
	};
	const sendFn = log.rpc.send.bind(log.rpc);
	log.rpc.send = async (msg, options) => {
		await slowDown(msg);
		return sendFn(msg, options);
	};
	const requestFn = log.rpc.request.bind(log.rpc);
	log.rpc.request = async (msg, options) => {
		await slowDown(msg);
		return requestFn(msg, options);
	};
};


export const slowDownPubSubWritesWithSeed = (
	from: ProgramClient,
	seed: number,
	options: SeededPubSubWriteDelayOptions,
	abortSignal?: AbortSignal,
) => {
	const pubsub = from.services.pubsub as TopicControlPlane;
	const peers = [...pubsub.peers.values()].sort((a, b) =>
		a.publicKey.hashcode().localeCompare(b.publicKey.hashcode()),
	);
	const restoreFns: (() => Promise<void>)[] = [];
	for (const peer of peers) {
		// Tie randomness to the peer identity, not Map iteration order.
		const random = createSeededRandom(
			(seed ^ hashStringToUint32(peer.publicKey.hashcode())) >>> 0,
		);
		const waitForWriteFn = peer.waitForWrite.bind(peer);
		const pendingWrites = new Set<Promise<void>>();
		const writeFailures: any[] = [];
		peer.waitForWrite = (...args) => {
			const canDelay = abortSignal ? abortSignal.aborted === false : true;
			if (
				canDelay &&
				(options.matchPeer == null || options.matchPeer(peer)) &&
				random() <= (options.probability ?? 1)
			) {
				const maxDelayMs = Math.max(
					options.maxDelayMs ?? options.minDelayMs,
					options.minDelayMs,
				);
				const delayMs =
					options.minDelayMs +
					Math.floor(random() * (maxDelayMs - options.minDelayMs + 1));
				let cancelledBeforeWrite = false;
				const pending = (async () => {
					try {
						await delay(delayMs, { signal: abortSignal });
					} catch (error) {
						// Abort just means "stop delaying new pubsub writes now".
					}
					// The caller can cancel during the artificial delay. Preserve its
					// rejection, but don't report it again as a transport failure.
					cancelledBeforeWrite = args[2]?.aborted === true;
					await waitForWriteFn(...args);
				})();
				pending.then(
					() => {
						pendingWrites.delete(pending);
					},
					(error) => {
						pendingWrites.delete(pending);
						if (
							!abortSignal?.aborted &&
							!(cancelledBeforeWrite && error instanceof AbortError)
						) {
							writeFailures.push(error);
						}
					},
				);
				pendingWrites.add(pending);
				return pending;
			}
			return waitForWriteFn(...args);
		};
		restoreFns.push(async () => {
			peer.waitForWrite = waitForWriteFn;
			await Promise.allSettled([...pendingWrites]);
			if (writeFailures.length > 0) {
				throw writeFailures[0];
			}
		});
	}
	return async () => {
		for (const restore of restoreFns) {
			await restore();
		}
	};
};

/**
 * Collect the heads received across a captured message stream, one returned
 * entry per received head. Consumers only read `.entry.hash` and the array
 * length, so this counts heads at the ENTRY granularity — "sent once" means
 * each head hash appears exactly as many times as it was received, regardless
 * of how a backend batches heads into messages.
 *
 * The JS backend delivers heads via {@link ExchangeHeadsMessage} (heads are
 * {@link EntryWithRefs} with a real `.entry.hash`). The native backend delivers
 * the same heads via {@link RawExchangeHeadsMessage}, where each head is a
 * `RawEntryWithRefs`/`StashBackedRawEntryWithRefs` carrying its `.hash` string
 * directly (and its block bytes lazily). Reading `.hash` never forces block
 * materialization, so counting stays cheap on both paths. Making the helper
 * count both message types folds the redundancy ("only sends entries once")
 * tests into the native conformance leg without changing JS counting.
 */
export const getReceivedHeads = (
	messages: [TransportMessage, PublicSignKey][],
): EntryWithRefs<any>[] => {
	const heads: EntryWithRefs<any>[] = [];
	for (const [message] of messages) {
		if (message instanceof ExchangeHeadsMessage) {
			// JS path: preserve exact prior behaviour (real EntryWithRefs objects).
			heads.push(...(message.heads as EntryWithRefs<any>[]));
		} else if (message instanceof RawExchangeHeadsMessage) {
			// Native path: expose the same `.entry.hash` shape per raw head. Only
			// the hash identity is read; `.hash` does not materialize block bytes.
			for (const rawHead of message.heads) {
				heads.push({ entry: { hash: rawHead.hash } } as EntryWithRefs<any>);
			}
		}
	}
	return heads;
};

/**
 * Whether a captured message is an exchange-heads message carrying the
 * repair-hint reserved bit. Repair hints are legitimate re-sends (not
 * redundancy), so the "only sends entries once" tests exclude them before
 * asserting no head was sent twice.
 *
 * The product tags the bit identically on both backends' message types
 * ({@link ExchangeHeadsMessage} on JS, {@link RawExchangeHeadsMessage} on
 * native — see `pushEntryHashes` in src/index.ts), so this predicate must
 * recognize both; a JS-only check lets native repair hints leak into the
 * count and flake the no-redundancy assertion.
 */
export const isRepairHintExchangeHeadsMessage = (
	message: TransportMessage,
): boolean =>
	(message instanceof ExchangeHeadsMessage ||
		message instanceof RawExchangeHeadsMessage) &&
	(message.reserved[0]! & EXCHANGE_HEADS_REPAIR_HINT) !== 0;

export const waitForConverged = async (
	fn: () => any,
	options: {
		timeout: number;
		tests: number;
		interval: number;
		delta: number;
		debug?: boolean;
	} = {
		tests: 3,
		delta: 1,
		timeout: 30 * 1000,
		interval: 1000,
		debug: false,
	},
) => {
	let lastResult = undefined;
	let c = 0;
	let ok = 0;
	for (;;) {
		const current = await fn();
		if (options.debug) {
			console.log("Waiting for convergence: " + current);
		}

		if (lastResult != null && Math.abs(lastResult - current) <= options.delta) {
			ok += 1;
			if (options.tests <= ok) {
				break;
			}
		} else {
			ok = 0;
		}
		lastResult = current;
		await delay(options.interval);
		c++;
		if (c * options.interval > options.timeout) {
			throw new Error("Timeout");
		}
	}
};
export const getUnionSize = async (
	dbs: { log: SharedLog<any, any> }[],
	expectedUnionSize: number,
) => {
	const union = new Set<string>();
	for (const db of dbs) {
		for (const value of await db.log.log.toArray()) {
			union.add(value.hash);
		}
	}
	return union.size;
};
export const checkBounded = async (
	entryCount: number,
	lower: number,
	higher: number,
	...dbs: { log: SharedLog<any, any> }[]
) => {
	// Under full-suite load (GC + lots of timers), rebalancing/pruning can take
	// noticeably longer. Use a larger window with slower polling to avoid flaky
	// upper-bound assertions.
	const boundWaitOpts = { timeout: 60_000, delayInterval: 1_000 } as const;

	const checkConverged = async (db: { log: SharedLog<any, any> }) => {
		const a = db.log.log.length;
		await delay(100); // arb delay
		// covergence is when the difference is less than 1% of the max
		return (
			Math.abs(a - db.log.log.length) <
			Math.max(Math.round(Math.max(a, db.log.log.length) * 0.01), 1)
		); // TODO make this a parameter
	};

	await waitForResolved(
		async () => {
			const union = new Set<string>();
			for (const db of dbs) {
				for (const value of await db.log.log.toArray()) {
					union.add(value.hash);
				}
			}
			expect(union.size).equal(entryCount);
		},
		boundWaitOpts,
	);

	await Promise.all(
		dbs.map(async (db) => {
			try {
				await waitForResolved(() => checkConverged(db), {
					timeout: 25000,
					delayInterval: 2500,
				});
			} catch (error) {
				throw new Error("Log length did not converge");
			}
		}),
	);

	await checkReplicas(
		dbs,
		maxReplicas(dbs[0].log, [...(await dbs[0].log.log.toArray())]),
		entryCount,
	);

	await Promise.all(
		dbs.map(async (db) => {
			try {
				await waitForResolved(
					() => expect(db.log.log.length).greaterThanOrEqual(entryCount * lower),
					boundWaitOpts,
				);
			} catch (error) {
				await dbgLogs(dbs.map((x) => x.log));
				throw new Error(
					"Log did not reach lower bound length of " +
						entryCount * lower +
						" got " +
						db.log.log.length,
				);
			}
		}),
	);

	await Promise.all(
		dbs.map(async (db) => {
			try {
				await waitForResolved(
					() => expect(db.log.log.length).lessThanOrEqual(entryCount * higher),
					boundWaitOpts,
				);
			} catch (error) {
				await dbgLogs(dbs.map((x) => x.log));
				throw new Error(
					"Log did not conform to upper bound length of " +
						entryCount * higher +
						" got " +
						db.log.log.length,
				);
			}
		}),
	);
};

export const checkReplicas = async (
	dbs: { log: SharedLog<any, any> }[],
	minReplicas: number,
	entryCount: number,
) => {
	try {
		// Replica convergence can take longer under full-suite load (GC, many
		// concurrent timers). Use a larger window and slower polling to reduce flakiness
		// and avoid starving the event loop with tight, heavy polling.
		await waitForResolved(
			async () => {
				const map = new Map<string, number>();
				const hashToEntry = new Map<string, Entry<any>>();
				for (const db of dbs) {
					for (const value of await db.log.log.toArray()) {
						// eslint-disable-next-line @typescript-eslint/no-unused-expressions
						expect(await db.log.log.blocks.has(value.hash)).to.be.true;
						map.set(value.hash, (map.get(value.hash) || 0) + 1);
						hashToEntry.set(value.hash, value);
					}
				}
				for (const [_k, v] of map) {
					try {
						expect(v).greaterThanOrEqual(minReplicas);
					} catch (error) {
						const entry = hashToEntry.get(_k)!;
						const gid = entry.meta.gid;
						const coordinates = await dbs[0].log.createCoordinates(
							entry,
							minReplicas,
						);
						throw new Error(
							"Did not fulfill min replicas level for " +
								entry.hash +
								" coordinates" +
								JSON.stringify(coordinates.map((x) => x.toString())) +
								" of: " +
								minReplicas +
								" got " +
								v +
								". Gid to peer history? " +
								JSON.stringify(
									dbs.map(
										(x) =>
											[...(x.log._gidPeersHistory.get(gid) || [])].filter(
												(id) => id !== x.log.node.identity.publicKey.hashcode(),
											).length || 0,
									) +
										". Has? " +
										JSON.stringify(
											await Promise.all(
												dbs.map((x) => x.log.log.has(entry.hash)),
											),
										) +
										", sync in flight ? " +
										JSON.stringify(
											dbs.map((x) =>
												x.log.syncronizer.syncInFlight.has(entry.hash),
											),
										),
								),
						);
					}
					expect(v).lessThanOrEqual(dbs.length);
					}
				},
				{ timeout: 120_000, delayInterval: 1_000 },
			);
	} catch (error) {
		await dbgLogs(dbs.map((x) => x.log));
		throw error;
	}
};

export type TestSetupConfig<R extends "u32" | "u64"> = {
	type: R;
	domain: ReplicationDomainConstructor<ReplicationDomainHash<R>>;
	syncronizer: SynchronizerConstructor<R>;
	name: string;
};

export const testSetups: TestSetupConfig<any>[] = [
	{
		domain: createReplicationDomainHash("u32"),
		type: "u32",
		syncronizer: SimpleSyncronizer,
		name: "u32-simple",
	},
	{
		domain: createReplicationDomainHash("u64"),
		type: "u64",
		syncronizer: SimpleSyncronizer,
		name: "u64-simple",
	},
	{
		domain: createReplicationDomainHash("u64"),
		type: "u64",
		syncronizer: RatelessIBLTSynchronizer,
		name: "u64-iblt",
	},
];
export const checkIfSetupIsUsed = (
	setup: TestSetupConfig<any>,
	log: SharedLog<any, any, any>,
) => {
	expect(log.domain.type).to.equal(setup.domain(log).type);
	expect(log.syncronizer.constructor).to.equal(setup.syncronizer);
};

export const dbgLogs = async (log: SharedLog<any, any>[]) => {
	for (const l of log) {
		console.error(
			"Id:",
			l.node.identity.publicKey.hashcode(),
			"Log length:",
			l.log.length,
			"Replication segments:",
			// eslint-disable-next-line @typescript-eslint/no-base-to-string
			(await l.getAllReplicationSegments()).map((x) => x.toString()),
			"Prunable: " + (await l.getPrunable()).length,
			"log length: ",
			l.log.length,
		);
	}
};
