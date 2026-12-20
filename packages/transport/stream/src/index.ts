import {
	ConnectionClosedError,
	MuxerClosedError,
	StreamResetError,
	TypedEventEmitter,
	UnsupportedProtocolError,
} from "@libp2p/interface";
import type {
	AbortOptions,
	Connection,
	Libp2pEvents,
	PeerId,
	PeerStore,
	PrivateKey,
	Stream,
	TypedEventTarget,
} from "@libp2p/interface";
import type { AddressManager, Registrar } from "@libp2p/interface-internal";
import { type Multiaddr, multiaddr } from "@multiformats/multiaddr";
import { Circuit } from "@multiformats/multiaddr-matcher";
import { Cache } from "@peerbit/cache";
import {
	PreHash,
	PublicSignKey,
	getKeypairFromPrivateKey,
	getPublicKeyFromPeerId,
	ready,
	sha256Base64,
	toBase64,
} from "@peerbit/crypto";
import type { SignatureWithKey } from "@peerbit/crypto";
import {
	ACK,
	ACK_CONTROL_PRIORITY,
	AcknowledgeAnyWhere,
	AcknowledgeDelivery,
	AnyWhere,
	BACKGROUND_MESSAGE_PRIORITY,
	DataMessage,
	DeliveryError,
	Goodbye,
	InvalidMessageError,
	Message,
	MessageHeader,
	MultiAddrinfo,
	NotStartedError,
	SilentDelivery,
	Signatures,
	TracedDelivery,
	appendDeliveryHop,
	coercePeerRefsToHashes,
	deliveryModeHasReceiver,
	getMessageExpiresAt,
	getMsgId,
	getDeliveryHopTrace,
	getResponsePriorityFromMessage,
	hasDeliveryHop,
	isAcknowledgeAnyWhereDeliveryMode,
	isAcknowledgeDeliveryMode,
	isAcknowledgedDeliveryMode,
	isAnyWhereDeliveryMode,
	isSilentDeliveryMode,
	setDeliveryOriginHop,
} from "@peerbit/stream-interface";
import type {
	DirectStreamAckRouteHint,
	ExpiresAtOptions,
	IdOptions,
	PeerRefs,
	PriorityOptions,
	PublicKeyFromHashResolver,
	ResponsePriorityOptions,
	StreamEvents,
	WaitForAnyOpts,
	WaitForBaseOpts,
	WaitForPeer,
	WaitForPresentOpts,
	WithExtraSigners,
	WithMode,
	WithTo,
} from "@peerbit/stream-interface";
import { AbortError, TimeoutError, delay } from "@peerbit/time";
import { abortableSource } from "abortable-iterator";
import { anySignal } from "any-signal";
import * as lp from "it-length-prefixed";
import { pipe } from "it-pipe";
import { type Pushable, pushable } from "it-pushable";
import pDefer, { type DeferredPromise } from "p-defer";
import Queue from "p-queue";
import { Uint8ArrayList } from "uint8arraylist";
import {
	computeSeekAckRouteUpdate,
	shouldAcknowledgeDataMessage,
} from "./core/seek-routing.js";
import { logger } from "./logger.js";
import { type PushableLanes, pushableLanes } from "./pushable-lanes.js";
import { MAX_ROUTE_DISTANCE, Routes, type RoutesLike } from "./routes.js";
import {
	type NativeWire,
	type RustCoreStream,
	type RustLanesInit,
	type RustSeenCache,
	resolveInjectedRustCore,
} from "./rust-core.js";
import { BandwidthTracker } from "./stats.js";
import { waitForEvent } from "./wait-for-event.js";

export { logger };
const warn = logger.newScope("warn");

export { BandwidthTracker }; // might be useful for others
export {
	Routes,
	type RelayInfo,
	type RouteInfo,
	type RoutesLike,
} from "./routes.js";
export {
	RUST_CORE_GLOBAL_KEY,
	type NativeWire,
	type RustBlockExchange,
	type RustBlockProviderCache,
	type RustCoreStream,
	type RustDecodedBlockMessage,
	type RustDecodedFanoutJoinAccept,
	type RustDecodedFanoutJoinReject,
	type RustDecodedFanoutJoinReq,
	type RustDecodedFanoutParentProbeReply,
	type RustDecodedFanoutProviderEntry,
	type RustDecodedFanoutTrackerReplyEntry,
	type RustDecodedFanoutUnicast,
	type RustDecodedPubSubMessage,
	type RustEagerBlockCache,
	type RustEagerBlockCacheStats,
	type RustFanoutTree,
	type RustLanesInit,
	type RustParentUpgradeGateOptions,
	type RustParentUpgradeGateState,
	type RustParentUpgradeOptions,
	type RustParentUpgradePolicy,
	type RustRoutesInit,
	type RustSeenCache,
	type RustStreamDecisions,
	type RustTopicControl,
	type RustTopicRootDirectoryState,
} from "./rust-core.js";
export type { PushableLanes } from "./pushable-lanes.js";

const getErrorName = (e: any): string | undefined =>
	e?.name ?? e?.constructor?.name;

export const dontThrowIfDeliveryError = (e: any) => {
	const errorName = getErrorName(e);
	if (
		e instanceof DeliveryError ||
		e instanceof TimeoutError ||
		e instanceof AbortError ||
		errorName === "DeliveryError" ||
		errorName === "TimeoutError" ||
		errorName === "AbortError"
	) {
		return;
	}
	throw e;
};

const markPromiseHandled = <T>(promise: Promise<T>): Promise<T> => {
	promise.catch(() => {});
	return promise;
};

const closeRawStreamBestEffort = (stream: Stream): void => {
	try {
		// WebRTC close can reject later while waiting for FIN_ACK. These lifecycle
		// paths are intentionally fire-and-forget, so observe the rejection without
		// delaying pruning or shutdown.
		void Promise.resolve(stream.close?.()).catch(() => {});
	} catch {
		// Closing discarded streams is best-effort, including synchronous failures.
	}
};

const logError = (e?: any) => {
	if (e?.message === "Cannot push value onto an ended pushable") {
		return; // ignore since we are trying to push to a closed stream
	}
	return logger.error(e?.message);
};

const waitForDrain = async (
	stream: Stream,
	signal?: AbortSignal,
): Promise<void> => {
	if (signal?.aborted) {
		throw signal.reason ?? new AbortError("Drain wait aborted");
	}
	return new Promise<void>((resolve, reject) => {
		let done = false;
		const cleanup = () => {
			if (done) return;
			done = true;
			clearTimeout(fallbackTimer);
			stream.removeEventListener("drain", onDrain);
			stream.removeEventListener("close", onClose);
			signal?.removeEventListener("abort", onAbort);
		};
		const onDrain = () => {
			cleanup();
			resolve();
		};
		const onAbort = () => {
			cleanup();
			reject(signal?.reason ?? new AbortError("Drain wait aborted"));
		};
		const onClose = (event: Event) => {
			cleanup();
			const detail = (event as any)?.detail;
			const err = detail?.error ?? (event as any)?.error;
			reject(err ?? new Error("Stream closed"));
		};
		// Some libp2p streams can return backpressure without later emitting drain.
		// Do not let a missed drain permanently stall higher-priority traffic.
		const fallbackTimer = setTimeout(onDrain, 250);
		stream.addEventListener("drain", onDrain, { once: true });
		stream.addEventListener("close", onClose, { once: true });
		signal?.addEventListener("abort", onAbort, { once: true });
	});
};

export interface PeerStreamsInit {
	peerId: PeerId;
	publicKey: PublicSignKey;
	protocol: string;
	connId: string;
	outboundQueue?: PeerOutboundQueueOptions;
	/**
	 * Native outbound lane scheduler factory (rust-core mode). When set, the
	 * WRR scheduling/byte-budget decisions of the outbound queue run in the
	 * native core instead of the TS `pushableLanes`.
	 */
	lanesFactory?: (
		init: RustLanesInit,
	) => PushableLanes<Uint8Array | Uint8ArrayList>;
}
const DEFAULT_SEEK_MESSAGE_REDUDANCY = 2;
const DEFAULT_SILENT_MESSAGE_REDUDANCY = 1;

const isWebsocketConnection = (c: Connection) =>
	c.remoteAddr
		.getComponents()
		.some((component) => component.name === "ws" || component.name === "wss");

export interface PeerStreamEvents {
	"stream:inbound": CustomEvent<never>;
	"stream:outbound": CustomEvent<never>;
	"queue:outbound": CustomEvent<never>;
	close: CustomEvent<never>;
}

const SEEK_DELIVERY_TIMEOUT = 10e3;
const ROUTE_MAX_RETANTION_PERIOD = 5e4;
const MAX_DATA_LENGTH_IN = 15e6 + 1000; // 15 mb and some metadata
const MAX_DATA_LENGTH_OUT = 1e7 + 1000; // 10 mb and some metadata

const MAX_QUEUED_BYTES = MAX_DATA_LENGTH_IN * 50;
const DEFAULT_OUTBOUND_QUEUE_MAX_BYTES = MAX_DATA_LENGTH_OUT * 2;
const DEFAULT_OUTBOUND_QUEUE_RESERVED_PRIORITY_BYTES = 1024 * 1024;

const DEFAULT_PRUNE_CONNECTIONS_INTERVAL = 2e4;
const DEFAULT_MIN_CONNECTIONS = 2;
const DEFAULT_MAX_CONNECTIONS = 300;
const MAX_RETIRED_PEER_STREAMS = 256;

const DEFAULT_PRUNED_CONNNECTIONS_TIMEOUT = 30 * 1000;

const DEFAULT_CREATE_OUTBOUND_STREAM_TIMEOUT = 30_000;

const PRIORITY_LANES = 4;

const getLaneFromPriority = (priority: number) => {
	// Higher priority numbers should be drained first.
	// Lane 0 is the fastest/highest-priority lane.
	const maxLane = PRIORITY_LANES - 1;
	if (!Number.isFinite(priority)) {
		return maxLane;
	}
	const clampedPriority = Math.max(0, Math.min(maxLane, Math.floor(priority)));
	return maxLane - clampedPriority;
};
type OutboundQueueOptions = {
	maxBufferedBytes: number;
	reservedPriorityBytes: number;
	maxTotalBufferedBytes: number;
	reservedTotalPriorityBytes: number;
};
type PeerOutboundQueueOptions = Pick<
	OutboundQueueOptions,
	"maxBufferedBytes" | "reservedPriorityBytes"
>;
interface OutboundCandidate {
	raw: Stream;
	pushable: PushableLanes<Uint8Array | Uint8ArrayList>;
	created: number;
	bytesDelivered: number;
	aborted: boolean;
	existing: boolean;
}
export interface InboundStreamRecord {
	raw: Stream;
	iterable: AsyncIterable<Uint8ArrayList>;
	abortController: AbortController;
	created: number;
	lastActivity: number;
	bytesReceived: number;
}

export class BackpressureError extends Error {
	readonly scope: "peer" | "node";
	readonly peerId: PeerId;
	readonly priority: number;
	readonly limitBytes: number;
	readonly currentBufferedBytes: number;
	readonly attemptedBytes: number;

	constructor(options: {
		scope: "peer" | "node";
		peerId: PeerId;
		priority: number;
		limitBytes: number;
		currentBufferedBytes: number;
		attemptedBytes: number;
	}) {
		super(
			`Outbound ${options.scope} queue full for ${options.peerId.toString()} on priority ${options.priority}: ` +
				`${options.currentBufferedBytes} buffered + ${options.attemptedBytes} attempted > ${options.limitBytes} limit`,
		);
		this.name = "BackpressureError";
		this.scope = options.scope;
		this.peerId = options.peerId;
		this.priority = options.priority;
		this.limitBytes = options.limitBytes;
		this.currentBufferedBytes = options.currentBufferedBytes;
		this.attemptedBytes = options.attemptedBytes;
	}
}
// Hook for tests to override queued length measurement (peerStreams, default impl)
export let measureOutboundQueuedBytes: (
	ps: PeerStreams, // return queued bytes for active outbound (all lanes) or 0 if none
) => number = (ps: PeerStreams) => {
	const active = ps._getActiveOutboundPushable?.();
	if (!active) return 0;
	// Prefer lane-aware helper if present
	// @ts-ignore - optional test helper
	if (typeof active.getReadableLength === "function") {
		try {
			return active.getReadableLength() || 0;
		} catch {
			// ignore
		}
	}
	// @ts-ignore fallback for vanilla pushable
	return active.readableLength || 0;
};
/**
 * Thin wrapper around a peer's inbound / outbound pubsub streams
 */
export class PeerStreams extends TypedEventEmitter<PeerStreamEvents> {
	public readonly peerId: PeerId;
	public readonly publicKey: PublicSignKey;
	public readonly protocol: string;
	// Removed dedicated outboundStream; first element of outboundStreams[] is active

	/**
	 * Backwards compatible single inbound references (points to first inbound candidate)
	 */
	public inboundStream?: AsyncIterable<Uint8ArrayList>;
	public rawInboundStream?: Stream;

	/**
	 * Multiple inbound stream support (more permissive than outbound)
	 * We retain concurrent inbound streams to avoid races during migration; inactive ones can later be pruned.
	 */
	public inboundStreams: InboundStreamRecord[] = [];

	private _inboundPruneTimer?: ReturnType<typeof setTimeout>;
	public static INBOUND_IDLE_MS = 10_000; // configurable grace for inactivity (made public for tests)
	static MAX_INBOUND_STREAMS = 8; // sensible default to prevent flood

	private outboundAbortController: AbortController;

	private closed: boolean;
	private closePromise?: Promise<void>;
	/** Closing is irreversible, even while asynchronous cleanup is pending. */
	public get isClosed(): boolean {
		return this.closed;
	}

	public connId: string;

	public seekedOnce: boolean;

	private usedBandWidthTracker: BandwidthTracker;
	private readonly outboundQueue?: PeerOutboundQueueOptions;
	private readonly lanesFactory?: PeerStreamsInit["lanesFactory"];

	// Unified outbound streams list (during grace may contain >1; after pruning length==1)
	private outboundStreams: OutboundCandidate[] = [];
	// Public debug exposure of current raw outbound streams (during grace may contain >1)
	public get rawOutboundStreams(): Stream[] {
		return this.outboundStreams.map((c) => c.raw);
	}
	public _getActiveOutboundPushable():
		| PushableLanes<Uint8Array | Uint8ArrayList>
		| undefined {
		return this.outboundStreams[0]?.pushable;
	}
	public getOutboundQueuedBytes(): number {
		return this._getActiveOutboundPushable()?.readableLength ?? 0;
	}

	public getOutboundQueuedBytesByLane(): number[] {
		const p = this._getActiveOutboundPushable();
		if (!p) return Array(PRIORITY_LANES).fill(0);
		const out: number[] = [];
		for (let lane = 0; lane < PRIORITY_LANES; lane++) {
			out.push(p.getReadableLength(lane));
		}
		return out;
	}
	public _getOutboundCount() {
		return this.outboundStreams.length;
	}

	public _getInboundCount() {
		return this.inboundStreams.length;
	}

	public _debugInboundStats(): {
		id: string;
		created: number;
		lastActivity: number;
		bytesReceived: number;
	}[] {
		return this.inboundStreams.map((c) => ({
			id: c.raw.id,
			created: c.created,
			lastActivity: c.lastActivity,
			bytesReceived: c.bytesReceived,
		}));
	}
	private _outboundPruneTimer?: ReturnType<typeof setTimeout>;
	private static readonly OUTBOUND_GRACE_MS = 500; // TODO configurable

	private _addOutboundCandidate(raw: Stream): OutboundCandidate {
		const existing = this.outboundStreams.find((c) => c.raw === raw);
		if (existing) return existing;
		const pushableInst = this.lanesFactory
			? this.lanesFactory({
					lanes: PRIORITY_LANES,
					maxBufferedBytes: this.outboundQueue?.maxBufferedBytes,
					onBufferSize: () => {
						this.dispatchEvent(new CustomEvent("queue:outbound"));
					},
					onPush: (val) => {
						candidate.bytesDelivered += val.byteLength;
					},
				})
			: pushableLanes<Uint8Array | Uint8ArrayList>({
					lanes: PRIORITY_LANES,
					maxBufferedBytes: this.outboundQueue?.maxBufferedBytes,
					overflow: "throw",
					onBufferSize: () => {
						this.dispatchEvent(new CustomEvent("queue:outbound"));
					},
					onPush: (val) => {
						candidate.bytesDelivered += val.byteLength;
					},
				});
		const candidate: OutboundCandidate = {
			raw,
			pushable: pushableInst,
			created: Date.now(),
			bytesDelivered: 0,
			aborted: false,
			existing: false,
		};
		const pump = (async () => {
			try {
				const encodedSource = lp.encode(
					pushableInst as AsyncIterable<Uint8Array | Uint8ArrayList>,
					{ maxDataLength: MAX_DATA_LENGTH_OUT },
				) as AsyncIterable<Uint8Array | Uint8ArrayList>;
				for await (const chunk of encodedSource) {
					if (this.outboundAbortController.signal.aborted) {
						throw (
							this.outboundAbortController.signal.reason ??
							new AbortError("Outbound stream aborted")
						);
					}
					if (!raw.send(chunk)) {
						await waitForDrain(raw, this.outboundAbortController.signal);
					}
				}
				closeRawStreamBestEffort(raw);
			} catch (err) {
				candidate.aborted = true;
				try {
					pushableInst.end(err as Error);
				} catch {}
				throw err;
			}
		})();
		pump.catch((e: any) => {
			candidate.aborted = true;
			logError(e as { message: string } as any);
		});
		this.outboundStreams.push(candidate);
		const origAbort = raw.abort?.bind(raw);
		raw.abort = (err?: any) => {
			candidate.aborted = true;
			try {
				pushableInst.end(err);
			} catch {}
			return origAbort?.(err);
		};

		const origClose = raw.close?.bind(raw);
		if (origClose) {
			raw.close = (...args: any[]) => {
				candidate.aborted = true;
				try {
					pushableInst.end();
				} catch {}
				return origClose(...args);
			};
		}
		return candidate;
	}

	private _scheduleOutboundPrune(reset = true) {
		if (this.outboundStreams.length <= 1) return;
		if (reset && this._outboundPruneTimer) {
			clearTimeout(this._outboundPruneTimer);
			this._outboundPruneTimer = undefined;
		}
		if (!this._outboundPruneTimer) {
			this._outboundPruneTimer = setTimeout(() => {
				this._outboundPruneTimer = undefined;
				this.pruneOutboundCandidates();
			}, PeerStreams.OUTBOUND_GRACE_MS);
		}
	}
	constructor(init: PeerStreamsInit) {
		super();

		this.peerId = init.peerId;
		this.publicKey = init.publicKey;
		this.protocol = init.protocol;
		this.outboundAbortController = new AbortController();

		this.closed = false;
		this.connId = init.connId;
		this.usedBandWidthTracker = new BandwidthTracker(10);
		this.usedBandWidthTracker.start();
		this.outboundQueue = init.outboundQueue;
		this.lanesFactory = init.lanesFactory;
	}

	/**
	 * Do we have a connection to read from?
	 */
	get isReadable() {
		return this.inboundStreams.length > 0;
	}

	/**
	 * Do we have a connection to write on?
	 */
	get isWritable() {
		return this.outboundStreams.some((c) => !c.aborted);
	}

	get usedBandwidth() {
		return this.usedBandWidthTracker.value;
	}

	private getQueueAdmissionLimitBytes(lane: number): number | undefined {
		if (!this.outboundQueue) {
			return undefined;
		}
		if (lane === getLaneFromPriority(BACKGROUND_MESSAGE_PRIORITY)) {
			return Math.max(
				0,
				this.outboundQueue.maxBufferedBytes -
					this.outboundQueue.reservedPriorityBytes,
			);
		}
		return this.outboundQueue.maxBufferedBytes;
	}

	private assertQueueCapacity(
		candidate: OutboundCandidate,
		payloadBytes: number,
		priority: number,
	) {
		const lane = getLaneFromPriority(priority);
		const limitBytes = this.getQueueAdmissionLimitBytes(lane);
		if (limitBytes == null) {
			return;
		}
		const currentBufferedBytes = candidate.pushable.getReadableLength();
		if (currentBufferedBytes + payloadBytes > limitBytes) {
			throw new BackpressureError({
				scope: "peer",
				peerId: this.peerId,
				priority,
				limitBytes,
				currentBufferedBytes,
				attemptedBytes: payloadBytes,
			});
		}
	}

	private async waitForQueueCapacity(
		payloadBytes: number,
		priority: number,
		signal?: AbortSignal,
	) {
		const lane = getLaneFromPriority(priority);
		const limitBytes = this.getQueueAdmissionLimitBytes(lane);
		if (limitBytes == null) {
			return;
		}
		const threshold = Math.max(0, limitBytes - payloadBytes);
		const waiters = this.outboundStreams
			.filter((candidate) => !candidate.aborted)
			.map((candidate) =>
				candidate.pushable.onBufferedBelow(threshold, { signal }),
			);
		if (waiters.length === 0) {
			throw new Error("No writable connection to " + this.peerId.toString());
		}
		await Promise.race(waiters);
	}

	/**
	 * Send a message to this peer.
	 * Throws if there is no `stream` to write to available.
	 */
	write(data: Uint8Array | Uint8ArrayList, priority: number) {
		if (this.closed) {
			logger.error(`Failed to send to stream ${this.peerId}: closed`);
			throw new AbortError("Closed");
		}

		if (data.length > MAX_DATA_LENGTH_OUT) {
			throw new Error(
				`Message too large (${data.length * 1e-6}) mb). Needs to be less than ${
					MAX_DATA_LENGTH_OUT * 1e-6
				} mb`,
			);
		}
		if (!this.isWritable) {
			logger.error("No writable connection to " + this.peerId.toString());
			throw new Error("No writable connection to " + this.peerId.toString());
		}

		// Write to all current outbound streams (normally 1, but >1 during grace)
		const payloadBytes = data.byteLength;
		let successes = 0;
		let failures: any[] = [];
		const failed: OutboundCandidate[] = [];
		for (const c of this.outboundStreams) {
			if (c.aborted) {
				failures.push(new Error("aborted"));
				failed.push(c);
				continue;
			}

			try {
				this.assertQueueCapacity(c, payloadBytes, priority);
				c.pushable.push(data, getLaneFromPriority(priority));
				successes++;
			} catch (e) {
				failures.push(e);
				failed.push(c);
				logError(e);
			}
		}
		if (successes === 0) {
			const backpressureFailures = failures.filter(
				(f) => f instanceof BackpressureError,
			);
			if (backpressureFailures.length === failures.length) {
				throw backpressureFailures[0];
			}
			throw new Error(
				"All outbound writes failed (" +
					failures.map((f) => f?.message).join(", ") +
					")",
			);
		}
		if (failures.length > 0) {
			warn(
				`Partial outbound write failure: ${failures.length} failed, ${successes} succeeded`,
			);
			// Remove failed streams immediately (best-effort)
			if (failed.length) {
				this.outboundStreams = this.outboundStreams.filter(
					(c) => !failed.includes(c),
				);
				// The active candidate can change without another buffer event,
				// including when multiple surviving candidates remain in grace.
				this.dispatchEvent(new CustomEvent("queue:outbound"));
				for (const f of failed) {
					try {
						f.pushable.end(new AbortError("Failed write" as any));
					} catch {}
					try {
						f.raw.abort?.(new AbortError("Failed write" as any));
					} catch {}
					closeRawStreamBestEffort(f.raw);
				}
				// If more than one remains schedule prune; else ensure outbound event raised
				if (this.outboundStreams.length > 1) this._scheduleOutboundPrune(true);
				else this.dispatchEvent(new CustomEvent("stream:outbound"));
			}
		}
		this.usedBandWidthTracker.add(payloadBytes);
	}

	/**
	 * Write to the outbound stream, waiting until it becomes writable.
	 * All listeners are registered with { once:true } *and* removed again
	 * in the shared `cleanup()` so nothing can dangle.
	 */
	async waitForWrite(
		bytes: Uint8Array | Uint8ArrayList,
		priority = 0,
		signal?: AbortSignal,
		recheckAdmission?: () => void,
	) {
		let waited = false;
		while (true) {
			if (signal?.aborted) throw new AbortError();
			if (this.closed) {
				logger.error(`Failed to send to stream ${this.peerId}: closed`);
				throw new AbortError("Closed");
			}

			if (!this.isWritable) {
				// Outbound stream negotiation can legitimately take several seconds in CI
				// (identify/protocol discovery, resource contention, etc). Keep this fairly
				// generous so control-plane messages (joins/subscriptions) don't flap.
				const timeoutMs = 10_000;

				await new Promise<void>((resolve, reject) => {
					const onOutbound = () => {
						cleanup();
						resolve();
					};

					const onAbortOrClose = () => {
						cleanup();
						reject(new AbortError("Closed"));
					};

					const onTimeout = () => {
						cleanup();
						reject(
							new TimeoutError("Failed to deliver message, never reachable"),
						);
					};

					const timerId = setTimeout(onTimeout, timeoutMs);

					const cleanup = () => {
						clearTimeout(timerId);
						this.removeEventListener("stream:outbound", onOutbound);
						this.removeEventListener("close", onAbortOrClose);
						signal?.removeEventListener("abort", onAbortOrClose);
					};

					this.addEventListener("stream:outbound", onOutbound, { once: true });
					this.addEventListener("close", onAbortOrClose, { once: true });
					if (signal?.aborted) {
						onAbortOrClose();
					} else {
						signal?.addEventListener("abort", onAbortOrClose, { once: true });
					}

					// Catch a race where writability flips after the first check.
					if (this.isWritable) onOutbound();
				});

				// Re-enter through the lifecycle check before attempting the write.
				waited = true;
				continue;
			}

			// A different peer may have consumed the node's remaining bytes
			// while we waited. Let the node own its own capacity wait.
			if (waited) recheckAdmission?.();
			try {
				this.write(bytes, priority);
				return;
			} catch (error) {
				// Draining cannot make a payload larger than its lane's entire
				// allowance fit. Retrying an empty queue would spin indefinitely.
				if (
					!(error instanceof BackpressureError) ||
					error.attemptedBytes > error.limitBytes
				) {
					throw error;
				}
				await this.waitForQueueCapacity(bytes.byteLength, priority, signal);
				waited = true;
			}
		}
	}

	/**
	 * Attach a raw inbound stream and setup a read stream
	 */
	attachInboundStream(stream: Stream): InboundStreamRecord {
		this.assertOpenForAttachment(stream);
		// Support multiple concurrent inbound streams with inactivity pruning.
		// Enforce max inbound streams (drop least recently active)
		if (this.inboundStreams.length >= PeerStreams.MAX_INBOUND_STREAMS) {
			let dropIndex = 0;
			for (let i = 1; i < this.inboundStreams.length; i++) {
				const a = this.inboundStreams[i];
				const b = this.inboundStreams[dropIndex];
				if (
					a.lastActivity < b.lastActivity ||
					(a.lastActivity === b.lastActivity && a.created < b.created)
				) {
					dropIndex = i;
				}
			}
			const [drop] = this.inboundStreams.splice(dropIndex, 1);
			try {
				drop.abortController.abort();
			} catch {
				logger.error("Failed to abort inbound stream");
			}
			closeRawStreamBestEffort(drop.raw);
		}
		const abortController = new AbortController();
		const decoded = pipe(stream, (source) =>
			lp.decode(source, { maxDataLength: MAX_DATA_LENGTH_IN }),
		);
		const iterable = abortableSource(decoded, abortController.signal, {
			returnOnAbort: true,
			onReturnError: (err) => {
				logger.error("Inbound stream error", err?.message);
			},
		});
		const record: InboundStreamRecord = {
			raw: stream,
			iterable,
			abortController,
			created: Date.now(),
			lastActivity: Date.now(),
			bytesReceived: 0,
		};
		this.inboundStreams.push(record);
		this._scheduleInboundPrune();
		// Backwards compatibility: keep first inbound as public properties
		if (this.inboundStreams.length === 1) {
			this.rawInboundStream = stream;
			this.inboundStream = iterable;
		}
		this.dispatchEvent(new CustomEvent("stream:inbound"));
		return record;
	}

	private _scheduleInboundPrune() {
		if (this.closed || this._inboundPruneTimer) return;
		this._inboundPruneTimer = setTimeout(() => {
			this._inboundPruneTimer = undefined;
			if (this.closed) return;
			this._pruneInboundInactive();
			if (this.inboundStreams.length > 1) {
				// schedule again if still multiple
				this._scheduleInboundPrune();
			}
		}, PeerStreams.INBOUND_IDLE_MS);
	}

	private _pruneInboundInactive() {
		if (this.closed || this.inboundStreams.length <= 1) return;
		const now = Date.now();
		// Keep at least one (the most recently active)
		this.inboundStreams.sort((a, b) => b.lastActivity - a.lastActivity);
		const keep = this.inboundStreams[0];
		const survivors: typeof this.inboundStreams = [keep];
		for (let i = 1; i < this.inboundStreams.length; i++) {
			const candidate = this.inboundStreams[i];
			if (now - candidate.lastActivity <= PeerStreams.INBOUND_IDLE_MS) {
				survivors.push(candidate);
				continue; // still active
			}
			try {
				candidate.abortController.abort();
			} catch {}
			closeRawStreamBestEffort(candidate.raw);
		}
		this.inboundStreams = survivors;
		// update legacy references if they were pruned
		if (!this.inboundStreams.includes(keep)) {
			this.rawInboundStream = this.inboundStreams[0]?.raw;
			this.inboundStream = this.inboundStreams[0]?.iterable;
		}
	}

	public forcePruneInbound() {
		if (this._inboundPruneTimer) {
			clearTimeout(this._inboundPruneTimer);
			this._inboundPruneTimer = undefined;
		}
		this._pruneInboundInactive();
	}

	public detachInboundStream(
		record: InboundStreamRecord,
		reason: Error = new AbortError("Inbound stream ended"),
		options?: { closeRaw?: boolean },
	) {
		const index = this.inboundStreams.indexOf(record);
		if (index === -1) return false;
		this.inboundStreams.splice(index, 1);
		try {
			record.abortController.abort(reason);
		} catch {}
		if (options?.closeRaw !== false) {
			try {
				record.raw.abort?.(reason);
			} catch {}
			closeRawStreamBestEffort(record.raw);
		}
		if (this.rawInboundStream === record.raw) {
			const next = this.inboundStreams[0];
			this.rawInboundStream = next?.raw;
			this.inboundStream = next?.iterable;
		}
		if (this.inboundStreams.length <= 1 && this._inboundPruneTimer) {
			clearTimeout(this._inboundPruneTimer);
			this._inboundPruneTimer = undefined;
		}
		this.dispatchEvent(new CustomEvent("stream:inbound"));
		return true;
	}

	/**
	 * Attach a raw outbound stream and setup a write stream
	 */

	async attachOutboundStream(stream: Stream) {
		this.assertOpenForAttachment(stream);
		if (this.outboundStreams.some((candidate) => candidate.raw === stream)) {
			return; // duplicate
		}
		this._addOutboundCandidate(stream);
		if (this.outboundStreams.length === 1) {
			this.dispatchEvent(new CustomEvent("stream:outbound"));
			return;
		}
		this._scheduleOutboundPrune(true);
	}

	private assertOpenForAttachment(stream: Stream) {
		if (!this.closed) return;
		const error = new AbortError("Closed");
		try {
			stream.abort?.(error);
		} catch {}
		closeRawStreamBestEffort(stream);
		throw error;
	}

	private pruneOutboundCandidates() {
		try {
			const candidates = this.outboundStreams;
			if (!candidates.length) return;
			const now = Date.now();
			const healthy = candidates.filter(
				(c: OutboundCandidate) => !c.aborted && c.bytesDelivered > 0,
			);
			let chosen: OutboundCandidate | undefined;
			if (healthy.length === 0) {
				chosen = candidates.reduce((a, b) => (b.created > a.created ? b : a));
			} else {
				let bestScore = -Infinity;
				for (const c of healthy) {
					const age = now - c.created || 1;
					const score = c.bytesDelivered / age;
					if (
						score > bestScore ||
						(score === bestScore && chosen && c.created > chosen.created)
					) {
						bestScore = score;
						chosen = c;
					}
				}
			}
			if (!chosen) return;
			for (const c of candidates) {
				if (c === chosen) continue; // never abort chosen
				try {
					c.raw.abort?.(new AbortError("Replaced outbound stream" as any));
				} catch {
					logger.error("Failed to abort outbound stream");
				}
				try {
					c.pushable.return?.();
				} catch {
					logger.error("Failed to close outbound pushable");
				}
				closeRawStreamBestEffort(c.raw);
			}
			this.outboundStreams = [chosen];
		} catch (e) {
			logger.error(
				"Error promoting outbound candidate: " + (e as any)?.message,
			);
		} finally {
			this.dispatchEvent(new CustomEvent("stream:outbound"));
		}
	}

	public forcePruneOutbound() {
		if (this._outboundPruneTimer) {
			clearTimeout(this._outboundPruneTimer);
			this._outboundPruneTimer = undefined;
		}
		this.pruneOutboundCandidates();
	}

	/**
	 * Internal helper to perform the actual outbound replacement & piping.
	 */
	// _replaceOutboundStream removed (legacy path)

	// Debug/testing helper: list active outbound raw stream ids
	public _debugActiveOutboundIds(): string[] {
		if (this.outboundStreams.length) {
			return this.outboundStreams.map((c) => c.raw.id);
		}
		return this.outboundStreams.map((c) => c.raw.id);
	}

	public _debugOutboundStats(): {
		id: string;
		bytes: number;
		aborted: boolean;
	}[] {
		if (this.outboundStreams.length) {
			return this.outboundStreams.map((c) => ({
				id: c.raw.id,
				bytes: c.bytesDelivered,
				aborted: !!c.aborted,
			}));
		}
		return this.outboundStreams.map((c) => ({
			id: c.raw.id,
			bytes: c.bytesDelivered,
			aborted: !!c.aborted,
		}));
	}

	/**
	 * Closes the open connection to peer
	 */
	close(): Promise<void> {
		if (this.closePromise) return this.closePromise;
		const closing = pDefer<void>();
		// Publish the promise before callbacks can re-enter close().
		this.closePromise = closing.promise;

		this.closed = true;
		// Cancel inbound maintenance before awaiting outbound shutdown.
		if (this._inboundPruneTimer) {
			clearTimeout(this._inboundPruneTimer);
			this._inboundPruneTimer = undefined;
		}
		if (this._outboundPruneTimer) {
			clearTimeout(this._outboundPruneTimer);
			this._outboundPruneTimer = undefined;
		}
		void this.closeImpl().then(closing.resolve, closing.reject);
		return this.closePromise;
	}

	private async closeImpl(): Promise<void> {
		// End the outbound stream
		if (this.outboundStreams.length) {
			for (const c of this.outboundStreams) {
				try {
					await c.pushable.return?.();
				} catch {}
				try {
					c.raw.abort?.(new AbortError("Closed"));
				} catch {}
			}
			this.outboundAbortController.abort();
		}

		// End inbound streams
		if (this.inboundStreams.length) {
			for (const inbound of this.inboundStreams) {
				try {
					inbound.abortController.abort();
				} catch {
					logger.error("Failed to abort inbound stream");
				}
				try {
					// Best-effort shutdown: on some transports (notably websockets),
					// awaiting a graceful close can hang indefinitely if the remote is
					// concurrently stopping. Abort immediately and do not await close.
					try {
						inbound.raw.abort?.(new AbortError("Closed"));
					} catch {
						// ignore
					}
					closeRawStreamBestEffort(inbound.raw);
				} catch {
					logger.error("Failed to close inbound stream");
				}
			}
		}

		this.usedBandWidthTracker.stop();

		this.dispatchEvent(new CustomEvent("close"));

		this.outboundStreams = [];

		this.rawInboundStream = undefined;
		this.inboundStream = undefined;
		this.inboundStreams = [];
	}
}

/**
 * Public .peers is mutable. Only peers installed by addPeer have queue
 * listeners, so a direct Map.set (even a same-size replacement) invalidates
 * that key's accounting until it reports a measured value.
 */
class PeerStreamMap extends Map<string, PeerStreams> {
	private readonly queued = new Map<string, number>();
	private total = 0;

	constructor(private readonly onRelease: () => void) {
		super();
	}

	get queuedBytes(): number | undefined {
		return this.queued.size === this.size ? this.total : undefined;
	}

	updateQueuedBytes(key: string, bytes: number) {
		const previous = this.queued.get(key);
		if (previous === bytes) return;
		this.queued.set(key, bytes);
		this.total += bytes - (previous ?? 0);
		// When a managed peer is reinserted, the first observed size may
		// already be a drain from the previously untracked queue.
		if (previous == null || bytes < previous) this.onRelease();
	}

	private forget(key: string) {
		const previous = this.queued.get(key);
		this.queued.delete(key);
		this.total -= previous ?? 0;
		if (previous !== 0) this.onRelease();
	}

	override set(key: string, peer: PeerStreams) {
		const old = this.get(key);
		super.set(key, peer);
		if (old && old !== peer) this.forget(key);
		return this;
	}

	override delete(key: string) {
		if (!super.delete(key)) return false;
		this.forget(key);
		return true;
	}

	override clear() {
		super.clear();
		this.queued.clear();
		this.total = 0;
		this.onRelease();
	}
}

type DialerOptions = {
	retryDelay: number;
};
type PrunerOptions = {
	interval: number; // how often to check for pruning
	bandwidth?: number; // Mbps, unlimited if unset
	maxBuffer?: number; // max queued bytes until pruning
	connectionTimeout: number; // how long a pruned connection should be treated as non wanted
};
type ConnectionManagerOptions = {
	minConnections: number;
	maxConnections: number;
	dialer?: DialerOptions;
	pruner?: PrunerOptions;
};

export type ConnectionManagerArguments =
	| (Partial<Pick<ConnectionManagerOptions, "minConnections">> &
			Partial<Pick<ConnectionManagerOptions, "maxConnections">> & {
				pruner?: Partial<PrunerOptions> | false;
			} & { dialer?: Partial<DialerOptions> | false })
	| false;

type OutboundQueueArguments =
	| {
			maxBufferedBytes?: number;
			reservedPriorityBytes?: number;
			maxTotalBufferedBytes?: number;
			reservedTotalPriorityBytes?: number;
	  }
	| false;

const NATIVE_WIRE_RECORD_WORDS = 4;
const NATIVE_WIRE_FLAG_DECODE_OK = 0x01;
const NATIVE_WIRE_VERIFY_VERIFIED = 1;
const NATIVE_WIRE_VERIFY_UNSUPPORTED = 2;

export type DirectStreamOptions = {
	canRelayMessage?: boolean;
	messageProcessingConcurrency?: number;
	maxInboundStreams?: number;
	maxOutboundStreams?: number;
	inboundIdleTimeout?: number; // override PeerStreams.INBOUND_IDLE_MS
	connectionManager?: ConnectionManagerArguments;
	seekTimeout?: number;
	routeMaxRetentionPeriod?: number;
	/**
	 * Best-effort bounds for the per-process route cache. These exist to prevent
	 * unbounded memory growth in large networks/simulations.
	 */
	routeCacheMaxFromEntries?: number;
	routeCacheMaxTargetsPerFrom?: number;
	routeCacheMaxRelaysPerTarget?: number;
	/**
	 * Share node-level routing/session state across DirectStream instances created
	 * from the same libp2p private key.
	 *
	 * This reduces duplicated topology knowledge when multiple protocols run on
	 * the same node (e.g. pubsub + fanout overlays).
	 *
	 * Defaults to `true`.
	 */
	sharedRouting?: boolean;
	seenCacheMax?: number;
	seenCacheTtlMs?: number;
	outboundQueue?: OutboundQueueArguments;
	/**
	 * Offload inbound envelope decode + signature verification to a native
	 * (wasm) module (`@peerbit/network-rust`). Frames arriving within the
	 * same tick are verified as one batch. When unset (the default) the pure
	 * TS path is used, byte-for-byte unchanged.
	 */
	nativeWire?: NativeWire;
	/**
	 * Run the DirectStream protocol state machine (routing table, seen-cache
	 * dedup, outbound lane scheduling, relay/ack decisions) in the native
	 * (wasm) core from `@peerbit/network-rust`; implies `nativeWire` for the
	 * inbound batch decode+verify unless one is given explicitly. JS keeps
	 * the sockets and the public API/events; routing decisions come from the
	 * core. Off by default; `false` also opts out of any test-time injected
	 * core (see `RUST_CORE_GLOBAL_KEY`).
	 */
	rustCore?: RustCoreStream | false;
};

type ConnectionManagerLike = {
	getConnections(peerId?: PeerId): Connection[];
	getConnectionsMap(): {
		get(peer: PeerId): Connection[] | undefined;
	};
	getDialQueue(): Array<{ peerId?: PeerId }>;
	isDialable(
		multiaddr: Multiaddr | Multiaddr[],
		options?: unknown,
	): Promise<boolean>;
	openConnection(
		peer: PeerId | Multiaddr | Multiaddr[],
		options?: unknown,
	): Promise<Connection>;
	closeConnections(peer: PeerId, options?: AbortOptions): Promise<void>;
};

export interface DirectStreamComponents {
	peerId: PeerId;
	addressManager: AddressManager;
	registrar: Registrar;
	connectionManager: ConnectionManagerLike;
	peerStore: PeerStore;
	events: TypedEventTarget<Libp2pEvents>;
	privateKey: PrivateKey;
}

type SharedRoutingState = {
	session: number;
	routes: RoutesLike;
	controller: AbortController;
	consumers: Set<DirectStream<any>>;
	// Exists only during synchronous dispatch; nested route replacement supersedes it.
	reachableNotifications: Map<string, symbol>;
};

type DeliveryHealthCheck = {
	timer: ReturnType<typeof setTimeout>;
	owners: Set<object>;
};

const sharedRoutingByPrivateKey = new WeakMap<PrivateKey, SharedRoutingState>();

export type PublishOptions = (WithMode | WithTo) &
	PriorityOptions &
	ResponsePriorityOptions &
	ExpiresAtOptions &
	ExpiresInOptions &
	WithExtraSigners;

/**
 * Sets an expiry relative to the timestamp captured in the signed message
 * header. This avoids caller-side clock drift between computing an absolute
 * expiry and constructing the header.
 */
export type ExpiresInOptions = {
	expiresInMs?: number;
};

export abstract class DirectStream<
			Events extends { [s: string]: any } = StreamEvents,
		>
		extends TypedEventEmitter<Events>
		implements WaitForPeer, PublicKeyFromHashResolver
	{
	public peerId: PeerId;
	public publicKey: PublicSignKey;
	public publicKeyHash: string;
	public sign: (bytes: Uint8Array) => Promise<SignatureWithKey>;
	private signPreparedSha256: (bytes: Uint8Array) => Promise<SignatureWithKey>;

	public started: boolean;
	public stopping: boolean;
	/**
	 * Map of peer streams
	 */
	public peers: Map<string, PeerStreams>;
	// Replacements must not orphan teardown that beforeStop still needs to drain.
	private readonly retiredPeerStreams = new Set<PeerStreams>();
	private readonly removingPeerStreams = new WeakSet<PeerStreams>();
	public peerKeyHashToPublicKey: Map<string, PublicSignKey>;
	public routes: RoutesLike;
	/**
	 * If router can relay received messages, even if not subscribed
	 */
	public canRelayMessage: boolean;
	/**
	 * if publish should emit to self, if subscribed
	 */

	public queue: Queue;
	public multicodecs: string[];
	public seenCache: Cache<number>;
	private _registrarTopologyIds: string[] | undefined;
	private _peerConnectListener?: (ev: any) => void;
	private _peerDisconnectListener?: (ev: any) => void;
	private readonly maxInboundStreams?: number;
	private readonly maxOutboundStreams?: number;
	connectionManagerOptions: ConnectionManagerOptions;
	private recentDials?: Cache<string>;
	private healthChecks: Map<string, DeliveryHealthCheck>;
			private pruneConnectionsTimeout: ReturnType<typeof setInterval>;
			private prunedConnectionsCache?: Cache<string>;
			private pruneToLimitsInFlight?: Promise<void>;
			private _startInFlight?: Promise<void>;
			private _stopInFlight?: Promise<void>;
			private _networkStopPromise?: Promise<void>;
			private routeMaxRetentionPeriod: number;
	private routeCacheMaxFromEntries?: number;
	private routeCacheMaxTargetsPerFrom?: number;
	private routeCacheMaxRelaysPerTarget?: number;
	private readonly sharedRouting: boolean;
	private readonly outboundQueueOptions?: OutboundQueueOptions;
	private readonly totalOutboundQueueWaiters: Set<{
		stream: PeerStreams;
		limitBytes: number;
		deferred: DeferredPromise<void>;
	}> = new Set();
	private sharedRoutingKey?: PrivateKey;
	private sharedRoutingState?: SharedRoutingState;
	private reachableNotifications?: Map<string, symbol>;
	private readonly nativeWire?: NativeWire;
	protected readonly rustCore?: RustCoreStream;
	private readonly rustSeenCache?: RustSeenCache;
	private pendingNativeWireFrames: {
		from: PublicSignKey;
		peerStreams: PeerStreams;
		bytes: Uint8ArrayList;
		done: DeferredPromise<void>;
	}[] = [];
	private nativeWireFlushScheduled = false;
	/**
	 * Always-on counters recording where per-frame wire work executed. Tests
	 * and benchmarks use them to prove the native path leaves no per-message
	 * JS decode/verify work on the hot path. `tsEnvelopeDecodes` counts the
	 * TS envelope object materializations (`Message.from`); on the native
	 * path that object only feeds the routing state machine and app-facing
	 * events, holding the payload as a zero-copy view, while decode
	 * validation and signature verification stay native.
	 */
	public readonly wireCounters = {
		/** Frames decoded and signature-verified by the native wire module. */
		nativeFrames: 0,
		/** Frames where the native decode failed and the TS path took over. */
		nativeFallbackFrames: 0,
		/** Frames processed without a native wire module (pure TS path). */
		tsFrames: 0,
		/** TS-side signature verifications (not pre-seeded by native decode). */
		tsSignatureVerifies: 0,
		/** TS envelope object materializations (`Message.from`). */
		tsEnvelopeDecodes: 0,
	};

	// for sequential creation of outbound streams
		public outboundInflightQueue: Pushable<{
			connection: Connection;
			peerId: PeerId;
		}>;

		seekTimeout: number;
		closeController: AbortController;
		session: number;
		_outboundPump: ReturnType<typeof pipe> | undefined;

	private _ackCallbacks: Map<
		string,
		{
			promise: Promise<void>;
			shared: boolean;
			callback: (
				ack: ACK,
				messageThrough: PeerStreams,
				messageFrom?: PeerStreams,
			) => void;
			clear: () => void;
			bindDirectAttempt?: (peer: PeerStreams) => void;
			onPeerReplacement?: (current: PeerStreams) => void;
		}
	>;

	constructor(
		readonly components: DirectStreamComponents,
		multicodecs: string[],
		options?: DirectStreamOptions,
	) {
		super();
		const {
			canRelayMessage = true,
			messageProcessingConcurrency = 10,
				maxInboundStreams,
				maxOutboundStreams,
				connectionManager,
					seekTimeout = SEEK_DELIVERY_TIMEOUT,
					routeMaxRetentionPeriod = ROUTE_MAX_RETANTION_PERIOD,
					routeCacheMaxFromEntries,
					routeCacheMaxTargetsPerFrom,
				routeCacheMaxRelaysPerTarget,
				sharedRouting = true,
				seenCacheMax = 1e6,
				seenCacheTtlMs = 10 * 60 * 1e3,
				inboundIdleTimeout,
				outboundQueue,
				nativeWire,
				rustCore,
			} = options || {};

		this.rustCore =
			rustCore === false ? undefined : (rustCore ?? resolveInjectedRustCore());
		this.nativeWire = nativeWire ?? this.rustCore?.nativeWire;
		this.rustSeenCache = this.rustCore?.createSeenCache({
			max: Math.max(1, Math.floor(seenCacheMax)),
			ttl: Math.max(1, Math.floor(seenCacheTtlMs)),
		});
		const signKey = getKeypairFromPrivateKey(components.privateKey);
		this.seekTimeout = seekTimeout;
		this.sign = (bytes) => signKey.sign(bytes, PreHash.SHA_256);
		this.signPreparedSha256 = async (bytes) => {
			const signature = await signKey.sign(bytes, PreHash.NONE);
			signature.prehash = PreHash.SHA_256;
			return signature;
		};
		this.peerId = components.peerId;
		this.publicKey = signKey.publicKey;
		if (inboundIdleTimeout != null)
			PeerStreams.INBOUND_IDLE_MS = inboundIdleTimeout;
		if (maxInboundStreams != null)
			PeerStreams.MAX_INBOUND_STREAMS = maxInboundStreams;
		this.publicKeyHash = signKey.publicKey.hashcode();
		this.multicodecs = multicodecs;
		this.started = false;
			this.peers = new PeerStreamMap(() =>
				this.notifyTotalOutboundQueueWaiters(),
			);
			this.canRelayMessage = canRelayMessage;
			this.healthChecks = new Map();
			this.queue = new Queue({ concurrency: messageProcessingConcurrency });
			this.maxInboundStreams = maxInboundStreams;
			this.maxOutboundStreams = maxOutboundStreams;
			this.seenCache = new Cache({
				max: Math.max(1, Math.floor(seenCacheMax)),
				ttl: Math.max(1, Math.floor(seenCacheTtlMs)),
			});
			this.routeMaxRetentionPeriod = routeMaxRetentionPeriod;
			this.routeCacheMaxFromEntries = routeCacheMaxFromEntries;
			this.routeCacheMaxTargetsPerFrom = routeCacheMaxTargetsPerFrom;
			this.routeCacheMaxRelaysPerTarget = routeCacheMaxRelaysPerTarget;
			this.sharedRouting = sharedRouting !== false;
			this.peerKeyHashToPublicKey = new Map();
			this._onIncomingStream = this._onIncomingStream.bind(this);
			this.onPeerConnected = this.onPeerConnected.bind(this);
			this.onPeerDisconnected = this.onPeerDisconnected.bind(this);

		this._ackCallbacks = new Map();

		if (connectionManager === false || connectionManager === null) {
			this.connectionManagerOptions = {
				maxConnections: Number.MAX_SAFE_INTEGER,
				minConnections: 0,
				dialer: undefined,
				pruner: undefined,
			};
		} else {
			this.connectionManagerOptions = {
				maxConnections: DEFAULT_MAX_CONNECTIONS,
				minConnections: DEFAULT_MIN_CONNECTIONS,
				...connectionManager,
				dialer:
					connectionManager?.dialer !== false &&
					connectionManager?.dialer !== null
						? { retryDelay: 60 * 1000, ...connectionManager?.dialer }
						: undefined,
				pruner:
					connectionManager?.pruner !== false &&
					connectionManager?.pruner !== null
						? {
								connectionTimeout: DEFAULT_PRUNED_CONNNECTIONS_TIMEOUT,
								interval: DEFAULT_PRUNE_CONNECTIONS_INTERVAL,
								maxBuffer: MAX_QUEUED_BYTES,
								...connectionManager?.pruner,
							}
						: undefined,
			};
		}
		if (outboundQueue === false) {
			this.outboundQueueOptions = undefined;
		} else {
			const maxBufferedBytes = Math.max(
				MAX_DATA_LENGTH_OUT,
				Math.floor(
					outboundQueue?.maxBufferedBytes ?? DEFAULT_OUTBOUND_QUEUE_MAX_BYTES,
				),
			);
			const reservedPriorityBytes = Math.max(
				0,
				Math.min(
					maxBufferedBytes,
					Math.floor(
						outboundQueue?.reservedPriorityBytes ??
							DEFAULT_OUTBOUND_QUEUE_RESERVED_PRIORITY_BYTES,
					),
				),
			);
			const maxTotalBufferedBytes = Math.max(
				maxBufferedBytes,
				Math.floor(
					outboundQueue?.maxTotalBufferedBytes ??
						this.connectionManagerOptions.pruner?.maxBuffer ??
						MAX_QUEUED_BYTES,
				),
			);
			const reservedTotalPriorityBytes = Math.max(
				0,
				Math.min(
					maxTotalBufferedBytes,
					Math.floor(
						outboundQueue?.reservedTotalPriorityBytes ??
							DEFAULT_OUTBOUND_QUEUE_RESERVED_PRIORITY_BYTES,
					),
				),
			);
			this.outboundQueueOptions = {
				maxBufferedBytes,
				reservedPriorityBytes,
				maxTotalBufferedBytes,
				reservedTotalPriorityBytes,
			};
		}

		this.recentDials = this.connectionManagerOptions.dialer
			? new Cache({
					ttl: this.connectionManagerOptions.dialer.retryDelay,
					max: 1e3,
				})
			: undefined;

			this.prunedConnectionsCache = this.connectionManagerOptions.pruner
				? new Cache({
						max: 1e6,
						ttl: this.connectionManagerOptions.pruner.connectionTimeout,
					})
				: undefined;
		}

		private createRoutes(signal: AbortSignal): RoutesLike {
			if (this.rustCore) {
				return this.rustCore.createRoutes({
					me: this.publicKeyHash,
					routeMaxRetentionPeriod: this.routeMaxRetentionPeriod,
					signal,
					maxFromEntries: this.routeCacheMaxFromEntries,
					maxTargetsPerFrom: this.routeCacheMaxTargetsPerFrom,
					maxRelaysPerTarget: this.routeCacheMaxRelaysPerTarget,
				});
			}
			return new Routes(this.publicKeyHash, {
				routeMaxRetentionPeriod: this.routeMaxRetentionPeriod,
				signal,
				maxFromEntries: this.routeCacheMaxFromEntries,
				maxTargetsPerFrom: this.routeCacheMaxTargetsPerFrom,
				maxRelaysPerTarget: this.routeCacheMaxRelaysPerTarget,
			});
		}

		private pruneConnectionsToLimits(): Promise<void> {
			if (this.pruneToLimitsInFlight) {
				return this.pruneToLimitsInFlight;
			}
			this.pruneToLimitsInFlight = (async () => {
				// Respect minConnections as a hard floor.
				const maxConnections = Math.max(
					this.connectionManagerOptions.minConnections,
					this.connectionManagerOptions.maxConnections,
				);
				if (this.peers.size <= maxConnections) {
					return;
				}

				// Prune in batches so we can quickly recover from join storms without waiting
				// for repeated pruner ticks. Bound work per run to avoid starving the event loop.
				const maxPrunes = Math.min(256, Math.max(1, this.peers.size - maxConnections));
				for (let i = 0; i < maxPrunes; i++) {
					if (this.peers.size <= maxConnections) break;
					const before = this.peers.size;
					await this.pruneConnections();
					if (this.peers.size >= before) break; // nothing prunable
				}
			})().finally(() => {
				this.pruneToLimitsInFlight = undefined;
			});
			return this.pruneToLimitsInFlight;
		}

		async start() {
			// Do not queue a restart behind teardown; callers can retry after stop resolves.
			if (this._stopInFlight || this.stopping) return;
			if (this.started) return;
			if (this._startInFlight) return this._startInFlight;
			this.stopping = false;
			this._networkStopPromise = undefined;
			this._startInFlight = this._startImpl().finally(() => {
				this._startInFlight = undefined;
			});
			return this._startInFlight;
		}

		private async _startImpl() {
			if (this.started) {
				return;
			}

			await ready;

			this.closeController = new AbortController();

		this.outboundInflightQueue = pushable({ objectMode: true });

		const drainOutbound = async (
			source: AsyncIterable<{ peerId: PeerId; connection: Connection }>,
		) => {
			for await (const { peerId, connection } of source) {
				if (this.stopping || !this.started) break; // do not 'return' – finish loop cleanly

				// Skip closed/closing connections
				if (connection?.timeline?.close != null) {
					logger.trace(
						"skip outbound stream on closed connection %s",
						connection.remoteAddr?.toString(),
					);
					continue;
				}

				try {
					// Pass an abort + timeout into your stream open so it cannot hang forever
					const attemptSignal = anySignal([
						this.closeController.signal,
						AbortSignal.timeout(DEFAULT_CREATE_OUTBOUND_STREAM_TIMEOUT), // pick a sensible per-attempt cap
					]);
					try {
						await this.createOutboundStream(peerId, connection, {
							signal: attemptSignal,
						});
					} finally {
						attemptSignal.clear?.();
					}
				} catch (e: any) {
					// Treat common shutdowny errors as transient – do NOT crash the pump
					const msg = String(e?.message ?? e);
					if (
						e?.code === "ERR_STREAM_RESET" ||
						/unexpected end of input|ECONNRESET|EPIPE|Muxer closed|Premature close/i.test(
							msg,
						)
					) {
						logger.trace(
							"createOutboundStream transient failure (%s): %s",
							connection?.remoteAddr,
							msg,
						);
					} else {
						warn(
							"createOutboundStream failed (%s): %o",
							connection?.remoteAddr,
							e,
						);
					}
					// continue to next item
				}
			}
		};

		this._outboundPump = pipe(this.outboundInflightQueue, drainOutbound).catch(
			(e) => {
				// Only log if we didn't intentionally abort
				if (!this.closeController.signal.aborted) {
					logger.error("outbound inflight pipeline crashed: %o", e);
					// Optional: restart the pump to self-heal
					this._outboundPump = pipe(
						this.outboundInflightQueue,
						drainOutbound,
					).catch((err) =>
						logger.error("outbound pump crashed again: %o", err),
					);
				}
			},
		);

		this.closeController.signal.addEventListener("abort", () => {
			this.outboundInflightQueue.return();
		});

		if (this.sharedRouting) {
			const key = this.components.privateKey;
			this.sharedRoutingKey = key;
			let state = sharedRoutingByPrivateKey.get(key);
			if (!state) {
				const controller = new AbortController();
				state = {
					session: Date.now(),
					controller,
					routes: this.createRoutes(controller.signal),
					consumers: new Set(),
					reachableNotifications: new Map(),
				};
				sharedRoutingByPrivateKey.set(key, state);
			} else {
				// Best-effort: prefer the strictest cleanup policy among co-located protocols.
				state.routes.routeMaxRetentionPeriod = Math.min(
					state.routes.routeMaxRetentionPeriod,
					this.routeMaxRetentionPeriod,
				);
			}

			state.consumers.add(this);
			this.sharedRoutingState = state;
			this.session = state.session;
			this.routes = state.routes;
		} else {
			this.session = Date.now();
			this.routes = this.createRoutes(this.closeController.signal);
		}

		this.started = true;
		logger.trace("starting");

		// Incoming streams
		// Called after a peer dials us
		await Promise.all(
			this.multicodecs.map((multicodec) =>
				this.components.registrar.handle(multicodec, this._onIncomingStream, {
					maxInboundStreams: this.maxInboundStreams,
					maxOutboundStreams: this.maxOutboundStreams,
					runOnLimitedConnection: false,
				}),
			),
		);

		// register protocol with topology
		// Topology callbacks called on connection manager changes
		this._registrarTopologyIds = await Promise.all(
			this.multicodecs.map((multicodec) =>
				this.components.registrar.register(multicodec, {
					onConnect: this.onPeerConnected.bind(this),
					onDisconnect: this.onPeerDisconnected.bind(this),
					notifyOnLimitedConnection: false,
				}),
			),
		);

		// Best-effort fallback: topology callbacks can depend on identify/protocol
		// discovery. Some test environments connect peers without triggering the
		// per-protocol topology immediately. Listening to peer connection events
		// ensures we still attempt to open outbound streams opportunistically.
		this._peerConnectListener = (ev: any) => {
			if (this.stopping || !this.started) return;
			const peerId = (ev as any)?.detail ?? (ev as any)?.peerId;
			if (!peerId) return;
			const conns = this.components.connectionManager.getConnections(peerId);
			if (!conns || conns.length === 0) return;
			let conn = conns[0]!;
			for (const c of conns) {
				if (!isWebsocketConnection(c)) {
					conn = c;
					break;
				}
			}
			void this.onPeerConnected(peerId, conn);
		};
		this._peerDisconnectListener = (ev: any) => {
			if (this.stopping || !this.started) return;
			const peerId = (ev as any)?.detail ?? (ev as any)?.peerId;
			if (!peerId) return;
			const conns = this.components.connectionManager.getConnections(peerId);
			const conn = conns && conns.length > 0 ? conns[0] : undefined;
			void this.onPeerDisconnected(peerId, conn);
		};
		try {
			this.components.events.addEventListener(
				"peer:connect",
				this._peerConnectListener as any,
			);
			this.components.events.addEventListener(
				"peer:disconnect",
				this._peerDisconnectListener as any,
			);
		} catch {
			// ignore unsupported event targets
		}

		// All existing connections are like new ones for us. To deduplication on remotes so we only resuse one connection for this protocol (we could be connected with many connections)
		const peerToConnections: Map<string, Connection[]> = new Map();
		const connections = this.components.connectionManager.getConnections();
		for (const conn of connections) {
			let arr = peerToConnections.get(conn.remotePeer.toString());
			if (!arr) {
				arr = [];
				peerToConnections.set(conn.remotePeer.toString(), arr);
			}
			arr.push(conn);
		}
		for (const [_peer, arr] of peerToConnections) {
			let conn = arr[0]; // TODO choose TCP when both websocket and tcp exist
			for (const c of arr) {
				if (!isWebsocketConnection(c)) {
					// TODO what is correct connection prioritization?
					conn = c; // always favor non websocket address
					break;
				}
			}

			await this.onPeerConnected(conn.remotePeer, conn);
		}
		if (this.connectionManagerOptions.pruner) {
			const pruneConnectionsLoop = () => {
				if (this.stopping || !this.connectionManagerOptions.pruner) {
					return;
				}
				this.pruneConnectionsTimeout = setTimeout(() => {
					this.maybePruneConnections().finally(() => {
						if (this.stopping || !this.started) {
							return;
						}
						pruneConnectionsLoop();
					});
				}, this.connectionManagerOptions.pruner.interval);
			};
			pruneConnectionsLoop();
		}
	}

	/**
	 * Finish network teardown while libp2p still owns open transport connections.
	 * Subclass resource cleanup remains in the normal stop phase.
	 */
	beforeStop(): Promise<void> {
		if (this._networkStopPromise) return this._networkStopPromise;
		if (!this.started && !this._startInFlight) return Promise.resolve();
		return this.stopNetwork();
	}

	/**
	 * Unregister the pubsub protocol and the streams with other peers will be closed.
	 */
	stop(): Promise<void> {
		if (this._stopInFlight) return this._stopInFlight;
		if (!this.started && !this._startInFlight && !this._networkStopPromise) {
			return Promise.resolve();
		}
		this.stopping = true;
		const starting = this._startInFlight;
		this._stopInFlight = this._stopAfterStart(starting).finally(() => {
			this.stopping = false;
			this._stopInFlight = undefined;
		});
		return this._stopInFlight;
	}

	private async _stopAfterStart(starting?: Promise<void>): Promise<void> {
		let startFailed = false;
		let startFailure: unknown;
		try {
			await starting;
		} catch (error) {
			startFailed = true;
			startFailure = error;
		}

		let stopFailed = false;
		let stopFailure: unknown;
		if (this.started || this._networkStopPromise) {
			try {
				if (this.started) await this._stopImpl();
				else await this._networkStopPromise;
			} catch (error) {
				stopFailed = true;
				stopFailure = error;
			}
		}

		if (startFailed && stopFailed) {
			throw new AggregateError(
				[startFailure, stopFailure],
				"DirectStream start and rollback stop failed",
			);
		}
		if (stopFailed) throw stopFailure;
		if (startFailed) throw startFailure;
	}

	private stopNetwork(): Promise<void> {
		if (this._networkStopPromise) return this._networkStopPromise;
		this.stopping = true;
		this._networkStopPromise = this.stopNetworkAfterStart(
			this._startInFlight,
		).finally(() => {
			// Startup can fail before marking the service started. In that case no
			// normal stop is required to make a subsequent start possible.
			if (!this.started && !this._stopInFlight) this.stopping = false;
		});
		return this._networkStopPromise;
	}

	private async stopNetworkAfterStart(starting?: Promise<void>): Promise<void> {
		// A failed startup may still have installed handlers or opened streams.
		// Its caller observes the startup error; teardown must still drain them.
		await starting?.catch(() => {});

		clearTimeout(this.pruneConnectionsTimeout);
		try {
			if (this._peerConnectListener) {
				this.components.events.removeEventListener(
					"peer:connect",
					this._peerConnectListener as any,
				);
			}
			if (this._peerDisconnectListener) {
				this.components.events.removeEventListener(
					"peer:disconnect",
					this._peerDisconnectListener as any,
				);
			}
		} catch {
			// ignore unsupported event targets
		}
		this._peerConnectListener = undefined;
		this._peerDisconnectListener = undefined;

		await Promise.all(
			this.multicodecs.map((x) => this.components.registrar.unhandle(x)),
		);

		// unregister protocol and handlers
		if (this._registrarTopologyIds != null) {
			await Promise.all(
				this._registrarTopologyIds.map((id) =>
					this.components.registrar.unregister(id),
				),
			);
		}

		this.outboundInflightQueue?.end();
		this.closeController?.abort();
		for (const check of this.healthChecks.values()) clearTimeout(check.timer);
		this.healthChecks.clear();
		// A stream open may settle after abort and still need to dispose its raw
		// stream. Keep that work ahead of connection-manager shutdown as well.
		await this._outboundPump;
		this._outboundPump = undefined;

		const closes = await Promise.allSettled(
			[...this.peers.values(), ...this.retiredPeerStreams].map((peer) =>
				peer.close(),
			),
		);
		const failures = closes.flatMap((result) =>
			result.status === "rejected" ? [result.reason] : [],
		);
		if (failures.length) {
			throw new AggregateError(failures, "Peer stream teardown failed");
		}
	}

	private async _stopImpl(): Promise<void> {
		const sharedState = this.sharedRoutingState;
		const sharedKey = this.sharedRoutingKey;
		this.started = false;
		logger.trace("stopping");
		try {
			await this.stopNetwork();
		} finally {
			// Failed teardown must not retain a stopped service in the shared owners.
			this.sharedRoutingState = undefined;
			this.sharedRoutingKey = undefined;
			if (sharedState && sharedKey) {
				sharedState.consumers.delete(this);
				if (sharedState.consumers.size === 0) {
					try {
						sharedState.routes.clear();
					} catch {
						// ignore
					}
					try {
						sharedState.controller.abort();
					} catch {
						// ignore
					}
					sharedRoutingByPrivateKey.delete(sharedKey);
				}
			}
		}
		this.prunedConnectionsCache?.clear();

		this.queue.clear();
		this.peers.clear();
		this.seenCache.clear();
		this.rustSeenCache?.clear();
		for (const pending of this.pendingNativeWireFrames) {
			pending.done.resolve();
		}
		this.pendingNativeWireFrames = [];
		// When routing is shared across co-located protocols, only clear once the last
		// instance stops. Otherwise we'd wipe routes still in use by other services.
		if (!sharedState) {
			this.routes.clear();
		}
		this.peerKeyHashToPublicKey.clear();

		for (const [_k, v] of this._ackCallbacks) {
			v.clear();
		}

		this._ackCallbacks.clear();
		logger.trace("stopped");
	}

	isStarted() {
		return this.started;
	}

	/**
	 * On an inbound stream opened
	 */

	protected async _onIncomingStream(stream: Stream, connection: Connection) {
		if (this.stopping || !this.isStarted()) {
			closeRawStreamBestEffort(stream);
			return;
		}
		const peerId = connection.remotePeer;
		if (stream.protocol == null) {
			stream.abort(new Error("Stream was not multiplexed"));
			return;
		}

		const publicKey = getPublicKeyFromPeerId(peerId);

		if (this.prunedConnectionsCache?.has(publicKey.hashcode())) {
			// Reject immediately: graceful transport shutdown can race other
			// incoming protocol negotiations that still need to reset their streams.
			connection.abort(new AbortError("Connection was pruned"));
			await this.components.peerStore.delete(peerId);
			return;
		}

		try {
			const peer = this.addPeer(peerId, publicKey, stream.protocol, connection.id);
			const inboundRecord = peer.attachInboundStream(stream);
			this.processMessages(peer.publicKey, inboundRecord, peer).catch(logError);
		} catch (error) {
			try {
				stream.abort(error as Error);
			} catch {}
			closeRawStreamBestEffort(stream);
			throw error;
		}

		// try to create outbound stream
		await this.outboundInflightQueue.push({ peerId, connection });
	}

	protected async createOutboundStream(
		peerId: PeerId,
		connection: Connection,
		opts?: { signal?: AbortSignal },
	) {
		for (const existingStreams of connection.streams) {
			if (
				existingStreams.protocol &&
				this.multicodecs.includes(existingStreams.protocol) &&
				existingStreams.direction === "outbound"
			) {
				return;
			}
		}

		let stream: Stream = undefined as any; // TODO types
		let tries = 0;
		let peer: PeerStreams = undefined as any;
		const peerKey = getPublicKeyFromPeerId(peerId);
		while (tries <= 3) {
			tries++;
			if (this.stopping || !this.started) {
				return;
			}

			try {
				const streamSignal = anySignal([
					this.closeController.signal,
					...(opts?.signal ? [opts.signal] : []),
				]);
				try {
					stream = await connection.newStream(this.multicodecs, {
						// TODO this property seems necessary, together with waitFor isReadable when making sure two peers are conencted before talking.
						// research whether we can do without this so we can push data without beeing able to send
						// more info here https://github.com/libp2p/js-libp2p/issues/2321
						negotiateFully: true,
						signal: streamSignal,
					});
				} finally {
					streamSignal.clear?.();
				}

				if (stream.protocol == null) {
					stream.abort(new Error("Stream was not multiplexed"));
					return;
				}

				if (this.stopping || !this.started) {
					// we closed before we could create the stream
					stream.abort(new Error("Closed"));
					return;
				}
				peer = this.addPeer(peerId, peerKey, stream.protocol!, connection.id); // TODO types
				await peer.attachOutboundStream(stream);
			} catch (error: any) {
				if (stream) {
					try {
						stream.abort(error);
					} catch {}
					closeRawStreamBestEffort(stream);
				}
				if (error.code === "ERR_UNSUPPORTED_PROTOCOL") {
					await delay(100);
					continue; // Retry
				}

				if (error instanceof UnsupportedProtocolError) {
					await delay(100);
					continue; // Retry
				}

				if (connection.status !== "open") return;
				if (
					error?.message === "Muxer already closed" ||
					error instanceof ConnectionClosedError ||
					error instanceof MuxerClosedError
				) {
					// A closed muxer cannot open any protocol, even if the transport
					// still reports open. Dispose it so a later dial can reconnect.
					connection.abort(error);
					return;
				}
				if (
					error.code === "ERR_STREAM_RESET" ||
					error instanceof StreamResetError
				) {
					// A single stream reset need not invalidate a healthy connection.
					// Retry within the existing attempt/signal budget; a muxer-wide
					// failure then surfaces on the next open instead of staying cached.
					continue;
				}

				throw error;
			}
			break;
		}
		if (!stream) {
			return;
		}
	}

	/**
	 * Registrar notifies an established connection with protocol
	 */
	public async onPeerConnected(peerId: PeerId, connection: Connection) {
		if (
			this.stopping ||
			!this.isStarted() ||
			connection.limits ||
			connection.status !== "open"
		) {
			return;
		}
		const peerKey = getPublicKeyFromPeerId(peerId);

		if (this.prunedConnectionsCache?.has(peerKey.hashcode())) {
			connection.abort(new AbortError("Connection was pruned"));
			await this.components.peerStore.delete(peerId);
			return; // we recently pruned this connect, dont allow it to connect for a while
		}

		this.outboundInflightQueue.push({ peerId, connection });
	}

	/**
	 * Registrar notifies a closing connection with pubsub protocol
	 */
	protected async onPeerDisconnected(peerId: PeerId, conn?: Connection) {
		if (this.stopping || !this.started) {
			return;
		}

		// PeerId could be me, if so, it means that I am disconnecting
		const peerKey = getPublicKeyFromPeerId(peerId);
		const peerKeyHash = peerKey.hashcode();
		const currentPeer = this.peers.get(peerKeyHash);
		if (!currentPeer || (conn && conn.id !== currentPeer.connId)) return;
		const allConnections =
			this.components.connectionManager.getConnections?.() ?? [];
		const connections = allConnections.filter(
			(connection) => connection.remotePeer.toString() === peerId.toString(),
		);
		if (connections.length > 0) {
			const trackedConnection = conn?.id
				? connections.find((x) => x.id === conn.id)
				: null;
			if (!trackedConnection || connections.length > 1) {
				// Another connection is still alive (or we can't match this disconnect to a tracked connection).
				// Avoid removing the peer entirely, since replication may still be active.
				return;
			}
		}

		if (!this.peers.has(peerKeyHash)) {
			// TODO remove when https://github.com/libp2p/js-libp2p/issues/2369 fixed
			// TODO this code should work even if onPeerDisconnected events are emitted wrongfully. i.e. disconnection should occur and rediscover should be smooth?
			return;
		}
		if (!this.publicKey.equals(peerKey)) {
			const removed = await this._removePeer(peerKey);
			if (
				removed !== currentPeer ||
				this.peers.has(peerKeyHash) ||
				this.stopping ||
				!this.started
			) {
				return;
			}

			// tell dependent peers that there is a node that might have left
			const dependent = this.routes.getDependent(peerKeyHash);

			// Retire the lost next hop, not surviving paths to the same identity.
			this.removePeerFromRoutes(peerKeyHash, true, { neighbourOnly: true });

			const retained = this.routes.isReachable(this.publicKeyHash, peerKeyHash);
			if (
				dependent.length > 0 &&
				!retained &&
				!(await this.announceDeparture(peerKeyHash, dependent))
			) {
				return;
			}

			// Best-effort liveness probe; never let background probe failures crash callers.
			const probedAt = Date.now();
			const alive = this.checkIsAlive([peerKeyHash]).catch(() => false);
			if (retained) {
				// The retained relay path is unconfirmed: the peer may have left, and the
				// path can be a dependent's own route back through us. If the probe
				// fails, retire the peer and send the dependents the departure hint.
				const lifecycle = this.closeController;
				void alive
					.then(
						(ok) =>
							ok ||
							this.retireUnconfirmedPeer(
								peerKeyHash,
								dependent,
								lifecycle,
								probedAt,
							),
					)
					.catch(logError);
			}
		}

		logger.trace("connection ended:" + peerKey.toString());
	}

	/**
	 * Handles a failed liveness probe for a peer whose relay path was retained
	 * when its direct connection closed. The probe's health check usually
	 * retires the peer first, but a probe that fails before that check fires
	 * (for example when a flood write to a closing neighbour rejects) releases
	 * the check, and nothing else would retire the path. Unless the peer
	 * reconnected or a route to it was learned after the probe was sent, it is
	 * removed as a full removal would, and the dependents are told it left.
	 */
	private async retireUnconfirmedPeer(
		peerKeyHash: string,
		dependent: string[],
		lifecycle: AbortController,
		probedAt: number,
	) {
		if (
			this.closeController !== lifecycle ||
			lifecycle.signal.aborted ||
			this.stopping ||
			!this.started
		) {
			return false;
		}
		const refreshed = this.routes
			.getRouteHints(this.publicKeyHash, peerKeyHash)
			.some((hint) => hint.updatedAt > probedAt);
		if (!refreshed) {
			// Keeps a reconnected neighbour; a no-op once the health check removed it.
			this.removePeerFromRoutes(peerKeyHash);
		}
		return (
			dependent.length > 0 &&
			this.announceDeparture(peerKeyHash, dependent, lifecycle)
		);
	}

	/**
	 * Signs and sends a departure hint about a lost peer to the peers that
	 * reached it through us, unless this service restarted or the peer
	 * reconnected or became reachable again in the meantime. Returns whether
	 * the hint was sent.
	 */
	private async announceDeparture(
		peerKeyHash: string,
		dependent: string[],
		lifecycle = this.closeController,
	) {
		const gone = () =>
			this.closeController === lifecycle &&
			!lifecycle.signal.aborted &&
			!this.stopping &&
			this.started &&
			!this.peers.has(peerKeyHash) &&
			!this.routes.isReachable(this.publicKeyHash, peerKeyHash);
		if (!gone()) {
			return false;
		}
		const goodbye = await new Goodbye({
			leaving: [peerKeyHash],
			header: new MessageHeader({
				session: this.session,
				mode: new SilentDelivery({ to: dependent, redundancy: 2 }),
			}),
		}).sign(this.sign);
		if (!gone()) {
			return false;
		}
		await this.publishMessageMaybe(this.publicKey, goodbye);
		return true;
	}

	public removePeerFromRoutes(
		hash: string,
		deleteIfNeighbour = false,
		options?: { neighbourOnly?: boolean },
	) {
		if (this.peers.has(hash) && !deleteIfNeighbour) {
			return;
		}

		const unreachable = this.routes.remove(hash, options);
		const state = this.sharedRoutingState;
		const consumers = [...(state?.consumers ?? [this])];
		const failures: unknown[] = [];
		for (const node of unreachable) {
			// Removing a shared route is one transition for every active protocol,
			// not just the first service to observe the disconnect.
			for (const consumer of consumers) {
				if (
					!consumer.started ||
					consumer.stopping ||
					consumer.routes !== this.routes ||
					(state && consumer.sharedRoutingState !== state) ||
					this.routes.isReachable(this.publicKeyHash, node)
				) {
					continue;
				}
				try {
					consumer.onPeerUnreachable(node);
				} catch (error) {
					failures.push(error);
				} finally {
					// A synchronous listener may already have established a new route.
					if (!this.routes.isReachable(this.publicKeyHash, node)) {
						consumer.peerKeyHashToPublicKey.delete(node);
					}
				}
			}
		}
		if (failures.length === 1) throw failures[0];
		if (failures.length > 1) {
			throw new AggregateError(failures, "Route notification failed");
		}
	}

	public addRouteConnection(
		from: string,
		neighbour: string,
		target: PublicSignKey,
		distance: number,
		session: number,
		remoteSession: number,
	) {
		const targetHash = target.hashcode();
		this.peerKeyHashToPublicKey.set(targetHash, target);
		const update = () => {
			this.routes.add(
				from,
				neighbour,
				targetHash,
				distance,
				session,
				remoteSession,
			);
		};
		if (from !== this.publicKeyHash) {
			update();
			return;
		}
		this.updateReachability(target, update);
	}

	private updateReachability(
		target: PublicSignKey,
		update: () => void,
		afterUpdate?: () => void,
	) {
		const targetHash = target.hashcode();
		const routes = this.routes;
		const state = this.sharedRoutingState;
		const from = this.publicKeyHash;
		const wasReachable = routes.isReachable(from, targetHash);
		const wasReady = routes.isReachable(from, targetHash, 0);
		update();
		const becameReachable = !wasReachable && routes.isReachable(from, targetHash);
		// waitFor(reachable) requires distance zero, so a better route must also
		// wake an existing waiter without repeating same-quality path updates.
		const becameReady = !wasReady && routes.isReachable(from, targetHash, 0);
		if (!becameReachable && !becameReady) {
			afterUpdate?.();
			return;
		}

		const consumers = [...(state?.consumers ?? [this])].map((consumer) => ({
			consumer,
			controller: consumer.closeController,
		}));
		const isCurrent = ({ consumer, controller }: (typeof consumers)[number]) =>
			consumer.started &&
			!consumer.stopping &&
			consumer.closeController === controller &&
			consumer.routes === routes &&
			(!state || consumer.sharedRoutingState === state);
		// Seed every owner before callbacks: the first listener may remove the
		// route synchronously, and all owners need the key for that loss event.
		for (const owner of consumers) {
			if (isCurrent(owner)) {
				owner.consumer.peerKeyHashToPublicKey.set(targetHash, target);
			}
		}

		const notifications =
			state?.reachableNotifications ?? (this.reachableNotifications ??= new Map());
		const notification = Symbol();
		notifications.set(targetHash, notification);
		const failures: unknown[] = [];
		try {
			try {
				afterUpdate?.();
			} catch (error) {
				failures.push(error);
			}
			for (const owner of consumers) {
				if (
					!isCurrent(owner) ||
					notifications.get(targetHash) !== notification ||
					!(
						(becameReachable && routes.isReachable(from, targetHash)) ||
						(becameReady && routes.isReachable(from, targetHash, 0))
					)
				) {
					continue;
				}
				try {
					owner.consumer.onPeerReachable(target);
				} catch (error) {
					failures.push(error);
				}
			}
		} finally {
			if (notifications.get(targetHash) === notification) {
				notifications.delete(targetHash);
			}
		}
		if (failures.length === 1) throw failures[0];
		if (failures.length > 1) {
			throw new AggregateError(failures, "Route notification failed");
		}
	}

	public onPeerReachable(publicKey: PublicSignKey) {
		// override this fn
		this.dispatchEvent(
			new CustomEvent("peer:reachable", { detail: publicKey }),
		);
	}

		public onPeerUnreachable(hash: string) {
			// override this fns
			const key = this.peerKeyHashToPublicKey.get(hash);
			if (!key) {
				// Best-effort: we may only have the hash (no public key) for some routes.
				// Avoid crashing downstream listeners that assume `detail` is a PublicSignKey.
				return;
			}
			this.dispatchEvent(
				// TODO types
				new CustomEvent("peer:unreachable", { detail: key }),
			);
		}

	public updateSession(key: PublicSignKey, session?: number) {
		let changed = false;
		this.updateReachability(
			key,
			() => {
				changed = this.routes.updateSession(key.hashcode(), session);
			},
			() => {
				if (changed) this.onPeerSession(key, session!);
			},
		);
	}
	public invalidateSession(key: string) {
		this.routes.updateSession(key, undefined);
	}

	public getRouteHints(
		target: string,
		from: string = this.publicKeyHash,
	): DirectStreamAckRouteHint[] {
		return this.routes.getRouteHints(from, target);
	}

	public getBestRouteHint(
		target: string,
		from: string = this.publicKeyHash,
	): DirectStreamAckRouteHint | undefined {
		return this.routes.getBestRouteHint(from, target);
	}

	public onPeerSession(key: PublicSignKey, session: number) {
		this.dispatchEvent(
			// TODO types
			new CustomEvent("peer:session", {
				detail: key,
			}),
		);
	}

	/**
	 * Notifies the router that a peer has been connected
	 */
		addPeer(
			peerId: PeerId,
			publicKey: PublicSignKey,
			protocol: string,
			connId: string,
	): PeerStreams {
		if (this.stopping) throw new AbortError("Closed");
		const publicKeyHash = publicKey.hashcode();

		this.clearHealthcheckTimer(publicKeyHash);

		const existing = this.peers.get(publicKeyHash);

		// Reuse only a live object; close has already made attachments impossible.
		if (existing != null && !existing.isClosed) {
			existing.connId = connId;
			return existing;
		}
		if (existing) {
			if (this.retiredPeerStreams.size >= MAX_RETIRED_PEER_STREAMS) {
				throw new AbortError("Too many pending peer stream closes");
			}
			this.retiredPeerStreams.add(existing);
			const forget = () => this.retiredPeerStreams.delete(existing);
			// A failed close remains owned so beforeStop cannot report a clean drain.
			void existing.close().then(forget, () => {});
		}

		// else create a new peer streams
		const peerIdStr = peerId.toString();
		logger.trace("new peer" + peerIdStr);

		const peerStreams: PeerStreams = new PeerStreams({
			peerId,
			publicKey,
			protocol,
			connId,
			outboundQueue: this.outboundQueueOptions,
			lanesFactory: this.rustCore
				? (init) => this.rustCore!.createLanes(init)
				: undefined,
		});

		this.peers.set(publicKeyHash, peerStreams);

		// Propagate per-peer stream readiness events to the parent emitter
			const isCurrentPeer = () => this.peers.get(publicKeyHash) === peerStreams;
			let writableNotified = false;
			const forwardOutbound = () => {
				if (!isCurrentPeer()) return;
				// Pruning can promote a nonempty grace queue after the former
				// active queue's final notification.
				forwardQueue();
				if (
					!writableNotified &&
					!peerStreams.isClosed &&
					peerStreams.isWritable
				) {
					writableNotified = true;
					if (existing) {
						for (const callback of this._ackCallbacks.values()) {
							callback.onPeerReplacement?.(peerStreams);
						}
					}
					// Wake peer-scoped recovery, including when the predecessor was
					// already removed. This does not establish an authenticated session.
					this.dispatchEvent(
						new CustomEvent("peer:stream-ready", { detail: publicKey }),
					);
				}
				this.dispatchEvent(new CustomEvent("stream:outbound"));
			};
			const forwardInbound = () => {
				if (isCurrentPeer()) this.dispatchEvent(new CustomEvent("stream:inbound"));
			};
			const forwardQueue = () => {
				if (!isCurrentPeer()) return;
				if (this.peers instanceof PeerStreamMap) {
					this.peers.updateQueuedBytes(
						publicKeyHash,
						measureOutboundQueuedBytes(peerStreams),
					);
				} else {
					this.notifyTotalOutboundQueueWaiters();
				}
			};
			peerStreams.addEventListener("stream:outbound", forwardOutbound);
			peerStreams.addEventListener("stream:inbound", forwardInbound);
			peerStreams.addEventListener("queue:outbound", forwardQueue);
			forwardQueue();

			peerStreams.addEventListener(
				"close",
				() => {
					if (isCurrentPeer()) void this._removePeer(publicKey).catch(logError);
				},
				{ once: true },
			);
		peerStreams.addEventListener(
				"close",
				() => {
					peerStreams.removeEventListener("stream:outbound", forwardOutbound);
					peerStreams.removeEventListener("stream:inbound", forwardInbound);
					peerStreams.removeEventListener("queue:outbound", forwardQueue);
					this.notifyTotalOutboundQueueWaiters();
				},
				{ once: true },
			);

			// Install stream forwarding before a session/route transition can wake
			// recovery listeners. Replacement alone is not a new authenticated session.
			if (!existing) this.updateSession(publicKey, -1);
			this.addRouteConnection(
				this.publicKeyHash,
				publicKey.hashcode(),
				publicKey,
				-1,
				+new Date(),
				existing ? this.routes.getSession(publicKeyHash) ?? -1 : -1,
			);

			// Enforce connection manager limits eagerly when new peers are added. Without this,
			// join storms can create large temporary peer sets and OOM in single-process sims.
			if (this.peers.size > this.connectionManagerOptions.maxConnections) {
				void this.pruneConnectionsToLimits().catch(() => {});
			}

			return peerStreams;
		}

	/**
	 * Notifies the router that a peer has been disconnected
	 */
	protected async _removePeer(
		publicKey: PublicSignKey,
	): Promise<PeerStreams | undefined> {
		const hash = publicKey.hashcode();
		const peerStreams = this.peers.get(hash);
		this.clearHealthcheckTimer(hash);

		if (peerStreams == null || this.removingPeerStreams.has(peerStreams)) {
			return;
		}

		// close() may synchronously emit close before yielding. Its callback must
		// not steal this removal and make the disconnect skip route cleanup.
		this.removingPeerStreams.add(peerStreams);
		try {
			await peerStreams.close();
			if (this.peers.get(hash) !== peerStreams) return;
			logger.trace("delete peer" + publicKey.toString());
			this.peers.delete(hash);
			return peerStreams;
		} finally {
			this.removingPeerStreams.delete(peerStreams);
		}
	}

	// MESSAGE METHODS

	/**
	 * Responsible for processing each RPC message received by other peers.
	 */
	async processMessages(
		peerId: PublicSignKey,
		record: InboundStreamRecord,
		peerStreams: PeerStreams,
	) {
		let failed = false;
		try {
			for await (const data of record.iterable) {
				if (this.peers.get(peerId.hashcode()) !== peerStreams) break;
				const now = Date.now();
				record.lastActivity = now;
				record.bytesReceived += data.length || data.byteLength || 0;

				this.processRpc(peerId, peerStreams, data).catch((e) => logError(e));
			}
		} catch (err: any) {
			failed = true;
			if (err?.code === "ERR_STREAM_RESET") {
				// only send stream reset messages to info
				logger(
					"Failed processing messages to id: " +
						peerStreams.peerId.toString() +
						". " +
						err?.message,
				);
			} else {
				warn(
					"Failed processing messages to id: " +
						peerStreams.peerId.toString() +
						". " +
						err?.message,
				);
			}
			if (this.peers.get(peerId.hashcode()) === peerStreams) {
				void this.onPeerDisconnected(peerStreams.peerId).catch(logError);
			}
		} finally {
			const removed = peerStreams.detachInboundStream(
				record,
				new AbortError("Inbound stream reader ended"),
				{ closeRaw: failed },
			);
			if (
				removed &&
				!failed &&
				!peerStreams.isReadable &&
				this.peers.get(peerId.hashcode()) === peerStreams
			) {
				void this.onPeerDisconnected(peerStreams.peerId).catch(logError);
			}
		}
	}

	/**
	 * Handles an rpc request from a peer
	 */
	async processRpc(
		from: PublicSignKey,
		peerStreams: PeerStreams,
		message: Uint8ArrayList,
	): Promise<boolean> {
		// logger.trace("rpc from " + from + ", " + this.peerIdStr);

		if (message.length > 0) {
			if (this.nativeWire) {
				// Batch frames arriving within the same tick so decode +
				// signature verification happen in one native call. The
				// returned promise still resolves only after this frame's
				// processMessage turn completes (the TS-path contract).
				const done = pDefer<void>();
				this.pendingNativeWireFrames.push({
					from,
					peerStreams,
					bytes: message,
					done,
				});
				if (!this.nativeWireFlushScheduled) {
					this.nativeWireFlushScheduled = true;
					queueMicrotask(() => this.flushNativeWireFrames());
				}
				await done.promise;
				return true;
			}

			this.wireCounters.tsFrames++;
			let decodedMessage: Message | undefined;
			let priority = 0;
			try {
				decodedMessage = Message.from(message);
				this.wireCounters.tsEnvelopeDecodes++;
				priority = decodedMessage.header.priority ?? 0;
			} catch {
				// This is only a best-effort priority peek. processMessage()
				// performs the authoritative decode and logs invalid frames.
			}
			//	logger.trace("messages from " + from);
			await this.queue
				.add(async () => {
					try {
						await this.processMessage(
							from,
							peerStreams,
							message,
							decodedMessage,
						);
					} catch (err: any) {
						logger.error(err);
					}
				}, { priority })
				.catch(logError);
		}

		return true;
	}

	/**
	 * Drain the frames collected by processRpc() through the native wire
	 * module: one batched decode+verify call, then the usual per-message
	 * pipeline with the TS message object pre-seeded with the native
	 * verification result. Any native failure falls back to the pure TS
	 * path for that frame, so semantics never diverge.
	 */
	private flushNativeWireFrames() {
		this.nativeWireFlushScheduled = false;
		const pending = this.pendingNativeWireFrames;
		if (pending.length === 0) {
			return;
		}
		this.pendingNativeWireFrames = [];

		let records: Uint32Array | undefined;
		if (this.nativeWire) {
			try {
				records = this.nativeWire.decodeAndVerifyBatch(
					pending.map((frame) => frame.bytes.subarray()),
					Date.now(),
				);
				if (records.length !== pending.length * NATIVE_WIRE_RECORD_WORDS) {
					records = undefined;
				}
			} catch (error: any) {
				logger(
					"Native wire batch decode failed, falling back to TS path: " +
						error?.message,
				);
				records = undefined;
			}
		}

		for (let i = 0; i < pending.length; i++) {
			const { from, peerStreams, bytes, done } = pending[i];
			const base = i * NATIVE_WIRE_RECORD_WORDS;
			const word0 = records ? records[base] : 0;
			const decodeOk =
				records != null && (word0 & NATIVE_WIRE_FLAG_DECODE_OK) !== 0;
			const verifyStatus = (word0 >>> 16) & 0xff;
			if (decodeOk && verifyStatus !== NATIVE_WIRE_VERIFY_UNSUPPORTED) {
				this.wireCounters.nativeFrames++;
			} else {
				this.wireCounters.nativeFallbackFrames++;
			}

			let decodedMessage: Message | undefined;
			let priority = 0;
			try {
				decodedMessage = Message.from(bytes);
				this.wireCounters.tsEnvelopeDecodes++;
				priority = decodedMessage.header.priority ?? 0;
			} catch {
				// Best-effort peek, same as the TS path: processMessage()
				// performs the authoritative decode and logs invalid frames.
			}
			if (
				decodedMessage &&
				decodeOk &&
				verifyStatus !== NATIVE_WIRE_VERIFY_UNSUPPORTED
			) {
				// Seed the memoized verification result; verify(true) in the
				// dispatch path (verifyAndProcess) short-circuits on it.
				decodedMessage._verified =
					verifyStatus === NATIVE_WIRE_VERIFY_VERIFIED;
			}
			this.queue
				.add(
					async () => {
						try {
							await this.processMessage(
								from,
								peerStreams,
								bytes,
								decodedMessage,
							);
						} catch (err: any) {
							logger.error(err);
						}
					},
					{ priority },
				)
				.catch(logError)
				.finally(() => done.resolve());
		}
	}

	/**
	 * Native decode+verify for an envelope frame that arrived outside the
	 * inbound stream path (e.g. nested inside another protocol's payload).
	 * Seeds the memoized verification result so `verify(true)`
	 * short-circuits; on any native failure the TS verification path stays
	 * authoritative.
	 */
	protected seedNativeWireVerification(
		message: Message,
		frame: Uint8Array | Uint8ArrayList,
	): void {
		if (!this.nativeWire || message._verified != null) {
			return;
		}
		try {
			const records = this.nativeWire.decodeAndVerifyBatch(
				[frame instanceof Uint8Array ? frame : frame.subarray()],
				Date.now(),
			);
			if (records.length !== NATIVE_WIRE_RECORD_WORDS) {
				return;
			}
			const word0 = records[0];
			if ((word0 & NATIVE_WIRE_FLAG_DECODE_OK) === 0) {
				this.wireCounters.nativeFallbackFrames++;
				return;
			}
			const verifyStatus = (word0 >>> 16) & 0xff;
			if (verifyStatus === NATIVE_WIRE_VERIFY_UNSUPPORTED) {
				this.wireCounters.nativeFallbackFrames++;
				return;
			}
			this.wireCounters.nativeFrames++;
			message._verified = verifyStatus === NATIVE_WIRE_VERIFY_VERIFIED;
		} catch {
			// TS verification stays authoritative
		}
	}

	private async modifySeenCache(
		message: Uint8Array | Uint8ArrayList,
		getIdFn: (
			bytes: Uint8Array | Uint8ArrayList,
		) => Promise<string> = getMsgId,
		seenKeyKind: 0 | 1 = 0,
	) {
		if (this.rustSeenCache) {
			return this.rustSeenCache.modify(
				message instanceof Uint8Array ? message : message.subarray(),
				seenKeyKind,
			);
		}
		const msgId = await getIdFn(message);
		const seen = this.seenCache.get(msgId);
		this.seenCache.add(msgId, seen ? seen + 1 : 1);
		return seen || 0;
	}

	/**
	 * Handles a message from a peer
	 */
	async processMessage(
		from: PublicSignKey,
		peerStream: PeerStreams,
		msg: Uint8ArrayList,
		decodedMessage?: Message,
	) {
		if (this.stopping || !this.started) {
			return;
		}

		// Ensure the message is valid before processing it
		let message: Message | undefined = decodedMessage;
		try {
			if (message == null) {
				message = Message.from(msg);
				this.wireCounters.tsEnvelopeDecodes++;
			}
		} catch (error) {
			warn(error, "Failed to decode message frame from", from.hashcode());
			return;
		}
		if (!message) {
			logger.trace("Ignoring empty message frame from", from.hashcode());
			return;
		}
		this.dispatchEvent(
			new CustomEvent("message", {
				detail: message,
			}),
		);

		if (message instanceof DataMessage) {
			// DONT await this since it might introduce a dead-lock
			this._onDataMessage(from, peerStream, msg, message).catch(logError);
		} else {
			if (message instanceof ACK) {
				this.onAck(from, peerStream, msg, message).catch(logError);
			} else if (message instanceof Goodbye) {
				this.onGoodBye(from, peerStream, msg, message).catch(logError);
			} else {
				throw new Error("Unsupported message type");
			}
		}
	}

	public shouldIgnore(message: DataMessage, seenBefore: number) {
		if (this.rustCore) {
			const mode = message.header.mode;
			return this.rustCore.decisions.shouldIgnoreData({
				seenBefore,
				acknowledgedMode: isAcknowledgedDeliveryMode(mode),
				redundancy: isAcknowledgedDeliveryMode(mode) ? mode.redundancy : 0,
				hops: getDeliveryHopTrace(mode),
				me: this.publicKeyHash,
				signedBySelf:
					message.header.signatures?.publicKeys.some((x) =>
						x.equals(this.publicKey),
					) ?? false,
			});
		}
		if (isAcknowledgedDeliveryMode(message.header.mode)) {
			if (hasDeliveryHop(message.header.mode, this.publicKeyHash)) {
				return true;
			}
			return seenBefore >= message.header.mode.redundancy;
		}

		const signedBySelf =
			message.header.signatures?.publicKeys.some((x) =>
				x.equals(this.publicKey),
			) ?? false;

		if (signedBySelf) {
			return true;
		}

		return seenBefore > 0;
	}

	public async onDataMessage(
		from: PublicSignKey,
		peerStream: PeerStreams,
		message: DataMessage,
		seenBefore: number,
	) {
		if (this.shouldIgnore(message, seenBefore)) {
			return false;
		}

		let isForMe = false;
		if (
			isAnyWhereDeliveryMode(message.header.mode) ||
			isAcknowledgeAnyWhereDeliveryMode(message.header.mode)
		) {
			isForMe = true;
		} else {
			const isFromSelf = this.publicKey.equals(from);
			if (
				!isFromSelf &&
				(isSilentDeliveryMode(message.header.mode) ||
					isAcknowledgeDeliveryMode(message.header.mode))
			) {
				isForMe = message.header.mode.to.includes(this.publicKeyHash);
			}
		}

		if (isForMe) {
			if (!(await this.verifyAndProcess(message))) {
				// we don't verify messages we don't dispatch because of the performance penalty // TODO add opts for this
				warn("Recieved message with invalid signature or timestamp");
				return false;
			}

			await this.maybeAcknowledgeMessage(peerStream, message, seenBefore);

			if (seenBefore === 0 && message.hasData) {
				this.dispatchEvent(
					new CustomEvent("data", {
						detail: message,
					}),
				);
			}
		}

		if (
			isSilentDeliveryMode(message.header.mode) ||
			isAcknowledgeDeliveryMode(message.header.mode)
		) {
			if (
				message.header.mode.to &&
				message.header.mode.to.length === 1 &&
				message.header.mode.to[0] === this.publicKeyHash
			) {
				// dont forward this message anymore because it was meant ONLY for me
				return true;
			}
		}

			// Forward
			const shouldForward =
				seenBefore === 0 ||
				((isAcknowledgeDeliveryMode(message.header.mode) ||
					isAcknowledgeAnyWhereDeliveryMode(message.header.mode)) &&
					seenBefore < message.header.mode.redundancy);

			if (shouldForward) {
				// DONT await this since it might introduce a dead-lock
				this.relayMessage(from, message);
			}
	}

	public async verifyAndProcess(
		message: Message<any>,
		canProcess?: () => boolean,
	) {
		if (canProcess?.() === false) return false;
		if (message._verified == null) {
			this.wireCounters.tsSignatureVerifies++;
		}
		const verified = await message.verify(true);
		// Async verification must not let an obsolete ingress owner update sessions.
		if (!verified || canProcess?.() === false) {
			return false;
		}

		const from = message.header.signatures!.publicKeys[0];
		if (this.peers.has(from.hashcode())) {
			// do nothing
		} else {
			this.updateSession(from, Number(message.header.session));
		}
		return true;
	}

	async maybeAcknowledgeMessage(
		peerStream: PeerStreams,
		message: DataMessage | Goodbye,
		seenBefore: number,
	) {
		if (isAcknowledgedDeliveryMode(message.header.mode)) {
			const isRecipient =
				isAcknowledgeAnyWhereDeliveryMode(message.header.mode) ||
				(message.header.mode as AcknowledgeDelivery).to.includes(
					this.publicKeyHash,
				);
			const shouldAcknowledge = this.rustCore
				? this.rustCore.decisions.shouldAcknowledge({
						isRecipient,
						seenBefore,
						redundancy: message.header.mode.redundancy,
					})
				: shouldAcknowledgeDataMessage({
						isRecipient,
						seenBefore,
						redundancy: message.header.mode.redundancy,
					});
			if (!shouldAcknowledge) {
				return;
			}
			const signers = [...getDeliveryHopTrace(message.header.mode)];

			void this.publishMessageMaybe(
				this.publicKey,
				await new ACK({
					messageIdToAcknowledge: message.id,
					seenCounter: seenBefore,
					// TODO only give origin info to peers we want to connect to us
					header: new MessageHeader({
						mode: new TracedDelivery(signers),
						session: this.session,
						priority: getResponsePriorityFromMessage(message),
						expires: getMessageExpiresAt(message),

							// include our origin for route-learning/dialer hints (best-effort privacy/anti-spam control):
							// only include once (seenBefore=0) and only if we have not recently pruned
							// a connection to any signer in the path
							origin:
								isAcknowledgedDeliveryMode(message.header.mode) &&
								seenBefore === 0 &&
								!signers.find((x) =>
									this.prunedConnectionsCache?.has(x),
								)
									? new MultiAddrinfo(
											this.components.addressManager
											.getAddresses()
											.map((x) => x.toString()),
									)
									: undefined,
					}),
				}).sign(this.sign),
				[peerStream],
			);
		}
	}

	private async _onDataMessage(
		from: PublicSignKey,
		peerStream: PeerStreams,
		messageBytes: Uint8ArrayList | Uint8Array,
		message: DataMessage,
	) {
		const seenBefore = await this.modifySeenCache(messageBytes);

		return this.onDataMessage(from, peerStream, message, seenBefore);
	}

	async onAck(
		publicKey: PublicSignKey,
		peerStream: PeerStreams,
		messageBytes: Uint8ArrayList | Uint8Array,
		message: ACK,
	) {
		const seenBefore = await this.modifySeenCache(
			messageBytes instanceof Uint8Array
				? messageBytes
				: messageBytes.subarray(),
			(bytes) =>
				sha256Base64(bytes instanceof Uint8Array ? bytes : bytes.subarray()),
			1,
		);

		if (seenBefore > 0) {
			logger.trace(
				"Received message already seen of type: " + message.constructor.name,
			);
			return false;
		}

		if (!(await this.verifyAndProcess(message))) {
			warn(`Recieved ACK message that did not verify`);
			return false;
		}

		const messageIdString = toBase64(message.messageIdToAcknowledge);
		let myIndex: number;
		let next: string | undefined;
		if (this.rustCore) {
			const hop = this.rustCore.decisions.ackNextHop(
				message.header.mode.trace,
				this.publicKeyHash,
			);
			myIndex = hop.myIndex;
			next = hop.next;
		} else {
			myIndex = message.header.mode.trace.findIndex(
				(x) => x === this.publicKeyHash,
			);
			next = message.header.mode.trace[myIndex - 1];
		}
		const nextStream = next ? this.peers.get(next) : undefined;

		this._ackCallbacks
			.get(messageIdString)
			?.callback(message, peerStream, nextStream);

		// relay ACK ?
		// send exactly backwards same route we got this message
		if (nextStream) {
			await this.publishMessageMaybe(
				this.publicKey,
				message,
				[nextStream],
				true,
			);
		} else {
			if (myIndex !== 0) {
				// TODO should we throw something, or log?
				// we could arrive here if the ACK target does not exist any more...
				return;
			}
			// if origin exist (we can connect to remote peer) && we have autodialer turned on
			if (message.header.origin && this.connectionManagerOptions.dialer) {
				this.maybeConnectDirectly(
					message.header.signatures!.publicKeys[0].hashcode(),
					message.header.origin,
				);
			}
		}
	}
	async onGoodBye(
		publicKey: PublicSignKey,
		peerStream: PeerStreams,
		messageBytes: Uint8ArrayList | Uint8Array,
		message: Goodbye,
	) {
		const seenBefore = await this.modifySeenCache(
			messageBytes instanceof Uint8Array
				? messageBytes
				: messageBytes.subarray(),
		);

		if (seenBefore > 0) {
			logger.trace(
				"Received message already seen of type: " + message.constructor.name,
			);
			return;
		}

		if (!(await this.verifyAndProcess(message))) {
			warn(`Recieved ACK message that did not verify`);
			return false;
		}

		await this.maybeAcknowledgeMessage(peerStream, message, seenBefore);

		const filteredLeaving = message.leaving.filter((x) =>
			this.routes.hasTarget(x),
		);

		// Forward to all dependent
		for (const target of message.leaving) {
			// relay message to every one who previously talked to this peer
			const dependent = this.routes.getDependent(target);

			let newTo = [...message.header.mode.to, ...dependent];
			newTo = newTo.filter((x) => x !== this.publicKeyHash);
			message.header.mode = new SilentDelivery({ to: newTo, redundancy: 1 });

			if (message.header.mode.to.length > 0) {
				await this.publishMessageMaybe(publicKey, message, undefined, true);
			}
		}

		await this.maybeDeleteRemoteRoutes(filteredLeaving);
	}

	private maybeDeleteRemoteRoutes(remotes: string[]) {
		// Handle deletion (if message is sign by the peer who left)
		// or invalidation followed up with an attempt to re-establish a connection
		for (const remote of remotes) {
			this.invalidateSession(remote);
		}
		// Best-effort liveness probe; never let background probe failures crash callers.
		void this.checkIsAlive(remotes).catch(() => false);
	}
	private async checkIsAlive(remotes: string[]) {
		if (this.peers.size === 0) {
			return false;
		}
		if (remotes.length > 0) {
			try {
				// Keepalive probes are best-effort, but must still require ACKs so we can
				// conclusively prune stale routes when peers actually went away.
				await this.publish(undefined, {
					mode: new AcknowledgeDelivery({
						to: remotes,
						redundancy: DEFAULT_SILENT_MESSAGE_REDUDANCY,
					}),
					priority: ACK_CONTROL_PRIORITY,
					responsePriority: ACK_CONTROL_PRIORITY,
				});
				return true;
			} catch (e: any) {
				const errorName =
					e?.name ?? e?.constructor?.name ?? "UnknownError";
				if (
					e instanceof DeliveryError ||
					e instanceof NotStartedError ||
					e instanceof TimeoutError ||
					e instanceof AbortError ||
					errorName === "DeliveryError" ||
					errorName === "NotStartedError" ||
					errorName === "TimeoutError" ||
					errorName === "AbortError"
				) {
					return false;
				}
				warn(`checkIsAlive unexpected error: ${errorName}`);
				return false;
			}
		}
		return false;
	}

	async createMessage(
		data: Uint8Array | Uint8ArrayList | undefined,
		options: (WithTo | WithMode) &
			PriorityOptions &
			ResponsePriorityOptions &
			ExpiresAtOptions &
			ExpiresInOptions &
			IdOptions & { skipRecipientValidation?: boolean } & WithExtraSigners,
	) {
		// dispatch the event if we are interested

		let mode:
			| SilentDelivery
			| AcknowledgeDelivery
			| AcknowledgeAnyWhere
			| AnyWhere = (
			options as WithMode
		).mode
			? (options as WithMode).mode!
			: new SilentDelivery({
					to: (options as WithTo).to!,
					redundancy: DEFAULT_SILENT_MESSAGE_REDUDANCY,
				});

		if (
			isAcknowledgeDeliveryMode(mode) ||
			isSilentDeliveryMode(mode)
		) {
			if (mode.to) {
				let preLength = mode.to.length;
				mode.to = mode.to.filter((x) => x !== this.publicKeyHash);
				if (!options.skipRecipientValidation) {
					if (preLength > 0 && mode.to?.length === 0) {
						throw new InvalidMessageError(
							"Unexpected to create a message with self as the only receiver",
						);
					}

					if (mode.to.length === 0) {
						throw new InvalidMessageError(
							"Unexpected to deliver message with mode: " +
								mode.constructor.name +
								" without recipents",
						);
					}
				}
			}
		}

		setDeliveryOriginHop(mode, this.publicKeyHash);
		const expiresInMs = options.expiresInMs;
		if (expiresInMs != null) {
			if (options.expiresAt != null) {
				throw new InvalidMessageError(
					"expiresAt and expiresInMs cannot both be specified",
				);
			}
			if (!Number.isSafeInteger(expiresInMs) || expiresInMs <= 0) {
				throw new InvalidMessageError(
					"expiresInMs must be a positive safe integer",
				);
			}
		}

		const header = new MessageHeader({
			id: options.id,
			mode,
			session: this.session,
			priority: options.priority,
			responsePriority: options.responsePriority,
			expires: options.expiresAt,
		});
		if (expiresInMs != null) {
			header.expires = header.timestamp + BigInt(expiresInMs);
		}
		const message = new DataMessage({
			data,
			header,
		});

		// TODO allow messages to also be sent unsigned (signaturePolicy property)

		await this.signDataMessage(message);
		if (options.extraSigners) {
			for (const signer of options.extraSigners) {
				await message.sign(signer);
			}
		}
		return message;
	}
	/**
	 * Publishes messages to all peers
	 */
	publish(
		data: Uint8Array | Uint8ArrayList | undefined,
		options: PublishOptions = {
			mode: new AcknowledgeAnyWhere({
				redundancy: DEFAULT_SEEK_MESSAGE_REDUDANCY,
			}),
		},
	): Promise<Uint8Array | undefined> {
		return markPromiseHandled(
			(async () => {
				if (!this.started) {
					throw new NotStartedError();
				}

				const message = await this.createMessage(data, options);
				const withTo = (options as WithTo).to;
				const withMode = (options as WithMode).mode;

				let to: PeerStreams[] | undefined = undefined;
				if (withTo && withMode) {
					// a special case where we want to pick neighbours to send to aswell as delivery recipents
					to = [];
					for (const peer of withTo) {
						const toHash =
							typeof peer === "string"
								? peer
								: peer instanceof PublicSignKey
									? peer.hashcode()
									: getPublicKeyFromPeerId(peer).hashcode();
						const stream = this.peers.get(toHash);
						if (stream) {
							to.push(stream);
						} else {
							warn(`Peer ${peer} not found in peers, skipping neighbor selection`);
							to = undefined;
							break;
						}
					}
				}
				await this.publishMessage(this.publicKey, message, to);
				return message.id;
			})(),
		);
	}

	public async publishMaybe(
		data: Uint8Array | Uint8ArrayList | undefined,
		options: PublishOptions = {
			mode: new AcknowledgeAnyWhere({
				redundancy: DEFAULT_SEEK_MESSAGE_REDUDANCY,
			}),
		},
	): Promise<boolean> {
		try {
			await this.publish(data, options);
			return true;
		} catch (error) {
			dontThrowIfDeliveryError(error);
			return false;
		}
	}

	private async signDataMessage(message: DataMessage) {
		const signature = await this.signPreparedSha256(
			await message.getPreparedSignableBytes(PreHash.SHA_256),
		);
		const signatures = message.header.signatures;
		message.header.signatures = new Signatures(
			signatures ? [...signatures.signatures, signature] : [signature],
		);
		return message;
	}

	public async relayMessage(
		from: PublicSignKey,
		message: Message,
		to?: PeerStreams[] | Map<string, PeerStreams>,
	) {
		if (this.canRelayMessage) {
			if (message instanceof DataMessage) {
				if (isAcknowledgedDeliveryMode(message.header.mode)) {
					appendDeliveryHop(message.header.mode, this.publicKeyHash);
				}
			}
			if (deliveryModeHasReceiver(message.header.mode)) {
				message.header.mode.to = message.header.mode.to.filter(
					(x) => x !== this.publicKeyHash,
				);
				if (message.header.mode.to.length === 0) {
					return; // non to send to
				}
			}

			await this.publishMessageMaybe(from, message, to, true);
			return;
		} else {
			logger.trace("Received a message to relay but canRelayMessage is false");
		}
	}

	private clearHealthcheckTimer(to: string) {
		const check = this.healthChecks.get(to);
		if (check) clearTimeout(check.timer);
		this.healthChecks.delete(to);
	}

	private formatDeliveryDebugState(
		targets: Set<string>,
		fastestNodesReached: Map<string, number[]>,
	): string {
		const sampleSize = 16;
		const sampledTargets = [...targets].slice(0, sampleSize);
		const sampled = sampledTargets.map((target) => {
			const route = this.routes.findNeighbor(this.publicKeyHash, target);
			const routeSample =
				route?.list
					.slice(0, 3)
					.map((r) => `${r.hash}:${r.distance}${r.expireAt ? ":old" : ""}`)
					.join(",") ?? "-";
			const reachable = this.routes.isReachable(this.publicKeyHash, target);
			const stream = this.peers.get(target);
			let openConnections = 0;
			if (stream) {
				try {
					openConnections = this.components.connectionManager.getConnections(
						stream.peerId,
					).length;
				} catch {
					openConnections = stream.isReadable || stream.isWritable ? 1 : 0;
				}
			}
			return `${target}{reachable=${reachable ? 1 : 0},ack=${fastestNodesReached.has(target) ? 1 : 0},stream=${stream ? 1 : 0},conns=${openConnections},routes=${routeSample}}`;
		});
		const more = targets.size - sampledTargets.length;
		return `deliveryState peers=${this.peers.size} routesLocal=${this.routes.count()} routesAll=${this.routes.countAll()} targets=[${sampled.join(";")}]${more > 0 ? ` (+${more} more)` : ""}`;
	}

	private async createDeliveryPromise(
		from: PublicSignKey,
		message: DataMessage | Goodbye,
		relayed?: boolean,
		signal?: AbortSignal,
	): Promise<{
		promise: Promise<void>;
		startTimeout: () => void;
		clear: () => void;
		bindDirectAttempt?: (peer: PeerStreams) => void;
	}> {
		if (isAnyWhereDeliveryMode(message.header.mode)) {
			return {
				promise: Promise.resolve(),
				startTimeout: () => {},
				clear: () => {},
			};
		}
		if (signal?.aborted) throw new AbortError("Aborted");

		const idString = toBase64(message.id);

		const existing = this._ackCallbacks.get(idString);
		if (existing) {
			// Another same-ID publish may use viable relay/explicit paths. The shared
			// wait must then retain normal ACK/timeout semantics, not one direct owner.
			existing.shared = true;
			return {
				promise: existing.promise,
				startTimeout: () => {},
				clear: existing.clear,
				bindDirectAttempt: existing.bindDirectAttempt,
			};
		}

		const fastestNodesReached = new Map<string, number[]>();
		const messageToSet: Set<string> = new Set();
		if (deliveryModeHasReceiver(message.header.mode)) {
			for (const to of message.header.mode.to) {
				if (to === from.hashcode()) continue;
				messageToSet.add(to);
			}
		}
		const haveReceivers = messageToSet.size > 0;
		const directTarget =
			!relayed &&
			from.hashcode() === this.publicKeyHash &&
			message instanceof DataMessage &&
			isAcknowledgeDeliveryMode(message.header.mode) &&
			message.header.mode.redundancy === 1 &&
			message.header.mode.to.length === 1 &&
			messageToSet.size === 1
				? message.header.mode.to[0]
				: undefined;
		let directAttempt: PeerStreams | undefined;

		if (haveReceivers && this.peers.size === 0) {
			return {
				promise: markPromiseHandled(
					Promise.reject(
						new DeliveryError(
							"Cannnot deliver message to peers because there are no peers to deliver to",
						),
					),
				),
				startTimeout: () => {},
				clear: () => {},
			};
		}

		const healthOwner = {};
		const ownedHealthChecks = new Map<string, DeliveryHealthCheck>();
		// Concurrent waits share the original deadline, but cancellation releases
		// only this wait's ownership of the captured health-check generation.
		if (!relayed) {
			for (const to of messageToSet) {
				let check = this.healthChecks.get(to);
				if (!check) {
					const created: DeliveryHealthCheck = {
						owners: new Set(),
						timer: setTimeout(() => {
							if (
								this.healthChecks.get(to) !== created ||
								created.owners.size === 0
							) {
								return;
							}
							this.healthChecks.delete(to);
							this.removePeerFromRoutes(to);
						}, this.seekTimeout),
					};
					this.healthChecks.set(to, created);
					check = created;
				}
				check.owners.add(healthOwner);
				ownedHealthChecks.set(to, check);
			}
		}

		const deliveryDeferredPromise = pDefer<void>();
		markPromiseHandled(deliveryDeferredPromise.promise);

		if (!haveReceivers) {
			deliveryDeferredPromise.resolve(); // we dont know how many answer to expect, just resolve immediately
		}

		const willGetAllAcknowledgements = !relayed; // Only the origin will get all acks

		// Expected to receive at least 'filterMessageForSeenCounter' acknowledgements from each peer
		const filterMessageForSeenCounter = relayed ? undefined : 1;

		const uniqueAcks = new Set();
		const session = +new Date();

			const onUnreachable =
				!relayed &&
				((ev: any) => {
					const target = ev.detail.hashcode();
					if (messageToSet.has(target)) {
						// A peer can transiently appear unreachable while routes are being updated.
						// Keep waiting for ACK/timeout instead of failing delivery immediately.
						logger.trace(
							"peer unreachable during delivery (msg=%s, target=%s); waiting for ACK/timeout",
							idString,
							target,
						);
					}
				});

		onUnreachable && this.addEventListener("peer:unreachable", onUnreachable);

		let onAbort: (() => void) | undefined;
		let timeout: ReturnType<typeof setTimeout> | undefined;
		let cleared = false;
		const clear = () => {
			if (cleared) {
				return;
			}
			cleared = true;
			directAttempt = undefined;
			timeout && clearTimeout(timeout);
			onUnreachable &&
				this.removeEventListener("peer:unreachable", onUnreachable);
			if (this._ackCallbacks.get(idString) === ackCallback) {
				this._ackCallbacks.delete(idString);
			}
			for (const [to, check] of ownedHealthChecks) {
				check.owners.delete(healthOwner);
				if (check.owners.size === 0 && this.healthChecks.get(to) === check) {
					this.clearHealthcheckTimer(to);
				}
			}
			ownedHealthChecks.clear();
			onAbort && signal?.removeEventListener("abort", onAbort);
		};

		const startTimeout = () => {
			if (cleared || timeout) {
				return;
			}
			timeout = setTimeout(async () => {
				clear();

			let hasAll = true;

			// peer not reachable (?)!
			for (const to of messageToSet) {
				let foundNode = false;

				if (fastestNodesReached.has(to)) {
					foundNode = true;
					break;
				}

				if (!foundNode && !relayed) {
					hasAll = false;
				}
			}

				if (!hasAll && willGetAllAcknowledgements) {
					const debugState = this.formatDeliveryDebugState(
						messageToSet,
						fastestNodesReached,
					);
					const msgMeta = `msgType=${message.constructor.name} dataBytes=${
						message instanceof DataMessage ? message.dataByteLength : 0
					} relayed=${relayed ? 1 : 0}`;
					deliveryDeferredPromise.reject(
						new DeliveryError(
							`Failed to get message ${idString} ${filterMessageForSeenCounter} ${[
								...messageToSet,
							]} delivery acknowledges from all nodes (${
								fastestNodesReached.size
							}/${messageToSet.size}). Mode: ${
								message.header.mode.constructor.name
							}. Redundancy: ${(message.header.mode as any)["redundancy"]}. ${msgMeta}. ${debugState}`,
						),
					);
			} else {
				deliveryDeferredPromise.resolve();
			}
			}, this.seekTimeout);
		};

			const checkDone = () => {
				// This if clause should never enter for relayed connections, since we don't
				// know how many ACKs we will get
				if (
					filterMessageForSeenCounter != null &&
					uniqueAcks.size >= messageToSet.size * filterMessageForSeenCounter
				) {
					const shouldKeepCallbackForRouteLearning =
						!relayed &&
						isAcknowledgeDeliveryMode(message.header.mode) &&
						message.header.mode.redundancy > 1;
					if (haveReceivers && !shouldKeepCallbackForRouteLearning) {
						// If we have an explicit recipient list we can clear the ACK callback once we
						// got the expected acknowledgements.
						clear();
					} else if (haveReceivers && shouldKeepCallbackForRouteLearning) {
						// Resolve delivery early, but keep ACK callbacks alive until timeout so we can
						// learn additional redundant routes (seenCounter=1..redundancy-1).
						onUnreachable &&
							this.removeEventListener("peer:unreachable", onUnreachable);
						onAbort && signal?.removeEventListener("abort", onAbort);
						onAbort = undefined;
					}

					deliveryDeferredPromise.resolve();
					return true;
				}
			return false;
		};

		const onPeerReplacement = (current: PeerStreams): void => {
			if (
				!directTarget ||
				cleared ||
				ackCallback.shared ||
				this._ackCallbacks.get(idString) !== ackCallback ||
				uniqueAcks.has(directTarget) ||
				!directAttempt?.isClosed ||
				current === directAttempt ||
				current.publicKey.hashcode() !== directTarget ||
				this.peers.get(directTarget) !== current ||
				current.isClosed ||
				!current.isWritable
			) {
				return;
			}
			// A replacement may skip an intermediate object that never became writable.
			// Fail only the wait bound to the closed direct attempt, not the peer session.
			clear();
			deliveryDeferredPromise.reject(
				new DeliveryError(
					"Direct delivery stream was replaced before acknowledgement",
				),
			);
		};
		const bindDirectAttempt = (peer: PeerStreams): void => {
			if (
				!directTarget ||
				cleared ||
				ackCallback.shared ||
				this._ackCallbacks.get(idString) !== ackCallback ||
				uniqueAcks.has(directTarget) ||
				peer.publicKey.hashcode() !== directTarget
			) {
				return;
			}
			directAttempt ??= peer;
			// Readiness may have fired while publishMessage was awaiting earlier work.
			const current = this.peers.get(directTarget);
			if (current) onPeerReplacement(current);
		};

		const ackCallback = {
			promise: deliveryDeferredPromise.promise,
			shared: false,
			bindDirectAttempt: directTarget ? bindDirectAttempt : undefined,
			onPeerReplacement: directTarget ? onPeerReplacement : undefined,
			callback: (
				ack: ACK,
				messageThrough: PeerStreams,
				messageFrom?: PeerStreams,
			) => {
				const messageTarget = ack.header.signatures!.publicKeys[0];
				const messageTargetHash = messageTarget.hashcode();
				const seenCounter = ack.seenCounter;

				// remove the automatic removal of route timeout since we have observed lifesigns of a peer
				this.clearHealthcheckTimer(messageTargetHash);

				// If the target is not inside the original message `to`, we can still add the target to our routes.
				// This matters because relays may modify `to`, and because "ack-anywhere" style probes intentionally
				// do not provide an explicit recipient list.
				if (
					isAcknowledgedDeliveryMode(message.header.mode)
				) {
					const upstreamHash = messageFrom?.publicKey.hashcode();

					// Route "distance" is based on recipient-seen order (0 = fastest). This is relied upon by
					// `Routes.getFanout(...)` which uses `distance < redundancy` to select redundant next-hops.
					const routeUpdate = this.rustCore
						? {
								...this.rustCore.decisions.seekAckRouteUpdate({
									current: this.publicKeyHash,
									upstream: upstreamHash,
									downstream: messageThrough.publicKey.hashcode(),
								}),
								target: messageTargetHash,
								distance: seenCounter,
							}
						: computeSeekAckRouteUpdate({
								current: this.publicKeyHash,
								upstream: upstreamHash,
								downstream: messageThrough.publicKey.hashcode(),
								target: messageTargetHash,
								distance: seenCounter,
							});

					this.addRouteConnection(
						routeUpdate.from,
						routeUpdate.neighbour,
						messageTarget,
						routeUpdate.distance,
						session,
						Number(ack.header.session),
					);
				}

					if (messageToSet.has(messageTargetHash)) {
						// Any ACK from the target should satisfy delivery semantics.
						// Relying on only seenCounter=0 can fail under churn if the first ACK
						// is lost but a later ACK (seenCounter>0) arrives.
						if (seenCounter < MAX_ROUTE_DISTANCE) {
							let arr = fastestNodesReached.get(messageTargetHash);
							if (!arr) {
								arr = [];
								fastestNodesReached.set(messageTargetHash, arr);
							}
							arr.push(seenCounter);

							uniqueAcks.add(messageTargetHash);
						}
					}

				checkDone();
			},
			clear: () => {
				clear();

				deliveryDeferredPromise.resolve();
			},
		};
		this._ackCallbacks.set(idString, ackCallback);
		if (signal) {
			onAbort = () => {
				clear();
				deliveryDeferredPromise.reject(new AbortError("Aborted"));
			};
			if (signal.aborted) {
				onAbort();
			} else {
				signal.addEventListener("abort", onAbort, { once: true });
			}
		}
		return {
			promise: deliveryDeferredPromise.promise,
			startTimeout,
			clear: ackCallback.clear,
			bindDirectAttempt: ackCallback.bindDirectAttempt,
		};
	}

	public async publishMessage(
		from: PublicSignKey,
		message: Message,
		to?: PeerStreams[] | Map<string, PeerStreams>,
		relayed?: boolean,
		signal?: AbortSignal,
	): Promise<void> {
		if (this.stopping || !this.started) {
			throw new NotStartedError();
		}

		const isRelayed = relayed ?? from.hashcode() !== this.publicKeyHash;
		let delivereyPromise: Promise<void> | undefined = undefined as any;
		let startDeliveryTimeout: (() => void) | undefined;
		let clearDelivery: (() => void) | undefined;
		let bindDirectAttempt: ((peer: PeerStreams) => void) | undefined;

		if (
			(!message.header.signatures ||
				message.header.signatures.publicKeys.length === 0) &&
			message instanceof DataMessage &&
			!isSilentDeliveryMode(message.header.mode)
		) {
			throw new Error("Missing signature");
		}

		/**
		 * Logic for handling acknowledge messages when we receive them (later)
		 */

		if (
			(message instanceof DataMessage || message instanceof Goodbye) &&
			isAcknowledgedDeliveryMode(message.header.mode)
		) {
			const deliveryDeferredPromise = await this.createDeliveryPromise(
				from,
				message,
				isRelayed,
				signal,
			);
			delivereyPromise = deliveryDeferredPromise.promise;
			startDeliveryTimeout = deliveryDeferredPromise.startTimeout;
			clearDelivery = deliveryDeferredPromise.clear;
			bindDirectAttempt = deliveryDeferredPromise.bindDirectAttempt;
		}

		try {
			const bytes = message.bytes();

			if (!isRelayed) {
				await this.modifySeenCache(bytes);
			}

			/**
			 * For non SEEKing message delivery modes, use routing
			 */

			if (message instanceof DataMessage) {
				if (
					(isAcknowledgeDeliveryMode(message.header.mode) ||
						isSilentDeliveryMode(message.header.mode)) &&
					!to
				) {
					if (message.header.mode.to.length === 0) {
						// we definitely know that we should not forward the message anywhere
						startDeliveryTimeout?.();
						return delivereyPromise;
					}

					const fanout = this.routes.getFanout(
						from.hashcode(),
						message.header.mode.to,
						message.header.mode.redundancy,
					);

					// If we have explicit routing information, send only along the chosen next-hops.
					// If `fanout` is empty (no route info yet), fall through to the flooding logic below
					// so acknowledged deliveries can discover/repair routes instead of timing out.
					if (fanout && fanout.size > 0) {
						const promises: Promise<any>[] = [];
						const usedNeighbours = new Set<string>();
						const originalTo = message.header.mode.to;
						for (const [neighbour, _distantPeers] of fanout) {
							const stream = this.peers.get(neighbour);
							if (!stream) continue;
							if (isSilentDeliveryMode(message.header.mode)) {
								message.header.mode.to = [..._distantPeers.keys()];
								promises.push(
									this.waitForPeerWrite(
										stream,
										message.bytes(),
										message.header.priority,
										signal,
									),
								);
							} else {
								if (fanout.size === 1) {
									bindDirectAttempt?.(stream);
								}
								promises.push(
									this.waitForPeerWrite(
										stream,
										bytes,
										message.header.priority,
										signal,
									),
								);
							}
							usedNeighbours.add(neighbour);
						}
						if (isSilentDeliveryMode(message.header.mode)) {
							message.header.mode.to = originalTo;
						}

						// If the sender requested redundancy but we don't yet have enough distinct
						// next-hops for the target(s), opportunistically probe additional neighbours.
						// This replaces the previous "greedy fanout" probing behavior without needing
						// a separate delivery mode.
						if (
							!isRelayed &&
							isAcknowledgeDeliveryMode(message.header.mode) &&
							usedNeighbours.size < message.header.mode.redundancy
						) {
							if (this.rustCore) {
								const probes = this.rustCore.decisions.selectRedundancyProbes(
									[...this.peers.keys()],
									[...usedNeighbours],
									message.header.mode.redundancy,
								);
								for (const neighbour of probes) {
									const stream = this.peers.get(neighbour);
									if (!stream) continue;
									usedNeighbours.add(neighbour);
									promises.push(
										this.waitForPeerWrite(
											stream,
											bytes,
											message.header.priority,
											signal,
										),
									);
								}
							} else {
								for (const [neighbour, stream] of this.peers) {
									if (usedNeighbours.size >= message.header.mode.redundancy) {
										break;
									}
									if (usedNeighbours.has(neighbour)) continue;
									usedNeighbours.add(neighbour);
									promises.push(
										this.waitForPeerWrite(
											stream,
											bytes,
											message.header.priority,
											signal,
										),
									);
								}
							}
						}

						await Promise.all(promises);
						startDeliveryTimeout?.();
						return delivereyPromise;
					}

					// If we don't have routing information:
					// - For acknowledged deliveries, fall through to flooding (route discovery / repair).
					// - For silent deliveries, relays should not flood (prevents unnecessary fanout); origin may still flood.
					//   We still allow direct neighbour delivery to explicit recipients (if connected).
					if (isRelayed && isSilentDeliveryMode(message.header.mode)) {
						const promises: Promise<any>[] = [];
						const originalTo = message.header.mode.to;
						const recipients = this.rustCore
							? this.rustCore.decisions.filterSilentRelayRecipients(
									originalTo,
									this.publicKeyHash,
									from.hashcode(),
									[...this.peers.keys()],
									getDeliveryHopTrace(message.header.mode),
								)
							: undefined;
						for (const recipient of recipients ?? originalTo) {
							if (!recipients) {
								if (recipient === this.publicKeyHash) continue;
								if (recipient === from.hashcode()) continue; // never send back to previous hop
								if (hasDeliveryHop(message.header.mode, recipient)) {
									continue; // recipient already signed/seen this message
								}
							}
							const stream = this.peers.get(recipient);
							if (!stream) continue;
							message.header.mode.to = [recipient];
							promises.push(
								this.waitForPeerWrite(
									stream,
									message.bytes(),
									message.header.priority,
									signal,
								),
							);
						}
						message.header.mode.to = originalTo;
						if (promises.length > 0) {
							await Promise.all(promises);
						}
						startDeliveryTimeout?.();
						return delivereyPromise;
					}
				}
			}

			// We fail to send the message directly, instead fallback to floodsub
			const peers: PeerStreams[] | Map<string, PeerStreams> = to || this.peers;
			if (
				peers == null ||
				(Array.isArray(peers) && peers.length === 0) ||
				(peers instanceof Map && peers.size === 0)
			) {
				logger.trace("No peers to send to");
				startDeliveryTimeout?.();
				return delivereyPromise;
			}

			let sentOnce = false;
			const promises: Promise<any>[] = [];
			if (this.rustCore) {
				const candidates = [...peers.values()] as PeerStreams[];
				const kept = this.rustCore.decisions.filterFloodTargets(
					candidates.map((stream) => stream.publicKey.hashcode()),
					from.hashcode(),
					message.header.signatures?.publicKeys.map((x) => x.hashcode()) ?? [],
					getDeliveryHopTrace(message.header.mode),
				);
				for (const index of kept) {
					sentOnce = true;
					promises.push(
						this.waitForPeerWrite(
							candidates[index],
							bytes,
							message.header.priority,
							signal,
						),
					);
				}
			} else {
				for (const stream of peers.values()) {
					const id = stream as PeerStreams;

					// Dont sent back to the sender
					if (id.publicKey.equals(from)) {
						continue;
					}
					// Dont send message back to any peer already present in the path.
					if (
						message.header.signatures?.publicKeys.find((x) =>
							x.equals(id.publicKey),
						) ||
						hasDeliveryHop(message.header.mode, id.publicKey.hashcode())
					) {
						continue;
					}
					sentOnce = true;
					promises.push(
						this.waitForPeerWrite(id, bytes, message.header.priority, signal),
					);
				}
			}
			await Promise.all(promises);
			startDeliveryTimeout?.();

			if (!sentOnce) {
				// If the caller provided an explicit peer list, treat "no valid receivers" as an error
				// even when forwarding. This catches programming mistakes early and matches test expectations.
				if (!isRelayed || to != null) {
					throw new DeliveryError("Message did not have any valid receivers");
				}
			}

			return delivereyPromise;
		} catch (error) {
			// If message fanout/write fails before publishMessage returns its delivery
			// promise, clear any ACK callback to avoid late timer rejections leaking as
			// unhandled rejections in fire-and-forget call paths.
			// Use the captured wait, not a same-ID successor installed after an abort.
			clearDelivery?.();
			throw error;
		}
	}

	public async publishMessageMaybe(
		from: PublicSignKey,
		message: Message,
		to?: PeerStreams[] | Map<string, PeerStreams>,
		relayed?: boolean,
		signal?: AbortSignal,
	): Promise<boolean> {
		try {
			await this.publishMessage(from, message, to, relayed, signal);
			return true;
		} catch (error) {
			dontThrowIfDeliveryError(error);
			return false;
		}
	}

	async maybeConnectDirectly(toHash: string, origin: MultiAddrinfo) {
		if (this.peers.has(toHash) || this.prunedConnectionsCache?.has(toHash)) {
			return; // TODO, is this expected, or are we to dial more addresses?
		}

		const addresses = origin.multiaddrs
			.filter((x) => {
				const ret = !this.recentDials!.has(x);
				this.recentDials!.add(x);
				return ret;
			})
			.map((x) => multiaddr(x));
		if (addresses.length > 0) {
			try {
				// sort addresses so circuit addresses are last, because we want to prefer direct connections

				let sortedAddresses = addresses.sort((a, b) => {
					const aIsCircuit = Circuit.matches(a);
					const bIsCircuit = Circuit.matches(b);
					if (aIsCircuit && !bIsCircuit) {
						return 1;
					}
					if (!aIsCircuit && bIsCircuit) {
						return -1;
					}
					return 0;
				});
				for (const address of sortedAddresses) {
					if (await this.components.connectionManager.isDialable(address)) {
						await this.components.connectionManager.openConnection(address);
						break;
					}
				}
			} catch (error: any) {
				logger(
					"Failed to connect directly to: " +
						JSON.stringify(addresses.map((x) => x.toString())) +
						". " +
						error?.message,
				);
			}
		}
	}

	public async waitFor(
		peers: PeerRefs,
		opts: WaitForPresentOpts,
	): Promise<string[]>;
	public async waitFor(
		peers: PeerRefs,
		opts?: WaitForAnyOpts,
	): Promise<string[]>;
	public async waitFor(
		peerOrPeers: PeerRefs,
		opts: WaitForPresentOpts | WaitForAnyOpts = {},
	): Promise<string[]> {
		const {
			settle = "all",
			timeout,
			signal,
			allowSelf = false,
		} = opts as WaitForBaseOpts;

		const seek: "present" | "any" =
			(opts as WaitForPresentOpts).seek === "present" ? "present" : "any";
		type Target = "neighbor" | "reachable";
		const target =
			seek === "present"
				? "neighbor"
				: ((opts as WaitForAnyOpts).target ?? "reachable");

		const isInDialQueue = (h: string) =>
			this.components.connectionManager
				.getDialQueue()
				.some(
					(x) => x.peerId && getPublicKeyFromPeerId(x.peerId).hashcode() === h,
				);

		const hasConnection = (h: string) =>
			this.components.connectionManager
				.getConnections()
				.some((x) => getPublicKeyFromPeerId(x.remotePeer).hashcode() === h);

		const isPresent = (h: string) => isInDialQueue(h) || hasConnection(h);

		const isReachable = (h: string) =>
			this.routes.isReachable(this.publicKeyHash, h, 0);

		const isNeighbor = (h: string) => {
			const s = this.peers.get(h);
			return !!s && s.isReadable && s.isWritable;
		};

		const eventsFor = (t: Target) =>
			t === "neighbor"
				? ["peer:reachable", "stream:outbound", "stream:inbound"]
				: ["peer:reachable"];

		const reached = (h: string, t: Target) =>
			t === "neighbor" ? isNeighbor(h) : isReachable(h);

		let hashes = coercePeerRefsToHashes(peerOrPeers);

		if (!allowSelf) {
			// filter out self
			hashes = hashes.filter((h) => h !== this.publicKeyHash);
		} else {
			throw new Error("Unallowed to wait for self");
		}

		// Admission snapshot
		const admitted: string[] =
			seek === "present" ? hashes.filter(isPresent) : hashes.slice();

		if (admitted.length === 0) return [];

		// Seed successes
		const wins = new Set<string>();
		for (const h of admitted) if (reached(h, target)) wins.add(h);

		// Preserve input order in the returned list (important for deterministic callers/tests).
		const orderedWins = () => admitted.filter((h) => wins.has(h));

		if (settle === "any" && wins.size > 0) return orderedWins();
		if (settle === "all" && wins.size === admitted.length) return orderedWins();

		// Abort/timeout
		const abortSignals = [this.closeController.signal];
		if (signal) {
			abortSignals.push(signal);
		}

		const check = (defer: DeferredPromise<void>) => {
			for (const h of admitted)
				if (!wins.has(h) && reached(h, target)) wins.add(h);
			if (settle === "any" && wins.size > 0) return defer.resolve();
			if (settle === "all" && wins.size === admitted.length)
				return defer.resolve();
		};

			try {
				await waitForEvent(this, eventsFor(target), check, {
					signals: abortSignals,
					timeout,
				});
				return orderedWins();
			} catch (e) {
				const abortSignal = abortSignals.find((s) => s.aborted);
				if (abortSignal) {
					if (abortSignal.reason instanceof Error) {
						throw abortSignal.reason;
					}
					throw new AbortError(
						"Aborted waiting for peers: " + abortSignal.reason,
					);
				}
				if (e instanceof TimeoutError) {
					if (settle === "any") {
						if (wins.size > 0) return orderedWins();
						throw new TimeoutError(
							`Timeout waiting for peers (target=${target}, seek=${seek}, missing=${admitted.length}/${admitted.length})`,
						);
					}
					const missing = admitted.filter((h) => !wins.has(h));
					const preview = missing.slice(0, 5).join(", ");
					throw new TimeoutError(
						`Timeout waiting for peers (target=${target}, seek=${seek}, missing=${missing.length}/${admitted.length}${
							preview ? `, e.g. ${preview}` : ""
						})`,
					);
				}
				if (e instanceof Error) throw e;
				if (settle === "all") throw new TimeoutError("Timeout waiting for peers");
				return orderedWins(); // settle:any: return whatever successes we got
			}
		}

		getPublicKey(hash: string): PublicSignKey | undefined {
			return this.peerKeyHashToPublicKey.get(hash);
		}

	get pending(): boolean {
		return this._ackCallbacks.size > 0;
	}

	// make this into a job? run every few ms
		maybePruneConnections(): Promise<void> {
			// Hard cap on peer streams: treat as a primary pruning signal.
			if (this.peers.size > this.connectionManagerOptions.maxConnections) {
				return this.pruneConnectionsToLimits();
			}

			if (this.connectionManagerOptions.pruner) {
				if (this.connectionManagerOptions.pruner.bandwidth != null) {
					let usedBandwidth = 0;
					for (const [_k, v] of this.peers) {
					usedBandwidth += v.usedBandwidth;
				}
				usedBandwidth /= this.peers.size;

				if (usedBandwidth > this.connectionManagerOptions.pruner.bandwidth) {
					// prune
					return this.pruneConnections();
				}
				} else if (this.connectionManagerOptions.pruner.maxBuffer != null) {
					const queuedBytes = this.getQueuedBytes();
					if (queuedBytes > this.connectionManagerOptions.pruner.maxBuffer) {
						// prune
						return this.pruneConnections();
					}
				}
			}

			return Promise.resolve();
		}

	async pruneConnections(): Promise<void> {
		if (this.stopping || !this.started) return;
		// TODO sort by bandwidth
		if (this.peers.size <= this.connectionManagerOptions.minConnections) {
			return;
		}

		const sorted = [...this.peers.values()]
			.sort((x, y) => x.usedBandwidth - y.usedBandwidth)
			.map((x) => x.publicKey.hashcode());
			const prunables = this.routes.getPrunable(sorted);
			if (prunables.length === 0) {
				return;
			}

			const stream = this.peers.get(prunables[0])!;
			this.prunedConnectionsCache?.add(stream.publicKey.hashcode());

			await this.onPeerDisconnected(stream.peerId);
			if (this.stopping || !this.started) return;
			return this.components.connectionManager.closeConnections(stream.peerId);
		}

	private getTotalQueueAdmissionLimitBytes(
		priority: number,
	): number | undefined {
		const limitBytes = this.outboundQueueOptions?.maxTotalBufferedBytes;
		if (limitBytes == null) {
			return undefined;
		}
		if (
			getLaneFromPriority(priority) ===
			getLaneFromPriority(BACKGROUND_MESSAGE_PRIORITY)
		) {
			return Math.max(
				0,
				limitBytes - this.outboundQueueOptions.reservedTotalPriorityBytes,
			);
		}
		return limitBytes;
	}

	private assertTotalQueueCapacity(
		peerId: PeerId,
		payloadBytes: number,
		priority: number,
	) {
		const limitBytes = this.getTotalQueueAdmissionLimitBytes(priority);
		if (limitBytes == null) {
			return;
		}
		const currentBufferedBytes = this.getQueuedBytes();
		if (currentBufferedBytes + payloadBytes > limitBytes) {
			throw new BackpressureError({
				scope: "node",
				peerId,
				priority,
				limitBytes,
				currentBufferedBytes,
				attemptedBytes: payloadBytes,
			});
		}
	}

	private notifyTotalOutboundQueueWaiters() {
		if (this.totalOutboundQueueWaiters.size === 0) {
			return;
		}
		const queuedBytes = this.getQueuedBytes();
		for (const waiter of [...this.totalOutboundQueueWaiters]) {
			// A target can close while unrelated peers still occupy the entire
			// budget. Its write must not stay parked until another peer drains.
			if (waiter.stream.isClosed) {
				this.totalOutboundQueueWaiters.delete(waiter);
				waiter.deferred.reject(new AbortError("Closed"));
			} else if (queuedBytes <= waiter.limitBytes) {
				this.totalOutboundQueueWaiters.delete(waiter);
				waiter.deferred.resolve();
			}
		}
	}

	private async waitForTotalQueueCapacity(
		stream: PeerStreams,
		payloadBytes: number,
		priority: number,
		signal?: AbortSignal,
	) {
		if (stream.isClosed || signal?.aborted) throw new AbortError();
		const limitBytes = this.getTotalQueueAdmissionLimitBytes(priority);
		if (limitBytes == null) {
			return;
		}
		const threshold = Math.max(0, limitBytes - payloadBytes);
		if (this.getQueuedBytes() <= threshold) {
			return;
		}
		const waiter = {
			stream,
			limitBytes: threshold,
			deferred: pDefer<void>(),
		};
		this.totalOutboundQueueWaiters.add(waiter);

		const cancel = () => waiter.deferred.reject(new AbortError());
		signal?.addEventListener("abort", cancel, { once: true });
		try {
			await waiter.deferred.promise;
		} finally {
			this.totalOutboundQueueWaiters.delete(waiter);
			signal?.removeEventListener("abort", cancel);
		}
	}

	protected async waitForPeerWrite(
		stream: PeerStreams,
		bytes: Uint8Array | Uint8ArrayList,
		priority = 0,
		signal?: AbortSignal,
	) {
		const checkAdmission = () => {
			if (stream.isClosed || signal?.aborted) throw new AbortError();
			this.assertTotalQueueCapacity(stream.peerId, bytes.byteLength, priority);
		};
		while (true) {
			try {
				checkAdmission();
				await stream.waitForWrite(bytes, priority, signal, checkAdmission);
				return;
			} catch (error) {
				if (
					!(error instanceof BackpressureError) ||
					error.scope !== "node" ||
					error.attemptedBytes > error.limitBytes
				) {
					throw error;
				}
				await this.waitForTotalQueueCapacity(
					stream,
					bytes.byteLength,
					priority,
					signal,
				);
			}
		}
	}

	getQueuedBytes(): number {
		if (this.peers instanceof PeerStreamMap) {
			const total = this.peers.queuedBytes;
			if (total != null) return total;
		}
		// Plain replacement maps and externally supplied peers may not
		// signal all queue changes. Keep the original measurement for them.
		let sum = 0;
		for (const [_k, ps] of this.peers) {
			sum += measureOutboundQueuedBytes(ps);
		}
		return sum;
	}
}

export const waitForReachable = async (
	...libs: {
		waitFor: (peer: PeerId | PublicSignKey) => Promise<void>;
		peerId: PeerId;
	}[]
) => {
	for (let i = 0; i < libs.length; i++) {
		for (let j = 0; j < libs.length; j++) {
			if (i === j) {
				continue;
			}
			await libs[i].waitFor(libs[j].peerId);
			await libs[j].waitFor(libs[i].peerId);
		}
	}
};

export const waitForNeighbour = async (
	...libs: {
		waitFor: (
			peer: PeerRefs,
			options?: { target?: "neighbor" },
		) => Promise<string[]>;
		peerId: PeerId;
	}[]
) => {
	for (let i = 0; i < libs.length; i++) {
		for (let j = 0; j < libs.length; j++) {
			if (i === j) {
				continue;
			}
			if (libs[i].peerId.equals(libs[j].peerId)) {
				throw new Error("Unexpected waiting for self");
			}
			await libs[i].waitFor(libs[j].peerId, { target: "neighbor" });
			await libs[j].waitFor(libs[i].peerId, { target: "neighbor" });
		}
	}
};
