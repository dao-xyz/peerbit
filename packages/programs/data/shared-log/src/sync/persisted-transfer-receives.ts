import {
	type ExchangeHeadsMessage,
	RawExchangeHeadsMessage,
	getExchangeHeadHash,
} from "../exchange-heads.js";
import type { PeerSession } from "../peer-session.js";

export const PERSISTED_TRANSFER_FRAME = 4;
const MAX_FRAMES = 32;
const MAX_HEADS = 256;
const MAX_WAITERS = 8;
const WAIT_MS = 250;

type Frame = {
	session: PeerSession;
	transport: bigint;
	hashes: Set<string>;
	waiters: Set<() => void>;
};

// A scheduling hint only. Finishing a frame (including expiry or rejection)
// never establishes admission or durability; the receipt must check both.
export class PersistedTransferReceives {
	private readonly frames = new Set<Frame>();
	private waiting = 0;

	begin(
		message: ExchangeHeadsMessage<any> | RawExchangeHeadsMessage,
		session: PeerSession,
		transport: bigint,
	) {
		if (
			!(message.reserved[0] & PERSISTED_TRANSFER_FRAME) ||
			this.frames.size >= MAX_FRAMES ||
			!message.heads.length ||
			message.heads.length > MAX_HEADS
		)
			return;
		const hashes =
			message instanceof RawExchangeHeadsMessage
				? message.heads.map((head) => head.hash)
				: message.heads.map(getExchangeHeadHash);
		if (hashes.some((hash) => !hash || hash.length > 128)) return;
		const frame: Frame = {
			session,
			transport,
			hashes: new Set(hashes),
			waiters: new Set(),
		};
		this.frames.add(frame);
		const finish = () => {
			if (!this.frames.delete(frame)) return;
			clearTimeout(timer);
			for (const wake of frame.waiters) wake();
			frame.waiters.clear();
		};
		const timer = setTimeout(finish, WAIT_MS);
		return finish;
	}

	wait(
		session: PeerSession,
		transport: bigint,
		hashes: readonly string[],
		signal: AbortSignal,
	) {
		if (signal.aborted || this.waiting >= MAX_WAITERS || !this.frames.size)
			return;
		// One receipt can cover multiple wire frames. Snapshot only transfers
		// already in progress, so later traffic cannot extend the wait.
		const matches = [...this.frames].filter(
			(frame) =>
				frame.session === session &&
				frame.transport === transport &&
				hashes.some((hash) => frame.hashes.has(hash)),
		);
		if (!matches.length) return;
		this.waiting++;
		return new Promise<void>((resolve) => {
			const wake = () => {
				if (!signal.aborted && matches.some((frame) => this.frames.has(frame)))
					return;
				for (const frame of matches) frame.waiters.delete(wake);
				signal.removeEventListener("abort", wake);
				this.waiting--;
				resolve();
			};
			for (const frame of matches) frame.waiters.add(wake);
			signal.addEventListener("abort", wake, { once: true });
		});
	}
}
