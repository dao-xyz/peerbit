/** Entries that were sent to a peer, and what of them it has not confirmed. */
export class ExpectedConfirmation {
	readonly missing: Set<string>;
	private wake?: () => void;

	constructor(
		hashes: Iterable<string>,
		/** Call this when nobody waits for the confirmation anymore. */
		readonly dispose: () => void,
	) {
		this.missing = new Set(hashes);
	}

	confirm(hashes: Iterable<string>) {
		for (const hash of hashes) this.missing.delete(hash);
		if (this.missing.size === 0) this.wake?.();
	}

	/** Until everything is confirmed, the signal aborts or `ms` have passed. */
	wait(signal: AbortSignal, ms: number): Promise<void> {
		return new Promise((resolve) => {
			const finish = () => {
				clearTimeout(timer);
				signal.removeEventListener("abort", finish);
				this.wake = undefined;
				resolve();
			};
			const timer = setTimeout(finish, ms);
			this.wake = finish;
			signal.addEventListener("abort", finish, { once: true });
			if (signal.aborted || this.missing.size === 0) finish();
		});
	}
}

/**
 * The confirmations that someone waits for. Peers confirm every entry they are
 * sent, so there is no need to remember what a peer has confirmed before.
 */
export class ExpectedConfirmations {
	private readonly byPeer = new Map<string, Set<ExpectedConfirmation>>();

	/** Call this before sending: a peer can confirm before the send returns. */
	expect(peer: string, hashes: Iterable<string>): ExpectedConfirmation {
		let expected = this.byPeer.get(peer);
		if (!expected) this.byPeer.set(peer, (expected = new Set()));
		const confirmation = new ExpectedConfirmation(hashes, () => {
			if (expected.delete(confirmation) && expected.size === 0) {
				this.byPeer.delete(peer);
			}
		});
		expected.add(confirmation);
		return confirmation;
	}

	confirm(peer: string, hashes: Iterable<string>) {
		for (const expected of this.byPeer.get(peer) ?? []) {
			expected.confirm(hashes);
		}
	}

	get size() {
		return this.byPeer.size;
	}
}
