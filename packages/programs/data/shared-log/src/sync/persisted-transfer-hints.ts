// Advisory only: never carry admission or receipt evidence across a wake.
// Track a single missing hash per transfer; a full table falls back to polling.
export class PersistedTransferHints {
	private readonly byHash = new Map<string, Set<(peer: string) => void>>();
	private waiting = 0;

	constructor(private readonly limit: number) {}

	notify(hash: string, peer: string) {
		const listeners = this.byHash.get(hash);
		if (listeners) for (const listener of listeners) listener(peer);
	}

	wait(hash: string, peer: string, signal: AbortSignal, ms: number) {
		if (this.waiting >= this.limit) return;
		return new Promise<void>((resolve) => {
			const listeners =
				this.byHash.get(hash) ?? new Set<(peer: string) => void>();
			if (!listeners.size) this.byHash.set(hash, listeners);

			const onKnown = (source: string) => {
				if (source === peer) finish();
			};
			const finish = () => {
				if (!listeners.delete(onKnown)) return;
				this.waiting--;
				if (!listeners.size) this.byHash.delete(hash);
				clearTimeout(timer);
				signal.removeEventListener("abort", finish);
				resolve();
			};
			const timer = setTimeout(finish, ms);
			this.waiting++;
			listeners.add(onKnown);
			signal.addEventListener("abort", finish, { once: true });
			if (signal.aborted) finish();
		});
	}
}
