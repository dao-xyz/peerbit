import assert from "node:assert/strict";
import { once } from "node:events";
import { connect, createServer } from "node:net";

const host = "127.0.0.1";
const highWater = 8 * 1024 * 1024;

// Delay by arrival time, not one sleep per buffer. Respect socket backpressure
// and bound queued data even when the emulated link has a large RTT.
function forward(from, to, delay, count) {
	const pending = [];
	let timer,
		blocked = false,
		queued = 0;
	function flush() {
		timer = undefined;
		while (!blocked && pending.length) {
			const { due, chunk } = pending[0];
			const wait = due - performance.now();
			if (wait > 0) {
				timer = setTimeout(flush, Math.ceil(wait));
				return;
			}
			pending.shift();
			if (!chunk) return to.end();
			queued -= chunk.length;
			count(chunk.length);
			blocked = !to.write(chunk);
			if (blocked) from.pause();
			else if (queued < highWater) from.resume();
		}
	}
	function enqueue(chunk) {
		queued += chunk?.length ?? 0;
		pending.push({ due: performance.now() + delay, chunk });
		if (queued >= highWater) from.pause();
		if (!timer && !blocked) flush();
	}
	from.on("data", enqueue);
	from.on("end", () => enqueue(null));
	to.on("drain", () => {
		blocked = false;
		if (queued < highWater) from.resume();
		flush();
	});
	return () => {
		clearTimeout(timer);
		pending.length = 0;
	};
}

export async function delayLink(addr, rttMs) {
	const match =
		typeof addr === "string" &&
		/^\/ip4\/127\.0\.0\.1\/tcp\/([1-9]\d{0,4})\/p2p\/([A-Za-z0-9]+)$/.exec(
			addr,
		);
	assert(
		match && Number(match[1]) <= 65535,
		"Expected a loopback TCP peer address",
	);
	assert(Number.isFinite(rttMs) && rttMs >= 0 && rttMs <= 500, "Invalid RTT");
	const links = new Set();
	let opens = 0,
		bytes = 0,
		closing;
	const count = (n) => {
		bytes += n;
	};
	const server = createServer({ allowHalfOpen: true }, (front) => {
		if (closing) return front.destroy();
		opens++;
		const back = connect({ host, port: Number(match[1]), allowHalfOpen: true });
		const cancelUp = forward(front, back, rttMs / 2, count);
		const cancelDown = forward(back, front, rttMs / 2, count);
		const destroy = () => {
			cancelUp();
			cancelDown();
			front.destroy();
			back.destroy();
			links.delete(destroy);
		};
		links.add(destroy);
		for (const socket of [front, back]) {
			socket.setNoDelay(true);
			socket.on("error", destroy);
			socket.on("close", () => {
				// A normal FIN may leave a delayed tail in the other direction.
				if (
					!socket.readableEnded ||
					!socket.writableFinished ||
					(front.destroyed && back.destroyed)
				)
					destroy();
			});
		}
	});
	server.listen(0, host);
	await once(server, "listening");
	return {
		addr: "/ip4/" + host + "/tcp/" + server.address().port + "/p2p/" + match[2],
		stats: () => ({ opens, bytes }),
		close: () =>
			(closing ??= new Promise((resolve) => {
				server.close(() => resolve());
				for (const destroy of links) destroy();
			})),
	};
}
