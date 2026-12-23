import assert from "node:assert/strict";
import { once } from "node:events";
import { connect, createServer } from "node:net";
import { buffer } from "node:stream/consumers";
import test from "node:test";
import { delayLink } from "./loopback.mjs";

const host = "127.0.0.1";
const addr = (port) => "/ip4/127.0.0.1/tcp/" + port + "/p2p/12D3KooWtest";
const dial = (link) => connect({ host, port: Number(link.addr.split("/")[4]) });
const listen = async (t) => {
	const server = createServer({ allowHalfOpen: true });
	server.listen(0, host);
	await once(server, "listening");
	t.after(() => server.close());
	return server;
};

test("only accepts loopback peer addresses and bounded RTTs", async () => {
	for (const bad of [
		addr(0),
		addr(65536),
		addr("033"),
		addr(1) + "/ws",
		addr(1).replace(host, "127.0.0.2"),
		addr(1).replace(host, "192.168.1.1"),
		"/ip4/127.0.0.1/tcp/22",
		null,
	])
		await assert.rejects(delayLink(bad, 0), /loopback/);
	for (const bad of [-1, 501, Infinity, NaN, "1"])
		await assert.rejects(delayLink(addr(1), bad), /RTT/);
});

test(
	"forwards a complete ordered tail after half-close, delaying each direction",
	{ timeout: 10000 },
	async (t) => {
		const server = await listen(t);
		const link = await delayLink(addr(server.address().port), 40);
		t.after(link.close);
		const accepted = once(server, "connection");
		const client = dial(link);
		t.after(() => client.destroy());
		const [peer] = await accepted;
		t.after(() => peer.destroy());
		const data = Buffer.concat(
			Array.from({ length: 160 }, (_, i) => Buffer.alloc(65536, i)),
		);
		const start = performance.now();
		const first = once(peer, "data");
		const chunks = [];
		peer.on("data", (chunk) => chunks.push(chunk));
		const request = once(peer, "end");
		client.end(data);
		await first;
		assert(performance.now() - start >= 18);
		await request;
		assert.deepEqual(Buffer.concat(chunks), data);
		const reply = buffer(client);
		const sent = performance.now();
		peer.end("done");
		assert.equal((await reply).toString(), "done");
		assert(performance.now() - sent >= 18);
		assert.deepEqual(link.stats(), { opens: 1, bytes: data.length + 4 });
	},
);

test(
	"closes both sockets with data pending and tolerates repeated close",
	{ timeout: 5000 },
	async (t) => {
		const server = await listen(t);
		const link = await delayLink(addr(server.address().port), 500);
		t.after(link.close);
		const accepted = once(server, "connection");
		const client = dial(link);
		const [peer] = await accepted;
		peer.on("end", () => peer.end());
		peer.resume();
		const closed = Promise.all(
			[peer, client].map(
				(socket) =>
					new Promise((resolve, reject) => {
						socket.on("error", (err) => {
							// Closing with unread bytes can cause a TCP reset.
							if (err.code !== "ECONNRESET") reject(err);
						});
						socket.once("close", resolve);
					}),
			),
		);
		client.write("pending");
		await Promise.all([link.close(), link.close()]);
		await closed;
	},
);

test(
	"target refusal closes the dialer without an uncaught error",
	{ timeout: 5000 },
	async (t) => {
		const server = await listen(t);
		const link = await delayLink(addr(server.address().port), 0);
		t.after(link.close);
		await new Promise((resolve) => server.close(resolve));
		const client = dial(link);
		client.resume();
		await once(client, "close");
		assert.deepEqual(link.stats(), { opens: 1, bytes: 0 });
	},
);
