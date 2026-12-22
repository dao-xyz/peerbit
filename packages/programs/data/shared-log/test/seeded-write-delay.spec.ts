import type { ProgramClient } from "@peerbit/program";
import { AbortError } from "@peerbit/time";
import { expect } from "chai";
import { slowDownPubSubWritesWithSeed } from "./utils.js";

describe("network seeded pubsub write delay", () => {
	const fixture = (failure: Error, probability = 1) => {
		const seen: unknown[][] = [];
		const peer = {
			publicKey: { hashcode: () => "peer" },
			waitForWrite: async (...args: unknown[]) => {
				seen.push(args);
				throw failure;
			},
		};
		const restore = slowDownPubSubWritesWithSeed(
			{
				services: { pubsub: { peers: new Map([["peer", peer]]) } },
			} as unknown as ProgramClient,
			27331,
			{ minDelayMs: 1, probability },
		);
		return { peer, restore, seen };
	};

	for (const probability of [0, 1]) {
		it(`forwards admission and leaves cancellation with the caller (delay probability ${probability})`, async () => {
			const failure = new AbortError();
			const { peer, restore, seen } = fixture(failure, probability);
			const controller = new AbortController();
			const args = [new Uint8Array([1]), 0, controller.signal, () => {}];
			const pending = peer.waitForWrite(...args);
			controller.abort();
			expect(await pending.catch((error) => error)).to.equal(failure);
			await restore();
			expect(seen).to.deep.equal([args]);
		});
	}

	for (const failure of [new AbortError("Closed"), new Error("transport")]) {
		it(`reports a genuine ${failure.message} failure at cleanup`, async () => {
			const { peer, restore } = fixture(failure);
			const controller = new AbortController();
			const pending = peer.waitForWrite(
				new Uint8Array([1]),
				0,
				controller.signal,
			);
			if (!(failure instanceof AbortError)) controller.abort();
			expect(await pending.catch((error) => error)).to.equal(failure);
			expect(await restore().catch((error) => error)).to.equal(failure);
		});
	}
});
