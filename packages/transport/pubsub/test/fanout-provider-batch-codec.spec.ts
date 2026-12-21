import { type Multiaddr, multiaddr } from "@multiformats/multiaddr";
import { expect } from "chai";
import {
	MAX_PROVIDER_BATCH_KEYS,
	MSG_PROVIDER_ANNOUNCE,
	MSG_PROVIDER_ANNOUNCE_BATCH,
	tsFanoutWireCodec as codec,
	decodeProviderAnnounceBatch,
	encodeProviderAnnounceBatch,
	writeU16BE,
	writeU32BE,
} from "../src/fanout-tree-codec.js";

const keys = (count: number) =>
	Array.from({ length: count }, (_, i) => new Uint8Array(32).fill(i + 1));
const addrs = [
	multiaddr("/ip4/127.0.0.1/tcp/1234"),
	multiaddr("/ip6/::1/tcp/5678"),
];

describe("fanout provider announcement batch codec", () => {
	it("wraps exactly one legacy provider tail using the selected codec", () => {
		const ids = keys(3);
		const single = codec.encodeProviderAnnounce(ids[0]!, 60_000, addrs);
		let encodes = 0;
		let decodes = 0;
		const frame = encodeProviderAnnounceBatch(
			{
				encodeProviderAnnounce: (...args) => {
					encodes++;
					return codec.encodeProviderAnnounce(...args);
				},
			},
			ids,
			60_000,
			addrs,
		)!;
		expect(encodes).to.equal(1);
		expect([...frame]).to.deep.equal([
			42,
			...ids[0]!,
			3,
			...ids[1]!,
			...ids[2]!,
			...single.subarray(33),
		]);
		const decoded = decodeProviderAnnounceBatch(
			{
				decodeProviderAnnounce: (data) => {
					decodes++;
					expect(data).to.deep.equal(single);
					return codec.decodeProviderAnnounce(data);
				},
			},
			frame,
		)!;
		expect(decodes).to.equal(1);
		expect(decoded).to.deep.equal({
			keys: ids,
			ttlMs: 60_000,
			addrs: addrs.map((a) => a.bytes),
		});
		expect(decoded.addrs[0]!.buffer).not.to.equal(frame.buffer);
	});

	it("round trips withdrawals, empty address lists and maximum counts", () => {
		for (const ttlMs of [0, 120_000]) {
			const ids = keys(MAX_PROVIDER_BATCH_KEYS);
			const addresses = ttlMs ? Array<Multiaddr>(16).fill(addrs[0]!) : [];
			const encoded = encodeProviderAnnounceBatch(
				codec,
				ids,
				ttlMs,
				addresses,
			)!;
			expect(decodeProviderAnnounceBatch(codec, encoded)).to.deep.equal({
				keys: ids,
				ttlMs,
				addrs: addresses.map((a) => a.bytes),
			});
		}
	});

	it("requires bounded distinct directory keys, TTL and addresses", () => {
		const [first, second] = keys(2);
		const alias = first!.slice();
		alias[31]++;
		for (const ids of [
			[],
			[first!],
			keys(65),
			[first!, first!.slice()],
			[first!, alias],
			[new Uint8Array(31), second!],
			[first!, new Uint8Array(33)],
		]) {
			expect(encodeProviderAnnounceBatch(codec, ids, 1, [])).to.be.undefined;
		}
		for (const ttl of [-1, 0.5, NaN, Infinity, 120_001]) {
			expect(encodeProviderAnnounceBatch(codec, keys(2), ttl, [])).to.be
				.undefined;
		}
		for (const addresses of [
			Array<Multiaddr>(17).fill(addrs[0]!),
			[{ bytes: new Uint8Array() } as Multiaddr],
			[{ bytes: new Uint8Array(8192) } as Multiaddr],
		]) {
			expect(encodeProviderAnnounceBatch(codec, keys(2), 1, addresses)).to.be
				.undefined;
		}
	});

	it("rejects malformed or partial frames before decoding the shared tail", () => {
		const encoded = encodeProviderAnnounceBatch(codec, keys(2), 1, addrs)!;
		const strict = {
			decodeProviderAnnounce: (): never => {
				throw new Error("malformed frame reached the provider codec");
			},
		};
		for (let i = 0; i < encoded.length; i++) {
			expect(decodeProviderAnnounceBatch(strict, encoded.subarray(0, i))).to.be
				.undefined;
		}
		const tail = 66;
		const corruptions: ((data: Uint8Array) => void)[] = [
			(data) => data.set([MSG_PROVIDER_ANNOUNCE], 0),
			(data) => data.set([1], 33),
			(data) => data.set([MAX_PROVIDER_BATCH_KEYS + 1], 33),
			(data) => data.copyWithin(34, 1, 33),
			(data) => data.copyWithin(34, 1, 25),
			(data) => writeU32BE(data, tail, 120_001),
			(data) => data.set([17], tail + 4),
			(data) => data.set([1], tail + 4),
			(data) => writeU16BE(data, tail + 5, 0),
			(data) => writeU16BE(data, tail + 5, 0xffff),
		];
		for (const corrupt of corruptions) {
			const copy = encoded.slice();
			corrupt(copy);
			expect(decodeProviderAnnounceBatch(strict, copy)).to.be.undefined;
		}
		const trailing = new Uint8Array([...encoded, 0]);
		expect(decodeProviderAnnounceBatch(strict, trailing)).to.be.undefined;
		const oversized = new Uint8Array(8193);
		oversized.set(encoded.subarray(0, tail));
		oversized[0] = MSG_PROVIDER_ANNOUNCE_BATCH;
		oversized[tail + 4] = 1;
		writeU16BE(oversized, tail + 5, oversized.length - tail - 7);
		expect(decodeProviderAnnounceBatch(strict, oversized)).to.be.undefined;
	});
});
