import { serialize } from "@dao-xyz/borsh";
import { keys } from "@libp2p/crypto";
import { createStore } from "@peerbit/any-store";
import { create as createSQLiteIndices } from "@peerbit/indexer-sqlite3";
import type { Entry } from "@peerbit/log";
import { TestSession } from "@peerbit/test-utils";
import { expect } from "chai";
import fs from "fs/promises";
import os from "os";
import pDefer from "p-defer";
import path from "path";
import { Peerbit } from "peerbit";
import sinon from "sinon";
import {
	RawEntryWithRefs,
	RawExchangeHeadsMessage,
} from "../src/exchange-heads.js";
import type { EntryReplicated } from "../src/ranges.js";
import { createReplicationDomainHash } from "../src/replication-domain-hash.js";
import { EventStore } from "./utils/stores/event-store.js";

type Store = EventStore<string, any>;
type Row = EntryReplicated<any>;

const HEADS = 8;
const COPIES = 3;

const storeArgs = (resolution: "u32" | "u64"): any => ({
	replicate: false,
	keep: () => true,
	timeUntilRoleMaturity: 0,
	nativeBackbone: false,
	setup: {
		domain: createReplicationDomainHash(resolution),
		type: resolution,
		name: "receive-coordinate-rows",
	},
});

/** Delivers one more copy of `entries` to `target`. */
const deliver = async (source: Store, target: Store, entries: Entry<any>[]) =>
	target.log.onMessage(
		new RawExchangeHeadsMessage({
			heads: await Promise.all(
				entries.map(
					async ({ hash }) =>
						new RawEntryWithRefs({
							hash,
							bytes: (await source.log.log.blocks.get(hash))!.slice(),
							gidRefrences: [],
						}),
				),
			),
		}),
		{ from: source.node.identity.publicKey } as any,
	);

const arrivals: Record<
	string,
	(
		copy: () => Promise<unknown>,
		target: Store,
		sandbox: sinon.SinonSandbox,
	) => Promise<unknown>
> = {
	"one after another": async (copy) => {
		for (let i = 0; i < COPIES; i++) await copy();
	},
	"at the same time": (copy) =>
		Promise.all(Array.from({ length: COPIES }, copy)),
	"while the first one is joined": async (copy, target, sandbox) => {
		const index = target.log.log.entryIndex as any;
		const put = index.putAppendBatch.bind(index);
		const joining = pDefer<void>();
		const othersWait = pDefer<void>();
		sandbox.stub(index, "putAppendBatch").callsFake(async (...args) => {
			joining.resolve();
			await othersWait.promise;
			return put(...args);
		});
		const log = target.log.log as any;
		const waitForJoin = log.waitForBorrowedJoin.bind(log);
		let waiting = 0;
		sandbox.stub(log, "waitForBorrowedJoin").callsFake((...args) => {
			if (++waiting === COPIES - 1) othersWait.resolve();
			return waitForJoin(...args);
		});
		const first = copy();
		await joining.promise;
		await Promise.all([first, ...Array.from({ length: COPIES - 1 }, copy)]);
	},
};

describe("receive coordinate rows", function () {
	this.timeout(60_000);

	let session: TestSession | undefined;
	let reopened: Peerbit | undefined;
	let directory: string;
	const sandbox = sinon.createSandbox();

	beforeEach(async () => {
		directory = await fs.mkdtemp(path.join(os.tmpdir(), "receive-rows-"));
	});

	afterEach(async () => {
		sandbox.restore();
		await session?.stop();
		await reopened?.stop();
		session = reopened = undefined;
		await fs.rm(directory, { recursive: true, force: true, maxRetries: 3 });
	});

	for (const resolution of ["u32", "u64"] as const) {
		for (const [arrival, deliverCopies] of Object.entries(arrivals)) {
			it(`writes each row once for copies that arrive ${arrival} (${resolution})`, async () => {
				const onDisk = {
					directory,
					storage: { storeFactory: (at?: string) => createStore(at) },
					indexer: (at?: string) => createSQLiteIndices(at),
					libp2p: { privateKey: await keys.generateKeyPair("Ed25519") },
				};
				session = await TestSession.disconnected(2, [
					{ indexer: createSQLiteIndices },
					onDisk,
				]);
				const args = storeArgs(resolution);
				const source: Store = await session.peers[0].open(
					new EventStore<string, any>(),
					{ args },
				);
				const target: Store = await session.peers[1].open(source.clone(), {
					// Entries that need a check are joined as a batch of full entries.
					args: { ...args, canAppend: () => true },
				});
				const program = source.clone();
				const entries: Entry<any>[] = [];
				for (let i = 0; i < HEADS; i++) {
					entries.push(
						(await source.add(`${i}`, { meta: { next: [] } })).entry,
					);
				}

				const index = target.log.entryCoordinatesIndex as any;
				const put = sandbox.spy(index, "put");
				const putBatch = sandbox.spy(index, "putBatch");
				await deliverCopies(
					() => deliver(source, target, entries),
					target,
					sandbox,
				);

				const written: Row[] = [
					...put.getCalls().map((call) => call.args[0] as Row),
					...putBatch.getCalls().flatMap((call) => call.args[0] as Row[]),
				];
				expect(written.map((row) => row.hash)).to.have.members(
					entries.map((entry) => entry.hash),
				);
				expect(target.log.log.length).to.equal(HEADS);

				await session.stop();
				session = undefined;
				reopened = await Peerbit.create(onDisk);
				const restored = await reopened.open(program, { args });
				expect(restored.log.log.length).to.equal(HEADS);
				const stored = await restored.log.entryCoordinatesIndex
					.iterate({})
					.all();
				const bytes = (rows: Row[]) =>
					rows.map((row) => Buffer.from(serialize(row)).toString("hex"));
				expect(bytes(stored.map(({ value }) => value))).to.have.members(
					bytes(written),
				);
			});
		}
	}
});
