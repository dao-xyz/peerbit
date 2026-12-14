import {
	deserialize,
	field,
	fixedArray,
	option,
	serialize,
	variant,
	vec,
} from "@dao-xyz/borsh";
import { type Blocks, calculateRawCid } from "@peerbit/blocks-interface";
import {
	AccessError,
	DecryptedThing,
	Ed25519Keypair,
	Ed25519PublicKey,
	type Identity,
	MaybeEncrypted,
	PublicSignKey,
	SignatureWithKey,
	X25519Keypair,
	X25519PublicKey,
	randomBytes,
	sha256Base64,
	toBase64,
} from "@peerbit/crypto";
import { verify } from "@peerbit/crypto";
import { type CryptoKeychain } from "@peerbit/keychain";
import { compare } from "uint8arrays";
import { LamportClock as Clock, HLC, Timestamp } from "./clock.js";
import { type Encoding, NO_ENCODING } from "./encoding.js";
import { ShallowEntry, ShallowMeta } from "./entry-shallow.js";
import { EntryType } from "./entry-type.js";
import {
	type CanAppend,
	Entry,
	type PreparedAppendChain,
	type PreparedAppendCommitOnlyChain,
	type PreparedNativeLogEntry,
} from "./entry.js";
import {
	emitInternalProfileDuration,
	getInternalProfile,
	internalProfileStart,
} from "./internal-profile.js";
import type { SortableEntry } from "./log-sorting.js";
import { logger as baseLogger } from "./logger.js";
import { Payload } from "./payload.js";
import { canUseOptionalNativeModuleImports } from "./runtime.js";
import { equals } from "./utils.js";

const log = baseLogger.newScope("entry-v0");
const traceLogger = log.trace as typeof log & { enabled?: boolean };
const RANDOM_GID_BYTES = 32;
const RANDOM_GID_POOL_SIZE = 64;
const NATIVE_RAW_CID_BATCH_MIN_BYTES = 1 << 20;
const ENTRY_V0_RESERVED_BYTE_LENGTH = 4;
const TYPED_ARRAY_PROTOTYPE = Object.getPrototypeOf(Uint8Array.prototype);
const TYPED_ARRAY_BYTE_LENGTH = Object.getOwnPropertyDescriptor(
	TYPED_ARRAY_PROTOTYPE,
	"byteLength",
)!.get!;
const TYPED_ARRAY_TAG = Object.getOwnPropertyDescriptor(
	TYPED_ARRAY_PROTOTYPE,
	Symbol.toStringTag,
)!.get!;
const ARRAY_BUFFER_IS_VIEW = ArrayBuffer.isView;
const UINT8_ARRAY_SET = Uint8Array.prototype.set;
let randomGidPool: string[] = [];

const copyEntryV0ReservedBytes = (
	reserved: Uint8Array | undefined,
): Uint8Array => {
	if (reserved === undefined) {
		return new Uint8Array(ENTRY_V0_RESERVED_BYTE_LENGTH);
	}
	if (
		!ARRAY_BUFFER_IS_VIEW(reserved) ||
		TYPED_ARRAY_TAG.call(reserved) !== "Uint8Array"
	) {
		throw new TypeError("EntryV0 reserved bytes must be a genuine Uint8Array");
	}
	const byteLength = TYPED_ARRAY_BYTE_LENGTH.call(reserved) as number;
	if (byteLength === 0) {
		try {
			UINT8_ARRAY_SET.call(new Uint8Array(0), reserved);
		} catch {
			throw new TypeError("EntryV0 reserved bytes must not be detached");
		}
	}
	if (byteLength !== ENTRY_V0_RESERVED_BYTE_LENGTH) {
		throw new RangeError(
			`EntryV0 reserved bytes must contain exactly ${ENTRY_V0_RESERVED_BYTE_LENGTH} bytes`,
		);
	}
	const copy = new Uint8Array(ENTRY_V0_RESERVED_BYTE_LENGTH);
	try {
		UINT8_ARRAY_SET.call(copy, reserved);
	} catch {
		throw new TypeError("EntryV0 reserved bytes must not be detached");
	}
	return copy;
};

const hasZeroEntryV0ReservedBytes = (reserved: unknown): boolean => {
	try {
		if (
			!ARRAY_BUFFER_IS_VIEW(reserved) ||
			TYPED_ARRAY_TAG.call(reserved) !== "Uint8Array" ||
			TYPED_ARRAY_BYTE_LENGTH.call(reserved) !==
				ENTRY_V0_RESERVED_BYTE_LENGTH
		) {
			return false;
		}
	} catch {
		return false;
	}
	const bytes = reserved as Uint8Array;
	return bytes[0] === 0 && bytes[1] === 0 && bytes[2] === 0 && bytes[3] === 0;
};

const createRandomGid = (): string => {
	if (randomGidPool.length === 0) {
		const bytes = randomBytes(RANDOM_GID_BYTES * RANDOM_GID_POOL_SIZE);
		randomGidPool = new Array<string>(RANDOM_GID_POOL_SIZE);
		for (let i = 0; i < RANDOM_GID_POOL_SIZE; i++) {
			const offset = i * RANDOM_GID_BYTES;
			randomGidPool[i] = toBase64(
				bytes.subarray(offset, offset + RANDOM_GID_BYTES),
			);
		}
	}
	return randomGidPool.pop()!;
};

type NativePlainChainInput = {
	clockId: Uint8Array;
	privateKey: Uint8Array;
	publicKey: Uint8Array;
	wallTimes: Array<bigint | number | string>;
	logicals?: number[];
	gid: string;
	initialNext?: string[];
	type?: number;
	metaDatas?: Array<Uint8Array | undefined>;
	payloadDatas: Uint8Array[];
};

type NativePlainEntryInput = {
	clockId: Uint8Array;
	privateKey: Uint8Array;
	publicKey: Uint8Array;
	wallTime: bigint | number | string;
	logical?: number;
	gid: string;
	next?: string[];
	type?: number;
	metaData?: Uint8Array;
	payloadData: Uint8Array;
	includeMaterializationBytes?: boolean;
	includeAppendFactsBytes?: boolean;
	trimLengthTo?: number;
	resolveTrimmedEntries?: boolean;
};

type NativePlainEntriesInput = {
	clockId: Uint8Array;
	privateKey: Uint8Array;
	publicKey: Uint8Array;
	wallTimes: Array<bigint | number | string>;
	logicals?: number[];
	gids: string[];
	nexts?: string[][];
	type?: number;
	metaDatas?: Array<Uint8Array | undefined>;
	payloadDatas: Uint8Array[];
};

type NativePreparedPlainEntry = {
	bytes?: Uint8Array;
	cid: string;
	byteLength: number;
	signature?: Uint8Array;
	next: string[];
	metaBytes?: Uint8Array;
	payloadBytes?: Uint8Array;
	signatureBytes?: Uint8Array;
	hashDigestBytes?: Uint8Array;
	trimmedEntries?: PreparedNativeLogEntry[];
	trimmedEntryHashes?: string[];
	trimmedEntryGids?: string[];
};

export type PreparedRawEntryV0Facts = {
	cid: string;
	hashDigestBytes: Uint8Array;
	byteLength: number;
	clockId: Uint8Array;
	wallTime: bigint;
	logical: number;
	gid: string;
	next: string[];
	type: EntryType;
	metaBytes: Uint8Array;
	metaData?: Uint8Array;
	payloadByteLength: number;
	signatureVerified: boolean;
	requestedReplicas?: number;
	hashNumber?: string;
};

type MaybePromise<T> = T | Promise<T>;

type PlainAppendChainCommitOnlyProperties<T> = {
	data: T[];
	payloadDatas?: Uint8Array[];
	meta?: {
		clocks: () => Clock[];
		gid?: string;
		type?: EntryType;
		gidSeed?: Uint8Array;
		data?: Uint8Array;
		next?: SortableEntry[];
	};
	encoding: Encoding<T>;
	identity: Identity;
	deferStore: boolean;
	nativeGraph?: NativeEntryV0Graph;
	nativeBlockStore?: unknown;
	includeMaterializationBytes?: boolean;
	includeAppendFactsBytes?: boolean;
	nativeTrimLengthTo?: number;
};

type NativeEntryV0Graph = {
	prepareEntryV0PlainChainAndPut?(
		input: NativePlainChainInput,
	): MaybePromise<NativePreparedPlainEntry[]>;
	prepareEntryV0PlainEntryAndPut?(
		input: NativePlainEntryInput,
	): MaybePromise<NativePreparedPlainEntry>;
	prepareEntryV0PlainChainCommit?(
		input: NativePlainChainInput,
		blockStore: unknown,
	): MaybePromise<NativePreparedPlainEntry[] | undefined>;
	prepareEntryV0PlainEntryCommit?(
		input: NativePlainEntryInput,
		blockStore: unknown,
	): MaybePromise<NativePreparedPlainEntry | undefined>;
	prepareEntryV0PlainEntriesCommit?(
		input: NativePlainEntriesInput,
		blockStore: unknown,
	): MaybePromise<NativePreparedPlainEntry[] | undefined>;
};

type NativeEntryV0Encoder = {
	encodeEntryV0Signable(input: {
		clockId: Uint8Array;
		wallTime: bigint;
		logical?: number;
		gid: string;
		next?: string[];
		type?: number;
		metaData?: Uint8Array;
		payloadData: Uint8Array;
	}): Promise<Uint8Array>;
	encodeEntryV0Storage(input: {
		clockId: Uint8Array;
		wallTime: bigint;
		logical?: number;
		gid: string;
		next?: string[];
		type?: number;
		metaData?: Uint8Array;
		payloadData: Uint8Array;
		signature: Uint8Array;
		signaturePublicKey: Uint8Array;
		prehash?: number;
	}): Promise<Uint8Array>;
	encodeEntryV0StorageWithCid?(input: {
		clockId: Uint8Array;
		wallTime: bigint;
		logical?: number;
		gid: string;
		next?: string[];
		type?: number;
		metaData?: Uint8Array;
		payloadData: Uint8Array;
		signature: Uint8Array;
		signaturePublicKey: Uint8Array;
		prehash?: number;
	}): Promise<{ bytes: Uint8Array; cid: string }>;
	prepareEntryV0PlainChain?(
		input: NativePlainChainInput,
	): Promise<NativePreparedPlainEntry[]>;
	prepareEntryV0PlainEntry?(
		input: NativePlainEntryInput,
	): Promise<NativePreparedPlainEntry>;
	calculateRawCidV1(bytes: Uint8Array): Promise<string>;
	calculateRawCidV1Batch?(blocks: Uint8Array[]): Promise<string[]>;
	entryV0PlainPayloadDataFromStorage?(
		bytes: Uint8Array,
	): Promise<Uint8Array>;
	prepareRawEntryV0Batch?(
		blocks: Uint8Array[],
	): Promise<PreparedRawEntryV0Facts[]>;
	verifyEd25519Batch?(
		inputs: Ed25519VerifyBatchInput[],
	): Promise<boolean[]>;
	verifyEntryV0Ed25519Batch?(
		inputs: EntryV0Ed25519VerifyInput[],
	): Promise<boolean[]>;
	verifyEntryV0Ed25519StorageBatch?(
		blocks: Uint8Array[],
	): Promise<boolean[]>;
};

let nativeEntryV0EncoderPromise:
	| Promise<NativeEntryV0Encoder | undefined>
	| undefined;
let nativeEntryV0EncoderLoaded = false;
let nativeEntryV0Encoder: NativeEntryV0Encoder | undefined;

const isPromiseLike = <T>(value: MaybePromise<T>): value is Promise<T> =>
	!!value && typeof (value as Promise<T>).then === "function";

const getSynchronousBlockBytes = (
	store: unknown,
	cid: string,
): Uint8Array | undefined => {
	const value = (
		store as { get?: (cid: string) => unknown } | undefined
	)?.get?.(cid);
	return value instanceof Uint8Array ? value : undefined;
};

const nativeEntryV0EncoderFromModule = (mod: {
	encodeEntryV0Signable?: NativeEntryV0Encoder["encodeEntryV0Signable"];
	encodeEntryV0Storage?: NativeEntryV0Encoder["encodeEntryV0Storage"];
	encodeEntryV0StorageWithCid?: NativeEntryV0Encoder["encodeEntryV0StorageWithCid"];
	prepareEntryV0PlainChain?: NativeEntryV0Encoder["prepareEntryV0PlainChain"];
	prepareEntryV0PlainEntry?: NativeEntryV0Encoder["prepareEntryV0PlainEntry"];
	calculateRawCidV1?: NativeEntryV0Encoder["calculateRawCidV1"];
	calculateRawCidV1Batch?: NativeEntryV0Encoder["calculateRawCidV1Batch"];
	entryV0PlainPayloadDataFromStorage?: NativeEntryV0Encoder[
		"entryV0PlainPayloadDataFromStorage"
	];
	prepareRawEntryV0Batch?: NativeEntryV0Encoder["prepareRawEntryV0Batch"];
	verifyEd25519Batch?: NativeEntryV0Encoder["verifyEd25519Batch"];
	verifyEntryV0Ed25519Batch?: NativeEntryV0Encoder["verifyEntryV0Ed25519Batch"];
	verifyEntryV0Ed25519StorageBatch?: NativeEntryV0Encoder["verifyEntryV0Ed25519StorageBatch"];
}): NativeEntryV0Encoder | undefined => {
	if (
		!mod.encodeEntryV0Signable ||
		!mod.encodeEntryV0Storage ||
		!mod.calculateRawCidV1
	) {
		return undefined;
	}
	return {
		encodeEntryV0Signable: mod.encodeEntryV0Signable,
		encodeEntryV0Storage: mod.encodeEntryV0Storage,
		encodeEntryV0StorageWithCid: mod.encodeEntryV0StorageWithCid,
		prepareEntryV0PlainChain: mod.prepareEntryV0PlainChain,
		prepareEntryV0PlainEntry: mod.prepareEntryV0PlainEntry,
		calculateRawCidV1: mod.calculateRawCidV1,
		calculateRawCidV1Batch: mod.calculateRawCidV1Batch,
		entryV0PlainPayloadDataFromStorage:
			mod.entryV0PlainPayloadDataFromStorage,
		prepareRawEntryV0Batch: mod.prepareRawEntryV0Batch,
		verifyEd25519Batch: mod.verifyEd25519Batch,
		verifyEntryV0Ed25519Batch: mod.verifyEntryV0Ed25519Batch,
		verifyEntryV0Ed25519StorageBatch: mod.verifyEntryV0Ed25519StorageBatch,
	};
};

const loadNativeEntryV0Encoder = ():
	| NativeEntryV0Encoder
	| undefined
	| Promise<NativeEntryV0Encoder | undefined> => {
	if (nativeEntryV0EncoderLoaded) {
		return nativeEntryV0Encoder;
	}
	if (!canUseOptionalNativeModuleImports()) {
		nativeEntryV0EncoderLoaded = true;
		return undefined;
	}
	if (!nativeEntryV0EncoderPromise) {
		try {
			nativeEntryV0EncoderPromise = import(
				/* @vite-ignore */ ["@peerbit", "log-rust"].join("/")
			)
				.then((mod) => {
					nativeEntryV0Encoder = nativeEntryV0EncoderFromModule(mod);
					nativeEntryV0EncoderLoaded = true;
					return nativeEntryV0Encoder;
				})
				.catch(() => {
					nativeEntryV0Encoder = undefined;
					nativeEntryV0EncoderLoaded = true;
					return undefined;
				});
		} catch {
			nativeEntryV0Encoder = undefined;
			nativeEntryV0EncoderLoaded = true;
			return undefined;
		}
	}
	return nativeEntryV0EncoderPromise;
};

export const calculateRawCidV1Batch = async (
	blocks: Uint8Array[],
): Promise<string[]> => {
	if (blocks.length === 0) {
		return [];
	}
	const totalBytes = blocks.reduce((sum, block) => sum + block.byteLength, 0);
	if (totalBytes < NATIVE_RAW_CID_BATCH_MIN_BYTES) {
		// Small raw-head messages are faster through the JS hasher because they
		// avoid copying every block into wasm.
		return Promise.all(
			blocks.map(async (bytes) => (await calculateRawCid(bytes)).cid),
		);
	}
	const nativeEncoder = loadNativeEntryV0Encoder();
	const resolvedNativeEncoder = isPromiseLike(nativeEncoder)
		? await nativeEncoder
		: nativeEncoder;
	if (resolvedNativeEncoder?.calculateRawCidV1Batch) {
		return resolvedNativeEncoder.calculateRawCidV1Batch(blocks);
	}
	return Promise.all(
		blocks.map(async (bytes) => (await calculateRawCid(bytes)).cid),
	);
};

export const prepareRawEntryV0Batch = async (
	blocks: Uint8Array[],
): Promise<PreparedRawEntryV0Facts[] | undefined> => {
	if (blocks.length === 0) {
		return [];
	}
	const nativeEncoder = loadNativeEntryV0Encoder();
	const resolvedNativeEncoder = isPromiseLike(nativeEncoder)
		? await nativeEncoder
		: nativeEncoder;
	return resolvedNativeEncoder?.prepareRawEntryV0Batch?.(blocks);
};

export const entryV0PlainPayloadDataFromStorage = async (
	bytes: Uint8Array,
): Promise<Uint8Array | undefined> => {
	const nativeEncoder = loadNativeEntryV0Encoder();
	const resolvedNativeEncoder = isPromiseLike(nativeEncoder)
		? await nativeEncoder
		: nativeEncoder;
	return resolvedNativeEncoder?.entryV0PlainPayloadDataFromStorage?.(bytes);
};

export type Ed25519VerifyBatchInput = {
	signature: Uint8Array;
	publicKey: Uint8Array;
	message: Uint8Array;
};

export type EntryV0Ed25519VerifyInput = {
	clockId: Uint8Array;
	wallTime: bigint;
	logical?: number;
	gid: string;
	next?: string[];
	type?: number;
	metaData?: Uint8Array;
	payloadData: Uint8Array;
	signature: Uint8Array;
	publicKey: Uint8Array;
};

export const verifyEd25519Batch = async (
	inputs: Ed25519VerifyBatchInput[],
): Promise<boolean[] | undefined> => {
	if (inputs.length === 0) {
		return [];
	}
	const nativeEncoder = loadNativeEntryV0Encoder();
	const resolvedNativeEncoder = isPromiseLike(nativeEncoder)
		? await nativeEncoder
		: nativeEncoder;
	return resolvedNativeEncoder?.verifyEd25519Batch?.(inputs);
};

export const verifyEntryV0Ed25519Batch = async (
	inputs: EntryV0Ed25519VerifyInput[],
): Promise<boolean[] | undefined> => {
	if (inputs.length === 0) {
		return [];
	}
	const nativeEncoder = loadNativeEntryV0Encoder();
	const resolvedNativeEncoder = isPromiseLike(nativeEncoder)
		? await nativeEncoder
		: nativeEncoder;
	return resolvedNativeEncoder?.verifyEntryV0Ed25519Batch?.(inputs);
};

export const verifyEntryV0Ed25519StorageBatch = async (
	blocks: Uint8Array[],
): Promise<boolean[] | undefined> => {
	if (blocks.length === 0) {
		return [];
	}
	const nativeEncoder = loadNativeEntryV0Encoder();
	const resolvedNativeEncoder = isPromiseLike(nativeEncoder)
		? await nativeEncoder
		: nativeEncoder;
	return resolvedNativeEncoder?.verifyEntryV0Ed25519StorageBatch?.(blocks);
};

export const verifyEntryV0Ed25519BatchFromEntries = async (
	entries: Entry<any>[],
): Promise<boolean[] | undefined> => {
	if (entries.length === 0) {
		return [];
	}
	const preparedStorageBytes: Uint8Array[] = [];
	let allHavePreparedStorageBytes = true;
	for (const entry of entries) {
		const bytes = Entry.getPreparedStorageBytes(entry);
		if (!bytes) {
			allHavePreparedStorageBytes = false;
			break;
		}
		preparedStorageBytes.push(bytes);
	}
	if (allHavePreparedStorageBytes) {
		try {
			const verified =
				await verifyEntryV0Ed25519StorageBatch(preparedStorageBytes);
			if (verified) {
				return verified;
			}
		} catch {
			// Fall through to field extraction for encrypted or non-Ed25519 entries.
		}
	}
	const inputs: EntryV0Ed25519VerifyInput[] = [];
	for (const entry of entries) {
		if (!(entry instanceof EntryV0)) {
			return undefined;
		}
		const rawEntry = entry as EntryV0<any> & {
			_meta: unknown;
			_payload: unknown;
			_reserved?: unknown;
		};
		if (
			!hasZeroEntryV0ReservedBytes(rawEntry._reserved) ||
			!(rawEntry._meta instanceof DecryptedThing) ||
			!(rawEntry._payload instanceof DecryptedThing)
		) {
			return undefined;
		}
		let signatures: SignatureWithKey[];
		let meta: Meta;
		let payload: Payload<any>;
		try {
			signatures = entry.signatures;
			meta = entry.meta;
			payload = entry.payload;
		} catch {
			return undefined;
		}
		if (signatures.length !== 1) {
			return undefined;
		}
		const signature = signatures[0]!;
		if (
			!(signature.publicKey instanceof Ed25519PublicKey) ||
			signature.prehash !== 0
		) {
			return undefined;
		}
		inputs.push({
			clockId: meta.clock.id,
			wallTime: meta.clock.timestamp.wallTime,
			logical: meta.clock.timestamp.logical,
			gid: meta.gid,
			next: meta.next,
			type: meta.type,
			metaData: meta.data,
			payloadData: payload.data,
			signature: signature.signature,
			publicKey: signature.publicKey.publicKey,
		});
	}
	return verifyEntryV0Ed25519Batch(inputs);
};

export type MaybeEncryptionPublicKey =
	| X25519PublicKey
	| X25519PublicKey[]
	| Ed25519PublicKey
	| Ed25519PublicKey[]
	| undefined;

const isMaybeEryptionPublicKey = (o: any) => {
	if (!o) {
		return true;
	}
	if (o instanceof X25519PublicKey || o instanceof Ed25519PublicKey) {
		return true;
	}
	if (Array.isArray(o)) {
		return true; // assume entries are either X25519PublicKey or Ed25519PublicKey
	}
	return false;
};

export type EncryptionTemplateMaybeEncrypted = EntryEncryptionTemplate<
	MaybeEncryptionPublicKey,
	MaybeEncryptionPublicKey,
	MaybeEncryptionPublicKey | { [key: string]: MaybeEncryptionPublicKey } // signature either all signature encrypted by same key, or each individually
>;
export interface EntryEncryption {
	receiver: EncryptionTemplateMaybeEncrypted;
	keypair: X25519Keypair;
}

export interface EntryEncryptionTemplate<A, B, C> {
	meta: A;
	payload: B;
	signatures: C;
}

@variant(0)
export class Meta {
	@field({ type: Clock })
	clock: Clock;

	@field({ type: "string" })
	gid: string; // graph id

	@field({ type: vec("string") })
	next: string[];

	@field({ type: "u8" })
	type: EntryType;

	@field({ type: option(Uint8Array) })
	data?: Uint8Array; // Optional metadata

	constructor(properties: {
		gid: string;
		clock: Clock;
		type: EntryType;
		data?: Uint8Array;
		next: string[];
	}) {
		this.gid = properties.gid;
		this.clock = properties.clock;
		this.type = properties.type;
		this.data = properties.data;
		this.next = properties.next;
	}
}

@variant(0)
export class Signatures {
	@field({ type: vec(MaybeEncrypted) })
	signatures!: MaybeEncrypted<SignatureWithKey>[];

	constructor(properties?: { signatures: MaybeEncrypted<SignatureWithKey>[] }) {
		if (properties) {
			this.signatures = properties.signatures;
		}
	}

	equals(other: Signatures) {
		if (this.signatures.length !== other.signatures.length) {
			return false;
		}
		for (let i = 0; i < this.signatures.length; i++) {
			if (!this.signatures[i].equals(other.signatures[i])) {
				return false;
			}
		}
		return true;
	}
}

const maybeEncrypt = <Q>(
	thing: Q,
	keypair?: X25519Keypair,
	receiver?: MaybeEncryptionPublicKey,
): Promise<MaybeEncrypted<Q>> | MaybeEncrypted<Q> => {
	const receivers = receiver
		? Array.isArray(receiver)
			? receiver
			: [receiver]
		: undefined;
	if (receivers?.length && receivers?.length > 0) {
		if (!keypair) {
			throw new Error("Keypair not provided");
		}
		return new DecryptedThing<Q>({
			data: serialize(thing),
			value: thing,
		}).encrypt(keypair, receivers);
	}
	return new DecryptedThing<Q>({
		data: serialize(thing),
		value: thing,
	});
};

@variant(0)
export class EntryV0<T>
	extends Entry<T>
	implements EntryEncryptionTemplate<Meta, Payload<T>, SignatureWithKey[]>
{
	@field({ type: MaybeEncrypted })
	_meta: MaybeEncrypted<Meta>;

	@field({ type: MaybeEncrypted })
	_payload: MaybeEncrypted<Payload<T>>;

	@field({ type: fixedArray("u8", ENTRY_V0_RESERVED_BYTE_LENGTH) })
	_reserved?: Uint8Array;

	@field({ type: option(Signatures) })
	_signatures?: Signatures;

	@field({ type: option("string") }) // we do option because we serialize and store this in a block without the hash, to receive the hash, which we later set
	hash!: string; // "zd...Foo", we'll set the hash after persisting the entry

	createdLocally?: boolean;

	private _keychain?: CryptoKeychain;
	private _encoding?: Encoding<T>;
	private _hashDigestBytes?: Uint8Array;

	constructor(obj: {
		payload: MaybeEncrypted<Payload<T>>;
		signatures?: Signatures;
		meta: MaybeEncrypted<Meta>;
		reserved?: Uint8Array;
		hash?: string;
		createdLocally?: boolean;
	}) {
		super();
		this._meta = obj.meta;
		this._payload = obj.payload;
		this._signatures = obj.signatures;
		this._reserved = copyEntryV0ReservedBytes(obj.reserved);
		this.createdLocally = obj.createdLocally;
	}

	init(
		props:
			| {
					keychain?: CryptoKeychain;
					encoding: Encoding<T>;
			  }
			| EntryV0<T>,
	): this {
		if (props instanceof Entry) {
			this._keychain = props._keychain;
			this._encoding = props._encoding;
		} else {
			this._keychain = props.keychain;
			this._encoding = props.encoding;
		}
		return this;
	}

	get encoding() {
		if (!this._encoding) {
			throw new Error("Not initialized");
		}
		return this._encoding;
	}

	get meta(): Meta {
		return this._meta.decrypted.getValue(Meta);
	}

	async getMeta(): Promise<Meta> {
		await this._meta.decrypt(this._keychain);
		return this.meta;
	}

	getMetaBytes(): Uint8Array | undefined {
		try {
			return this._meta.decrypted._data;
		} catch {
			return undefined;
		}
	}

	getHashDigestBytes(): Uint8Array | undefined {
		return this._hashDigestBytes;
	}

	async getClock(): Promise<Clock> {
		return (await this.getMeta()).clock;
	}

	get gid(): string {
		return this._meta.decrypted.getValue(Meta).gid;
	}

	async getGid(): Promise<string> {
		return (await this.getMeta()).gid;
	}

	get payload(): Payload<T> {
		const payload = this._payload.decrypted.getValue(Payload);
		payload.encoding = payload.encoding || this.encoding;
		return payload;
	}

	async getPayload(): Promise<Payload<T>> {
		if (this._payload instanceof DecryptedThing) {
			return this.payload;
		}

		await this._payload.decrypt(this._keychain);
		return this.payload;
	}

	async getPayloadValue(): Promise<T> {
		const payload = await this.getPayload();
		return payload.isDecoded ? payload.value : payload.getValue(this.encoding);
	}

	get publicKeys(): PublicSignKey[] {
		return this.signatures.map((x) => x.publicKey);
	}

	get next(): string[] {
		return this.meta.next;
	}

	async getNext(): Promise<string[]> {
		return (await this.getMeta()).next;
	}

	private _size!: number;

	set size(number: number) {
		this._size = number;
	}

	get size(): number {
		if (this._size == null) {
			throw new Error(
				"Size not set. Size is set when entry is, created, loaded or joined",
			);
		}
		return this._size;
	}

	/**
	 * Will only return signatures I can decrypt
	 * @returns signatures
	 */
	get signatures(): SignatureWithKey[] {
		const signatures = this._signatures!.signatures.filter((x) => {
			try {
				// eslint-disable-next-line @typescript-eslint/no-unused-expressions
				x.decrypted;
				return true;
			} catch (error) {
				return false;
			}
		}).map((x) => x.decrypted.getValue(SignatureWithKey));
		if (signatures.length === 0) {
			this._signatures?.signatures.forEach((x) => x.clear());
			throw new Error("Failed to resolve any signature");
		}
		return signatures;
	}
	/**
	 * Will only return signatures I can decrypt
	 * @returns signatures
	 */
	async getSignatures(): Promise<SignatureWithKey[]> {
		const results = await Promise.allSettled(
			this._signatures!.signatures.map((x) => x.decrypt(this._keychain)),
		);

		if ((traceLogger as any)?.enabled) {
			for (const [i, result] of results.entries()) {
				if (result.status === "rejected") {
					traceLogger("Failed to decrypt signature with index: " + i);
				}
			}
		}
		return this.signatures;
	}

	/**
	 * Will only verify signatures I can decrypt
	 * @returns true if all are verified
	 */
	async verifySignatures(): Promise<boolean> {
		const signatures = await this.getSignatures();

		if (signatures.length === 0) {
			return false;
		}

		const signableBytes = this.getSignableBytes();
		for (const signature of signatures) {
			if (!(await verify(signature, signableBytes))) {
				return false;
			}
		}
		return true;
	}

	static toSignable(entry: EntryV0<any>): Entry<any> {
		// TODO fix types
		const trimmed = new EntryV0({
			meta: entry._meta,
			payload: entry._payload,
			reserved: entry._reserved,
			signatures: undefined,
			hash: undefined,
		});
		return trimmed;
	}

	toSignable(): Entry<any> {
		if (this._signatures) {
			throw new Error("Expected signatures to be undefined");
		}

		if (this.hash) {
			throw new Error("Expected hash to be undefined");
		}
		return EntryV0.toSignable(this);
	}

	override getSignableBytes(): Uint8Array {
		return serialize(EntryV0.toSignable(this));
	}

	equals(other: Entry<T>) {
		if (other instanceof EntryV0) {
			return (
				equals(this._reserved, other._reserved) &&
				this._meta.equals(other._meta) &&
				this._signatures!.equals(other._signatures!) &&
				this._payload.equals(other._payload)
			); // dont compare hashes because the hash is a function of the other properties
		}

		return false;
	}

	async delete(store: Blocks): Promise<void> {
		if (!this.hash) {
			throw new Error("Missing hash");
		}
		await store.rm(this.hash);
	}

	static createGid(seed?: Uint8Array): Promise<string> | string {
		return seed ? sha256Base64(seed) : createRandomGid();
	}

	static createGids(count: number): string[] {
		if (count === 0) {
			return [];
		}
		const bytes = randomBytes(count * RANDOM_GID_BYTES);
		const gids = new Array<string>(count);
		for (let i = 0; i < count; i++) {
			const offset = i * RANDOM_GID_BYTES;
			gids[i] = toBase64(
				bytes.subarray(offset, offset + RANDOM_GID_BYTES),
			);
		}
		return gids;
	}

	static async createPlainAppendChain<T>(properties: {
		data: T[];
		payloadDatas?: Uint8Array[];
		meta?: {
			clocks: () => Clock[];
			gid?: string;
			type?: EntryType;
			gidSeed?: Uint8Array;
			data?: Uint8Array;
			next?: SortableEntry[];
		};
		encoding: Encoding<T>;
		identity: Identity;
		deferStore: boolean;
		cachePreparedEntries?: boolean;
		nativeGraph?: NativeEntryV0Graph;
		nativeBlockStore?: unknown;
	}): Promise<Entry<T>[] | undefined> {
		return (await EntryV0.createPlainAppendChainBatch(properties))?.entries;
	}

	private initPreparedEntry(
		prepared: NativePreparedPlainEntry,
		encoding: Encoding<T>,
	): void {
		// Some native adapters return the signed image instead of its field
		// buffers. Keep those bytes in the ordinary Entry, independently of the
		// store's lifetime; cachePreparedEntries only controls prepared caches.
		if (
			prepared.bytes &&
			(!prepared.metaBytes ||
				!prepared.payloadBytes ||
				!prepared.signatureBytes)
		) {
			const complete = deserialize(prepared.bytes, Entry) as EntryV0<T>;
			this._meta = complete._meta;
			this._payload = complete._payload;
			this._signatures = complete._signatures;
			this._reserved = complete._reserved;
		}
		this.init({ encoding });
	}

	static async createPlainAppendEntriesBatch<T>(properties: {
		data: T[];
		payloadDatas?: Uint8Array[];
		meta: {
			clocks: () => Clock[];
			gids: string[];
			nexts?: SortableEntry[][];
			type?: EntryType;
			datas?: Array<Uint8Array | undefined>;
		};
		encoding: Encoding<T>;
		identity: Identity;
		deferStore: boolean;
		cachePreparedEntries?: boolean;
		nativeGraph?: NativeEntryV0Graph;
		nativeBlockStore?: unknown;
	}): Promise<PreparedAppendChain<T> | undefined> {
		if (!properties.deferStore) {
			return undefined;
		}
		if (!(properties.identity instanceof Ed25519Keypair)) {
			return undefined;
		}
		const nativeCommit =
			properties.nativeGraph?.prepareEntryV0PlainEntriesCommit;
		if (!nativeCommit) {
			return undefined;
		}
		if (
			properties.meta.gids.length !== properties.data.length ||
			(properties.meta.nexts &&
				properties.meta.nexts.length !== properties.data.length) ||
			(properties.payloadDatas &&
				properties.payloadDatas.length !== properties.data.length)
		) {
			throw new Error("Expected one gid and next list per entry");
		}

		const clocks = properties.meta.clocks();
		if (clocks.length !== properties.data.length) {
			throw new Error("Expected one clock per entry");
		}
		for (let i = 0; i < clocks.length; i++) {
			for (const next of properties.meta.nexts?.[i] ?? []) {
				if (
					Timestamp.compare(next.meta.clock.timestamp, clocks[i]!.timestamp) >=
					0
				) {
					throw new Error(
						"Expecting next(s) to happen before entry, got: " +
							next.meta.clock.timestamp +
							" > " +
							clocks[i]!.timestamp,
					);
				}
			}
		}

		const payloadDatas =
			properties.payloadDatas ??
			properties.data.map((data) => properties.encoding.encoder(data));
		const input: NativePlainEntriesInput = {
			clockId: properties.identity.publicKey.bytes,
			privateKey: properties.identity.privateKey.privateKey,
			publicKey: properties.identity.publicKey.publicKey,
			wallTimes: clocks.map((clock) => clock.timestamp.wallTime),
			logicals: clocks.map((clock) => clock.timestamp.logical),
			gids: properties.meta.gids,
			nexts: properties.meta.nexts?.map((nexts) =>
				nexts.map((next) => next.hash),
			),
			type: properties.meta.type,
			metaDatas: properties.meta.datas,
			payloadDatas,
		};
		const preparedValue = nativeCommit.call(
			properties.nativeGraph,
			input,
			properties.nativeBlockStore,
		);
		const prepared = isPromiseLike(preparedValue)
			? await preparedValue
			: preparedValue;
		if (!prepared) {
			return undefined;
		}
		if (prepared.length !== properties.data.length) {
			throw new Error("Unexpected prepared entry batch length");
		}

		const entries: PreparedAppendChain<T>["entries"] = [];
		const shallowEntries: PreparedAppendChain<T>["shallowEntries"] = [];
		const appendFacts: NonNullable<PreparedAppendChain<T>["appendFacts"]> = [];
		const nativeEntries: NonNullable<PreparedAppendChain<T>["nativeEntries"]> =
			[];
		const entryType = properties.meta.type ?? EntryType.APPEND;
		for (let index = 0; index < prepared.length; index++) {
			const preparedEntry = prepared[index]!;
			const clock = clocks[index]!;
			const entryGid = properties.meta.gids[index]!;
			const metaData = properties.meta.datas?.[index];
			const meta = new Meta({
				clock,
				gid: entryGid,
				type: entryType,
				data: metaData,
				next: preparedEntry.next,
			});
			const payloadSize = payloadDatas[index]!.byteLength;
			const payload =
				properties.cachePreparedEntries === false
					? undefined
					: new Payload<T>({
							data: payloadDatas[index]!,
							value: properties.data[index],
							encoding: properties.encoding,
						});
			const signature =
				properties.cachePreparedEntries === false
					? undefined
					: new SignatureWithKey({
							signature: preparedEntry.signature!,
							publicKey: properties.identity.publicKey,
							prehash: 0,
						});
			const entry = new EntryV0<T>({
				meta: new DecryptedThing({
					data: preparedEntry.metaBytes,
					value: meta,
				}),
				payload: new DecryptedThing({
					data: preparedEntry.payloadBytes,
					value: payload,
				}),
				signatures: new Signatures({
					signatures: [
						new DecryptedThing({
							data: preparedEntry.signatureBytes,
							value: signature,
						}),
					],
				}),
				createdLocally: true,
			});
			if (properties.cachePreparedEntries === false) {
				entry.hash = preparedEntry.cid;
				entry.size = preparedEntry.byteLength;
			} else {
				if (!preparedEntry.bytes) {
					throw new Error("Missing prepared entry bytes");
				}
				entry.hash = Entry.prepareMultihashBytes(
					entry,
					preparedEntry.bytes,
					preparedEntry.cid,
				);
			}
			entry._hashDigestBytes = preparedEntry.hashDigestBytes;
			const shallowEntry = new ShallowEntry({
				hash: entry.hash,
				payloadSize,
				head: true,
				meta: new ShallowMeta({
					gid: entryGid,
					data: metaData,
					clock,
					next: preparedEntry.next,
					type: entryType,
				}),
			});
			const nativeEntry =
				properties.cachePreparedEntries === false
					? undefined
					: {
							hash: entry.hash,
							gid: entryGid,
							next: preparedEntry.next,
							type: entryType,
							head: true,
							payloadSize,
							data: metaData,
							clock: {
								timestamp: {
									wallTime: clock.timestamp.wallTime,
									logical: clock.timestamp.logical,
								},
							},
						};
			if (properties.cachePreparedEntries !== false) {
				Entry.prepareShallowEntry(entry, shallowEntry);
				Entry.prepareNativeLogEntry(entry, nativeEntry!);
			}
			entry.initPreparedEntry(preparedEntry, properties.encoding);
			entries.push(entry);
			shallowEntries.push(shallowEntry);
			appendFacts.push({
				hash: entry.hash,
				gid: entryGid,
				next: preparedEntry.next,
				wallTime: clock.timestamp.wallTime,
				logical: clock.timestamp.logical,
				clockId: clock.id,
				type: entryType,
				metaData,
				payloadSize,
				metaBytes: preparedEntry.metaBytes,
				hashDigestBytes: preparedEntry.hashDigestBytes,
			});
			if (nativeEntry) {
				nativeEntries.push(nativeEntry);
			}
		}

		return {
			entries,
			shallowEntries,
			appendFacts,
			nativeEntries,
			nativeGraphUpdated: true,
			nativeBlocksCommitted: true,
		};
	}

	static createPlainAppendChainCommitOnly<T>(
		properties: PlainAppendChainCommitOnlyProperties<T>,
	): MaybePromise<PreparedAppendCommitOnlyChain<T> | undefined> {
		if (!properties.deferStore || properties.data.length !== 1) {
			return undefined;
		}
		if (!(properties.identity instanceof Ed25519Keypair)) {
			return undefined;
		}
		if (
			!properties.nativeGraph?.prepareEntryV0PlainEntryCommit &&
			!properties.nativeGraph?.prepareEntryV0PlainEntryAndPut
		) {
			return undefined;
		}

		const nexts = properties.meta?.next ?? [];
		const nextHashes: string[] = [];
		let gid: string | null = null;
		if (nexts.length > 0) {
			if (properties.meta?.gid) {
				throw new Error(
					"Expecting '.meta.gid' property to be undefined if '.meta.next' is provided",
				);
			}
			for (const next of nexts) {
				if (!next.hash) {
					throw new Error("Expecting hash to be defined to next entries");
				}
				nextHashes.push(next.hash);
				gid =
					gid == null
						? next.meta.gid
						: next.meta.gid < (gid as string)
							? next.meta.gid
							: gid;
			}
		} else if (properties.meta?.gid) {
			gid = properties.meta.gid;
		} else {
			const createdGid = EntryV0.createGid(properties.meta?.gidSeed);
			return isPromiseLike(createdGid)
				? createdGid.then((resolvedGid) =>
						EntryV0.finishPlainAppendChainCommitOnly(
							properties,
							nexts,
							nextHashes,
							resolvedGid,
						),
					)
				: EntryV0.finishPlainAppendChainCommitOnly(
						properties,
						nexts,
						nextHashes,
						createdGid,
					);
		}

		return EntryV0.finishPlainAppendChainCommitOnly(
			properties,
			nexts,
			nextHashes,
			gid!,
		);
	}

	private static finishPlainAppendChainCommitOnly<T>(
		properties: PlainAppendChainCommitOnlyProperties<T>,
		nexts: SortableEntry[],
		nextHashes: string[],
		gid: string,
	): MaybePromise<PreparedAppendCommitOnlyChain<T> | undefined> {
		if (
			!properties.nativeGraph ||
			!(properties.identity instanceof Ed25519Keypair)
		) {
			return undefined;
		}
		const nativeGraph = properties.nativeGraph;
		const identity = properties.identity;
		const clocks = properties.meta?.clocks();
		if (!clocks || clocks.length !== 1) {
			throw new Error("Expected one clock per entry");
		}
		const clock = clocks[0]!;
		for (const next of nexts) {
			if (Timestamp.compare(next.meta.clock.timestamp, clock.timestamp) >= 0) {
				throw new Error(
					"Expecting next(s) to happen before entry, got: " +
						next.meta.clock.timestamp +
						" > " +
						clock.timestamp,
				);
			}
		}

		const payloadData =
			properties.payloadDatas?.[0] ??
			properties.encoding.encoder(properties.data[0]!);
		const entryType = properties.meta?.type ?? EntryType.APPEND;
		const singleInput: NativePlainEntryInput = {
			clockId: identity.publicKey.bytes,
			privateKey: identity.privateKey.privateKey,
			publicKey: identity.publicKey.publicKey,
			wallTime: clock.timestamp.wallTime,
			logical: clock.timestamp.logical,
			gid: gid!,
			next: nextHashes,
			type: entryType,
			metaData: properties.meta?.data,
			payloadData,
			includeMaterializationBytes: properties.includeMaterializationBytes,
			includeAppendFactsBytes: properties.includeAppendFactsBytes,
			trimLengthTo: properties.nativeTrimLengthTo,
			resolveTrimmedEntries:
				properties.nativeTrimLengthTo == null ? undefined : false,
		};
		let nativeBlocksCommitted = false;
		let nativeGraphUpdated = false;
		const finishWithPreparedEntry = (
			preparedEntry: NativePreparedPlainEntry | undefined,
		): PreparedAppendCommitOnlyChain<T> | undefined => {
			if (!preparedEntry) {
				return undefined;
			}

			const payloadSize = payloadData.byteLength;
			const shallowEntry = new ShallowEntry({
				hash: preparedEntry.cid,
				payloadSize,
				head: true,
				meta: new ShallowMeta({
					gid: gid!,
					data: properties.meta?.data,
					clock,
					next: preparedEntry.next,
					type: entryType,
				}),
			});
			const appendFacts = {
				hash: preparedEntry.cid,
				gid: gid!,
				next: preparedEntry.next,
				wallTime: clock.timestamp.wallTime,
				logical: clock.timestamp.logical,
				clockId: clock.id,
				type: entryType,
				metaData: properties.meta?.data,
				payloadSize,
				metaBytes: preparedEntry.metaBytes,
				hashDigestBytes: preparedEntry.hashDigestBytes,
			};
			let materialized: Entry<T> | undefined;
			const materializeEntry = (index = 0): Entry<T> => {
				if (index !== 0) {
					throw new Error("Prepared commit-only append only has one entry");
				}
				if (materialized) {
					return materialized;
				}
				const payload = new Payload<T>({
					data: payloadData,
					value: properties.data[0],
					encoding: properties.encoding,
				});
				if (
					!preparedEntry.metaBytes ||
					!preparedEntry.payloadBytes ||
					!preparedEntry.signature ||
					!preparedEntry.signatureBytes
				) {
					const bytes =
						preparedEntry.bytes ??
						getSynchronousBlockBytes(
							properties.nativeBlockStore,
							preparedEntry.cid,
						);
					if (!bytes) {
						throw new Error("Missing prepared entry bytes");
					}
					const entry = deserialize(bytes, Entry) as EntryV0<T>;
					entry.hash = preparedEntry.cid;
					entry.size = preparedEntry.byteLength;
					entry.createdLocally = true;
					entry._hashDigestBytes = preparedEntry.hashDigestBytes;
					Entry.prepareShallowEntry(entry, shallowEntry);
					entry.init({ encoding: properties.encoding });
					materialized = entry;
					return entry;
				}
				const signature = new SignatureWithKey({
					signature: preparedEntry.signature,
					publicKey: properties.identity.publicKey,
					prehash: 0,
				});
				const meta = new Meta({
					clock,
					gid: gid!,
					type: entryType,
					data: properties.meta?.data,
					next: preparedEntry.next,
				});
				const entry = new EntryV0<T>({
					meta: new DecryptedThing({
						data: preparedEntry.metaBytes,
						value: meta,
					}),
					payload: new DecryptedThing({
						data: preparedEntry.payloadBytes,
						value: payload,
					}),
					signatures: new Signatures({
						signatures: [
							new DecryptedThing({
								data: preparedEntry.signatureBytes,
								value: signature,
							}),
						],
					}),
					createdLocally: true,
				});
				entry.hash = preparedEntry.cid;
				entry.size = preparedEntry.byteLength;
				entry._hashDigestBytes = preparedEntry.hashDigestBytes;
				Entry.prepareShallowEntry(entry, shallowEntry);
				entry.init({ encoding: properties.encoding });
				materialized = entry;
				return entry;
			};
			const preparedBlock =
				preparedEntry.bytes && !nativeBlocksCommitted
					? Entry.preparedBlockFromBytes(preparedEntry.bytes, preparedEntry.cid)
					: undefined;

			return {
				materializeEntry,
				materializeEntries: () => [materializeEntry(0)],
				blocks: preparedBlock ? [preparedBlock] : undefined,
				shallowEntries: [shallowEntry],
				appendFacts: [appendFacts],
				trimmedNativeEntries: preparedEntry.trimmedEntries,
				trimmedNativeEntryHashes: preparedEntry.trimmedEntryHashes,
				trimmedNativeEntryGids: preparedEntry.trimmedEntryGids,
				trimmedNativeBlocksDeleted: nativeBlocksCommitted,
				nativeGraphUpdated,
				nativeBlocksCommitted,
			};
		};
		const prepareAndPutFallback = ():
			| PreparedAppendCommitOnlyChain<T>
			| undefined
			| Promise<PreparedAppendCommitOnlyChain<T> | undefined> => {
			const nativePrepareAndPut = nativeGraph.prepareEntryV0PlainEntryAndPut;
			const preparedEntryValue = nativePrepareAndPut
				? nativePrepareAndPut.call(nativeGraph, {
						...singleInput,
					})
				: undefined;
			if (isPromiseLike(preparedEntryValue)) {
				return preparedEntryValue.then((preparedEntry) => {
					nativeGraphUpdated = !!preparedEntry && !!nativePrepareAndPut;
					return finishWithPreparedEntry(preparedEntry);
				});
			}
			nativeGraphUpdated = !!preparedEntryValue && !!nativePrepareAndPut;
			return finishWithPreparedEntry(preparedEntryValue);
		};
		const nativeCommit = nativeGraph.prepareEntryV0PlainEntryCommit;
		if (nativeCommit) {
			const preparedEntryValue = nativeCommit.call(
				nativeGraph,
				singleInput,
				properties.nativeBlockStore,
			);
			if (isPromiseLike(preparedEntryValue)) {
				return preparedEntryValue.then((preparedEntry) => {
					if (preparedEntry) {
						nativeBlocksCommitted = true;
						nativeGraphUpdated = true;
						return finishWithPreparedEntry(preparedEntry);
					}
					return prepareAndPutFallback();
				});
			}
			if (preparedEntryValue) {
				nativeBlocksCommitted = true;
				nativeGraphUpdated = true;
				return finishWithPreparedEntry(preparedEntryValue);
			}
		}
		return prepareAndPutFallback();
	}

	static async createPlainAppendChainBatch<T>(properties: {
		data: T[];
		payloadDatas?: Uint8Array[];
		meta?: {
			clocks: () => Clock[];
			gid?: string;
			type?: EntryType;
			gidSeed?: Uint8Array;
			data?: Uint8Array;
			next?: SortableEntry[];
		};
		encoding: Encoding<T>;
		identity: Identity;
		deferStore: boolean;
		cachePreparedEntries?: boolean;
		nativeGraph?: NativeEntryV0Graph;
		nativeBlockStore?: unknown;
	}): Promise<PreparedAppendChain<T> | undefined> {
		if (!properties.deferStore) {
			return undefined;
		}
		if (!(properties.identity instanceof Ed25519Keypair)) {
			return undefined;
		}
		const nativeEncoderValue = loadNativeEntryV0Encoder();
		const nativeEncoder = isPromiseLike(nativeEncoderValue)
			? await nativeEncoderValue
			: nativeEncoderValue;
		if (!nativeEncoder?.prepareEntryV0PlainChain) {
			return undefined;
		}

		const nexts = properties.meta?.next ?? [];
		const nextHashes: string[] = [];
		let gid: string | null = null;
		if (nexts.length > 0) {
			if (properties.meta?.gid) {
				throw new Error(
					"Expecting '.meta.gid' property to be undefined if '.meta.next' is provided",
				);
			}
			for (const next of nexts) {
				if (!next.hash) {
					throw new Error("Expecting hash to be defined to next entries");
				}
				nextHashes.push(next.hash);
				gid =
					gid == null
						? next.meta.gid
						: next.meta.gid < (gid as string)
							? next.meta.gid
							: gid;
			}
		} else {
			if (properties.meta?.gid) {
				gid = properties.meta.gid;
			} else {
				const createdGid = EntryV0.createGid(properties.meta?.gidSeed);
				gid = isPromiseLike(createdGid) ? await createdGid : createdGid;
			}
		}

		const clocks = properties.meta?.clocks();
		if (!clocks || clocks.length !== properties.data.length) {
			throw new Error("Expected one clock per entry");
		}
		for (const next of nexts) {
			if (
				Timestamp.compare(next.meta.clock.timestamp, clocks[0]!.timestamp) >= 0
			) {
				throw new Error(
					"Expecting next(s) to happen before entry, got: " +
						next.meta.clock.timestamp +
						" > " +
						clocks[0]!.timestamp,
				);
			}
		}
		for (let i = 1; i < clocks.length; i++) {
			if (
				Timestamp.compare(clocks[i - 1]!.timestamp, clocks[i]!.timestamp) >= 0
			) {
				throw new Error(
					"Expecting generated clocks to increase across appendMany",
				);
			}
		}

		const entryType = properties.meta?.type ?? EntryType.APPEND;
		const clockId = properties.identity.publicKey.bytes;
		const privateKey = properties.identity.privateKey.privateKey;
		const publicKey = properties.identity.publicKey.publicKey;
		let nativeBlocksCommitted = false;
		let nativeGraphUpdated = false;
		let prepared: NativePreparedPlainEntry[] | undefined;
		let payloadDatas: Uint8Array[] | undefined;
		if (properties.data.length === 1) {
			const clock = clocks[0]!;
			const payloadData =
				properties.payloadDatas?.[0] ??
				properties.encoding.encoder(properties.data[0]!);
			const singleInput: NativePlainEntryInput = {
				clockId,
				privateKey,
				publicKey,
				wallTime: clock.timestamp.wallTime,
				logical: clock.timestamp.logical,
				gid: gid!,
				next: nextHashes,
				type: entryType,
				metaData: properties.meta?.data,
				payloadData,
			};
			const nativeCommit =
				properties.nativeGraph?.prepareEntryV0PlainEntryCommit;
			const preparedEntryValue = nativeCommit
				? nativeCommit.call(
						properties.nativeGraph,
						singleInput,
						properties.nativeBlockStore,
					)
				: undefined;
			const preparedEntry = isPromiseLike(preparedEntryValue)
				? await preparedEntryValue
				: preparedEntryValue;
			if (preparedEntry) {
				nativeBlocksCommitted = true;
				nativeGraphUpdated = true;
				prepared = [preparedEntry];
				payloadDatas = [payloadData];
			} else {
				const nativePrepareAndPut =
					properties.nativeGraph?.prepareEntryV0PlainEntryAndPut;
				const scalarPreparedEntryValue = nativePrepareAndPut
					? nativePrepareAndPut.call(properties.nativeGraph, singleInput)
					: nativeEncoder.prepareEntryV0PlainEntry?.(singleInput);
				const scalarPreparedEntry = isPromiseLike(scalarPreparedEntryValue)
					? await scalarPreparedEntryValue
					: scalarPreparedEntryValue;
				if (scalarPreparedEntry) {
					nativeGraphUpdated = !!nativePrepareAndPut;
					prepared = [scalarPreparedEntry];
					payloadDatas = [payloadData];
				}
			}
		}

		if (!prepared) {
			const wallTimes = new Array<bigint | number | string>(
				properties.data.length,
			);
			const logicals = new Array<number>(properties.data.length);
			const metaDatas = new Array<Uint8Array | undefined>(
				properties.data.length,
			);
			if (
				properties.payloadDatas &&
				properties.payloadDatas.length !== properties.data.length
			) {
				throw new Error("Expected one payload data value per entry");
			}
			payloadDatas = properties.payloadDatas
				? [...properties.payloadDatas]
				: new Array<Uint8Array>(properties.data.length);
			for (let i = 0; i < properties.data.length; i++) {
				const clock = clocks[i]!;
				wallTimes[i] = clock.timestamp.wallTime;
				logicals[i] = clock.timestamp.logical;
				metaDatas[i] = properties.meta?.data;
				payloadDatas[i] ??= properties.encoding.encoder(properties.data[i]!);
			}
			const nativePlainChainInput: NativePlainChainInput = {
				clockId,
				privateKey,
				publicKey,
				wallTimes,
				logicals,
				gid: gid!,
				initialNext: nextHashes,
				type: entryType,
				metaDatas,
				payloadDatas,
			};
			const nativeCommit =
				properties.nativeGraph?.prepareEntryV0PlainChainCommit;
			const preparedValue = nativeCommit
				? nativeCommit.call(
						properties.nativeGraph,
						nativePlainChainInput,
						properties.nativeBlockStore,
					)
				: undefined;
			prepared = isPromiseLike(preparedValue)
				? await preparedValue
				: preparedValue;
			if (prepared) {
				nativeBlocksCommitted = true;
				nativeGraphUpdated = true;
			} else {
				const nativePrepareAndPut =
					properties.nativeGraph?.prepareEntryV0PlainChainAndPut;
				const preparedFallbackValue = nativePrepareAndPut
					? nativePrepareAndPut.call(
							properties.nativeGraph,
							nativePlainChainInput,
						)
					: nativeEncoder.prepareEntryV0PlainChain(nativePlainChainInput);
				prepared = isPromiseLike(preparedFallbackValue)
					? await preparedFallbackValue
					: preparedFallbackValue;
				nativeGraphUpdated = !!nativePrepareAndPut;
			}
		}

		const entries: PreparedAppendChain<T>["entries"] = [];
		const blocks: NonNullable<PreparedAppendChain<T>["blocks"]> = [];
		const shallowEntries: PreparedAppendChain<T>["shallowEntries"] = [];
		const appendFacts: NonNullable<PreparedAppendChain<T>["appendFacts"]> = [];
		const nativeEntries: NonNullable<PreparedAppendChain<T>["nativeEntries"]> =
			[];
		if (!payloadDatas) {
			throw new Error("Expected payload data for prepared append chain");
		}

		for (let index = 0; index < prepared.length; index++) {
			const preparedEntry = prepared[index]!;
			const clock = clocks[index]!;
			const meta = new Meta({
				clock,
				gid: gid!,
				type: entryType,
				data: properties.meta?.data,
				next: preparedEntry.next,
			});
			const payloadSize = payloadDatas[index]!.byteLength;
			const payload =
				properties.cachePreparedEntries === false
					? undefined
					: new Payload<T>({
							data: payloadDatas[index]!,
							value: properties.data[index],
							encoding: properties.encoding,
						});
			const signature =
				properties.cachePreparedEntries === false
					? undefined
					: new SignatureWithKey({
							signature: preparedEntry.signature!,
							publicKey: properties.identity.publicKey,
							prehash: 0,
						});
			const entry = new EntryV0<T>({
				meta: new DecryptedThing({
					data: preparedEntry.metaBytes,
					value: meta,
				}),
				payload: new DecryptedThing({
					data: preparedEntry.payloadBytes,
					value: payload,
				}),
				signatures: new Signatures({
					signatures: [
						new DecryptedThing({
							data: preparedEntry.signatureBytes,
							value: signature,
						}),
					],
				}),
				createdLocally: true,
			});
			const preparedBlock =
				preparedEntry.bytes && !nativeBlocksCommitted
					? Entry.preparedBlockFromBytes(preparedEntry.bytes, preparedEntry.cid)
					: undefined;
			if (properties.cachePreparedEntries === false) {
				entry.hash = preparedEntry.cid;
				entry.size = preparedEntry.byteLength;
			} else {
				if (!preparedEntry.bytes) {
					throw new Error("Missing prepared entry bytes");
				}
				entry.hash = Entry.prepareMultihashBytes(
					entry,
					preparedEntry.bytes,
					preparedEntry.cid,
				);
			}
			entry._hashDigestBytes = preparedEntry.hashDigestBytes;
			const shallowEntry = new ShallowEntry({
				hash: entry.hash,
				payloadSize,
				head: index === prepared.length - 1,
				meta: new ShallowMeta({
					gid: gid!,
					data: properties.meta?.data,
					clock,
					next: preparedEntry.next,
					type: entryType,
				}),
			});
			const nativeEntry =
				nativeGraphUpdated && properties.cachePreparedEntries === false
					? undefined
					: {
							hash: entry.hash,
							gid: gid!,
							next: preparedEntry.next,
							type: entryType,
							head: index === prepared.length - 1,
							payloadSize,
							data: properties.meta?.data,
							clock: {
								timestamp: {
									wallTime: clock.timestamp.wallTime,
									logical: clock.timestamp.logical,
								},
							},
						};
			if (properties.cachePreparedEntries !== false) {
				Entry.prepareShallowEntry(entry, shallowEntry);
				Entry.prepareNativeLogEntry(entry, nativeEntry!);
			}
			entry.initPreparedEntry(preparedEntry, properties.encoding);
			entries.push(entry);
			if (preparedBlock) {
				blocks.push(preparedBlock);
			}
			shallowEntries.push(shallowEntry);
			appendFacts.push({
				hash: entry.hash,
				gid: gid!,
				next: preparedEntry.next,
				wallTime: clock.timestamp.wallTime,
				logical: clock.timestamp.logical,
				clockId: clock.id,
				type: entryType,
				metaData: properties.meta?.data,
				payloadSize,
				metaBytes: preparedEntry.metaBytes,
				hashDigestBytes: preparedEntry.hashDigestBytes,
			});
			if (nativeEntry) {
				nativeEntries.push(nativeEntry);
			}
		}
		return {
			entries,
			blocks: blocks.length > 0 ? blocks : undefined,
			shallowEntries,
			appendFacts,
			nativeEntries,
			nativeGraphUpdated,
			nativeBlocksCommitted,
		};
	}

	static async create<T>(properties: {
		store: Blocks;
		data: T;
		meta?: {
			clock?: Clock;
			gid?: string;
			type?: EntryType;
			gidSeed?: Uint8Array;
			data?: Uint8Array;
			next?: SortableEntry[];
		};
		encoding?: Encoding<T>;
		canAppend?: CanAppend<T>;
		encryption?: EntryEncryption;
		deferStore?: boolean;
		identity: Identity;
		signers?: ((
			data: Uint8Array,
		) => Promise<SignatureWithKey> | SignatureWithKey)[];
	}): Promise<Entry<T>> {
		const profile = getInternalProfile(properties);
		if (!properties.encoding || !properties?.meta?.next) {
			properties = {
				...properties,
				meta: {
					...properties?.meta,
					next: properties.meta?.next ? properties.meta?.next : [],
				},
				encoding: properties.encoding ? properties.encoding : NO_ENCODING,
			};
		}

		if (!properties.encoding) {
			throw new Error("Missing encoding options");
		}

		if (properties.data == null) throw new Error("Entry requires data");
		if (properties.meta?.next == null || !Array.isArray(properties.meta.next))
			throw new Error("'next' argument is not an array");

		// Clean the next objects and convert to hashes
		const nexts = properties.meta?.next;

		let phaseStartedAt = internalProfileStart(profile);
		let phaseOutcome = "error";
		let payloadToSave: Payload<T>;
		try {
			payloadToSave = new Payload<T>({
				data: properties.encoding.encoder(properties.data),
				value: properties.data,
				encoding: properties.encoding,
			});
			phaseOutcome = "success";
		} finally {
			if (profile) {
				emitInternalProfileDuration(profile, phaseStartedAt, {
					name: "entry.create.payload",
					component: "log",
					details: { outcome: phaseOutcome },
				});
			}
		}

		let clock: Clock | undefined = properties.meta?.clock;
		if (!clock) {
			const hlc = new HLC();
			for (const next of nexts) {
				hlc.update(next.meta.clock.timestamp);
			}

			if (
				properties.encryption?.receiver.signatures &&
				properties.encryption?.receiver.meta
			) {
				throw new Error(
					"Signature is to be encrypted yet the clock is not, which contains the publicKey as id. Either provide a custom Clock value that is not sensitive or set the receiver (encryption target) for the clock",
				);
			}
			clock = new Clock({
				id: properties.identity.publicKey.bytes,
				timestamp: hlc.now(),
			});
		} else {
			const cv = clock;
			// check if nexts, that all nexts are happening BEFORE this clock value (else clock make no sense)
			for (const n of nexts) {
				if (Timestamp.compare(n.meta.clock.timestamp, cv.timestamp) >= 0) {
					throw new Error(
						"Expecting next(s) to happen before entry, got: " +
							n.meta.clock.timestamp +
							" > " +
							cv.timestamp,
					);
				}
			}
		}

		const nextHashes: string[] = [];
		let gid: string | null = null;
		if (nexts?.length > 0) {
			// take min gid as our gid
			if (properties.meta?.gid) {
				throw new Error(
					"Expecting '.meta.gid' property to be undefined if '.meta.next' is provided",
				);
			}
			for (const n of nexts) {
				if (!n.hash) {
					throw new Error("Expecting hash to be defined to next entries");
				}
				nextHashes.push(n.hash);
				gid =
					gid == null
						? n.meta.gid
						: n.meta.gid < (gid as string)
							? n.meta.gid
							: gid;
			}
		} else {
			gid =
				properties.meta?.gid ||
				(await EntryV0.createGid(properties.meta?.gidSeed));
		}
		const entryType = properties.meta?.type ?? EntryType.APPEND;

		const metadataEncrypted = await maybeEncrypt(
			new Meta({
				clock,
				gid: gid!,
				type: entryType,
				data: properties.meta?.data,
				next: nextHashes,
			}),
			properties.encryption?.keypair,
			properties.encryption?.receiver.meta,
		);

		const payload = await maybeEncrypt(
			payloadToSave,
			properties.encryption?.keypair,
			properties.encryption?.receiver.payload,
		);
		const nativeEncoder = properties.encryption
			? undefined
			: await loadNativeEntryV0Encoder();
		const nativePlainInput = nativeEncoder
			? {
					clockId: clock.id,
					wallTime: clock.timestamp.wallTime,
					logical: clock.timestamp.logical,
					gid: gid!,
					next: nextHashes,
					type: entryType,
					metaData: properties.meta?.data,
					payloadData: payloadToSave.data,
				}
			: undefined;

		// Sign id, encrypted payload, clock, nexts, refs
		const entry: EntryV0<T> = new EntryV0<T>({
			meta: metadataEncrypted,
			payload,
			signatures: undefined,
			createdLocally: true,
		});

		phaseStartedAt = internalProfileStart(profile);
		phaseOutcome = "error";
		let signableBytes: Uint8Array;
		try {
			signableBytes =
				nativeEncoder && nativePlainInput
					? await nativeEncoder.encodeEntryV0Signable(nativePlainInput)
					: entry.getSignableBytes();
			phaseOutcome = "success";
		} finally {
			if (profile) {
				emitInternalProfileDuration(profile, phaseStartedAt, {
					name: "entry.create.signable",
					component: "log",
					details: { outcome: phaseOutcome },
				});
			}
		}
		phaseStartedAt = internalProfileStart(profile);
		phaseOutcome = "error";
		let signatures: SignatureWithKey[];
		try {
			signatures = properties.signers
				? properties.signers.length === 1
					? [await properties.signers[0]!(signableBytes)]
					: await Promise.all(
							properties.signers.map((signer) => signer(signableBytes)),
						)
				: [await properties.identity.sign(signableBytes)];
			signatures = signatures.sort((a, b) => compare(a.signature, b.signature));
			phaseOutcome = "success";
		} finally {
			if (profile) {
				emitInternalProfileDuration(profile, phaseStartedAt, {
					name: "entry.create.sign",
					component: "log",
					details: { outcome: phaseOutcome },
				});
			}
		}

		const encryptedSignatures: MaybeEncrypted<SignatureWithKey>[] = [];
		const encryptAllSignaturesWithSameKey = isMaybeEryptionPublicKey(
			properties.encryption?.receiver?.signatures,
		);

		for (const signature of signatures) {
			const encryptionRecievers = encryptAllSignaturesWithSameKey
				? properties.encryption?.receiver?.signatures
				: (properties.encryption?.receiver?.signatures as any)?.[
						signature.publicKey.hashcode()
					]; // TODO types
			const signatureEncrypted = await maybeEncrypt(
				signature,
				properties.encryption?.keypair,
				encryptionRecievers,
			);
			encryptedSignatures.push(signatureEncrypted);
		}

		entry._signatures = new Signatures({
			signatures: encryptedSignatures,
		});

		if (properties.canAppend) {
			phaseStartedAt = internalProfileStart(profile);
			phaseOutcome = "error";
			try {
				if (!(await properties.canAppend(entry))) {
					throw new AccessError("Not allowed to append");
				}
				phaseOutcome = "success";
			} finally {
				if (profile) {
					emitInternalProfileDuration(profile, phaseStartedAt, {
						name: "entry.create.authorize",
						component: "log",
						details: { outcome: phaseOutcome },
					});
				}
			}
		}

		phaseStartedAt = internalProfileStart(profile);
		phaseOutcome = "error";
		try {
			let nativeStorage:
				| {
						bytes: Uint8Array;
						cid: string;
				  }
				| undefined;
			if (
				nativeEncoder &&
				nativePlainInput &&
				!properties.canAppend &&
				signatures.length === 1 &&
				signatures[0]!.publicKey instanceof Ed25519PublicKey
			) {
				const storageInput = {
					...nativePlainInput,
					signature: signatures[0]!.signature,
					signaturePublicKey: signatures[0]!.publicKey.publicKey,
					prehash: signatures[0]!.prehash,
				};
				nativeStorage = nativeEncoder.encodeEntryV0StorageWithCid
					? await nativeEncoder.encodeEntryV0StorageWithCid(storageInput)
					: await (async () => {
							const storageBytes =
								await nativeEncoder.encodeEntryV0Storage(storageInput);
							return {
								bytes: storageBytes,
								cid: await nativeEncoder.calculateRawCidV1(storageBytes),
							};
						})();
			}

			// Append hash
			entry.hash = properties.deferStore
				? nativeStorage
					? Entry.prepareMultihashBytes(
							entry,
							nativeStorage.bytes,
							nativeStorage.cid,
						)
					: await Entry.prepareMultihash(entry)
				: nativeStorage
					? await Entry.toMultihashBytes(
							properties.store,
							entry,
							nativeStorage.bytes,
							nativeStorage.cid,
						)
					: await Entry.toMultihash(properties.store, entry);
			phaseOutcome = "success";
		} finally {
			if (profile) {
				// This existing boundary includes storage serialization, CID
				// calculation and block put; it is not a pure hash or fsync timer.
				emitInternalProfileDuration(profile, phaseStartedAt, {
					name: "entry.create.storage",
					component: "log",
					details: { outcome: phaseOutcome },
				});
			}
		}

		entry.init({ encoding: properties.encoding });

		return entry;
	}

	get payloadByteLength() {
		// Prepared entries count the encoded application bytes. Exclude only a
		// complete V0 Payload frame (variant + u32 length), without decoding it.
		const payload = this._payload;
		if (!(payload instanceof DecryptedThing)) return payload.byteLength;
		const data = payload._data!;
		if (data.byteLength < 5 || data[0] !== 0) return data.byteLength;
		const header = new DataView(data.buffer, data.byteOffset, 5);
		const size = header.getUint32(1, true);
		return size === data.byteLength - 5 ? size : data.byteLength;
	}

	toShallow(isHead: boolean): ShallowEntry {
		return new ShallowEntry({
			hash: this.hash,
			payloadSize: this.payloadByteLength,
			head: isHead,
			meta: new ShallowMeta({
				gid: this.meta.gid,
				data: this.meta.data,
				clock: this.meta.clock,
				next: this.meta.next,
				type: this.meta.type,
			}),
		});
	}
}
