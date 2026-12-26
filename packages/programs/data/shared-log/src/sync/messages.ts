import { field, variant, vec } from "@dao-xyz/borsh";
import { TransportMessage } from "../message.js";

@variant([0, 6])
export class ConfirmEntriesMessage extends TransportMessage {
	@field({ type: vec("string") })
	hashes: string[];

	constructor(props: { hashes: string[] }) {
		super();
		this.hashes = props.hashes;
	}
}

/**
 * Correlated request for a point-in-time persisted-entry receipt.
 *
 * `expectedReceiverSession` binds the request to the transport session that
 * advertised support. Unknown/legacy peers ignore this variant and therefore
 * can never be counted as persisted replicas.
 */
@variant([0, 13])
export class RequestPersistedEntriesV1 extends TransportMessage {
	@field({ type: "u64" })
	expectedReceiverSession: bigint;

	@field({ type: vec("string") })
	hashes: string[];

	constructor(props: { expectedReceiverSession: bigint; hashes: string[] }) {
		super();
		this.expectedReceiverSession = props.expectedReceiverSession;
		this.hashes = props.hashes;
	}
}
