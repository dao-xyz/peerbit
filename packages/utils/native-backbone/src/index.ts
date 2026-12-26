import { calculateRawCid, cidifyString } from "@peerbit/blocks-interface";

export * from "./durability/codec.js";
export * from "./durability/lease.js";
export * from "./durability/memory-storage.js";
export * from "./durability/node-lease.js";
export * from "./durability/node-storage.js";
export * from "./durability/storage.js";

export type RangeResolution = "u32" | "u64";

type NativePrepareNoNextDocumentIndexCompactTrimFacts = (
	wallTime: bigint,
	logical: number,
	gid: string,
	type: number,
	metaData: Uint8Array | undefined,
	payloadData: Uint8Array,
	trimLengthTo: number,
	documentKey: string,
	documentValuePrefixBytes: Uint8Array,
	documentExistingCreated: string,
	documentByteElementIndexLimit: number,
	documentDeleteTrimmedHeads: boolean,
	documentProjectionPlan:
		| NativeBackboneSimpleDocumentProjectionPlan
		| undefined,
	documentProjectionEncodedDocument: Uint8Array | undefined,
	documentProjectionSigner: Uint8Array | undefined,
) => unknown[];

type NativePrepareNoNextCachedDocumentIndexCompactTrimFacts = (
	wallTime: bigint,
	logical: number,
	gid: string,
	type: number,
	metaData: Uint8Array | undefined,
	payloadData: Uint8Array,
	trimLengthTo: number,
	documentKey: string,
	documentExistingCreated: string,
	documentByteElementIndexLimit: number,
	documentDeleteTrimmedHeads: boolean,
	documentProjectionPlanId: number,
	documentProjectionEncodedDocument: Uint8Array,
	documentProjectionSigner: Uint8Array | undefined,
) => unknown[];

type NativePrepareNoNextCachedPlainPutPayloadDocumentIndexCompactTrimFacts = (
	wallTime: bigint,
	logical: number,
	gid: string,
	type: number,
	metaData: Uint8Array | undefined,
	payloadData: Uint8Array,
	trimLengthTo: number,
	documentKey: string,
	documentExistingCreated: string,
	documentByteElementIndexLimit: number,
	documentDeleteTrimmedHeads: boolean,
	documentProjectionPlanId: number,
	documentProjectionSigner: Uint8Array | undefined,
) => unknown[];

type NativePrepareLatestDocumentIndexTrimFacts = (
	wallTime: bigint,
	logical: number,
	gid: string,
	type: number,
	metaData: Uint8Array | undefined,
	payloadData: Uint8Array,
	trimLengthTo: number | undefined,
	documentKey: string,
	documentValuePrefixBytes: Uint8Array,
	documentByteElementIndexLimit: number,
	documentDeleteTrimmedHeads: boolean,
	documentProjectionPlan:
		| NativeBackboneSimpleDocumentProjectionPlan
		| undefined,
	documentProjectionEncodedDocument: Uint8Array | undefined,
	documentProjectionSigner: Uint8Array | undefined,
) => unknown[];

type NativePrepareLatestCachedDocumentIndexTrimFacts = (
	wallTime: bigint,
	logical: number,
	gid: string,
	type: number,
	metaData: Uint8Array | undefined,
	payloadData: Uint8Array,
	trimLengthTo: number | undefined,
	documentKey: string,
	documentByteElementIndexLimit: number,
	documentDeleteTrimmedHeads: boolean,
	documentProjectionPlanId: number,
	documentProjectionEncodedDocument: Uint8Array,
	documentProjectionSigner: Uint8Array | undefined,
) => unknown[];

type NativePeerbitBackboneHandle = {
	log_len: () => number;
	block_len: () => number;
	has_log_entry: (hash: string) => boolean;
	has_block: (hash: string) => boolean;
	entry_coordinate_hashes: () => string[];
	get_entry_coordinates: (hash: string) => unknown[] | undefined;
	find_leaders: (
		cursors: string[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	find_leaders_batch: (
		cursorBatches: string[][],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[][];
	get_grid: (from: string, count: number) => unknown[];
	get_gid_coordinates: (gid: string, count: number) => unknown[];
	entry_hashes_for_hash_numbers: (hashNumbers: string[]) => unknown[];
	entry_hashes_for_hash_numbers_u64?: (
		hashNumbers: BigUint64Array,
	) => unknown[];
	entry_hashes_for_hash_numbers_flat_u64?: (
		hashNumbers: BigUint64Array,
	) => string[];
	entry_hash_numbers_in_range: (
		start1: string,
		end1: string,
		start2: string,
		end2: string,
	) => unknown[];
	entry_hash_numbers_in_range_u64?: (
		start1: string,
		end1: string,
		start2: string,
		end2: string,
	) => BigUint64Array;
	entry_hash_numbers_in_range_limited?: (
		start1: string,
		end1: string,
		start2: string,
		end2: string,
		limit: number,
	) => unknown[];
	entry_hash_numbers_in_range_u64_limited?: (
		start1: string,
		end1: string,
		start2: string,
		end2: string,
		limit: number,
	) => BigUint64Array;
	count_entry_coordinates_in_ranges: (
		start1: string[],
		end1: string[],
		start2: string[],
		end2: string[],
		includeAssignedToRangeBoundary: boolean,
	) => number;
	entry_coordinate_fields: () => unknown[];
	coordinate_index_len: () => number;
	coordinate_value_len: () => number;
	coordinate_index_has_hash: (hash: string) => boolean;
	configure_document_schema_ir: (
		schemaIr: Uint8Array,
	) => [number, number, number];
	set_document_byte_element_index_limit?: (limit: number) => void;
	set_document_context_head_field: (field: number) => void;
	set_document_context_fields: (
		created: number,
		modified: number,
		head: number,
		gid: number,
		size: number,
	) => void;
	register_document_projection_plan: (
		plan: NativeBackboneSimpleDocumentProjectionPlan,
	) => number;
	project_document_index_simple: (
		encodedDocument: Uint8Array,
		plan: NativeBackboneSimpleDocumentProjectionPlan,
		created: string,
		modified: string,
		head: string,
		gid: string,
		size: number,
		signer?: Uint8Array,
	) => Uint8Array;
	set_append_profile_enabled: (enabled: boolean) => void;
	reset_append_profile: () => void;
	append_profile: () => number[];
	document_index_len: () => number;
	document_value_len: () => number;
	document_exact_string_first_key: (
		field: number,
		value: string,
	) => string | undefined;
	document_value_bytes: (key: string) => Uint8Array | undefined;
	document_entry: (key: string) => [string, Uint8Array] | undefined;
	document_keys_exist?: (keys: string[]) => Uint8Array;
	document_field_value: (
		key: string,
		field: number,
	) => NativeBackboneDocumentFieldValue | undefined;
	document_context: (
		key: string,
	) => [string, string, string, string, number] | undefined;
	document_context_batch?: (
		keys: string[],
	) => Array<[string, string, string, string, number] | undefined>;
	document_previous_signature_public_key?: (
		key: string,
	) => [boolean, Uint8Array | undefined];
	document_context_previous_signature_public_key_batch?: (
		keys: string[],
	) => Array<
		[
			[string, string, string, string, number] | undefined,
			Uint8Array | undefined,
		]
	>;
	document_query: (
		queryBytes: Uint8Array,
		sortBytes: Uint8Array,
	) => Array<[string, Uint8Array]>;
	document_query_page: (
		queryBytes: Uint8Array,
		sortBytes: Uint8Array,
		offset: number,
		limit: number,
	) => Array<[string, Uint8Array]>;
	document_count: (queryBytes: Uint8Array) => number;
	document_sum: (
		queryBytes: Uint8Array,
		field: number,
	) => ["none" | "i64" | "u64", string];
	put_document_encoded_parts_stored: (
		key: string,
		valuePrefixBytes: Uint8Array,
		valueSuffixBytes: Uint8Array,
		byteElementIndexLimit: number,
	) => void;
	put_document_encoded_parts_stored_batch: (
		keys: string[],
		valuePrefixBytes: Uint8Array[],
		valueSuffixBytes: Uint8Array[],
		byteElementIndexLimit: number,
	) => void;
	delete_document: (key: string) => boolean;
	delete_documents: (keys: string[]) => number;
	delete_documents_result: (keys: string[]) => Uint8Array;
	clear_document_index: () => void;
	document_journal_header: () => Uint8Array;
	document_pending_journal_len: () => number;
	document_pending_journal_byte_len: () => number;
	document_journal_enabled: () => boolean;
	set_document_journal_enabled: (enabled: boolean) => void;
	document_journal: () => Uint8Array;
	clear_document_journal: () => void;
	clear_document_journal_prefix: (
		byteLength: number,
		recordCount: number,
	) => void;
	document_snapshot: () => Uint8Array;
	load_document_snapshot_and_journal: (
		snapshot: Uint8Array,
		journal: Uint8Array,
	) => number;
	coordinate_journal_header: () => Uint8Array;
	coordinate_pending_journal_len: () => number;
	coordinate_pending_journal_byte_len: () => number;
	coordinate_journal_enabled: () => boolean;
	set_coordinate_journal_enabled: (enabled: boolean) => void;
	coordinate_journal: () => Uint8Array;
	clear_coordinate_journal: () => void;
	clear_coordinate_journal_prefix: (
		byteLength: number,
		recordCount: number,
	) => void;
	coordinate_snapshot: () => Uint8Array;
	load_coordinate_snapshot_and_journal: (
		snapshot: Uint8Array,
		journal: Uint8Array,
	) => number;
	document_signer_journal_header: () => Uint8Array;
	document_signer_pending_journal_len: () => number;
	document_signer_pending_journal_byte_len: () => number;
	document_signer_journal_enabled: () => boolean;
	set_document_signer_journal_enabled: (enabled: boolean) => void;
	document_signer_journal: () => Uint8Array;
	clear_document_signer_journal: () => void;
	clear_document_signer_journal_prefix: (
		byteLength: number,
		recordCount: number,
	) => void;
	document_signer_snapshot: () => Uint8Array;
	load_document_signer_snapshot_and_journal: (
		snapshot: Uint8Array,
		journal: Uint8Array,
	) => number;
	graph_has_many: (hashes: string[]) => string[];
	graph_put: (
		hash: string,
		gid: string,
		next: string[],
		type: number,
		wallTime: bigint,
		logical: number,
		payloadSize: number,
		head: boolean,
		data?: Uint8Array,
	) => void;
	graph_put_batch: (
		hashes: string[],
		gids: string[],
		nexts: string[][],
		entryTypes: Uint8Array,
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		payloadSizes: Uint32Array,
		heads: Uint8Array,
		datas: Array<Uint8Array | undefined>,
	) => void;
	graph_put_append_chain: (
		hashes: string[],
		gid: string,
		initialNext: string[],
		entryType: number,
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		payloadSizes: Uint32Array,
		datas: Array<Uint8Array | undefined>,
	) => void;
	graph_clear: () => void;
	commit_log_blocks_and_graph_batch: (
		hashes: string[],
		blockBytes: Uint8Array[],
		gids: string[],
		nexts: string[][],
		entryTypes: Uint8Array,
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		payloadSizes: Uint32Array,
		heads: Uint8Array,
		datas: Array<Uint8Array | undefined>,
	) => void;
	commit_log_blocks_graph_and_coordinates_batch: (
		hashes: string[],
		blockBytes: Uint8Array[],
		gids: string[],
		nexts: string[][],
		entryTypes: Uint8Array,
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		payloadSizes: Uint32Array,
		heads: Uint8Array,
		datas: Array<Uint8Array | undefined>,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: string[],
		coordinateBatches: string[][],
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: number[],
	) => void;
	prepare_raw_receive_batch: (
		blocks: Uint8Array[],
	) => NativeBackboneRawReceivePreparedFactsRow[];
	prepare_raw_receive_columns_batch?: (
		blocks: Uint8Array[],
	) => NativeBackboneRawReceivePreparedFactsColumns;
	prepare_raw_receive_unverified_columns_batch?: (
		blocks: Uint8Array[],
	) => NativeBackboneRawReceivePreparedFactsColumns;
	prepare_raw_receive_expected_columns_batch?: (
		blocks: Uint8Array[],
		hashes: string[],
	) => NativeBackboneRawReceivePreparedFactsColumns;
	prepare_raw_receive_expected_compact_columns_batch?: (
		blocks: Uint8Array[],
		hashes: string[],
	) => NativeBackboneRawReceivePreparedFactsColumns;
	prepare_raw_receive_unverified_expected_columns_batch?: (
		blocks: Uint8Array[],
		hashes: string[],
	) => NativeBackboneRawReceivePreparedFactsColumns;
	prepare_raw_receive_unverified_expected_compact_columns_batch?: (
		blocks: Uint8Array[],
		hashes: string[],
	) => NativeBackboneRawReceivePreparedFactsColumns;
	prepare_raw_receive_unverified_expected_compact_columns_and_selection_batch?: (
		blocks: Uint8Array[],
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
		fromHash: string,
	) => [
		NativeBackboneRawReceivePreparedFactsColumns,
		NativeBackboneRawReceiveSelectionRow | undefined,
	];
	prepare_stashed_raw_receive_expected_compact_columns_batch?: (
		session: NativeWireSyncSessionHandle,
		id: Uint8Array,
		indexes: Uint32Array,
		hashes: string[],
		verifySignatures: boolean,
	) => NativeBackboneRawReceivePreparedFactsColumns | undefined;
	prepare_stashed_raw_receive_expected_compact_columns_and_selection_batch?: (
		session: NativeWireSyncSessionHandle,
		id: Uint8Array,
		indexes: Uint32Array,
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
		fromHash: string,
	) =>
		| [
				NativeBackboneRawReceivePreparedFactsColumns,
				NativeBackboneRawReceiveSelectionRow | undefined,
		  ]
		| undefined;
	raw_receive_block_bytes?: (hash: string) => Uint8Array | undefined;
	plan_prepared_raw_receive_groups?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas?: number,
	) => NativeBackboneRawReceiveGroupPlanRow[] | undefined;
	plan_prepared_raw_receive_group_indexes?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas?: number,
	) => NativeBackboneRawReceiveGroupIndexPlanRow[] | undefined;
	plan_prepared_raw_receive_group_leaders?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => NativeBackboneRawReceiveGroupLeaderPlanRow[] | undefined;
	plan_prepared_raw_receive_group_assignments?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
		fromHash: string,
	) => NativeBackboneRawReceiveGroupAssignmentPlanRow[] | undefined;
	plan_prepared_raw_receive_fast_drop?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
		fromHash: string,
	) => [boolean, number, number] | undefined;
	plan_prepared_raw_receive_selection?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
		fromHash: string,
	) => NativeBackboneRawReceiveSelectionRow | undefined;
	select_prepared_raw_receive_hashes?: (
		hashes: string[],
		minReplicas: number,
		maxReplicas: number | undefined,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
		fromHash: string,
	) => NativeBackboneRawReceiveSelectionRow | undefined;
	verify_prepared_raw_receive_entries?: (
		hashes: string[],
	) => Uint8Array | undefined;
	commit_prepared_raw_receive_batch: (
		hashes: string[],
		heads: Uint8Array,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: string[],
		coordinateBatches: string[][],
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: number[],
	) => boolean;
	commit_prepared_raw_receive_batch_u64?: (
		hashes: string[],
		heads: Uint8Array,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: BigUint64Array,
		coordinateCounts: Uint32Array,
		coordinates: BigUint64Array,
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: Uint32Array,
	) => boolean;
	commit_prepared_raw_receive_join_batch?: (
		hashes: string[],
		heads: Uint8Array,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: string[],
		coordinateBatches: string[][],
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: number[],
	) => boolean;
	commit_prepared_raw_receive_join_batch_u64?: (
		hashes: string[],
		heads: Uint8Array,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: BigUint64Array,
		coordinateCounts: Uint32Array,
		coordinates: BigUint64Array,
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: Uint32Array,
	) => boolean;
	commit_verified_prepared_raw_receive_join_batch?: (
		hashes: string[],
		heads: Uint8Array,
		verifyHashes: string[],
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: string[],
		coordinateBatches: string[][],
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: number[],
	) => boolean;
	commit_verified_prepared_raw_receive_join_batch_u64?: (
		hashes: string[],
		heads: Uint8Array,
		verifyHashes: string[],
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: BigUint64Array,
		coordinateCounts: Uint32Array,
		coordinates: BigUint64Array,
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: Uint32Array,
	) => boolean;
	commit_verified_all_prepared_raw_receive_join_batch?: (
		hashes: string[],
		heads: Uint8Array,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: string[],
		coordinateBatches: string[][],
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: number[],
	) => boolean;
	commit_verified_all_prepared_raw_receive_join_batch_u64?: (
		hashes: string[],
		heads: Uint8Array,
		coordinateHashes: string[],
		coordinateGids: string[],
		coordinateHashNumbers: BigUint64Array,
		coordinateCounts: Uint32Array,
		coordinates: BigUint64Array,
		coordinateNextHashBatches: string[][],
		coordinateAssignedToRangeBoundaries: Uint8Array,
		coordinateRequestedReplicas: Uint32Array,
	) => boolean;
	clear_prepared_raw_receive_entries: (hashes: string[]) => number;
	graph_delete: (hash: string) => boolean;
	graph_delete_many: (hashes: string[]) => number;
	graph_oldest_entries: (limit: number) => unknown[];
	graph_heads: (gid?: string) => string[];
	graph_has_head: (gid?: string) => boolean;
	graph_has_any_head: (gids: string[]) => boolean;
	graph_has_any_head_batch: (gidSets: string[][]) => boolean[];
	graph_head_entries: (gid?: string) => unknown[];
	graph_head_data_entries: (gid?: string) => unknown[];
	graph_max_head_data_u32: (gid?: string) => number | undefined;
	graph_max_head_data_u32_batch: (gids: string[]) => Array<number | undefined>;
	graph_join_head_entries: (gid?: string) => unknown[];
	graph_child_join_entries: (hash: string) => unknown[];
	graph_entry_metadata_batch: (hashes: string[]) => unknown[];
	graph_entry_metadata_hints_batch?: (hashes: string[]) => unknown[];
	graph_entry_signature_public_key_batch?: (
		hashes: string[],
	) => Array<Uint8Array | undefined>;
	graph_unique_reference_gids: (hash: string) => string[] | undefined;
	graph_unique_reference_gid_rows_batch: (hashes: string[]) => unknown[];
	graph_unique_reference_gid_rows_flat_batch?: (
		hashes: string[],
	) => Array<[number, string, string]> | undefined;
	graph_plan_delete_recursively: (
		hashes: string[],
		skipFirst: boolean,
	) => string[];
	graph_payload_size_sum: () => number;
	graph_oldest_hash: () => string | undefined;
	graph_newest_hash: () => string | undefined;
	graph_count_has_next: (next: string, excludeHash?: string) => number;
	graph_shadowed_gids: (
		gid: string,
		next: string[],
		excludeHash?: string,
	) => string[];
	graph_plan_join: (
		hash: string,
		next: string[],
		type: number,
		reset: boolean,
		gid?: string,
		wallTime?: bigint,
		logical?: number,
	) => [boolean, string[], boolean, boolean];
	graph_plan_join_batch: (
		hashes: string[],
		nexts: string[][],
		types: Uint8Array,
		reset: boolean,
		gids: string[],
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		cutCheck: boolean,
	) => Array<[boolean, string[], boolean, boolean]>;
	block_get: (key: string) => Uint8Array | undefined;
	block_get_many: (keys: string[]) => Array<Uint8Array | undefined>;
	block_has_many: (keys: string[]) => boolean[];
	block_put: (key: string, value: Uint8Array) => void;
	block_put_many: (keys: string[], values: Uint8Array[]) => void;
	block_delete: (key: string) => boolean;
	block_delete_many: (keys: string[]) => number;
	block_entries: () => Array<[string, Uint8Array]>;
	block_size: () => number;
	sync_send_block_byte_lengths?: (hashes: string[]) => Uint32Array;
	encode_raw_exchange_sync_payload?: (
		topic: string,
		strict: boolean,
		hashes: string[],
		gidRefrences: string[][],
		reserved: Uint8Array,
	) => Uint8Array | undefined;
	clear: () => void;
	clear_shared_log: () => void;
	clear_entry_coordinates: () => void;
	/** @internal */
	full_replica_candidates_for: (
		minReplicas: number,
		selfHash: string,
		includeStrict: boolean,
	) => string[];
	get_routing_full_replica_leaders?: (
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[] | undefined;
	put_range: (
		id: string,
		hash: string,
		timestamp: string,
		start1: string,
		end1: string,
		start2: string,
		end2: string,
		width: string,
		mode: number,
	) => void;
	delete_range: (id: string) => boolean;
	put_entry_coordinates: (
		hash: string,
		gid: string,
		hashNumber: string,
		coordinates: string[],
		assignedToRangeBoundary: boolean,
		requestedReplicas: number,
	) => void;
	delete_entry_coordinates: (hash: string) => boolean;
	delete_entry_coordinates_batch: (hashes: string[]) => void;
	commit_entry_coordinates: (
		hash: string,
		gid: string,
		hashNumber: string,
		coordinates: string[],
		nextHashes: string[],
		assignedToRangeBoundary: boolean,
		requestedReplicas: number,
	) => void;
	commit_entry_coordinates_batch?: (
		hashes: string[],
		gids: string[],
		hashNumbers: string[],
		coordinateBatches: string[][],
		nextHashBatches: string[][],
		assignedToRangeBoundaries: Uint8Array,
		requestedReplicas: number[],
	) => void;
	commit_entry_coordinates_batch_u64?: (
		hashes: string[],
		gids: string[],
		hashNumbers: BigUint64Array,
		coordinateCounts: Uint32Array,
		coordinates: BigUint64Array,
		nextHashBatches: string[][],
		assignedToRangeBoundaries: Uint8Array,
		requestedReplicas: Uint32Array,
	) => void;
	add_gid_peers: (gid: string, peers: string[], reset: boolean) => number;
	remove_gid_peer: (peer: string, gid?: string) => void;
	remove_gid_peers?: (peer: string, gids: string[]) => void;
	delete_gid_peers: (gid: string) => boolean;
	clear_gid_peers: () => void;
	mark_entries_known_by_peer: (hashes: string[], peer: string) => void;
	remove_entries_known_by_peer: (hashes: string[], peer: string) => void;
	remove_peer_from_entry_known_peers: (peer: string) => void;
	clear_entry_known_peers: () => void;
	plan_entry_leaders_for_gid: (
		gid: string,
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => [unknown[], unknown[]];
	plan_leaders_for_gids_batch: (
		gids: string[],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => Array<[unknown[], unknown[]]>;
	plan_leader_samples_for_gids_batch?: (
		gids: string[],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_request_prune_leader_hints?: (
		hashes: string[],
		skipHashes: string[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_request_prune_leader_hint_columns?: (
		hashes: string[],
		skipHashes: string[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_request_prune_all_confirmed?: (
		hashes: string[],
		prunePeer: string,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_request_prune_all_confirmed_no_gid_return?: (
		hashes: string[],
		prunePeer: string,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => boolean;
	plan_entry_assignment_for_gid: (
		gid: string,
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => [unknown[], unknown[], boolean];
	plan_repair_dispatch_for_entries: (
		entryHashes: string[],
		entryGids: string[],
		entryRequestedReplicas: number[],
		entryCoordinateBatches: string[][],
		pendingModes: string[],
		pendingPeersByMode: string[][],
		optimisticPeersByMode: string[][][],
		fullReplicaRepairCandidates: string[],
		fullReplicaRepairCandidateCount: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_repair_dispatch_for_resident_entries: (
		pendingModes: string[],
		pendingPeersByMode: string[][],
		optimisticGidsByMode: string[][],
		optimisticPeersByGidByMode: string[][][],
		fullReplicaRepairCandidates: string[],
		fullReplicaRepairCandidateCount: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => unknown[];
	plan_local_append_for_gid_compact: (
		entryHash: string,
		gid: string,
		hashNumber: string,
		nextHashes: string[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => [unknown[] | undefined, boolean, boolean, unknown[]];
	commit_local_append_for_gid_compact: (
		entryHash: string,
		gid: string,
		hashNumber: string,
		nextHashes: string[],
		deleteHashes: string[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => [unknown[] | undefined, boolean, boolean, unknown[]];
	plan_append_for_gid: (
		entryHash: string,
		gid: string,
		hashNumber: string,
		nextHashes: string[],
		replicas: number,
		fullReplicaCandidates: string[],
		fallbackRecipients: string[],
		deliverySelfHash: string,
		deliveryEnabled: boolean,
		reliabilityAck: boolean,
		minAcks: number | undefined,
		requireRecipients: boolean,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => [
		unknown[],
		unknown[],
		boolean,
		boolean,
		[
			boolean,
			boolean,
			boolean,
			string[],
			string[],
			string[],
			string[],
			string[],
		],
		unknown[],
	];
	plan_append_for_gids_batch: (
		entryHashes: string[],
		gids: string[],
		hashNumbers: string[],
		nextHashBatches: string[][],
		replicaCounts: number[],
		fullReplicaCandidates: string[],
		fallbackRecipients: string[],
		deliverySelfHash: string,
		deliveryEnabled: boolean,
		reliabilityAck: boolean,
		minAcks: number | undefined,
		requireRecipients: boolean,
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => Array<
		[
			unknown[],
			unknown[],
			boolean,
			boolean,
			[
				boolean,
				boolean,
				boolean,
				string[],
				string[],
				string[],
				string[],
				string[],
			],
			unknown[],
		]
	>;
	plan_receive_coordinates_for_gids_batch: (
		entryHashes: string[],
		gids: string[],
		hashNumbers: string[],
		nextHashBatches: string[][],
		replicaCounts: number[],
		roleAgeMs: number,
		now: string,
		peerFilter: string[] | undefined,
		expandPeerFilter: boolean,
		selfHash: string,
		includeSelf: boolean,
		fullReplicaFallback: boolean,
		includeStrictFullReplica: boolean,
	) => Array<[unknown[], unknown[], boolean, boolean, unknown[]]>;
	prepare_plain_entry_commit_facts: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_entry_commit_facts_trim_refs?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_entry_commit_facts_document_index: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number | undefined,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_facts_document_index_cached_plan: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number | undefined,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_no_next_facts_document_index_compact: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_plain_put_payload?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_no_next_facts_document_index_trim_hashes: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_no_next_facts_document_index_compact_trim_hashes: NativePrepareNoNextDocumentIndexCompactTrimFacts;
	prepare_plain_entry_commit_no_next_facts_document_index_compact_trim_refs?: NativePrepareNoNextDocumentIndexCompactTrimFacts;
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_trim_hashes: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_hashes: NativePrepareNoNextCachedDocumentIndexCompactTrimFacts;
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_refs?: NativePrepareNoNextCachedDocumentIndexCompactTrimFacts;
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_hashes_plain_put_payload?: NativePrepareNoNextCachedPlainPutPayloadDocumentIndexCompactTrimFacts;
	prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_refs_plain_put_payload?: NativePrepareNoNextCachedPlainPutPayloadDocumentIndexCompactTrimFacts;
	prepare_plain_entry_commit_latest_facts_document_index_trim_hashes: NativePrepareLatestDocumentIndexTrimFacts;
	prepare_plain_entry_commit_latest_facts_document_index_trim_refs?: NativePrepareLatestDocumentIndexTrimFacts;
	prepare_plain_entry_commit_latest_facts_document_index_cached_plan_trim_hashes: NativePrepareLatestCachedDocumentIndexTrimFacts;
	prepare_plain_entry_commit_latest_facts_document_index_cached_plan_trim_refs?: NativePrepareLatestCachedDocumentIndexTrimFacts;
	prepare_plain_entry_storage_facts_and_put: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
	) => unknown[];
	prepare_plain_entry_storage_facts_trim_and_put: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_no_next_storage_append_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
	) => unknown[];
	prepare_plain_no_next_storage_append_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_no_next_storage_append_document_index_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_no_next_storage_append_document_index_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_cached_plan_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_compact_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_compact_plain_put_payload_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_compact_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentValuePrefixBytes: Uint8Array[],
		documentExistingCreated: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_no_next_storage_append_document_index_compact_plain_put_payload_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentExistingCreated: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentExistingCreated: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionEncodedDocuments: Uint8Array[],
		documentProjectionSigners: Array<Uint8Array | undefined>,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_plain_put_payload_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentExistingCreated: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionSigners: Array<Uint8Array | undefined>,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_plain_put_payload_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		trimLengthTo: number,
	) => unknown[];
	benchmark_plain_committed_no_next_storage_append_transaction_loop: (
		iterations: number,
		wallTimeStart: bigint,
		payloadData: Uint8Array,
		replicas: number,
		selfHash: string,
		useDocumentIndex: boolean,
		documentByteElementIndexLimit: number,
		trimLengthTo: number | undefined,
	) => number[];
	prepare_plain_committed_no_next_storage_append_document_index_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_committed_no_next_storage_append_document_index_cached_plan_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_storage_append_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
	) => unknown[];
	prepare_plain_storage_append_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_storage_append_document_index_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_storage_append_document_index_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_committed_storage_append_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
	) => unknown[];
	prepare_plain_committed_storage_append_document_delete_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		requiredPreviousSignerPublicKey: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_compact_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_compact_plain_put_payload_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		requiredPreviousSignerPublicKey: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_plain_put_payload_transaction?: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKey: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_cached_plan_transaction: (
		wallTime: bigint,
		logical: number,
		gid: string,
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanId: number,
		documentProjectionEncodedDocument: Uint8Array,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number | undefined,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_latest_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKeys: string[],
		documentValuePrefixBytes: Uint8Array[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKeys: string[],
		documentValuePrefixBytes: Uint8Array[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		requiredPreviousSignerPublicKey: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_compact_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentValuePrefixBytes: Uint8Array[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_compact_plain_put_payload_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentValuePrefixBytes: Uint8Array[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		requiredPreviousSignerPublicKey: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_cached_plan_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKeys: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionEncodedDocuments: Uint8Array[],
		documentProjectionSigners: Array<Uint8Array | undefined>,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_cached_plan_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKeys: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionEncodedDocuments: Uint8Array[],
		documentProjectionSigners: Array<Uint8Array | undefined>,
		requiredPreviousSignerPublicKey: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionEncodedDocuments: Uint8Array[],
		documentProjectionSigners: Array<Uint8Array | undefined>,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_cached_plan_compact_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionEncodedDocuments: Uint8Array[],
		documentProjectionSigners: Array<Uint8Array | undefined>,
		requiredPreviousSignerPublicKey: Uint8Array,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_plain_put_payload_batch_transaction?: (
		wallTimes: BigUint64Array,
		logicals: Uint32Array,
		gids: string[],
		type: number,
		metaDatas: Array<Uint8Array | undefined>,
		payloadDatas: Uint8Array[],
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		documentKeys: string[],
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlanIds: Uint32Array,
		documentProjectionSigners: Array<Uint8Array | undefined>,
		trimLengthTo: number | undefined,
	) => unknown[][];
	prepare_plain_committed_storage_append_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_committed_storage_append_document_delete_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		trimLengthTo: number,
	) => unknown[];
	prepare_plain_committed_storage_append_document_index_transaction_trim: (
		wallTime: bigint,
		logical: number,
		gid: string,
		next: string[],
		type: number,
		metaData: Uint8Array | undefined,
		payloadData: Uint8Array,
		replicas: number,
		roleAgeMs: number,
		now: string,
		selfHash: string,
		selfReplicating: boolean,
		resolveTrimmedEntries: boolean,
		documentKey: string,
		documentValuePrefixBytes: Uint8Array,
		documentExistingCreated: string,
		documentByteElementIndexLimit: number,
		documentDeleteTrimmedHeads: boolean,
		documentProjectionPlan:
			| NativeBackboneSimpleDocumentProjectionPlan
			| undefined,
		documentProjectionEncodedDocument: Uint8Array | undefined,
		documentProjectionSigner: Uint8Array | undefined,
		trimLengthTo: number,
	) => unknown[];
};

type NativeBackboneHeadFlags = boolean[] | Uint8Array;

const nativeBackboneHeadFlagsToBytes = (
	headFlags: NativeBackboneHeadFlags,
): Uint8Array =>
	headFlags instanceof Uint8Array
		? headFlags
		: new Uint8Array(headFlags.map((head) => (head ? 1 : 0)));

type NativeWireSyncSessionHandle = {
	free: () => void;
	register_topic: (topic: string) => void;
	unregister_topic: (topic: string) => boolean;
	topic_count: () => number;
	decode_and_verify_batch: (frames: Uint8Array[], nowMs: number) => Uint32Array;
	stashed_meta: (
		id: Uint8Array,
	) => [string[], string[][], Uint32Array, Uint8Array, number] | undefined;
	stashed_blocks: (
		id: Uint8Array,
		indexes?: Uint32Array,
	) => Uint8Array[] | undefined;
	release: (id: Uint8Array) => boolean;
	stash_len: () => number;
	counters: () => Uint32Array;
};

type WasmModule = {
	default: (input?: unknown) => Promise<unknown>;
	initSync: (input?: unknown) => unknown;
	NativePeerbitBackbone: new (
		resolution: string,
		clockId: Uint8Array,
		privateKey: Uint8Array,
		publicKey: Uint8Array,
	) => NativePeerbitBackboneHandle;
	NativeWireSyncSession: new (selfHash: string) => NativeWireSyncSessionHandle;
};

let wasmModulePromise: Promise<WasmModule> | undefined;
let wasmInitialized = false;
let wasmInitPromise: Promise<void> | undefined;

const loadWasm = async (): Promise<WasmModule> => {
	if (!wasmModulePromise) {
		const wasmModulePath = "../wasm/native_backbone.js";
		wasmModulePromise = import(
			/* @vite-ignore */ wasmModulePath
		) as Promise<WasmModule>;
	}

	const wasm = await wasmModulePromise;
	if (!wasmInitialized) {
		wasmInitPromise ??= (async () => {
			const processLike = (
				globalThis as { process?: { versions?: { node?: string } } }
			).process;
			if (processLike?.versions?.node) {
				const fsPromises = "fs/promises";
				const { readFile } = (await import(
					/* @vite-ignore */ fsPromises
				)) as typeof import("fs/promises");
				const bytes = await readFile(
					new URL("../wasm/native_backbone_bg.wasm", import.meta.url),
				);
				wasm.initSync({ module: bytes });
			} else {
				await wasm.default({
					module_or_path: new URL(
						"../wasm/native_backbone_bg.wasm",
						import.meta.url,
					),
				});
			}
			wasmInitialized = true;
		})();
	}
	await wasmInitPromise;

	return wasm;
};

export type NativeBackboneWireSyncStashedMeta = {
	hashes: string[];
	gidRefrences: string[][];
	byteLengths: Uint32Array;
	reserved: Uint8Array;
	payloadLength: number;
};

export type NativeBackboneWireSyncCounters = {
	stashed: number;
	evicted: number;
	metaReads: number;
	blockCopyOuts: number;
	released: number;
};

/**
 * Per-node receive-fusion session (`NativeWireSyncSession` in the wasm
 * module). `decodeAndVerifyBatch` is a drop-in for the `nativeWire` option of
 * `@peerbit/stream`'s DirectStream; frames carrying shared-log raw
 * exchange-head payloads for registered topics are kept in wasm memory and
 * consumed by `NativePeerbitBackbone.prepareStashedRawReceive*` without a
 * second boundary copy. Shared-log programs register their RPC topic on open
 * and release stash entries once a message is processed.
 */
export class NativeBackboneWireSyncSession {
	/** Raw wasm handle; consumed by `NativePeerbitBackbone.prepareStashedRawReceive*`. */
	readonly handle: NativeWireSyncSessionHandle;

	private constructor(handle: NativeWireSyncSessionHandle) {
		this.handle = handle;
	}

	static async create(options: {
		selfHash: string;
	}): Promise<NativeBackboneWireSyncSession> {
		const wasm = await loadWasm();
		return new NativeBackboneWireSyncSession(
			new wasm.NativeWireSyncSession(options.selfHash),
		);
	}

	registerTopic(topic: string): void {
		this.handle.register_topic(topic);
	}

	unregisterTopic(topic: string): boolean {
		return this.handle.unregister_topic(topic);
	}

	get topicCount(): number {
		return this.handle.topic_count();
	}

	decodeAndVerifyBatch(frames: Uint8Array[], nowMs: number): Uint32Array {
		return this.handle.decode_and_verify_batch(frames, nowMs);
	}

	stashedMeta(id: Uint8Array): NativeBackboneWireSyncStashedMeta | undefined {
		const row = this.handle.stashed_meta(id);
		if (!row) {
			return undefined;
		}
		const [hashes, gidRefrences, byteLengths, reserved, payloadLength] = row;
		return { hashes, gidRefrences, byteLengths, reserved, payloadLength };
	}

	stashedBlocks(
		id: Uint8Array,
		indexes?: Uint32Array,
	): Uint8Array[] | undefined {
		return this.handle.stashed_blocks(id, indexes) ?? undefined;
	}

	release(id: Uint8Array): boolean {
		return this.handle.release(id);
	}

	get stashLength(): number {
		return this.handle.stash_len();
	}

	counters(): NativeBackboneWireSyncCounters {
		const [stashed, evicted, metaReads, blockCopyOuts, released] =
			this.handle.counters();
		return {
			stashed: stashed!,
			evicted: evicted!,
			metaReads: metaReads!,
			blockCopyOuts: blockCopyOuts!,
			released: released!,
		};
	}
}

export const createNativeWireSyncSession = NativeBackboneWireSyncSession.create;

/**
 * Structural session parameter for `prepareStashedRawReceive*` so callers can
 * hold the session behind their own type-only surface. The handle must come
 * from a `NativeBackboneWireSyncSession` of the same wasm module instance.
 */
export type NativeBackboneWireSyncSessionLike = {
	handle: unknown;
};

type NativeBackboneLeaderSample = {
	intersecting: boolean;
};

type NativeBackboneFindLeaderOptions = {
	roleAge?: number;
	now?: bigint | number | string;
	peerFilter?: Iterable<string>;
	expandPeerFilter?: boolean;
	selfHash?: string;
	selfReplicating?: boolean;
	fullReplicaFallback?: boolean;
	includeStrictFullReplica?: boolean;
};

type NativeBackboneAppendDeliveryPlan = {
	hasRemoteRecipients: boolean;
	noPeerError: boolean;
	defaultSendSilent: boolean;
	sendTo: string[];
	ackTo: string[];
	silentTo: string[];
	repairTargets: string[];
	authoritativeRecipients: string[];
};

type NativeBackboneCoordinatePlan = {
	hash: string;
	hashNumber: number | bigint;
	hashNumberString: string;
	gid: string;
	coordinates: Array<number | bigint>;
	coordinateStrings: string[];
	assignedToRangeBoundary: boolean;
	requestedReplicas: number;
};

type NativeBackboneDocumentContextFacts = {
	created: bigint;
	modified: bigint;
	head: string;
	gid: string;
	size: number;
};

export type NativeBackboneCoordinateFields = NativeBackboneCoordinatePlan & {
	wallTime: bigint;
	wallTimeString: string;
	metaBytes: Uint8Array;
};

type NativeBackboneLeaderPlan = {
	coordinates: Array<number | bigint>;
	coordinateStrings?: string[];
	leaders: Map<string, NativeBackboneLeaderSample>;
};

type NativeBackboneLeaderGidBatchInput = {
	gid: string;
	replicas: number;
};

type NativeBackboneRequestPruneHints = {
	entries: Map<
		string,
		{ hash: string; gid: string; data?: Uint8Array; replicas?: number }
	>;
	presentBlockHashes: Set<string>;
	localLeaderHashes: Set<string>;
	replicaCounts: Map<string, number>;
	peerHistoryGids: string[];
	peerHistoryRemovedHashes: Set<string>;
};

export type NativeBackboneRequestPruneHintColumns = {
	gids: Array<string | undefined>;
	data: Array<Uint8Array | undefined>;
	presentBlockFlags: Uint8Array;
	localLeaderFlags: Uint8Array;
	replicaCounts: Uint32Array;
	peerHistoryGids: string[];
	peerHistoryRemovedFlags: Uint8Array;
};

type NativeBackboneRequestPruneAllConfirmed = {
	allConfirmed: boolean;
	peerHistoryGids: string[];
};

type NativeBackboneLeaderCursorBatchInput = {
	cursors: Iterable<bigint | number | string>;
	replicas: number;
};

type NativeBackboneEntryAssignmentPlan = NativeBackboneLeaderPlan & {
	assignedToRangeBoundary: boolean;
};

type NativeBackboneRepairDispatchEntry = {
	hash: string;
	gid: string;
	requestedReplicas: number;
	coordinates: Iterable<bigint | number | string>;
};

type NativeBackboneRepairDispatchInput = {
	entries: Iterable<NativeBackboneRepairDispatchEntry>;
	pendingModes: Iterable<string>;
	pendingPeersByMode: ReadonlyMap<string, Iterable<string>>;
	optimisticPeersByMode?: ReadonlyMap<
		string,
		ReadonlyMap<string, Iterable<string>>
	>;
	fullReplicaRepairCandidates?: Iterable<string>;
	fullReplicaRepairCandidateCount: number;
	selfHash: string;
};

type NativeBackboneResidentRepairDispatchInput = Omit<
	NativeBackboneRepairDispatchInput,
	"entries"
>;

type NativeBackboneRepairDispatchPlan = Map<string, Map<string, string[]>>;

type NativeBackboneCommittedEntry = {
	cid: string;
	hash: string;
	next: string[];
	bytes?: Uint8Array;
	metaBytes?: Uint8Array;
	byteLength: number;
	signature?: Uint8Array;
	payloadBytes?: Uint8Array;
	signatureBytes?: Uint8Array;
	hashDigestBytes?: Uint8Array;
};

type NativeBackboneStorageBackedEntry = NativeBackboneCommittedEntry & {
	bytes: Uint8Array;
};

type NativeBackboneLogEntry = {
	hash: string;
	gid: string;
	next: string[];
	type: number;
	head?: boolean;
	payloadSize?: number;
	data?: Uint8Array;
	clock: {
		timestamp: {
			wallTime: bigint | number | string;
			logical?: number;
		};
	};
};

export type NativeBackboneLogCommitEntry = NativeBackboneLogEntry & {
	bytes: Uint8Array;
};

export type NativeBackboneCoordinateCommitColumns = {
	hashes: string[];
	gids: string[];
	hashNumbers?: string[];
	hashNumberValues?: BigUint64Array;
	coordinateBatches?: string[][];
	coordinateCounts?: Uint32Array;
	coordinateValues?: BigUint64Array;
	nextHashBatches: string[][];
	assignedToRangeBoundaries: Uint8Array;
	requestedReplicas?: number[];
	requestedReplicaValues?: Uint32Array;
};

type NativeBackboneRawReceivePreparedFacts = {
	cid: string;
	hashDigestBytes: Uint8Array;
	byteLength: number;
	clockId: Uint8Array;
	wallTime: bigint;
	logical: number;
	gid: string;
	next: string[];
	type: number;
	metaBytes: Uint8Array;
	metaData?: Uint8Array;
	payloadByteLength: number;
	signatureVerified: boolean;
	requestedReplicas?: number;
	hashNumber?: string;
};

export type NativeBackboneRawReceiveGroupPlan = {
	gid: string;
	hashes: string[];
	requestedReplicas: number[];
	latestHash: string;
	maxReplicasFromHead: number;
	maxReplicasFromNewEntries: number;
	maxMaxReplicas: number;
};

export type NativeBackboneRawReceiveGroupIndexPlan = {
	gid: string;
	indexes: Uint32Array;
	requestedReplicas: number[];
	latestIndex: number;
	maxReplicasFromHead: number;
	maxReplicasFromNewEntries: number;
	maxMaxReplicas: number;
};

export type NativeBackboneRawReceiveGroupLeaderPlan =
	NativeBackboneRawReceiveGroupIndexPlan & NativeBackboneLeaderPlan;

export type NativeBackboneRawReceiveGroupAssignmentPlan =
	NativeBackboneRawReceiveGroupIndexPlan & {
		coordinates: Array<number | bigint>;
		coordinateStrings: string[];
		isLeader: boolean;
		fromIsLeader: boolean;
		assignedToRangeBoundary: boolean;
	};

type NativeBackboneRawReceiveFastDropPlan = {
	canDrop: boolean;
	groupCount: number;
	plannedHashCount: number;
};

export type NativeBackboneRawReceiveSelectionPlan = {
	retainedHashes: string[];
	droppedHashes: string[];
	retainedIndexes?: Uint32Array;
	droppedIndexes?: Uint32Array;
	groupCount: number;
	plannedHashCount: number;
	usedNativeFastDropPlan: boolean;
	usedLeaderSamplePlans: boolean;
	retainedGroupLeaderPlans?: NativeBackboneRawReceiveGroupLeaderPlan[];
};

type NativeBackbonePreparedRawReceiveColumnsAndSelection = {
	columns: NativeBackboneRawReceivePreparedFactsColumns;
	selection?: NativeBackboneRawReceiveSelectionPlan;
};

type NativeBackboneRawReceivePreparedFactsColumns = [
	string[],
	Array<Uint8Array | undefined>,
	Uint32Array,
	Uint8Array[],
	BigUint64Array,
	Uint32Array,
	string[],
	string[][],
	Uint8Array,
	Uint8Array[],
	Array<Uint8Array | undefined>,
	Uint32Array,
	Uint8Array,
	Uint32Array,
	string[] | BigUint64Array,
];

type NativeBackboneRawReceivePreparedFactsRow = [
	string,
	Uint8Array,
	number,
	Uint8Array,
	string,
	number,
	string,
	string[],
	number,
	Uint8Array,
	Uint8Array | undefined,
	number,
	boolean,
	number | undefined,
	string | undefined,
];

type NativeBackboneRawReceiveGroupPlanRow = [
	string,
	string[],
	Uint32Array,
	string,
	number,
	number,
	number,
];

type NativeBackboneRawReceiveGroupIndexPlanRow = [
	string,
	Uint32Array,
	Uint32Array,
	number,
	number,
	number,
	number,
];

type NativeBackboneRawReceiveGroupLeaderPlanRow = [
	string,
	Uint32Array,
	Uint32Array,
	number,
	number,
	number,
	number,
	unknown[],
	unknown[],
];

type NativeBackboneRawReceiveGroupAssignmentPlanRow = [
	string,
	Uint32Array,
	Uint32Array,
	number,
	number,
	number,
	number,
	unknown[],
	boolean,
	boolean,
	boolean,
];

type NativeBackboneRawReceiveSelectionRow = [
	string[],
	string[],
	number,
	number,
	boolean,
	boolean,
	NativeBackboneRawReceiveGroupLeaderPlanRow[] | undefined,
	Uint32Array?,
	Uint32Array?,
];

type NativeBackboneTrimmedEntry = {
	hash: string;
	gid: string;
	next: string[];
	type: number;
	payloadSize: number;
	data?: Uint8Array;
	clock: {
		timestamp: {
			wallTime: bigint;
			logical: number;
		};
	};
};

type NativeBackboneAppendInput = {
	wallTime: bigint | number | string;
	logical?: number;
	gid: string;
	type?: number;
	metaData?: Uint8Array;
	payloadData: Uint8Array;
	replicas: number;
	roleAgeMs?: number;
	now?: bigint | number | string;
	selfHash?: string;
	selfReplicating?: boolean;
	trimLengthTo?: number;
	resolveTrimmedEntries?: boolean;
	documentIndex?: {
		key: string;
		valuePrefixBytes?: Uint8Array;
		usePlainPutPayload?: boolean;
		projection?: {
			encodedDocument: Uint8Array;
			plan: NativeBackboneSimpleDocumentProjectionPlan;
			signer?: Uint8Array;
		};
		existingCreated?: bigint | number | string;
		byteElementIndexLimit?: number;
		deleteTrimmedHeads?: boolean;
		useLatestContext?: boolean;
		requiredPreviousSignerPublicKey?: Uint8Array;
	};
	documentDeleteKey?: string;
};

type NativeBackboneCommittedNoNextDocumentIndexBatchInput = {
	entries: Array<{
		wallTime: bigint | number | string;
		logical?: number;
		gid: string;
		metaData?: Uint8Array;
		payloadData: Uint8Array;
		documentIndex: NonNullable<NativeBackboneAppendInput["documentIndex"]>;
	}>;
	type?: number;
	replicas: number;
	roleAgeMs?: number;
	now?: bigint | number | string;
	selfHash?: string;
	selfReplicating?: boolean;
	trimLengthTo?: number;
	documentByteElementIndexLimit?: number;
	documentDeleteTrimmedHeads?: boolean;
};

type NativeBackboneCommittedLatestDocumentIndexBatchInput = {
	entries: Array<{
		wallTime: bigint | number | string;
		logical?: number;
		gid: string;
		metaData?: Uint8Array;
		payloadData: Uint8Array;
		documentIndex: NonNullable<NativeBackboneAppendInput["documentIndex"]>;
	}>;
	type?: number;
	replicas: number;
	roleAgeMs?: number;
	now?: bigint | number | string;
	selfHash?: string;
	selfReplicating?: boolean;
	resolveTrimmedEntries?: boolean;
	trimLengthTo?: number;
	documentByteElementIndexLimit?: number;
	documentDeleteTrimmedHeads?: boolean;
};

type NativeBackboneStorageAppendInput = NativeBackboneAppendInput & {
	next?: Iterable<string>;
};

export type NativeBackboneAppendResult = {
	entry: NativeBackboneCommittedEntry;
	coordinate: NativeBackboneCoordinatePlan;
	leaders?: Map<string, NativeBackboneLeaderSample>;
	isLeader: boolean;
	assignedToRangeBoundary: boolean;
	trimmed: NativeBackboneTrimmedEntry[];
	trimmedHashes?: string[];
	trimmedGids?: string[];
	documentTrimmedHeadsProcessed?: boolean;
	documentPreviousContext?: NativeBackboneDocumentContextFacts;
};

type NativeBackboneStorageAppendResult = {
	entry: NativeBackboneStorageBackedEntry;
	coordinate: NativeBackboneCoordinatePlan;
	leaders?: Map<string, NativeBackboneLeaderSample>;
	isLeader: boolean;
	assignedToRangeBoundary: boolean;
	trimmed: NativeBackboneTrimmedEntry[];
	trimmedHashes?: string[];
	trimmedGids?: string[];
	documentTrimmedHeadsProcessed?: boolean;
	documentPreviousContext?: NativeBackboneDocumentContextFacts;
};

type NativeBackboneLogGraphOptions = {
	commitBlocks?: boolean;
	documentProjectionPlanId?: (
		plan: NativeBackboneSimpleDocumentProjectionPlan,
	) => number;
};

type NativeBackboneAppendPlan = {
	coordinates: Array<number | bigint>;
	leaders?: Map<string, NativeBackboneLeaderSample>;
	isLeader: boolean;
	assignedToRangeBoundary: boolean;
	delivery?: NativeBackboneAppendDeliveryPlan;
	coordinate: NativeBackboneCoordinatePlan;
};

type NativeBackboneReceiveCoordinatePlan = {
	coordinates: Array<number | bigint>;
	leaders?: Map<string, NativeBackboneLeaderSample>;
	isLeader: boolean;
	assignedToRangeBoundary: boolean;
	coordinate: NativeBackboneCoordinatePlan;
};

type NativeBackboneAppendEntryBatchInput = {
	entryHash: string;
	gid: string;
	hashNumber?: bigint | number | string;
	nextHashes?: Iterable<string>;
	replicas: number;
};

type NativeBackboneRangeInput = {
	id: string;
	hash: string;
	timestamp: bigint | number | string;
	start1: bigint | number | string;
	end1: bigint | number | string;
	start2: bigint | number | string;
	end2: bigint | number | string;
	width: bigint | number | string;
	mode: number;
};

type NativeBackboneDocumentSchemaStats = {
	rootFields: number;
	nodeCount: number;
	genericNodes: number;
};

export type NativeBackboneSimpleDocumentProjectionPlan = {
	documentVariantType?: "u8" | "string";
	documentVariantValue?: string;
	documentFieldNames: string[];
	documentFieldTypes: string[];
	outputVariantType?: "u8" | "string";
	outputVariantValue?: string;
	outputFieldTypes: string[];
	sourceKinds: string[];
	sourceValues: string[];
};

type NativeBackboneSimpleDocumentProjectionContext = {
	created: bigint | number | string;
	modified: bigint | number | string;
	head?: string;
	gid: string;
	size: number;
	signer?: Uint8Array;
};

export type NativeBackboneAppendProfile = {
	nativeBackboneStorageAppendInnerMs: number;
	nativeBackboneInputCopyMs: number;
	nativeBackboneLogTotalMs: number;
	nativeBackboneLogNextCloneMs: number;
	nativeBackboneLogEntryCoreMs: number;
	nativeBackboneLogEncodeMetaMs: number;
	nativeBackboneLogEncodePayloadMs: number;
	nativeBackboneLogEncodeSignableMs: number;
	nativeBackboneLogSignMs: number;
	nativeBackboneLogEncodeSignatureMs: number;
	nativeBackboneLogEncodeStorageMs: number;
	nativeBackboneLogCidMs: number;
	nativeBackboneLogCidHashMs: number;
	nativeBackboneLogCidStringMs: number;
	nativeBackboneLogIndexEntryMs: number;
	nativeBackboneLogFactsMs: number;
	nativeBackboneLogBlockPutMs: number;
	nativeBackboneLogGraphPutMs: number;
	nativeBackboneLogTrimMs: number;
	nativeBackboneEntryRowMs: number;
	nativeBackboneTrimRowsMs: number;
	nativeBackboneHashNumberMs: number;
	nativeBackboneCoordinatePlanMs: number;
	nativeBackboneCoordinateCoreMs: number;
	nativeBackboneCoordinateFieldsBuildMs: number;
	nativeBackboneCoordinateValueEncodeMs: number;
	nativeBackboneCoordinateJournalPutMs: number;
	nativeBackboneCoordinateIndexPutMs: number;
	nativeBackboneCoordinateValuePutMs: number;
	nativeBackboneCoordinateDeleteMs: number;
	nativeBackboneDocumentIndexCommitMs: number;
	nativeBackboneDocumentIndexContextEncodeMs: number;
	nativeBackboneDocumentIndexExtractMs: number;
	nativeBackboneDocumentIndexValueBuildMs: number;
	nativeBackboneDocumentIndexPutMs: number;
	nativeBackboneDocumentValuePutMs: number;
	nativeBackboneDocumentIndexTrimDeleteMs: number;
	nativeBackboneResultRowMs: number;
	nativeBackboneRawReceiveInputCopyMs: number;
	nativeBackboneRawReceivePrepareMs: number;
	nativeBackboneRawReceiveDigestMs: number;
	nativeBackboneRawReceiveCidStringMs: number;
	nativeBackboneRawReceiveExpectedCidMs: number;
	nativeBackboneRawReceiveStorageParseMs: number;
	nativeBackboneRawReceiveMetaParseMs: number;
	nativeBackboneRawReceivePayloadParseMs: number;
	nativeBackboneRawReceiveSignatureParseMs: number;
	nativeBackboneRawReceiveSignableMs: number;
	nativeBackboneRawReceiveVerifyBatchMs: number;
	nativeBackboneRawReceiveVerifyFallbackMs: number;
	nativeBackboneRawReceivePrepareColumnsMs: number;
	nativeBackboneRawReceivePendingCheckMs: number;
	nativeBackboneRawReceiveVerifyMs: number;
	nativeBackboneRawReceiveVerifyStatusMs: number;
	nativeBackboneRawReceiveJoinPlanMs: number;
	nativeBackboneRawReceiveRemoveMs: number;
	nativeBackboneRawReceiveBlockPutMs: number;
	nativeBackboneRawReceiveGraphPutMs: number;
	nativeBackboneRawReceiveCoordinateCommitMs: number;
};

const nativeBackboneAppendProfileKeys = [
	"nativeBackboneStorageAppendInnerMs",
	"nativeBackboneInputCopyMs",
	"nativeBackboneLogTotalMs",
	"nativeBackboneLogNextCloneMs",
	"nativeBackboneLogEntryCoreMs",
	"nativeBackboneLogEncodeMetaMs",
	"nativeBackboneLogEncodePayloadMs",
	"nativeBackboneLogEncodeSignableMs",
	"nativeBackboneLogSignMs",
	"nativeBackboneLogEncodeSignatureMs",
	"nativeBackboneLogEncodeStorageMs",
	"nativeBackboneLogCidMs",
	"nativeBackboneLogCidHashMs",
	"nativeBackboneLogCidStringMs",
	"nativeBackboneLogIndexEntryMs",
	"nativeBackboneLogFactsMs",
	"nativeBackboneLogBlockPutMs",
	"nativeBackboneLogGraphPutMs",
	"nativeBackboneLogTrimMs",
	"nativeBackboneEntryRowMs",
	"nativeBackboneTrimRowsMs",
	"nativeBackboneHashNumberMs",
	"nativeBackboneCoordinatePlanMs",
	"nativeBackboneCoordinateCoreMs",
	"nativeBackboneCoordinateFieldsBuildMs",
	"nativeBackboneCoordinateValueEncodeMs",
	"nativeBackboneCoordinateJournalPutMs",
	"nativeBackboneCoordinateIndexPutMs",
	"nativeBackboneCoordinateValuePutMs",
	"nativeBackboneCoordinateDeleteMs",
	"nativeBackboneDocumentIndexCommitMs",
	"nativeBackboneDocumentIndexContextEncodeMs",
	"nativeBackboneDocumentIndexExtractMs",
	"nativeBackboneDocumentIndexValueBuildMs",
	"nativeBackboneDocumentIndexPutMs",
	"nativeBackboneDocumentValuePutMs",
	"nativeBackboneDocumentIndexTrimDeleteMs",
	"nativeBackboneResultRowMs",
	"nativeBackboneRawReceiveInputCopyMs",
	"nativeBackboneRawReceivePrepareMs",
	"nativeBackboneRawReceiveDigestMs",
	"nativeBackboneRawReceiveCidStringMs",
	"nativeBackboneRawReceiveExpectedCidMs",
	"nativeBackboneRawReceiveStorageParseMs",
	"nativeBackboneRawReceiveMetaParseMs",
	"nativeBackboneRawReceivePayloadParseMs",
	"nativeBackboneRawReceiveSignatureParseMs",
	"nativeBackboneRawReceiveSignableMs",
	"nativeBackboneRawReceiveVerifyBatchMs",
	"nativeBackboneRawReceiveVerifyFallbackMs",
	"nativeBackboneRawReceivePrepareColumnsMs",
	"nativeBackboneRawReceivePendingCheckMs",
	"nativeBackboneRawReceiveVerifyMs",
	"nativeBackboneRawReceiveVerifyStatusMs",
	"nativeBackboneRawReceiveJoinPlanMs",
	"nativeBackboneRawReceiveRemoveMs",
	"nativeBackboneRawReceiveBlockPutMs",
	"nativeBackboneRawReceiveGraphPutMs",
	"nativeBackboneRawReceiveCoordinateCommitMs",
] as const satisfies readonly (keyof NativeBackboneAppendProfile)[];

type NativeBackboneDocumentEntry = [key: string, value: Uint8Array];
type NativeBackboneDocumentFieldValue =
	| ["bool", boolean]
	| ["i64", string]
	| ["u64", string]
	| ["string", string]
	| ["bytes", Uint8Array];

export type NativeBackboneOptions = {
	resolution?: RangeResolution;
	clockId: Uint8Array;
	privateKey: Uint8Array;
	publicKey: Uint8Array;
};

type NativeBackboneCoordinatePersistenceFiles = {
	snapshot?: string;
	journal?: string;
	documentSnapshot?: string;
	documentJournal?: string;
	documentSignerSnapshot?: string;
	documentSignerJournal?: string;
};

export type NativeBackboneCoordinatePersistenceOptions =
	NativeBackboneCoordinatePersistenceFiles & {
		flushOnAppend?: boolean;
		/**
		 * Capture the first strict append's journal prefix in the next microtask.
		 * As with queued flushes, do not mutate the backbone after close or drop.
		 */
		coalesceAppendFlush?: boolean;
		flushMaxPendingBytes?: number;
		flushIntervalMs?: number;
		compactMaxJournalBytes?: number;
		compactMaxJournalRecords?: number;
	};

export type NativeBackboneCoordinatePersistenceStore = {
	read(name: string): Promise<Uint8Array | undefined>;
	/**
	 * Read a named file without materializing more than `maxBytes`.
	 *
	 * The optional method is an explicit capability: callers that require a
	 * pre-allocation bound must fail closed when it is absent and must not fall
	 * back to `read`.
	 */
	readLimited?(name: string, maxBytes: number): Promise<Uint8Array | undefined>;
	write(name: string, bytes: Uint8Array): Promise<void>;
	/**
	 * Durably replace one named file without exposing a torn destination. The
	 * replacement is not visible until its bytes and containing directory have
	 * crossed their physical durability barriers.
	 */
	atomicReplace?(name: string, bytes: Uint8Array): Promise<void>;
	/**
	 * Appends `bytes` to the named file. Callers hand over ownership of
	 * `bytes` and must not mutate it afterwards: buffering stores keep the
	 * array until their next flush instead of copying it. A rejected append
	 * must either leave the file unchanged or make later appends fail closed.
	 */
	append(name: string, bytes: Uint8Array): Promise<void>;
	remove?(name: string): Promise<void>;
	/** Explicit physical durability barrier; its presence is a capability. */
	durableBarrier?(name?: string): Promise<void>;
	/** Override removal inference for wrappers whose remove method is conditional. */
	supportsRemoval?: boolean;
	/** Flush one named file when supported, otherwise the complete store. */
	flush?(name?: string): Promise<void>;
	close?(options?: { flush?: boolean }): Promise<void>;
};

export class NativeBackboneCoordinatePersistenceReadLimitError extends Error {
	readonly code = "ERR_NATIVE_BACKBONE_COORDINATE_READ_LIMIT";

	constructor(
		readonly file: string,
		readonly maxBytes: number,
		readonly observedBytes: bigint,
	) {
		super(
			`Native backbone coordinate persistence file ${file} exceeds the ${maxBytes} byte read limit (${observedBytes.toString()} bytes)`,
		);
		this.name = "NativeBackboneCoordinatePersistenceReadLimitError";
	}
}

export type NativeBackboneCoordinatePersistenceAdapter = {
	/**
	 * Optional durable capability used by higher layers for atomic operation
	 * intents that must share this persistence lifecycle.
	 */
	intentStore?: NativeBackboneCoordinatePersistenceStore;
	flushOnAppend?: boolean;
	flushMaxPendingBytes?: number;
	flushIntervalMs?: number;
	compactMaxJournalBytes?: number;
	compactMaxJournalRecords?: number;
	/** Explicit opt-in for a generation-based, crash-atomic compaction protocol. */
	crashSafeCompaction?: boolean;
	/** Every acknowledged WAL/intent write crosses a physical durability barrier. */
	durableBarrier?: boolean;
	/** Drop is implemented by the underlying namespace, not only by a wrapper. */
	supportsDrop?: boolean;
	/** A successful drop owns handle cleanup and must not need ordinary close(). */
	dropIsTerminal?: boolean;
	hydrate(backbone: NativePeerbitBackbone): Promise<number>;
	flushJournal(backbone: NativePeerbitBackbone): Promise<number>;
	flushJournalOnAppend?(
		backbone: NativePeerbitBackbone,
	): number | Promise<number>;
	compact?(backbone: NativePeerbitBackbone): Promise<void>;
	/**
	 * Durably erase this adapter's configured files and any additional files
	 * sharing the same namespace. A tombstone makes interrupted erases resumable.
	 */
	drop?(additionalFiles?: readonly string[]): Promise<void>;
	/**
	 * Complete an interrupted drop before hydration or on the same adapter
	 * generation after `drop()` rejected. Returning `true` means the tombstoned
	 * erase completed: this generation remains terminal only if it initiated that
	 * drop, while recovery of a prior generation's marker returns to active.
	 * Returning `false` means no durable marker exists and an explicit `drop()`
	 * may start again; a generation that already initiated drop remains fenced
	 * from ordinary hydrate/flush work until that destructive retry completes.
	 * A corrupt/invalid marker rejection must likewise restore the adapter to an
	 * explicit-drop-admitting state so drop can overwrite it; transient I/O
	 * failures may keep the generation in its resumable dropping state. Once
	 * close is admitted, no new resume may queue behind terminal store teardown.
	 */
	resumeDrop?(): Promise<boolean>;
	/** A rejected close may be retried to resume its first incomplete store stage. */
	close?(): Promise<void>;
};

export type NativeBackboneCoordinatePersistenceConfig =
	| NativeBackboneCoordinatePersistenceAdapter
	| (NativeBackboneCoordinatePersistenceOptions & {
			store: NativeBackboneCoordinatePersistenceStore;
			buffered?: boolean | { maxBufferedBytes?: number };
	  });

export type NativeBackboneBufferedCoordinatePersistenceOptions =
	NativeBackboneCoordinatePersistenceFiles & {
		flushMaxPendingBytes?: number;
		flushIntervalMs?: number;
		maxBufferedBytes?: number;
		compactMaxJournalBytes?: number;
		compactMaxJournalRecords?: number;
	};

export type NativeBackboneNodeCoordinatePersistenceOptions =
	NativeBackboneCoordinatePersistenceOptions & {
		fs?: NativeBackboneNodeFs;
		writeBufferMaxBytes?: number;
	};

const nativeBackboneCoordinatePersistenceFiles = {
	snapshot: "coordinates.bin",
	journal: "coordinates.wal",
	documentSnapshot: "document-values.bin",
	documentJournal: "document-values.wal",
	documentSignerSnapshot: "document-signers.bin",
	documentSignerJournal: "document-signers.wal",
} as const;

export const nativeBackboneCoordinateDropTombstoneFile =
	"native-backbone-drop.tombstone";

export const defaultNativeBackboneCoordinateFlushMaxPendingBytes = 1024 * 1024;
/** Recommended explicit byte threshold for crash-safe Node checkpointing. */
export const defaultNativeBackboneCoordinateCompactMaxJournalBytes =
	64 * 1024 * 1024;

const nativeBackboneCoordinateCompactionDisabledMessage =
	"Native backbone coordinate persistence compaction is disabled for stores without crash-safe atomic replacement";

const nativeBackboneCoordinateJournalMagic = Uint8Array.from([
	0x50, 0x42, 0x52, 0x49, 0x44, 0x58, 0x57, 0x31,
]);

const readCoordinateJournalU32 = (bytes: Uint8Array, offset: number): number =>
	(bytes[offset]! |
		(bytes[offset + 1]! << 8) |
		(bytes[offset + 2]! << 16) |
		(bytes[offset + 3]! << 24)) >>>
	0;

const coordinateJournalChecksum = (bytes: Uint8Array): number => {
	let checksum = 0x811c9dc5;
	for (const byte of bytes) {
		checksum = Math.imul(checksum ^ byte, 0x01000193) >>> 0;
	}
	return checksum;
};

type NativeBackboneCoordinateCheckpointSlot = "a" | "b";

type NativeBackboneCoordinateCheckpointAuthority = {
	generation: bigint;
	byteLength: number;
	checksum: number;
};

type NativeBackboneCoordinateCheckpointState = {
	configurationChecksum: number;
	highwater: bigint;
	pending?: NativeBackboneCoordinateCheckpointAuthority;
	completed?: NativeBackboneCoordinateCheckpointAuthority;
};

type NativeBackboneCoordinateCheckpoint = {
	configurationChecksum: number;
	generation: bigint;
	coordinateSnapshot: Uint8Array;
	documentSnapshot: Uint8Array;
	documentSignerSnapshot: Uint8Array;
};

const nativeBackboneCoordinateCheckpointMagic = Uint8Array.from([
	0x50, 0x42, 0x52, 0x49, 0x44, 0x58, 0x43, 0x31,
]);
const nativeBackboneCoordinateCheckpointStateMagic = Uint8Array.from([
	0x50, 0x42, 0x52, 0x49, 0x44, 0x58, 0x53, 0x31,
]);
const nativeBackboneCoordinateLegacyMigrationSentinel = (() => {
	const payload = Uint8Array.of(0xff);
	const bytes = new Uint8Array(
		nativeBackboneCoordinateJournalMagic.byteLength + 8 + payload.byteLength,
	);
	bytes.set(nativeBackboneCoordinateJournalMagic, 0);
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	view.setUint32(nativeBackboneCoordinateJournalMagic.byteLength, 1, true);
	view.setUint32(
		nativeBackboneCoordinateJournalMagic.byteLength + 4,
		coordinateJournalChecksum(payload),
		true,
	);
	bytes.set(payload, nativeBackboneCoordinateJournalMagic.byteLength + 8);
	return bytes;
})();
const nativeBackboneCoordinateCheckpointVersion = 1;
const nativeBackboneCoordinateCheckpointHeaderBytes = 56;
const nativeBackboneCoordinateCheckpointStateBytes = 60;
const nativeBackboneCoordinateMaxU64 = (1n << 64n) - 1n;

const hasBytesPrefix = (bytes: Uint8Array, prefix: Uint8Array): boolean =>
	bytes.byteLength >= prefix.byteLength &&
	prefix.every((byte, index) => bytes[index] === byte);

const writeCoordinateCheckpointU64 = (
	view: DataView,
	offset: number,
	value: bigint,
): void => {
	if (value < 0n || value > nativeBackboneCoordinateMaxU64) {
		throw new RangeError("Native backbone checkpoint generation exceeds u64");
	}
	view.setUint32(offset, Number(value & 0xffff_ffffn), true);
	view.setUint32(offset + 4, Number(value >> 32n), true);
};

const readCoordinateCheckpointU64 = (view: DataView, offset: number): bigint =>
	BigInt(view.getUint32(offset, true)) |
	(BigInt(view.getUint32(offset + 4, true)) << 32n);

const encodeNativeBackboneCoordinateCheckpoint = (
	checkpoint: NativeBackboneCoordinateCheckpoint,
): Uint8Array => {
	const coordinateLength = checkpoint.coordinateSnapshot.byteLength;
	const documentLength = checkpoint.documentSnapshot.byteLength;
	const signerLength = checkpoint.documentSignerSnapshot.byteLength;
	const byteLength =
		nativeBackboneCoordinateCheckpointHeaderBytes +
		coordinateLength +
		documentLength +
		signerLength;
	if (!Number.isSafeInteger(byteLength) || byteLength > 0xffff_ffff) {
		throw new RangeError("Native backbone coordinate checkpoint is too large");
	}
	const bytes = new Uint8Array(byteLength);
	bytes.set(nativeBackboneCoordinateCheckpointMagic, 0);
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	view.setUint32(8, nativeBackboneCoordinateCheckpointVersion, true);
	view.setUint32(12, nativeBackboneCoordinateCheckpointHeaderBytes, true);
	writeCoordinateCheckpointU64(view, 16, checkpoint.generation);
	view.setUint32(24, coordinateLength, true);
	view.setUint32(28, documentLength, true);
	view.setUint32(32, signerLength, true);
	view.setUint32(
		36,
		coordinateJournalChecksum(checkpoint.coordinateSnapshot),
		true,
	);
	view.setUint32(
		40,
		coordinateJournalChecksum(checkpoint.documentSnapshot),
		true,
	);
	view.setUint32(
		44,
		coordinateJournalChecksum(checkpoint.documentSignerSnapshot),
		true,
	);
	view.setUint32(48, checkpoint.configurationChecksum, true);
	view.setUint32(52, coordinateJournalChecksum(bytes.subarray(8, 52)), true);
	let offset = nativeBackboneCoordinateCheckpointHeaderBytes;
	bytes.set(checkpoint.coordinateSnapshot, offset);
	offset += coordinateLength;
	bytes.set(checkpoint.documentSnapshot, offset);
	offset += documentLength;
	bytes.set(checkpoint.documentSignerSnapshot, offset);
	return bytes;
};

const parseNativeBackboneCoordinateCheckpoint = (
	bytes: Uint8Array,
	name: string,
): NativeBackboneCoordinateCheckpoint => {
	if (
		bytes.byteLength < nativeBackboneCoordinateCheckpointHeaderBytes ||
		!hasBytesPrefix(bytes, nativeBackboneCoordinateCheckpointMagic)
	) {
		throw new Error(`Native backbone ${name} has an invalid checkpoint header`);
	}
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	if (
		view.getUint32(8, true) !== nativeBackboneCoordinateCheckpointVersion ||
		view.getUint32(12, true) !==
			nativeBackboneCoordinateCheckpointHeaderBytes ||
		view.getUint32(52, true) !==
			coordinateJournalChecksum(bytes.subarray(8, 52))
	) {
		throw new Error(`Native backbone ${name} has invalid checkpoint metadata`);
	}
	const coordinateLength = view.getUint32(24, true);
	const documentLength = view.getUint32(28, true);
	const signerLength = view.getUint32(32, true);
	const expectedLength =
		nativeBackboneCoordinateCheckpointHeaderBytes +
		coordinateLength +
		documentLength +
		signerLength;
	if (
		!Number.isSafeInteger(expectedLength) ||
		expectedLength !== bytes.byteLength
	) {
		throw new Error(`Native backbone ${name} has an invalid checkpoint length`);
	}
	let offset = nativeBackboneCoordinateCheckpointHeaderBytes;
	const coordinateSnapshot = bytes.subarray(offset, offset + coordinateLength);
	offset += coordinateLength;
	const documentSnapshot = bytes.subarray(offset, offset + documentLength);
	offset += documentLength;
	const documentSignerSnapshot = bytes.subarray(offset, offset + signerLength);
	if (
		coordinateJournalChecksum(coordinateSnapshot) !==
			view.getUint32(36, true) ||
		coordinateJournalChecksum(documentSnapshot) !== view.getUint32(40, true) ||
		coordinateJournalChecksum(documentSignerSnapshot) !==
			view.getUint32(44, true)
	) {
		throw new Error(
			`Native backbone ${name} has a checkpoint checksum mismatch`,
		);
	}
	return {
		configurationChecksum: view.getUint32(48, true),
		generation: readCoordinateCheckpointU64(view, 16),
		coordinateSnapshot,
		documentSnapshot,
		documentSignerSnapshot,
	};
};

const encodeNativeBackboneCoordinateCheckpointState = (
	state: NativeBackboneCoordinateCheckpointState,
): Uint8Array => {
	const bytes = new Uint8Array(nativeBackboneCoordinateCheckpointStateBytes);
	bytes.set(nativeBackboneCoordinateCheckpointStateMagic, 0);
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	view.setUint32(8, nativeBackboneCoordinateCheckpointVersion, true);
	view.setUint32(12, state.configurationChecksum, true);
	writeCoordinateCheckpointU64(view, 16, state.highwater);
	writeCoordinateCheckpointU64(view, 24, state.pending?.generation ?? 0n);
	view.setUint32(32, state.pending?.byteLength ?? 0, true);
	view.setUint32(36, state.pending?.checksum ?? 0, true);
	writeCoordinateCheckpointU64(view, 40, state.completed?.generation ?? 0n);
	view.setUint32(48, state.completed?.byteLength ?? 0, true);
	view.setUint32(52, state.completed?.checksum ?? 0, true);
	view.setUint32(56, coordinateJournalChecksum(bytes.subarray(8, 56)), true);
	return bytes;
};

const parseNativeBackboneCoordinateCheckpointState = (
	bytes: Uint8Array,
	name: string,
): NativeBackboneCoordinateCheckpointState => {
	if (
		bytes.byteLength !== nativeBackboneCoordinateCheckpointStateBytes ||
		!hasBytesPrefix(bytes, nativeBackboneCoordinateCheckpointStateMagic)
	) {
		throw new Error(
			`Native backbone ${name} has an invalid checkpoint authority`,
		);
	}
	const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	if (
		view.getUint32(8, true) !== nativeBackboneCoordinateCheckpointVersion ||
		view.getUint32(56, true) !==
			coordinateJournalChecksum(bytes.subarray(8, 56))
	) {
		throw new Error(`Native backbone ${name} has corrupt checkpoint authority`);
	}
	const configurationChecksum = view.getUint32(12, true);
	const highwater = readCoordinateCheckpointU64(view, 16);
	const pendingGeneration = readCoordinateCheckpointU64(view, 24);
	const completedGeneration = readCoordinateCheckpointU64(view, 40);
	const authority = (
		generation: bigint,
		lengthOffset: number,
		checksumOffset: number,
	): NativeBackboneCoordinateCheckpointAuthority | undefined => {
		const byteLength = view.getUint32(lengthOffset, true);
		const checksum = view.getUint32(checksumOffset, true);
		if (generation === 0n) {
			if (byteLength !== 0 || checksum !== 0) {
				throw new Error(`Native backbone ${name} has empty authority metadata`);
			}
			return undefined;
		}
		if (byteLength < nativeBackboneCoordinateCheckpointHeaderBytes) {
			throw new Error(`Native backbone ${name} has invalid authority length`);
		}
		return { generation, byteLength, checksum };
	};
	const pending = authority(pendingGeneration, 32, 36);
	const completed = authority(completedGeneration, 48, 52);
	if (
		(completed && completed.generation > highwater) ||
		(pending && pending.generation !== highwater) ||
		(pending && completed && pending.generation <= completed.generation) ||
		(!pending && completed && completed.generation !== highwater) ||
		(!pending && !completed && highwater !== 0n)
	) {
		throw new Error(`Native backbone ${name} has invalid generation authority`);
	}
	return { configurationChecksum, highwater, pending, completed };
};

const hasCoordinateJournalMagic = (bytes: Uint8Array): boolean =>
	bytes.byteLength >= nativeBackboneCoordinateJournalMagic.byteLength &&
	nativeBackboneCoordinateJournalMagic.every(
		(byte, index) => bytes[index] === byte,
	);

/**
 * The Rust decoder intentionally stops at a torn/corrupt tail. Persistence
 * must reject that tail before hydrate, otherwise a later append can land
 * behind it and remain permanently invisible to replay.
 */
const validateCoordinateJournal = (
	bytes: Uint8Array | undefined,
	name: string,
): void => {
	if (!bytes || bytes.byteLength === 0) {
		return;
	}
	let offset = hasCoordinateJournalMagic(bytes)
		? nativeBackboneCoordinateJournalMagic.byteLength
		: 0;
	while (offset < bytes.byteLength) {
		if (bytes.byteLength - offset < 8) {
			throw new Error(`Native backbone ${name} has a torn record header`);
		}
		const length = readCoordinateJournalU32(bytes, offset);
		const expectedChecksum = readCoordinateJournalU32(bytes, offset + 4);
		const payloadOffset = offset + 8;
		const end = payloadOffset + length;
		if (!Number.isSafeInteger(end) || end > bytes.byteLength) {
			throw new Error(`Native backbone ${name} has a torn record payload`);
		}
		const payload = bytes.subarray(payloadOffset, end);
		if (coordinateJournalChecksum(payload) !== expectedChecksum) {
			throw new Error(`Native backbone ${name} has a checksum mismatch`);
		}
		offset = end;
	}
};

const resolveCoordinateFlushMaxPendingBytes = (
	options: NativeBackboneCoordinatePersistenceOptions,
): number | undefined =>
	options.flushMaxPendingBytes != null
		? Math.max(0, options.flushMaxPendingBytes)
		: options.flushOnAppend === false
			? defaultNativeBackboneCoordinateFlushMaxPendingBytes
			: undefined;

const validateCoordinateCompactionThreshold = (
	value: number,
	name: string,
): number => {
	if (!Number.isSafeInteger(value) || value <= 0) {
		throw new RangeError(
			`Native backbone ${name} must be a positive safe integer`,
		);
	}
	return value;
};

type NativeBackboneNodeFs = {
	mkdir(path: string, options?: { recursive?: boolean }): Promise<unknown>;
	readFile(path: string): Promise<Uint8Array>;
	writeFile(path: string, data: Uint8Array): Promise<unknown>;
	appendFile(path: string, data: Uint8Array): Promise<unknown>;
	rename?(from: string, to: string): Promise<unknown>;
	/** Explicit capability for pre-allocation-bounded positional reads. */
	openBoundedRead?(
		path: string,
	): Promise<NativeBackboneNodeBoundedReadFileHandle>;
	open?(
		path: string,
		flags: string,
	): Promise<NativeBackboneNodeAppendFileHandle>;
	rm(path: string, options?: { force?: boolean }): Promise<unknown>;
};

type NativeBackboneNodeAppendFileHandle = {
	write(data: Uint8Array): Promise<{ bytesWritten: number }>;
	read?(
		buffer: Uint8Array,
		offset: number,
		length: number,
		position: number,
	): Promise<{ bytesRead: number }>;
	stat?(options: { bigint: true }): Promise<{ size: bigint }>;
	sync?(): Promise<unknown>;
	close(): Promise<unknown>;
};

type NativeBackboneNodeBoundedReadFileHandle = {
	read(
		buffer: Uint8Array,
		offset: number,
		length: number,
		position: number,
	): Promise<{ bytesRead: number }>;
	stat(options: { bigint: true }): Promise<{ size: bigint }>;
	close(): Promise<unknown>;
};

type NativeBackboneOPFSFile = {
	arrayBuffer(): Promise<ArrayBuffer>;
	size: number;
};

type NativeBackboneOPFSSyncAccessHandle = {
	getSize(): number;
	write(buffer: Uint8Array, options?: { at?: number }): number;
	truncate?(size: number): void;
	flush?(): void;
	close(): void;
};

type NativeBackboneOPFSWritable = {
	seek(position: number): Promise<void>;
	write(data: Uint8Array): Promise<void>;
	close(): Promise<void>;
};

export type NativeBackboneOPFSFileHandle = {
	getFile(): Promise<NativeBackboneOPFSFile>;
	createWritable(options?: {
		keepExistingData?: boolean;
	}): Promise<NativeBackboneOPFSWritable>;
	createSyncAccessHandle?: () => Promise<NativeBackboneOPFSSyncAccessHandle>;
};

export type NativeBackboneOPFSDirectoryHandle = {
	getDirectoryHandle(
		name: string,
		options?: { create?: boolean },
	): Promise<NativeBackboneOPFSDirectoryHandle>;
	getFileHandle(
		name: string,
		options?: { create?: boolean },
	): Promise<NativeBackboneOPFSFileHandle>;
	removeEntry(name: string): Promise<void>;
};

const isNotFoundError = (error: unknown): boolean => {
	const maybeError = error as { code?: string; name?: string } | undefined;
	return maybeError?.code === "ENOENT" || maybeError?.name === "NotFoundError";
};

const isUnsupportedDirectorySyncError = (error: unknown): boolean => {
	const code = (error as { code?: string } | undefined)?.code;
	return (
		code === "EISDIR" ||
		code === "EINVAL" ||
		code === "EPERM" ||
		code === "ENOTSUP"
	);
};

const validateCoordinatePersistenceWriteProgress = (
	written: number,
	remaining: number,
	target: string,
): number => {
	if (!Number.isSafeInteger(written) || written <= 0 || written > remaining) {
		throw new Error(
			`Invalid ${target} write progress: ${String(written)} for ${remaining} remaining bytes`,
		);
	}
	return written;
};

// Non-literal specifiers keep browser bundlers (esbuild statically resolves
// literal dynamic imports and hard-fails on node builtins) from following
// these node-only imports; they are only reached on node runtimes.
let nodeFsModule: Promise<NativeBackboneNodeFs> | undefined;
const importNodeFs = (): Promise<NativeBackboneNodeFs> => {
	if (!nodeFsModule) {
		const fsPromises = "node:fs/promises";
		nodeFsModule = import(
			/* @vite-ignore */ fsPromises
		) as Promise<NativeBackboneNodeFs>;
	}
	return nodeFsModule;
};

let nodePathJoin: Promise<(...parts: string[]) => string> | undefined;
const importNodePathJoin = (): Promise<(...parts: string[]) => string> => {
	if (!nodePathJoin) {
		const pathModule = "node:path";
		nodePathJoin = (
			import(/* @vite-ignore */ pathModule) as Promise<typeof import("path")>
		).then((mod) => mod.join);
	}
	return nodePathJoin;
};

const validateCoordinatePersistenceName = (name: string): string => {
	if (
		name.length === 0 ||
		name === "." ||
		name === ".." ||
		name.includes("/") ||
		name.includes("\\")
	) {
		throw new Error(
			`Invalid native backbone coordinate persistence file: ${name}`,
		);
	}
	return name;
};

const validateCoordinatePersistenceReadMaxBytes = (
	maxBytes: number,
): number => {
	if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
		throw new RangeError(
			"Native backbone coordinate persistence read limit must be a non-negative safe integer",
		);
	}
	return maxBytes;
};

const assertCoordinatePersistenceReadWithinLimit = (
	name: string,
	maxBytes: number,
	observedBytes: number | bigint,
): void => {
	if (BigInt(observedBytes) > BigInt(maxBytes)) {
		throw new NativeBackboneCoordinatePersistenceReadLimitError(
			name,
			maxBytes,
			BigInt(observedBytes),
		);
	}
};

type NativeBackboneCoordinateDropTombstoneBody = {
	format: "peerbit-native-backbone-coordinate-drop";
	version: 1;
	files: string[];
};

type NativeBackboneCoordinateDropTombstone =
	NativeBackboneCoordinateDropTombstoneBody & {
		checksum: string;
	};

const nativeBackboneCoordinateDropTombstoneBodyBytes = (
	body: NativeBackboneCoordinateDropTombstoneBody,
): Uint8Array => new TextEncoder().encode(JSON.stringify(body));

const nativeBackboneCoordinateDropChecksum = (bytes: Uint8Array): string => {
	let checksum = 0xffffffff;
	for (const byte of bytes) {
		checksum ^= byte;
		for (let bit = 0; bit < 8; bit++) {
			checksum = (checksum >>> 1) ^ (checksum & 1 ? 0xedb88320 : 0);
		}
	}
	return ((checksum ^ 0xffffffff) >>> 0).toString(16).padStart(8, "0");
};

const nativeBackboneCoordinateDropTombstoneBytes = (
	files: readonly string[],
): Uint8Array => {
	const body: NativeBackboneCoordinateDropTombstoneBody = {
		format: "peerbit-native-backbone-coordinate-drop",
		version: 1,
		files: [...files],
	};
	return new TextEncoder().encode(
		JSON.stringify({
			...body,
			checksum: nativeBackboneCoordinateDropChecksum(
				nativeBackboneCoordinateDropTombstoneBodyBytes(body),
			),
		} satisfies NativeBackboneCoordinateDropTombstone),
	);
};

const parseNativeBackboneCoordinateDropTombstone = (
	bytes: Uint8Array,
): NativeBackboneCoordinateDropTombstoneBody => {
	let parsed: unknown;
	try {
		parsed = JSON.parse(new TextDecoder().decode(bytes));
	} catch (error) {
		throw new Error("Invalid native backbone drop tombstone JSON", {
			cause: error,
		});
	}
	const candidate = parsed as Partial<NativeBackboneCoordinateDropTombstone>;
	if (
		!candidate ||
		candidate.format !== "peerbit-native-backbone-coordinate-drop" ||
		candidate.version !== 1 ||
		!Array.isArray(candidate.files) ||
		candidate.files.some((name) => typeof name !== "string") ||
		typeof candidate.checksum !== "string"
	) {
		throw new Error("Invalid native backbone drop tombstone");
	}
	const files = candidate.files.map(validateCoordinatePersistenceName);
	if (
		new Set(files).size !== files.length ||
		files.includes(nativeBackboneCoordinateDropTombstoneFile)
	) {
		throw new Error("Invalid native backbone drop tombstone file set");
	}
	const body: NativeBackboneCoordinateDropTombstoneBody = {
		format: "peerbit-native-backbone-coordinate-drop",
		version: 1,
		files,
	};
	if (
		nativeBackboneCoordinateDropChecksum(
			nativeBackboneCoordinateDropTombstoneBodyBytes(body),
		) !== candidate.checksum
	) {
		throw new Error("Native backbone drop tombstone checksum mismatch");
	}
	return body;
};

const concatBytes = (chunks: Uint8Array[]): Uint8Array => {
	const total = chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0);
	const out = new Uint8Array(total);
	let offset = 0;
	for (const chunk of chunks) {
		out.set(chunk, offset);
		offset += chunk.byteLength;
	}
	return out;
};

const copyBytes = (bytes: Uint8Array): Uint8Array => new Uint8Array(bytes);

const rowsToNumbers = (
	resolution: RangeResolution,
	rows: unknown[],
): Array<number | bigint> =>
	rows.map((row) => {
		const value = row as string;
		return resolution === "u64" ? BigInt(value) : Number(value);
	});

const rowsToHashNumberMap = (rows: unknown[]): Map<bigint, string[]> => {
	const out = new Map<bigint, string[]>();
	for (const row of rows) {
		const [hashNumber, hashes] = row as [string, string[]];
		out.set(BigInt(hashNumber), hashes);
	}
	return out;
};

const rowsToSamples = (
	rows: unknown[] | undefined,
): Map<string, NativeBackboneLeaderSample> | undefined => {
	if (!rows) {
		return undefined;
	}
	const out = new Map<string, NativeBackboneLeaderSample>();
	for (const row of rows) {
		const [hash, intersecting] = row as [string, boolean];
		out.set(hash, { intersecting });
	}
	return out;
};

const rowsToRepairDispatchPlan = (
	rows: unknown[],
): NativeBackboneRepairDispatchPlan => {
	const plan: NativeBackboneRepairDispatchPlan = new Map();
	for (const row of rows) {
		const [mode, target, hashes] = row as [string, string, string[]];
		let targets = plan.get(mode);
		if (!targets) {
			targets = new Map();
			plan.set(mode, targets);
		}
		targets.set(target, hashes);
	}
	return plan;
};

// Coordinate plans frequently cross the wasm boundary with many decimal-string
// values while callers typically read only one representation, so the numeric
// and string views are materialized lazily on first access (and cached, so
// repeated reads return the same array instance).
const lazyCoordinatePlan = (
	resolution: RangeResolution,
	hash: string,
	hashNumber: unknown,
	gid: string,
	coordinateRows: unknown[],
	assignedToRangeBoundary: boolean,
	requestedReplicas: number,
): NativeBackboneCoordinatePlan => {
	let hashNumberValue: number | bigint | undefined;
	let coordinates: Array<number | bigint> | undefined;
	let coordinateStrings: string[] | undefined;
	return {
		hash,
		get hashNumber() {
			return (hashNumberValue ??= rowsToNumbers(resolution, [hashNumber])[0]!);
		},
		set hashNumber(value: number | bigint) {
			hashNumberValue = value;
		},
		hashNumberString:
			typeof hashNumber === "string" ? hashNumber : String(hashNumber),
		gid,
		get coordinates() {
			return (coordinates ??= rowsToNumbers(resolution, coordinateRows));
		},
		set coordinates(value: Array<number | bigint>) {
			coordinates = value;
		},
		get coordinateStrings() {
			return (coordinateStrings ??= coordinateRows.map((coordinate) =>
				String(coordinate),
			));
		},
		set coordinateStrings(value: string[]) {
			coordinateStrings = value;
		},
		assignedToRangeBoundary,
		requestedReplicas,
	};
};

const lazyLeaderPlanFromRows = (
	resolution: RangeResolution,
	coordinateRows: unknown[],
	leaderRows: unknown[] | undefined,
): NativeBackboneLeaderPlan => {
	let coordinates: Array<number | bigint> | undefined;
	let coordinateStrings: string[] | undefined;
	return {
		get coordinates() {
			return (coordinates ??= rowsToNumbers(resolution, coordinateRows));
		},
		set coordinates(value: Array<number | bigint>) {
			coordinates = value;
		},
		get coordinateStrings() {
			return (coordinateStrings ??= coordinateRows.map((coordinate) =>
				String(coordinate),
			));
		},
		set coordinateStrings(value: string[] | undefined) {
			coordinateStrings = value;
		},
		leaders: rowsToSamples(leaderRows) ?? new Map(),
	};
};

const appendCoordinatePlanFromRow = (
	resolution: RangeResolution,
	row: unknown[],
): NativeBackboneCoordinatePlan => {
	const [
		hash,
		hashNumber,
		gid,
		coordinateRows,
		assignedToRangeBoundary,
		requestedReplicas,
	] = row as [string, unknown, string, unknown[], boolean, number];
	return lazyCoordinatePlan(
		resolution,
		hash,
		hashNumber,
		gid,
		coordinateRows,
		assignedToRangeBoundary,
		requestedReplicas,
	);
};

const appendCoordinatePlanFromCompactNoNextRow = (
	resolution: RangeResolution,
	hash: string,
	row: unknown[],
): NativeBackboneCoordinatePlan => {
	const [
		hashNumber,
		gid,
		coordinateRows,
		assignedToRangeBoundary,
		requestedReplicas,
	] = row as [unknown, string, unknown[], boolean, number];
	return lazyCoordinatePlan(
		resolution,
		hash,
		hashNumber,
		gid,
		coordinateRows,
		assignedToRangeBoundary,
		requestedReplicas,
	);
};

const documentContextFactsFromRow = (
	row: unknown[] | undefined,
): NativeBackboneDocumentContextFacts | undefined => {
	if (!row) {
		return undefined;
	}
	const [created, modified, head, gid, size] = row as [
		string,
		string,
		string,
		string,
		number,
	];
	return {
		created: BigInt(created),
		modified: BigInt(modified),
		head,
		gid,
		size,
	};
};

const coordinateFieldsFromRow = (
	resolution: RangeResolution,
	row: unknown[],
): NativeBackboneCoordinateFields => {
	const [
		hash,
		hashNumber,
		gid,
		coordinateRows,
		assignedToRangeBoundary,
		requestedReplicas,
		wallTime,
		metaBytes,
	] = row as [
		string,
		unknown,
		string,
		unknown[],
		boolean,
		number,
		string,
		Uint8Array,
	];
	// Extend the lazy plan in place; spreading it would eagerly invoke the
	// memoized getters and defeat the lazy materialization.
	const fields = appendCoordinatePlanFromRow(resolution, [
		hash,
		hashNumber,
		gid,
		coordinateRows,
		assignedToRangeBoundary,
		requestedReplicas,
	]) as NativeBackboneCoordinateFields;
	const wallTimeString =
		typeof wallTime === "string" ? wallTime : String(wallTime);
	let wallTimeValue: bigint | undefined;
	Object.defineProperty(fields, "wallTime", {
		configurable: true,
		enumerable: true,
		get: () => (wallTimeValue ??= BigInt(wallTimeString)),
		set: (value: bigint) => {
			wallTimeValue = value;
		},
	});
	fields.wallTimeString = wallTimeString;
	fields.metaBytes = metaBytes;
	return fields;
};

const appendDeliveryPlanFromRow = (
	row: [
		boolean,
		boolean,
		boolean,
		string[],
		string[],
		string[],
		string[],
		string[],
	],
): NativeBackboneAppendDeliveryPlan => ({
	hasRemoteRecipients: row[0],
	noPeerError: row[1],
	defaultSendSilent: row[2],
	sendTo: row[3],
	ackTo: row[4],
	silentTo: row[5],
	repairTargets: row[6],
	authoritativeRecipients: row[7],
});

const committedEntryFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry => {
	const [hash, metaBytes, byteLength, hashDigestBytes] = row as [
		string,
		Uint8Array | undefined,
		number,
		Uint8Array | undefined,
	];
	return {
		cid: hash,
		hash,
		next: [],
		metaBytes,
		byteLength,
		hashDigestBytes,
	};
};

const committedStorageFactsEntryFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry => {
	if (row.length === 4) {
		return committedEntryFromRow(row);
	}
	const [hash, next, metaBytes, byteLength, hashDigestBytes] = row as [
		string,
		string[],
		Uint8Array | undefined,
		number,
		Uint8Array | undefined,
	];
	return {
		cid: hash,
		hash,
		next,
		metaBytes,
		byteLength,
		hashDigestBytes,
	};
};

const storageFactsEntryFromRow = (
	row: unknown[],
): NativeBackboneStorageBackedEntry => {
	const [bytes, cid, next, byteLength, metaBytes, hashDigestBytes] = row as [
		Uint8Array,
		string,
		string[],
		number,
		Uint8Array | undefined,
		Uint8Array | undefined,
	];
	return {
		cid,
		hash: cid,
		next,
		bytes,
		byteLength,
		metaBytes,
		hashDigestBytes,
	};
};

const trimmedEntryFromRow = (row: unknown): NativeBackboneTrimmedEntry => {
	const [hash, gid, next, type, wallTime, logical, payloadSize, data] = row as [
		string,
		string,
		string[],
		number,
		string,
		number,
		number,
		Uint8Array | undefined,
	];
	return {
		hash,
		gid,
		next,
		type,
		payloadSize,
		data,
		clock: {
			timestamp: {
				wallTime: BigInt(wallTime),
				logical,
			},
		},
	};
};

const trimmedHashFromRow = (row: unknown): string => (row as [string])[0];

const trimmedRowsResult = (
	rows: unknown[],
): {
	readonly trimmed: NativeBackboneTrimmedEntry[];
	readonly trimmedHashes: string[];
} => {
	let trimmed: NativeBackboneTrimmedEntry[] | undefined;
	const trimmedHashes = rows.map(trimmedHashFromRow);
	return {
		get trimmed() {
			return (trimmed ??= rows.map(trimmedEntryFromRow));
		},
		trimmedHashes,
	};
};

const trimmedRowsAndHashesResult = (
	rows: unknown[],
	hashRows?: unknown[],
): {
	readonly trimmed: NativeBackboneTrimmedEntry[];
	readonly trimmedHashes: string[];
} => {
	if (!hashRows) {
		return trimmedRowsResult(rows);
	}
	let trimmed: NativeBackboneTrimmedEntry[] | undefined;
	const trimmedHashes = hashRows as string[];
	return {
		get trimmed() {
			return (trimmed ??= rows.map(trimmedEntryFromRow));
		},
		trimmedHashes,
	};
};

const nativeLogEntryFromTrimRow = (row: unknown): NativeBackboneLogEntry => {
	const entry = trimmedEntryFromRow(row);
	return {
		...entry,
		clock: {
			timestamp: {
				wallTime: entry.clock.timestamp.wallTime,
				logical: entry.clock.timestamp.logical,
			},
		},
	};
};

const headEntryFromRow = (row: unknown) => {
	const [hash, gid, wallTime, logical] = row as [
		string,
		string,
		string,
		number,
	];
	return {
		hash,
		meta: {
			gid,
			clock: { timestamp: { wallTime: BigInt(wallTime), logical } },
		},
	};
};

const joinHeadEntryFromRow = (row: unknown) => {
	const [hash, gid, wallTime, logical, type, next] = row as [
		string,
		string,
		string,
		number,
		number,
		string[],
	];
	return {
		hash,
		meta: {
			gid,
			type,
			next,
			clock: { timestamp: { wallTime: BigInt(wallTime), logical } },
		},
	};
};

const headDataEntryFromRow = (row: unknown) => {
	const [hash, data] = row as [string, Uint8Array | undefined];
	return { hash, meta: { data } };
};

const metadataEntryFromRow = (row: unknown) => {
	if (row == null) {
		return undefined;
	}
	const [hash, gid, data, replicas] = row as [
		string,
		string,
		Uint8Array | undefined,
		number | undefined,
	];
	const entry: {
		hash: string;
		gid: string;
		data?: Uint8Array;
		replicas?: number;
	} = { hash, gid, data };
	if (replicas != null) {
		entry.replicas = replicas;
	}
	return entry;
};

const requestPruneEntryFromRow = (
	row: unknown,
): { hash: string; gid: string; data?: Uint8Array; replicas?: number } => {
	const [hash, gid, replicas, data] = row as [
		string,
		string,
		number | undefined,
		Uint8Array | undefined,
	];
	const entry: {
		hash: string;
		gid: string;
		data?: Uint8Array;
		replicas?: number;
	} = { hash, gid };
	if (replicas != null) {
		entry.replicas = replicas;
	}
	if (data != null) {
		entry.data = data;
	}
	return entry;
};

const storageAppendResultFromRow = (
	resolution: RangeResolution,
	row: unknown[],
): NativeBackboneStorageAppendResult => {
	const [
		entryRow,
		leaderRows,
		isLeader,
		assignedToRangeBoundary,
		coordinateRow,
		trimRows,
		trimHashRows,
		documentTrimmedHeadsProcessed,
		documentPreviousContextRow,
		_trimGidExtension,
		trimGidRows,
	] = row as [
		unknown[],
		unknown[] | undefined,
		boolean,
		boolean,
		unknown[],
		unknown[],
		unknown[] | undefined,
		boolean | undefined,
		unknown[] | undefined,
		undefined,
		string[] | undefined,
	];
	return {
		entry: storageFactsEntryFromRow(entryRow),
		leaders: rowsToSamples(leaderRows),
		isLeader,
		assignedToRangeBoundary,
		coordinate: appendCoordinatePlanFromRow(resolution, coordinateRow),
		...trimmedRowsAndHashesResult(trimRows, trimHashRows),
		trimmedGids:
			trimGidRows ?? (trimRows as unknown[][]).map((trim) => trim[1] as string),
		documentTrimmedHeadsProcessed,
		documentPreviousContext: documentContextFactsFromRow(
			documentPreviousContextRow,
		),
	};
};

const committedStorageAppendResultFromRow = (
	resolution: RangeResolution,
	row: unknown[],
): NativeBackboneAppendResult => {
	const [
		entryRow,
		leaderRows,
		isLeader,
		assignedToRangeBoundary,
		coordinateRow,
		trimRows,
		trimHashRows,
		documentTrimmedHeadsProcessed,
		documentPreviousContextRow,
		_trimGidExtension,
		trimGidRows,
	] = row as [
		unknown[],
		unknown[] | undefined,
		boolean,
		boolean,
		unknown[],
		unknown[],
		unknown[] | undefined,
		boolean | undefined,
		unknown[] | undefined,
		undefined,
		string[] | undefined,
	];
	return {
		entry: committedStorageFactsEntryFromRow(entryRow),
		leaders: rowsToSamples(leaderRows),
		isLeader,
		assignedToRangeBoundary,
		coordinate: appendCoordinatePlanFromRow(resolution, coordinateRow),
		...trimmedRowsAndHashesResult(trimRows, trimHashRows),
		trimmedGids:
			trimGidRows ?? (trimRows as unknown[][]).map((trim) => trim[1] as string),
		documentTrimmedHeadsProcessed,
		documentPreviousContext: documentContextFactsFromRow(
			documentPreviousContextRow,
		),
	};
};

const compactCommittedNoNextStorageAppendResultFromRow = (
	resolution: RangeResolution,
	row: unknown[],
): NativeBackboneAppendResult => {
	const appendedTrimGids =
		row.length >= 12 &&
		row[row.length - 2] === undefined &&
		Array.isArray(row[row.length - 1])
			? (row[row.length - 1] as string[])
			: undefined;
	const baseRow = appendedTrimGids ? row.slice(0, -2) : row;
	const [hash, byteLength, metaBytes, fourth] = baseRow as [
		string,
		number,
		Uint8Array | undefined,
		Uint8Array | unknown[] | string | number,
	];
	const hasDigestRow = fourth instanceof Uint8Array;
	const hashDigestBytes = hasDigestRow ? (fourth as Uint8Array) : undefined;
	const rest = baseRow.slice(hasDigestRow ? 4 : 3);
	const usesNestedCoordinateRow = Array.isArray(rest[0]);
	let coordinate: NativeBackboneCoordinatePlan;
	let leaderRows: unknown[] | undefined;
	let isLeader: boolean;
	let trimHashRows: string[] | undefined;
	let documentTrimmedHeadsProcessed: boolean | undefined;
	let bytes: Uint8Array | undefined;
	if (usesNestedCoordinateRow) {
		const [
			coordinateRow,
			nestedLeaderRows,
			nestedIsLeader,
			nestedTrimHashRows,
			nestedDocumentTrimmedHeadsProcessed,
			nestedBytes,
		] = rest as [
			unknown[],
			unknown[] | undefined,
			boolean,
			string[] | undefined,
			boolean | undefined,
			Uint8Array | undefined,
		];
		coordinate = appendCoordinatePlanFromRow(resolution, coordinateRow);
		leaderRows = nestedLeaderRows;
		isLeader = nestedIsLeader;
		trimHashRows = nestedTrimHashRows;
		documentTrimmedHeadsProcessed = nestedDocumentTrimmedHeadsProcessed;
		bytes = nestedBytes instanceof Uint8Array ? nestedBytes : undefined;
	} else {
		const [
			hashNumber,
			gid,
			coordinateRows,
			assignedToRangeBoundary,
			requestedReplicas,
			flatLeaderRows,
			flatIsLeader,
			flatTrimHashRows,
			flatDocumentTrimmedHeadsProcessed,
			flatBytes,
		] = rest as [
			unknown,
			string,
			unknown[],
			boolean,
			number,
			unknown[] | undefined,
			boolean,
			string[] | undefined,
			boolean | undefined,
			Uint8Array | undefined,
		];
		coordinate = appendCoordinatePlanFromCompactNoNextRow(resolution, hash, [
			hashNumber,
			gid,
			coordinateRows,
			assignedToRangeBoundary,
			requestedReplicas,
		]);
		leaderRows = flatLeaderRows;
		isLeader = flatIsLeader;
		trimHashRows = flatTrimHashRows;
		documentTrimmedHeadsProcessed = flatDocumentTrimmedHeadsProcessed;
		bytes = flatBytes instanceof Uint8Array ? flatBytes : undefined;
	}
	return {
		entry: {
			cid: hash,
			hash,
			next: [],
			bytes,
			metaBytes,
			byteLength,
			hashDigestBytes,
		},
		leaders: rowsToSamples(leaderRows),
		isLeader,
		assignedToRangeBoundary: coordinate.assignedToRangeBoundary,
		coordinate,
		trimmed: [],
		trimmedHashes: trimHashRows ?? [],
		trimmedGids: appendedTrimGids,
		documentTrimmedHeadsProcessed,
	};
};

const compactCommittedLatestStorageAppendResultFromRow = (
	resolution: RangeResolution,
	row: unknown[],
): NativeBackboneAppendResult => {
	const appendedTrimGids =
		row.length >= 13 &&
		row[row.length - 2] === undefined &&
		Array.isArray(row[row.length - 1])
			? (row[row.length - 1] as string[])
			: undefined;
	const baseRow = appendedTrimGids ? row.slice(0, -2) : row;
	const [
		hash,
		byteLength,
		metaBytes,
		fourth,
		fifth,
		sixth,
		seventh,
		eighth,
		ninth,
		tenth,
		eleventh,
		twelfth,
	] = baseRow as [
		string,
		number,
		Uint8Array | undefined,
		Uint8Array | string[],
		string[] | unknown[],
		unknown[] | undefined,
		unknown[] | boolean,
		boolean | string[] | undefined,
		string[] | boolean | undefined,
		boolean | unknown[] | undefined,
		unknown[] | undefined,
		Uint8Array | undefined,
	];
	const hasDigestRow = fourth instanceof Uint8Array;
	const hashDigestBytes = hasDigestRow ? fourth : undefined;
	const next = (hasDigestRow ? fifth : fourth) as string[];
	const coordinateRow = (hasDigestRow ? sixth : fifth) as unknown[];
	const leaderRows = (hasDigestRow ? seventh : sixth) as unknown[] | undefined;
	const isLeader = (hasDigestRow ? eighth : seventh) as boolean;
	const trimHashRows = (hasDigestRow ? ninth : eighth) as string[] | undefined;
	const documentTrimmedHeadsProcessed = (hasDigestRow ? tenth : ninth) as
		| boolean
		| undefined;
	const documentPreviousContextRow = (hasDigestRow ? eleventh : tenth) as
		| unknown[]
		| undefined;
	const bytes = (hasDigestRow ? twelfth : eleventh) as Uint8Array | undefined;
	const coordinate = appendCoordinatePlanFromRow(resolution, coordinateRow);
	return {
		entry: {
			cid: hash,
			hash,
			next,
			bytes: bytes instanceof Uint8Array ? bytes : undefined,
			metaBytes,
			byteLength,
			hashDigestBytes,
		},
		leaders: rowsToSamples(leaderRows),
		isLeader,
		assignedToRangeBoundary: coordinate.assignedToRangeBoundary,
		coordinate,
		trimmed: [],
		trimmedHashes: trimHashRows ?? [],
		trimmedGids: appendedTrimGids,
		documentTrimmedHeadsProcessed,
		documentPreviousContext: documentContextFactsFromRow(
			documentPreviousContextRow,
		),
	};
};

const preparedCommitFactsFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry & {
	trimmedEntries?: NativeBackboneLogEntry[];
} => {
	const isTrimRow =
		Array.isArray(row) &&
		row.length === 2 &&
		Array.isArray(row[0]) &&
		Array.isArray(row[1]);
	const entryRow = (isTrimRow ? row[0] : row) as unknown[];
	const prepared = committedStorageFactsEntryFromRow(entryRow);
	if (isTrimRow) {
		return {
			...prepared,
			trimmedEntries: (row[1] as unknown[]).map(nativeLogEntryFromTrimRow),
		};
	}
	return prepared;
};

const preparedCommitFactsWithTrimRefsFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry & {
	trimmedEntryHashes: string[];
	trimmedEntryGids: string[];
} => {
	const prepared = committedStorageFactsEntryFromRow(row[0] as unknown[]);
	return {
		...prepared,
		trimmedEntryHashes: row[1] as string[],
		trimmedEntryGids: row[2] as string[],
	};
};

const preparedCommitFactsWithLatestDocumentContextFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry & {
	trimmedEntryHashes?: string[];
	documentTrimmedHeadsProcessed?: boolean;
	documentPreviousContext?: NativeBackboneDocumentContextFacts;
} => {
	const [entryRow, trimHashRows, documentTrimmedHeadsProcessed, contextRow] =
		row as [
			unknown[],
			string[] | undefined,
			boolean | undefined,
			unknown[] | undefined,
		];
	return {
		...committedStorageFactsEntryFromRow(entryRow),
		trimmedEntryHashes: trimHashRows ?? [],
		documentTrimmedHeadsProcessed,
		documentPreviousContext: documentContextFactsFromRow(contextRow),
	};
};

const preparedCommitFactsWithLatestDocumentContextAndTrimRefsFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry & {
	trimmedEntryHashes: string[];
	trimmedEntryGids: string[];
	documentTrimmedHeadsProcessed?: boolean;
	documentPreviousContext?: NativeBackboneDocumentContextFacts;
} => {
	const [
		entryRow,
		trimHashRows,
		trimGidRows,
		documentTrimmedHeadsProcessed,
		contextRow,
	] = row as [
		unknown[],
		string[],
		string[],
		boolean | undefined,
		unknown[] | undefined,
	];
	return {
		...committedStorageFactsEntryFromRow(entryRow),
		trimmedEntryHashes: trimHashRows,
		trimmedEntryGids: trimGidRows,
		documentTrimmedHeadsProcessed,
		documentPreviousContext: documentContextFactsFromRow(contextRow),
	};
};

const compactPreparedCommitFactsBaseFromRow = (
	row: unknown[],
): { entry: NativeBackboneCommittedEntry; trimRowOffset: number } => {
	const [hash, byteLength, metaBytes, fourth] = row as [
		string,
		number,
		Uint8Array | undefined,
		Uint8Array | string[] | undefined,
	];
	const hasDigestRow = fourth instanceof Uint8Array;
	return {
		entry: {
			cid: hash,
			hash,
			next: [],
			metaBytes,
			byteLength,
			hashDigestBytes: hasDigestRow ? fourth : undefined,
		},
		trimRowOffset: hasDigestRow ? 4 : 3,
	};
};

const compactPreparedCommitFactsWithTrimHashesFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry & {
	trimmedEntryHashes?: string[];
	documentTrimmedHeadsProcessed?: boolean;
} => {
	const { entry, trimRowOffset } = compactPreparedCommitFactsBaseFromRow(row);
	const trimHashRows = row[trimRowOffset] as string[] | undefined;
	const documentTrimmedHeadsProcessed = row[trimRowOffset + 1] as
		| boolean
		| undefined;
	return {
		...entry,
		trimmedEntryHashes: trimHashRows ?? [],
		documentTrimmedHeadsProcessed,
	};
};

const compactPreparedCommitFactsWithTrimRefsFromRow = (
	row: unknown[],
): NativeBackboneCommittedEntry & {
	trimmedEntryHashes: string[];
	trimmedEntryGids: string[];
	documentTrimmedHeadsProcessed?: boolean;
} => {
	const { entry, trimRowOffset } = compactPreparedCommitFactsBaseFromRow(row);
	const trimHashRows = row[trimRowOffset] as string[];
	const trimGidRows = row[trimRowOffset + 1] as string[];
	const documentTrimmedHeadsProcessed = row[trimRowOffset + 2] as
		| boolean
		| undefined;
	return {
		...entry,
		trimmedEntryHashes: trimHashRows,
		trimmedEntryGids: trimGidRows,
		documentTrimmedHeadsProcessed,
	};
};

const nativeLogCommitEntryColumns = (
	entries: NativeBackboneLogCommitEntry[],
) => {
	const hashes = new Array<string>(entries.length);
	const blockBytes = new Array<Uint8Array>(entries.length);
	const gids = new Array<string>(entries.length);
	const nexts = new Array<string[]>(entries.length);
	const entryTypes = new Uint8Array(entries.length);
	const wallTimes = new BigUint64Array(entries.length);
	const logicals = new Uint32Array(entries.length);
	const payloadSizes = new Uint32Array(entries.length);
	const heads = new Uint8Array(entries.length);
	const datas = new Array<Uint8Array | undefined>(entries.length);
	for (let i = 0; i < entries.length; i++) {
		const entry = entries[i]!;
		hashes[i] = entry.hash;
		blockBytes[i] = entry.bytes;
		gids[i] = entry.gid;
		nexts[i] = entry.next;
		entryTypes[i] = entry.type;
		wallTimes[i] = BigInt(entry.clock.timestamp.wallTime);
		logicals[i] = entry.clock.timestamp.logical ?? 0;
		payloadSizes[i] = entry.payloadSize ?? 0;
		heads[i] = (entry.head ?? true) ? 1 : 0;
		datas[i] = entry.data;
	}
	return {
		hashes,
		blockBytes,
		gids,
		nexts,
		entryTypes,
		wallTimes,
		logicals,
		payloadSizes,
		heads,
		datas,
	};
};

const validateNativeBackboneCoordinateCommitColumns = (
	columns: NativeBackboneCoordinateCommitColumns,
): void => {
	const length = columns.hashes.length;
	if (
		columns.gids.length !== length ||
		columns.nextHashBatches.length !== length ||
		columns.assignedToRangeBoundaries.length !== length
	) {
		throw new Error("Expected equal native coordinate commit column lengths");
	}
	if (
		columns.hashNumberValues ||
		columns.coordinateCounts ||
		columns.coordinateValues
	) {
		if (
			!columns.hashNumberValues ||
			!columns.coordinateCounts ||
			!columns.coordinateValues ||
			columns.hashNumberValues.length !== length ||
			columns.coordinateCounts.length !== length
		) {
			throw new Error(
				"Expected equal native coordinate numeric column lengths",
			);
		}
		let coordinateCount = 0;
		for (const count of columns.coordinateCounts) {
			coordinateCount += count;
		}
		if (coordinateCount !== columns.coordinateValues.length) {
			throw new Error("Expected equal native coordinate value lengths");
		}
	}
	if (
		columns.requestedReplicaValues &&
		columns.requestedReplicaValues.length !== length
	) {
		throw new Error("Expected equal native coordinate replica column lengths");
	}
	if (
		columns.hashNumbers ||
		columns.coordinateBatches ||
		columns.requestedReplicas
	) {
		if (
			!columns.hashNumbers ||
			!columns.coordinateBatches ||
			!columns.requestedReplicas ||
			columns.hashNumbers.length !== length ||
			columns.coordinateBatches.length !== length ||
			columns.requestedReplicas.length !== length
		) {
			throw new Error("Expected equal native coordinate string column lengths");
		}
	}
};

const emptyNativeBackboneCoordinateCommitColumns =
	(): NativeBackboneCoordinateCommitColumns => ({
		hashes: [],
		gids: [],
		nextHashBatches: [],
		assignedToRangeBoundaries: new Uint8Array(0),
		hashNumberValues: new BigUint64Array(0),
		coordinateCounts: new Uint32Array(0),
		coordinateValues: new BigUint64Array(0),
		requestedReplicaValues: new Uint32Array(0),
	});

const hasNativeBackboneNumericCoordinateCommitColumns = (
	columns: NativeBackboneCoordinateCommitColumns,
): columns is NativeBackboneCoordinateCommitColumns &
	Required<
		Pick<
			NativeBackboneCoordinateCommitColumns,
			| "hashNumberValues"
			| "coordinateCounts"
			| "coordinateValues"
			| "requestedReplicaValues"
		>
	> =>
	!!columns.hashNumberValues &&
	!!columns.coordinateCounts &&
	!!columns.coordinateValues &&
	!!columns.requestedReplicaValues;

const nativeBackboneCoordinateCommitStringColumns = (
	columns: NativeBackboneCoordinateCommitColumns,
): Required<
	Pick<
		NativeBackboneCoordinateCommitColumns,
		"hashNumbers" | "coordinateBatches" | "requestedReplicas"
	>
> => {
	if (
		columns.hashNumbers &&
		columns.coordinateBatches &&
		columns.requestedReplicas
	) {
		return {
			hashNumbers: columns.hashNumbers,
			coordinateBatches: columns.coordinateBatches,
			requestedReplicas: columns.requestedReplicas,
		};
	}
	if (!hasNativeBackboneNumericCoordinateCommitColumns(columns)) {
		throw new Error("Missing native coordinate commit columns");
	}
	const hashNumbers = Array.from(columns.hashNumberValues, (value) =>
		value.toString(),
	);
	const coordinateBatches = new Array<string[]>(columns.hashes.length);
	let coordinateOffset = 0;
	for (let i = 0; i < columns.hashes.length; i++) {
		const count = columns.coordinateCounts[i]!;
		const coordinates = new Array<string>(count);
		for (let j = 0; j < count; j++) {
			coordinates[j] = columns.coordinateValues[coordinateOffset++]!.toString();
		}
		coordinateBatches[i] = coordinates;
	}
	return {
		hashNumbers,
		coordinateBatches,
		requestedReplicas: Array.from(columns.requestedReplicaValues),
	};
};

const rawReceivePreparedFactsFromRow = ([
	cid,
	hashDigestBytes,
	byteLength,
	clockId,
	wallTime,
	logical,
	gid,
	next,
	type,
	metaBytes,
	metaData,
	payloadByteLength,
	signatureVerified,
	requestedReplicas,
	hashNumber,
]: NativeBackboneRawReceivePreparedFactsRow): NativeBackboneRawReceivePreparedFacts => ({
	cid,
	hashDigestBytes,
	byteLength,
	clockId,
	wallTime: BigInt(wallTime),
	logical,
	gid,
	next,
	type,
	metaBytes,
	metaData,
	payloadByteLength,
	signatureVerified,
	requestedReplicas,
	hashNumber,
});

const rawReceivePreparedFactsFromColumns = ([
	cids,
	hashDigestBytes,
	byteLengths,
	clockIds,
	wallTimes,
	logicals,
	gids,
	nexts,
	types,
	metaBytes,
	metaDatas,
	payloadByteLengths,
	signatureVerified,
	requestedReplicas,
	hashNumbers,
]: NativeBackboneRawReceivePreparedFactsColumns): NativeBackboneRawReceivePreparedFacts[] => {
	const length = cids.length;
	if (
		hashDigestBytes.length !== length ||
		byteLengths.length !== length ||
		clockIds.length !== length ||
		wallTimes.length !== length ||
		logicals.length !== length ||
		gids.length !== length ||
		nexts.length !== length ||
		types.length !== length ||
		metaBytes.length !== length ||
		metaDatas.length !== length ||
		payloadByteLengths.length !== length ||
		signatureVerified.length !== length ||
		requestedReplicas.length !== length ||
		hashNumbers.length !== length
	) {
		throw new Error("Expected equal raw receive prepared column lengths");
	}
	const out = new Array<NativeBackboneRawReceivePreparedFacts>(length);
	for (let i = 0; i < length; i++) {
		out[i] = {
			cid: cids[i]!,
			hashDigestBytes:
				hashDigestBytes[i] ?? cidifyString(cids[i]!).multihash.digest,
			byteLength: byteLengths[i]!,
			clockId: clockIds[i]!,
			wallTime: wallTimes[i]!,
			logical: logicals[i]!,
			gid: gids[i]!,
			next: nexts[i]!,
			type: types[i]!,
			metaBytes: metaBytes[i]!,
			metaData: metaDatas[i],
			payloadByteLength: payloadByteLengths[i]!,
			signatureVerified: signatureVerified[i] !== 0,
			requestedReplicas:
				requestedReplicas[i] && requestedReplicas[i] > 0
					? requestedReplicas[i]
					: undefined,
			hashNumber: hashNumbers[i] == null ? undefined : String(hashNumbers[i]),
		};
	}
	return out;
};

const rawReceiveGroupPlanFromRow = ([
	gid,
	hashes,
	requestedReplicas,
	latestHash,
	maxReplicasFromHead,
	maxReplicasFromNewEntries,
	maxMaxReplicas,
]: NativeBackboneRawReceiveGroupPlanRow): NativeBackboneRawReceiveGroupPlan => ({
	gid,
	hashes,
	requestedReplicas: Array.from(requestedReplicas),
	latestHash,
	maxReplicasFromHead,
	maxReplicasFromNewEntries,
	maxMaxReplicas,
});

const rawReceiveGroupIndexPlanFromRow = ([
	gid,
	indexes,
	requestedReplicas,
	latestIndex,
	maxReplicasFromHead,
	maxReplicasFromNewEntries,
	maxMaxReplicas,
]: NativeBackboneRawReceiveGroupIndexPlanRow): NativeBackboneRawReceiveGroupIndexPlan => ({
	gid,
	indexes,
	requestedReplicas: Array.from(requestedReplicas),
	latestIndex,
	maxReplicasFromHead,
	maxReplicasFromNewEntries,
	maxMaxReplicas,
});

const rawReceiveGroupLeaderPlanFromRow = (
	resolution: "u32" | "u64",
	[
		gid,
		indexes,
		requestedReplicas,
		latestIndex,
		maxReplicasFromHead,
		maxReplicasFromNewEntries,
		maxMaxReplicas,
		coordinateRows,
		leaderRows,
	]: NativeBackboneRawReceiveGroupLeaderPlanRow,
): NativeBackboneRawReceiveGroupLeaderPlan => {
	let coordinates: Array<number | bigint> | undefined;
	let coordinateStrings: string[] | undefined;
	return {
		gid,
		indexes,
		requestedReplicas: Array.from(requestedReplicas),
		latestIndex,
		maxReplicasFromHead,
		maxReplicasFromNewEntries,
		maxMaxReplicas,
		get coordinates() {
			return (coordinates ??= rowsToNumbers(resolution, coordinateRows));
		},
		set coordinates(value: Array<number | bigint>) {
			coordinates = value;
		},
		get coordinateStrings() {
			return (coordinateStrings ??= coordinateRows.map((coordinate) =>
				String(coordinate),
			));
		},
		set coordinateStrings(value: string[] | undefined) {
			coordinateStrings = value;
		},
		leaders: rowsToSamples(leaderRows) ?? new Map(),
	};
};

const rawReceiveGroupAssignmentPlanFromRow = (
	resolution: "u32" | "u64",
	[
		gid,
		indexes,
		requestedReplicas,
		latestIndex,
		maxReplicasFromHead,
		maxReplicasFromNewEntries,
		maxMaxReplicas,
		coordinateRows,
		isLeader,
		fromIsLeader,
		assignedToRangeBoundary,
	]: NativeBackboneRawReceiveGroupAssignmentPlanRow,
): NativeBackboneRawReceiveGroupAssignmentPlan => {
	let coordinates: Array<number | bigint> | undefined;
	let coordinateStrings: string[] | undefined;
	return {
		gid,
		indexes,
		requestedReplicas: Array.from(requestedReplicas),
		latestIndex,
		maxReplicasFromHead,
		maxReplicasFromNewEntries,
		maxMaxReplicas,
		get coordinates() {
			return (coordinates ??= rowsToNumbers(resolution, coordinateRows));
		},
		set coordinates(value: Array<number | bigint>) {
			coordinates = value;
		},
		get coordinateStrings() {
			return (coordinateStrings ??= coordinateRows.map((coordinate) =>
				String(coordinate),
			));
		},
		set coordinateStrings(value: string[]) {
			coordinateStrings = value;
		},
		isLeader,
		fromIsLeader,
		assignedToRangeBoundary,
	};
};

const rawReceiveSelectionFromRow = (
	resolution: "u32" | "u64",
	[
		retainedHashes,
		droppedHashes,
		groupCount,
		plannedHashCount,
		usedNativeFastDropPlan,
		usedLeaderSamplePlans,
		retainedGroupLeaderPlanRows,
		retainedIndexes,
		droppedIndexes,
	]: NativeBackboneRawReceiveSelectionRow,
): NativeBackboneRawReceiveSelectionPlan => {
	const plan: NativeBackboneRawReceiveSelectionPlan = {
		retainedHashes,
		droppedHashes,
		groupCount,
		plannedHashCount,
		usedNativeFastDropPlan,
		usedLeaderSamplePlans,
	};
	if (retainedIndexes) {
		plan.retainedIndexes = retainedIndexes;
	}
	if (droppedIndexes) {
		plan.droppedIndexes = droppedIndexes;
	}
	if (retainedGroupLeaderPlanRows) {
		plan.retainedGroupLeaderPlans = retainedGroupLeaderPlanRows.map((row) =>
			rawReceiveGroupLeaderPlanFromRow(resolution, row),
		);
	}
	return plan;
};

class NativeBackboneLogGraph {
	constructor(
		private readonly native: NativePeerbitBackboneHandle,
		private readonly options?: NativeBackboneLogGraphOptions,
	) {}

	get length(): number {
		return this.native.log_len();
	}

	has(hash: string): boolean {
		return this.native.has_log_entry(hash);
	}

	hasMany(hashes: Iterable<string>): Set<string> {
		return new Set(this.native.graph_has_many([...hashes]));
	}

	put(entry: NativeBackboneLogEntry): void {
		this.native.graph_put(
			entry.hash,
			entry.gid,
			entry.next,
			entry.type,
			BigInt(entry.clock.timestamp.wallTime),
			entry.clock.timestamp.logical ?? 0,
			entry.payloadSize ?? 0,
			entry.head ?? true,
			entry.data,
		);
	}

	putBatch(entries: NativeBackboneLogEntry[]): void {
		if (entries.length === 0) {
			return;
		}
		const hashes = new Array<string>(entries.length);
		const gids = new Array<string>(entries.length);
		const nexts = new Array<string[]>(entries.length);
		const entryTypes = new Uint8Array(entries.length);
		const wallTimes = new BigUint64Array(entries.length);
		const logicals = new Uint32Array(entries.length);
		const payloadSizes = new Uint32Array(entries.length);
		const heads = new Uint8Array(entries.length);
		const datas = new Array<Uint8Array | undefined>(entries.length);
		for (let i = 0; i < entries.length; i++) {
			const entry = entries[i]!;
			hashes[i] = entry.hash;
			gids[i] = entry.gid;
			nexts[i] = entry.next;
			entryTypes[i] = entry.type;
			wallTimes[i] = BigInt(entry.clock.timestamp.wallTime);
			logicals[i] = entry.clock.timestamp.logical ?? 0;
			payloadSizes[i] = entry.payloadSize ?? 0;
			heads[i] = (entry.head ?? true) ? 1 : 0;
			datas[i] = entry.data;
		}
		this.native.graph_put_batch(
			hashes,
			gids,
			nexts,
			entryTypes,
			wallTimes,
			logicals,
			payloadSizes,
			heads,
			datas,
		);
	}

	putAppendChain(entries: NativeBackboneLogEntry[]): void {
		if (entries.length === 0) {
			return;
		}
		const first = entries[0]!;
		const hashes = new Array<string>(entries.length);
		const wallTimes = new BigUint64Array(entries.length);
		const logicals = new Uint32Array(entries.length);
		const payloadSizes = new Uint32Array(entries.length);
		const datas = new Array<Uint8Array | undefined>(entries.length);
		for (let i = 0; i < entries.length; i++) {
			const entry = entries[i]!;
			hashes[i] = entry.hash;
			wallTimes[i] = BigInt(entry.clock.timestamp.wallTime);
			logicals[i] = entry.clock.timestamp.logical ?? 0;
			payloadSizes[i] = entry.payloadSize ?? 0;
			datas[i] = entry.data;
		}
		this.native.graph_put_append_chain(
			hashes,
			first.gid,
			first.next,
			first.type,
			wallTimes,
			logicals,
			payloadSizes,
			datas,
		);
	}

	commitBlocksAndGraphBatch(entries: NativeBackboneLogCommitEntry[]): void {
		if (entries.length === 0) {
			return;
		}
		const columns = nativeLogCommitEntryColumns(entries);
		this.native.commit_log_blocks_and_graph_batch(
			columns.hashes,
			columns.blockBytes,
			columns.gids,
			columns.nexts,
			columns.entryTypes,
			columns.wallTimes,
			columns.logicals,
			columns.payloadSizes,
			columns.heads,
			columns.datas,
		);
	}

	commitBlocksGraphAndCoordinatesBatch(
		entries: NativeBackboneLogCommitEntry[],
		coordinates: NativeBackboneCoordinateCommitColumns,
	): void {
		if (entries.length === 0) {
			return;
		}
		validateNativeBackboneCoordinateCommitColumns(coordinates);
		const coordinateStringColumns =
			nativeBackboneCoordinateCommitStringColumns(coordinates);
		const columns = nativeLogCommitEntryColumns(entries);
		this.native.commit_log_blocks_graph_and_coordinates_batch(
			columns.hashes,
			columns.blockBytes,
			columns.gids,
			columns.nexts,
			columns.entryTypes,
			columns.wallTimes,
			columns.logicals,
			columns.payloadSizes,
			columns.heads,
			columns.datas,
			coordinates.hashes,
			coordinates.gids,
			coordinateStringColumns.hashNumbers,
			coordinateStringColumns.coordinateBatches,
			coordinates.nextHashBatches,
			coordinates.assignedToRangeBoundaries,
			coordinateStringColumns.requestedReplicas,
		);
	}

	commitPreparedRawReceiveBatch(
		hashes: string[],
		headFlags: NativeBackboneHeadFlags,
		coordinates?: NativeBackboneCoordinateCommitColumns,
	): boolean {
		if (hashes.length === 0) {
			return true;
		}
		if (hashes.length !== headFlags.length) {
			throw new Error("Expected equal raw receive hash and head lengths");
		}
		const coordinateColumns =
			coordinates ?? emptyNativeBackboneCoordinateCommitColumns();
		validateNativeBackboneCoordinateCommitColumns(coordinateColumns);
		if (
			this.native.commit_prepared_raw_receive_batch_u64 &&
			hasNativeBackboneNumericCoordinateCommitColumns(coordinateColumns)
		) {
			return this.native.commit_prepared_raw_receive_batch_u64(
				hashes,
				nativeBackboneHeadFlagsToBytes(headFlags),
				coordinateColumns.hashes,
				coordinateColumns.gids,
				coordinateColumns.hashNumberValues,
				coordinateColumns.coordinateCounts,
				coordinateColumns.coordinateValues,
				coordinateColumns.nextHashBatches,
				coordinateColumns.assignedToRangeBoundaries,
				coordinateColumns.requestedReplicaValues,
			);
		}
		const coordinateStringColumns =
			nativeBackboneCoordinateCommitStringColumns(coordinateColumns);
		return this.native.commit_prepared_raw_receive_batch(
			hashes,
			nativeBackboneHeadFlagsToBytes(headFlags),
			coordinateColumns.hashes,
			coordinateColumns.gids,
			coordinateStringColumns.hashNumbers,
			coordinateStringColumns.coordinateBatches,
			coordinateColumns.nextHashBatches,
			coordinateColumns.assignedToRangeBoundaries,
			coordinateStringColumns.requestedReplicas,
		);
	}

	commitPreparedRawReceiveJoinBatch(
		hashes: string[],
		headFlags: NativeBackboneHeadFlags,
		coordinates?: NativeBackboneCoordinateCommitColumns,
	): boolean | undefined {
		if (hashes.length === 0) {
			return true;
		}
		if (hashes.length !== headFlags.length) {
			throw new Error("Expected equal raw receive hash and head lengths");
		}
		if (!this.native.commit_prepared_raw_receive_join_batch) {
			return undefined;
		}
		const coordinateColumns =
			coordinates ?? emptyNativeBackboneCoordinateCommitColumns();
		validateNativeBackboneCoordinateCommitColumns(coordinateColumns);
		if (
			this.native.commit_prepared_raw_receive_join_batch_u64 &&
			hasNativeBackboneNumericCoordinateCommitColumns(coordinateColumns)
		) {
			return this.native.commit_prepared_raw_receive_join_batch_u64(
				hashes,
				nativeBackboneHeadFlagsToBytes(headFlags),
				coordinateColumns.hashes,
				coordinateColumns.gids,
				coordinateColumns.hashNumberValues,
				coordinateColumns.coordinateCounts,
				coordinateColumns.coordinateValues,
				coordinateColumns.nextHashBatches,
				coordinateColumns.assignedToRangeBoundaries,
				coordinateColumns.requestedReplicaValues,
			);
		}
		const coordinateStringColumns =
			nativeBackboneCoordinateCommitStringColumns(coordinateColumns);
		return this.native.commit_prepared_raw_receive_join_batch(
			hashes,
			nativeBackboneHeadFlagsToBytes(headFlags),
			coordinateColumns.hashes,
			coordinateColumns.gids,
			coordinateStringColumns.hashNumbers,
			coordinateStringColumns.coordinateBatches,
			coordinateColumns.nextHashBatches,
			coordinateColumns.assignedToRangeBoundaries,
			coordinateStringColumns.requestedReplicas,
		);
	}

	commitVerifiedPreparedRawReceiveJoinBatch(
		hashes: string[],
		headFlags: NativeBackboneHeadFlags,
		verifyHashes: string[],
		coordinates?: NativeBackboneCoordinateCommitColumns,
	): boolean | undefined {
		if (hashes.length === 0) {
			return true;
		}
		if (hashes.length !== headFlags.length) {
			throw new Error("Expected equal raw receive hash and head lengths");
		}
		if (!this.native.commit_verified_prepared_raw_receive_join_batch) {
			return undefined;
		}
		const coordinateColumns =
			coordinates ?? emptyNativeBackboneCoordinateCommitColumns();
		validateNativeBackboneCoordinateCommitColumns(coordinateColumns);
		if (
			this.native.commit_verified_prepared_raw_receive_join_batch_u64 &&
			hasNativeBackboneNumericCoordinateCommitColumns(coordinateColumns)
		) {
			return this.native.commit_verified_prepared_raw_receive_join_batch_u64(
				hashes,
				nativeBackboneHeadFlagsToBytes(headFlags),
				verifyHashes,
				coordinateColumns.hashes,
				coordinateColumns.gids,
				coordinateColumns.hashNumberValues,
				coordinateColumns.coordinateCounts,
				coordinateColumns.coordinateValues,
				coordinateColumns.nextHashBatches,
				coordinateColumns.assignedToRangeBoundaries,
				coordinateColumns.requestedReplicaValues,
			);
		}
		const coordinateStringColumns =
			nativeBackboneCoordinateCommitStringColumns(coordinateColumns);
		return this.native.commit_verified_prepared_raw_receive_join_batch(
			hashes,
			nativeBackboneHeadFlagsToBytes(headFlags),
			verifyHashes,
			coordinateColumns.hashes,
			coordinateColumns.gids,
			coordinateStringColumns.hashNumbers,
			coordinateStringColumns.coordinateBatches,
			coordinateColumns.nextHashBatches,
			coordinateColumns.assignedToRangeBoundaries,
			coordinateStringColumns.requestedReplicas,
		);
	}

	commitVerifiedAllPreparedRawReceiveJoinBatch(
		hashes: string[],
		headFlags: NativeBackboneHeadFlags,
		coordinates?: NativeBackboneCoordinateCommitColumns,
	): boolean | undefined {
		if (hashes.length === 0) {
			return true;
		}
		if (hashes.length !== headFlags.length) {
			throw new Error("Expected equal raw receive hash and head lengths");
		}
		if (!this.native.commit_verified_all_prepared_raw_receive_join_batch) {
			return undefined;
		}
		const coordinateColumns =
			coordinates ?? emptyNativeBackboneCoordinateCommitColumns();
		validateNativeBackboneCoordinateCommitColumns(coordinateColumns);
		if (
			this.native.commit_verified_all_prepared_raw_receive_join_batch_u64 &&
			hasNativeBackboneNumericCoordinateCommitColumns(coordinateColumns)
		) {
			return this.native.commit_verified_all_prepared_raw_receive_join_batch_u64(
				hashes,
				nativeBackboneHeadFlagsToBytes(headFlags),
				coordinateColumns.hashes,
				coordinateColumns.gids,
				coordinateColumns.hashNumberValues,
				coordinateColumns.coordinateCounts,
				coordinateColumns.coordinateValues,
				coordinateColumns.nextHashBatches,
				coordinateColumns.assignedToRangeBoundaries,
				coordinateColumns.requestedReplicaValues,
			);
		}
		const coordinateStringColumns =
			nativeBackboneCoordinateCommitStringColumns(coordinateColumns);
		return this.native.commit_verified_all_prepared_raw_receive_join_batch(
			hashes,
			nativeBackboneHeadFlagsToBytes(headFlags),
			coordinateColumns.hashes,
			coordinateColumns.gids,
			coordinateStringColumns.hashNumbers,
			coordinateStringColumns.coordinateBatches,
			coordinateColumns.nextHashBatches,
			coordinateColumns.assignedToRangeBoundaries,
			coordinateStringColumns.requestedReplicas,
		);
	}

	clearPreparedRawReceiveEntries(hashes: Iterable<string>): number {
		return this.native.clear_prepared_raw_receive_entries(
			iterableToArray(hashes),
		);
	}

	verifyPreparedRawReceiveEntries(
		hashes: Iterable<string>,
	): boolean[] | undefined {
		const normalized = iterableToArray(hashes);
		if (normalized.length === 0) {
			return [];
		}
		const verified =
			this.native.verify_prepared_raw_receive_entries?.(normalized);
		return verified ? Array.from(verified, (value) => value !== 0) : undefined;
	}

	prepareEntryV0PlainEntryCommit(
		input: {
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
			resolveTrimmedEntries?: boolean;
			includeMaterializationBytes?: boolean;
			includeAppendFactsBytes?: boolean;
			trimLengthTo?: number;
			documentIndex?: {
				key: string;
				valuePrefixBytes?: Uint8Array;
				projection?: {
					encodedDocument: Uint8Array;
					plan: NativeBackboneSimpleDocumentProjectionPlan;
					signer?: Uint8Array;
				};
				existingCreated?: bigint | number | string;
				byteElementIndexLimit?: number;
				deleteTrimmedHeads?: boolean;
				useLatestContext?: boolean;
			};
		},
		_blockStore: unknown,
	):
		| (NativeBackboneCommittedEntry & {
				trimmedEntries?: NativeBackboneLogEntry[];
				trimmedEntryHashes?: string[];
				trimmedEntryGids?: string[];
				documentTrimmedHeadsProcessed?: boolean;
				documentPreviousContext?: NativeBackboneDocumentContextFacts;
		  })
		| undefined {
		if (this.options?.commitBlocks === false) {
			return undefined;
		}
		if (
			input.includeMaterializationBytes !== false ||
			input.includeAppendFactsBytes !== true
		) {
			return undefined;
		}
		const wallTime = BigInt(input.wallTime);
		const logical = input.logical ?? 0;
		const entryType = input.type ?? 0;
		const hasNoNext = input.next == null || input.next.length === 0;
		const documentIndex = input.documentIndex;
		const documentIndexArgs = nativeDocumentIndexArgs(documentIndex);
		const projection = documentIndex?.projection;
		if (
			!documentIndexArgs &&
			input.resolveTrimmedEntries === false &&
			input.trimLengthTo != null &&
			this.native.prepare_plain_entry_commit_facts_trim_refs
		) {
			return preparedCommitFactsWithTrimRefsFromRow(
				this.native.prepare_plain_entry_commit_facts_trim_refs(
					wallTime,
					logical,
					input.gid,
					input.next ?? [],
					entryType,
					input.metaData,
					input.payloadData,
					input.trimLengthTo,
				),
			);
		}
		if (
			documentIndex?.useLatestContext &&
			documentIndexArgs &&
			input.resolveTrimmedEntries === false
		) {
			if (projection && this.options?.documentProjectionPlanId) {
				const args = [
					wallTime,
					logical,
					input.gid,
					entryType,
					input.metaData,
					input.payloadData,
					input.trimLengthTo,
					documentIndex.key,
					documentIndex.byteElementIndexLimit ?? 0,
					documentIndex.deleteTrimmedHeads === true,
					this.options.documentProjectionPlanId(projection.plan),
					projection.encodedDocument,
					projection.signer,
				] as const;
				const prepareTrimRefs =
					this.native
						.prepare_plain_entry_commit_latest_facts_document_index_cached_plan_trim_refs;
				if (prepareTrimRefs) {
					return preparedCommitFactsWithLatestDocumentContextAndTrimRefsFromRow(
						prepareTrimRefs.call(this.native, ...args),
					);
				}
				return preparedCommitFactsWithLatestDocumentContextFromRow(
					this.native.prepare_plain_entry_commit_latest_facts_document_index_cached_plan_trim_hashes(
						...args,
					),
				);
			}
			const args = [
				wallTime,
				logical,
				input.gid,
				entryType,
				input.metaData,
				input.payloadData,
				input.trimLengthTo,
				documentIndex.key,
				documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
				documentIndex.byteElementIndexLimit ?? 0,
				documentIndex.deleteTrimmedHeads === true,
				projection?.plan,
				projection?.encodedDocument,
				projection?.signer,
			] as const;
			const prepareTrimRefs =
				this.native
					.prepare_plain_entry_commit_latest_facts_document_index_trim_refs;
			if (prepareTrimRefs) {
				return preparedCommitFactsWithLatestDocumentContextAndTrimRefsFromRow(
					prepareTrimRefs.call(this.native, ...args),
				);
			}
			return preparedCommitFactsWithLatestDocumentContextFromRow(
				this.native.prepare_plain_entry_commit_latest_facts_document_index_trim_hashes(
					...args,
				),
			);
		}
		if (
			documentIndexArgs &&
			projection &&
			this.options?.documentProjectionPlanId &&
			input.resolveTrimmedEntries === false &&
			input.trimLengthTo != null &&
			hasNoNext
		) {
			const projectionPlanId = this.options.documentProjectionPlanId(
				projection.plan,
			);
			const plainPutPayloadArgs = [
				wallTime,
				logical,
				input.gid,
				entryType,
				input.metaData,
				input.payloadData,
				input.trimLengthTo,
				documentIndex.key,
				documentIndex.existingCreated == null
					? ""
					: integerString(documentIndex.existingCreated),
				documentIndex.byteElementIndexLimit ?? 0,
				documentIndex.deleteTrimmedHeads === true,
				projectionPlanId,
				projection.signer,
			] as const;
			const plainPutPayloadCommitWithTrimRefs =
				this.native
					.prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_refs_plain_put_payload;
			if (plainPutPayloadCommitWithTrimRefs) {
				return compactPreparedCommitFactsWithTrimRefsFromRow(
					plainPutPayloadCommitWithTrimRefs.call(
						this.native,
						...plainPutPayloadArgs,
					),
				);
			}
			const plainPutPayloadCommit =
				this.native
					.prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_hashes_plain_put_payload;
			if (plainPutPayloadCommit) {
				return compactPreparedCommitFactsWithTrimHashesFromRow(
					plainPutPayloadCommit.call(this.native, ...plainPutPayloadArgs),
				);
			}
			const args = [
				wallTime,
				logical,
				input.gid,
				entryType,
				input.metaData,
				input.payloadData,
				input.trimLengthTo,
				documentIndex.key,
				documentIndex.existingCreated == null
					? ""
					: integerString(documentIndex.existingCreated),
				documentIndex.byteElementIndexLimit ?? 0,
				documentIndex.deleteTrimmedHeads === true,
				projectionPlanId,
				projection.encodedDocument,
				projection.signer,
			] as const;
			const prepareTrimRefs =
				this.native
					.prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_refs;
			if (prepareTrimRefs) {
				return compactPreparedCommitFactsWithTrimRefsFromRow(
					prepareTrimRefs.call(this.native, ...args),
				);
			}
			return compactPreparedCommitFactsWithTrimHashesFromRow(
				this.native.prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_trim_hashes(
					...args,
				),
			);
		}
		if (
			documentIndexArgs &&
			projection &&
			this.options?.documentProjectionPlanId &&
			input.trimLengthTo == null &&
			hasNoNext
		) {
			const projectionPlanId = this.options.documentProjectionPlanId(
				projection.plan,
			);
			const plainPutPayloadCommit =
				this.native
					.prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact_plain_put_payload;
			if (plainPutPayloadCommit) {
				return preparedCommitFactsFromRow(
					plainPutPayloadCommit.call(
						this.native,
						wallTime,
						logical,
						input.gid,
						entryType,
						input.metaData,
						input.payloadData,
						documentIndex.key,
						documentIndex.existingCreated == null
							? ""
							: integerString(documentIndex.existingCreated),
						documentIndex.byteElementIndexLimit ?? 0,
						documentIndex.deleteTrimmedHeads === true,
						projectionPlanId,
						projection.signer,
					),
				);
			}
			return preparedCommitFactsFromRow(
				this.native.prepare_plain_entry_commit_no_next_facts_document_index_cached_plan_compact(
					wallTime,
					logical,
					input.gid,
					entryType,
					input.metaData,
					input.payloadData,
					documentIndex.key,
					documentIndex.existingCreated == null
						? ""
						: integerString(documentIndex.existingCreated),
					documentIndex.byteElementIndexLimit ?? 0,
					documentIndex.deleteTrimmedHeads === true,
					projectionPlanId,
					projection.encodedDocument,
					projection.signer,
				),
			);
		}
		if (
			documentIndexArgs &&
			projection &&
			this.options?.documentProjectionPlanId
		) {
			const baseArgs = [
				wallTime,
				logical,
				input.gid,
				input.next ?? [],
				entryType,
				input.metaData,
				input.payloadData,
				input.trimLengthTo,
			] as const;
			return preparedCommitFactsFromRow(
				this.native.prepare_plain_entry_commit_facts_document_index_cached_plan(
					...baseArgs,
					documentIndex.key,
					documentIndex.existingCreated == null
						? ""
						: integerString(documentIndex.existingCreated),
					documentIndex.byteElementIndexLimit ?? 0,
					documentIndex.deleteTrimmedHeads === true,
					this.options.documentProjectionPlanId(projection.plan),
					projection.encodedDocument,
					projection.signer,
				),
			);
		}
		if (documentIndexArgs && input.trimLengthTo == null && hasNoNext) {
			return preparedCommitFactsFromRow(
				this.native.prepare_plain_entry_commit_no_next_facts_document_index_compact(
					wallTime,
					logical,
					input.gid,
					entryType,
					input.metaData,
					input.payloadData,
					...documentIndexArgs,
				),
			);
		}
		if (
			documentIndexArgs &&
			input.resolveTrimmedEntries === false &&
			input.trimLengthTo != null &&
			hasNoNext
		) {
			const prepareTrimRefs =
				this.native
					.prepare_plain_entry_commit_no_next_facts_document_index_compact_trim_refs;
			if (prepareTrimRefs) {
				return compactPreparedCommitFactsWithTrimRefsFromRow(
					prepareTrimRefs.call(
						this.native,
						wallTime,
						logical,
						input.gid,
						entryType,
						input.metaData,
						input.payloadData,
						input.trimLengthTo,
						...documentIndexArgs,
					),
				);
			}
			return compactPreparedCommitFactsWithTrimHashesFromRow(
				this.native.prepare_plain_entry_commit_no_next_facts_document_index_compact_trim_hashes(
					wallTime,
					logical,
					input.gid,
					entryType,
					input.metaData,
					input.payloadData,
					input.trimLengthTo,
					...documentIndexArgs,
				),
			);
		}
		const baseArgs = [
			wallTime,
			logical,
			input.gid,
			input.next ?? [],
			entryType,
			input.metaData,
			input.payloadData,
			input.trimLengthTo,
		] as const;
		return preparedCommitFactsFromRow(
			documentIndexArgs
				? this.native.prepare_plain_entry_commit_facts_document_index(
						...baseArgs,
						...documentIndexArgs,
					)
				: this.native.prepare_plain_entry_commit_facts(...baseArgs),
		);
	}

	prepareEntryV0PlainEntryAndPut(input: {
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
	}): NativeBackboneStorageBackedEntry & {
		trimmedEntries?: NativeBackboneLogEntry[];
	} {
		const row =
			input.trimLengthTo == null
				? this.native.prepare_plain_entry_storage_facts_and_put(
						BigInt(input.wallTime),
						input.logical ?? 0,
						input.gid,
						input.next ?? [],
						input.type ?? 0,
						input.metaData,
						input.payloadData,
					)
				: this.native.prepare_plain_entry_storage_facts_trim_and_put(
						BigInt(input.wallTime),
						input.logical ?? 0,
						input.gid,
						input.next ?? [],
						input.type ?? 0,
						input.metaData,
						input.payloadData,
						input.trimLengthTo,
					);
		const isTrimRow =
			Array.isArray(row) &&
			row.length === 2 &&
			Array.isArray(row[0]) &&
			Array.isArray(row[1]);
		const entry = storageFactsEntryFromRow(
			(isTrimRow ? row[0] : row) as unknown[],
		);
		if (!isTrimRow) {
			return entry;
		}
		return {
			...entry,
			trimmedEntries: (row[1] as unknown[]).map(nativeLogEntryFromTrimRow),
		};
	}

	delete(hash: string): boolean {
		return this.native.graph_delete(hash);
	}

	deleteMany(hashes: Iterable<string>): number {
		return this.native.graph_delete_many([...hashes]);
	}

	oldestEntries(limit: number): NativeBackboneLogEntry[] {
		return this.native
			.graph_oldest_entries(limit)
			.map(nativeLogEntryFromTrimRow);
	}

	clear(): void {
		this.native.graph_clear();
	}

	heads(gid?: string): string[] {
		return this.native.graph_heads(gid);
	}

	hasHead(gid?: string): boolean {
		return this.native.graph_has_head(gid);
	}

	hasAnyHead(gids: Iterable<string>): boolean {
		return this.native.graph_has_any_head([...gids]);
	}

	hasAnyHeadBatch(gidSets: Iterable<Iterable<string>>): boolean[] {
		return this.native.graph_has_any_head_batch(
			[...gidSets].map((gids) => [...gids]),
		);
	}

	headDataEntries(gid?: string): any[] {
		return this.native.graph_head_data_entries(gid).map(headDataEntryFromRow);
	}

	maxHeadDataU32(gid?: string): number | undefined {
		return this.native.graph_max_head_data_u32(gid);
	}

	maxHeadDataU32Batch(gids: Iterable<string>): Array<number | undefined> {
		return this.native.graph_max_head_data_u32_batch([...gids]);
	}

	headEntries(gid?: string): any[] {
		return this.native.graph_head_entries(gid).map(headEntryFromRow);
	}

	joinHeadEntries(gid?: string): any[] {
		return this.native.graph_join_head_entries(gid).map(joinHeadEntryFromRow);
	}

	childJoinEntries(hash: string): any[] {
		return this.native.graph_child_join_entries(hash).map(joinHeadEntryFromRow);
	}

	entryMetadataBatch(hashes: Iterable<string>): Array<any | undefined> {
		return this.native
			.graph_entry_metadata_batch([...hashes])
			.map(metadataEntryFromRow);
	}

	entryMetadataHintsBatch(hashes: Iterable<string>): Array<any | undefined> {
		const normalized = [...hashes];
		const usingHints = this.native.graph_entry_metadata_hints_batch != null;
		const rows = usingHints
			? this.native.graph_entry_metadata_hints_batch!(normalized)
			: this.native.graph_entry_metadata_batch(normalized);
		return rows.map((row) => {
			if (row == null || !usingHints) {
				return metadataEntryFromRow(row);
			}
			return requestPruneEntryFromRow(row);
		});
	}

	entrySignaturePublicKeysBatch(
		hashes: Iterable<string>,
	): Array<Uint8Array | undefined> {
		const hashList = [...hashes];
		return (
			this.native.graph_entry_signature_public_key_batch?.(hashList) ??
			hashList.map(() => undefined)
		);
	}

	uniqueReferenceGids(hash: string): string[] | undefined {
		return this.native.graph_unique_reference_gids(hash);
	}

	uniqueReferenceGidRowsBatch(hashes: Iterable<string>): any[] {
		return this.native.graph_unique_reference_gid_rows_batch([...hashes]);
	}

	uniqueReferenceGidRowsFlatBatch(
		hashes: Iterable<string>,
	): Array<[number, string, string]> | undefined {
		return this.native
			.graph_unique_reference_gid_rows_flat_batch?.([...hashes])
			?.map((row) => {
				const [position, hash, gid] = row;
				return [position, hash, gid] as [number, string, string];
			});
	}

	planDeleteRecursively(hashes: Iterable<string>, skipFirst = false): string[] {
		return this.native.graph_plan_delete_recursively([...hashes], skipFirst);
	}

	payloadSizeSum(): number {
		return this.native.graph_payload_size_sum();
	}

	oldestHash(): string | undefined {
		return this.native.graph_oldest_hash();
	}

	newestHash(): string | undefined {
		return this.native.graph_newest_hash();
	}

	countHasNext(next: string, excludeHash?: string): number {
		return this.native.graph_count_has_next(next, excludeHash);
	}

	shadowedGids(gid: string, next: string[], excludeHash?: string): string[] {
		return this.native.graph_shadowed_gids(gid, next, excludeHash);
	}

	planJoin(
		hash: string,
		next: string[],
		type: number,
		reset = false,
		cutCheck?: {
			gid: string;
			wallTime: bigint | number | string;
			logical?: number;
		},
	): any {
		const [skip, missingParents, cutChecked, coveredByCut] =
			this.native.graph_plan_join(
				hash,
				next,
				type,
				reset,
				cutCheck?.gid,
				cutCheck?.wallTime == null ? undefined : BigInt(cutCheck.wallTime),
				cutCheck?.logical,
			);
		return { skip, missingParents, cutChecked, coveredByCut };
	}

	planJoinBatch(
		entries: Array<{
			hash: string;
			next: string[];
			type: number;
			cutCheck?: {
				gid: string;
				wallTime: bigint | number | string;
				logical?: number;
			};
		}>,
		reset = false,
	): any[] {
		const hashes: string[] = [];
		const nexts: string[][] = [];
		const gids: string[] = [];
		const types = new Uint8Array(entries.length);
		const wallTimes = new BigUint64Array(entries.length);
		const logicals = new Uint32Array(entries.length);
		let cutCheck = false;
		for (let i = 0; i < entries.length; i++) {
			const entry = entries[i]!;
			hashes.push(entry.hash);
			nexts.push(entry.next);
			types[i] = entry.type;
			if (entry.cutCheck) {
				cutCheck = true;
				gids[i] = entry.cutCheck.gid;
				wallTimes[i] = BigInt(entry.cutCheck.wallTime);
				logicals[i] = entry.cutCheck.logical ?? 0;
			} else {
				gids[i] = "";
				wallTimes[i] = 0n;
				logicals[i] = 0;
			}
		}
		return this.native
			.graph_plan_join_batch(
				hashes,
				nexts,
				types,
				reset,
				gids,
				wallTimes,
				logicals,
				cutCheck,
			)
			.map(([skip, missingParents, cutChecked, coveredByCut]) => ({
				skip,
				missingParents,
				cutChecked,
				coveredByCut,
			}));
	}
}

class NativeBackboneBlockStore {
	constructor(private readonly native: NativePeerbitBackboneHandle) {}

	status(): "open" {
		return "open";
	}

	open(): void {}

	close(): void {}

	async start(): Promise<void> {}

	async stop(): Promise<void> {}

	async put(
		data: Uint8Array | { block: { bytes: Uint8Array }; cid: string },
	): Promise<string> {
		const prepared =
			data instanceof Uint8Array ? await calculateRawCid(data) : data;
		this.native.block_put(prepared.cid, prepared.block.bytes);
		return prepared.cid;
	}

	async putMany(
		blocks: Array<Uint8Array | { block: { bytes: Uint8Array }; cid: string }>,
	): Promise<string[]> {
		const prepared = await Promise.all(
			blocks.map((block) =>
				block instanceof Uint8Array ? calculateRawCid(block) : block,
			),
		);
		this.native.block_put_many(
			prepared.map((block) => block.cid),
			prepared.map((block) => block.block.bytes),
		);
		return prepared.map((block) => block.cid);
	}

	putKnown(cid: string, bytes: Uint8Array): string {
		this.native.block_put(cid, bytes);
		return cid;
	}

	putKnownMany(
		blocks: Array<readonly [cid: string, bytes: Uint8Array]>,
	): string[] {
		if (blocks.length === 0) {
			return [];
		}
		const cids = new Array<string>(blocks.length);
		const bytes = new Array<Uint8Array>(blocks.length);
		for (let i = 0; i < blocks.length; i++) {
			const block = blocks[i]!;
			cids[i] = block[0];
			bytes[i] = block[1];
		}
		return this.putKnownManyColumns(cids, bytes);
	}

	putKnownManyColumns(cids: string[], bytes: Uint8Array[]): string[] {
		if (cids.length !== bytes.length) {
			throw new Error("Expected equal block column lengths");
		}
		if (cids.length === 0) {
			return [];
		}
		this.native.block_put_many(cids, bytes);
		return cids;
	}

	putImmutable(cid: string, bytes: Uint8Array): void {
		this.native.block_put(cid, bytes);
	}

	putManyImmutable(
		blocks: Array<readonly [cid: string, bytes: Uint8Array]>,
	): void {
		this.putKnownMany(blocks);
	}

	get(cid: string): Uint8Array | undefined {
		return this.native.block_get(cid);
	}

	async getMany(cids: string[]): Promise<Array<Uint8Array | undefined>> {
		return this.native.block_get_many(cids);
	}

	has(cid: string): boolean {
		return this.native.has_block(cid);
	}

	async hasMany(cids: string[]): Promise<boolean[]> {
		return this.native.block_has_many(cids);
	}

	rm(cid: string): void {
		this.native.block_delete(cid);
	}

	del(cid: string): void {
		this.rm(cid);
	}

	async rmMany(cids: string[]): Promise<number> {
		return this.native.block_delete_many(cids);
	}

	async *iterator(): AsyncGenerator<[string, Uint8Array], void, void> {
		for (const [key, value] of this.native.block_entries()) {
			yield [key, value];
		}
	}

	size(): number {
		return this.native.block_size();
	}

	persisted(): boolean {
		return false;
	}

	waitFor(): Promise<string[]> {
		return Promise.resolve([]);
	}
}

const integerString = (value: bigint | number | string): string =>
	typeof value === "string"
		? value
		: typeof value === "number"
			? Math.trunc(value).toString()
			: value.toString();

const iterableToArray = <T>(values?: Iterable<T>): T[] => {
	if (!values) {
		return [];
	}
	return Array.isArray(values) ? values : [...values];
};

const EMPTY_UINT8_ARRAY = new Uint8Array(0);
const SYNC_SEND_DEFAULT_RESERVED = new Uint8Array(4);

type NativeBackboneDocumentIndexArgs = readonly [
	string,
	Uint8Array,
	string,
	number,
	boolean,
	NativeBackboneSimpleDocumentProjectionPlan | undefined,
	Uint8Array | undefined,
	Uint8Array | undefined,
];

type NativeBackboneNoNextAppendArgs = readonly [
	bigint,
	number,
	string,
	number,
	Uint8Array | undefined,
	Uint8Array,
	number,
	number,
	string,
	string,
	boolean,
];

type NativeBackboneNoNextStorageAppendArgs = readonly [
	...NativeBackboneNoNextAppendArgs,
	boolean,
];

type NativeBackboneStorageAppendArgs = readonly [
	bigint,
	number,
	string,
	string[],
	number,
	Uint8Array | undefined,
	Uint8Array,
	number,
	number,
	string,
	string,
	boolean,
	boolean,
];

const nativeDocumentIndexArgs = (
	documentIndex?: NativeBackboneAppendInput["documentIndex"],
): NativeBackboneDocumentIndexArgs | undefined =>
	documentIndex
		? [
				documentIndex.key,
				documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
				documentIndex.existingCreated == null
					? ""
					: integerString(documentIndex.existingCreated),
				documentIndex.byteElementIndexLimit ?? 0,
				documentIndex.deleteTrimmedHeads === true,
				documentIndex.projection?.plan,
				documentIndex.projection?.encodedDocument,
				documentIndex.projection?.signer,
			]
		: undefined;

const nativeNoNextAppendArgs = (
	input: NativeBackboneAppendInput,
): NativeBackboneNoNextAppendArgs => [
	BigInt(input.wallTime),
	input.logical ?? 0,
	input.gid,
	input.type ?? 0,
	input.metaData,
	input.payloadData,
	input.replicas,
	input.roleAgeMs ?? 0,
	integerString(input.now ?? Date.now()),
	input.selfHash ?? "",
	input.selfReplicating ?? true,
];

const nativeNoNextStorageAppendArgs = (
	input: NativeBackboneStorageAppendInput,
): NativeBackboneNoNextStorageAppendArgs => [
	...nativeNoNextAppendArgs(input),
	input.resolveTrimmedEntries !== false,
];

const nativeStorageAppendArgs = (
	input: NativeBackboneStorageAppendInput,
): NativeBackboneStorageAppendArgs => [
	BigInt(input.wallTime),
	input.logical ?? 0,
	input.gid,
	iterableToArray(input.next),
	input.type ?? 0,
	input.metaData,
	input.payloadData,
	input.replicas,
	input.roleAgeMs ?? 0,
	integerString(input.now ?? Date.now()),
	input.selfHash ?? "",
	input.selfReplicating ?? true,
	input.resolveTrimmedEntries !== false,
];

const optionalIterableToArray = <T>(values?: Iterable<T>): T[] | undefined => {
	if (!values) {
		return undefined;
	}
	return Array.isArray(values) ? values : [...values];
};

const findLeaderArguments = (
	options?: NativeBackboneFindLeaderOptions,
): [
	number,
	string,
	string[] | undefined,
	boolean,
	string,
	boolean,
	boolean,
	boolean,
] => [
	options?.roleAge ?? 0,
	integerString(options?.now ?? Date.now()),
	optionalIterableToArray(options?.peerFilter),
	options?.expandPeerFilter === true,
	options?.selfHash ?? "",
	options?.selfReplicating === true,
	options?.fullReplicaFallback === true,
	options?.includeStrictFullReplica !== false,
];

export class NativePeerbitBackbone {
	readonly graph: NativeBackboneLogGraph;
	readonly storageBackedGraph: NativeBackboneLogGraph;
	readonly blocks: NativeBackboneBlockStore;
	private readonly documentProjectionPlanIds = new WeakMap<
		NativeBackboneSimpleDocumentProjectionPlan,
		number
	>();
	private readonly documentProjectionPlanStructuralIds = new Map<
		string,
		number
	>();

	private constructor(
		private readonly native: NativePeerbitBackboneHandle,
		private readonly resolution: RangeResolution,
	) {
		this.graph = new NativeBackboneLogGraph(native, {
			documentProjectionPlanId: this.documentProjectionPlanId.bind(this),
		});
		this.storageBackedGraph = new NativeBackboneLogGraph(native, {
			commitBlocks: false,
			documentProjectionPlanId: this.documentProjectionPlanId.bind(this),
		});
		this.blocks = new NativeBackboneBlockStore(native);
	}

	static async create(
		options: NativeBackboneOptions,
	): Promise<NativePeerbitBackbone> {
		const wasm = await loadWasm();
		const resolution = options.resolution ?? "u64";
		return new NativePeerbitBackbone(
			new wasm.NativePeerbitBackbone(
				resolution,
				options.clockId,
				options.privateKey,
				options.publicKey,
			),
			resolution,
		);
	}

	get logLength(): number {
		return this.native.log_len();
	}

	get blockLength(): number {
		return this.native.block_len();
	}

	hasLogEntry(hash: string): boolean {
		return this.native.has_log_entry(hash);
	}

	hasBlock(hash: string): boolean {
		return this.native.has_block(hash);
	}

	/**
	 * Byte lengths of natively stored entry blocks (`undefined` marks a
	 * missing block), used by the fused send path to plan raw exchange-head
	 * message chunking without materializing block bytes in JS.
	 */
	syncSendBlockByteLengths(
		hashes: string[],
	): Array<number | undefined> | undefined {
		if (!this.native.sync_send_block_byte_lengths) {
			return undefined;
		}
		const lengths = this.native.sync_send_block_byte_lengths(hashes);
		const out = new Array<number | undefined>(lengths.length);
		for (let i = 0; i < lengths.length; i++) {
			const length = lengths[i]!;
			out[i] = length === 0xffffffff ? undefined : length;
		}
		return out;
	}

	/**
	 * Serialize one outbound raw exchange sync payload (the full
	 * PubSubData → RequestV0 → DecryptedThing → RawExchangeHeadsMessage
	 * nesting) from the native block store. Returns `undefined` when the
	 * encoder is unavailable or any head's block is not natively stored.
	 */
	encodeRawExchangeSyncPayload(properties: {
		topic: string;
		strict?: boolean;
		hashes: string[];
		gidRefrences: string[][];
		reserved?: Uint8Array;
	}): Uint8Array | undefined {
		if (!this.native.encode_raw_exchange_sync_payload) {
			return undefined;
		}
		return this.native.encode_raw_exchange_sync_payload(
			properties.topic,
			properties.strict ?? true,
			properties.hashes,
			properties.gidRefrences,
			properties.reserved ?? SYNC_SEND_DEFAULT_RESERVED,
		);
	}

	prepareRawReceiveBatch(
		blocks: Uint8Array[],
	): NativeBackboneRawReceivePreparedFacts[] {
		if (blocks.length === 0) {
			return [];
		}
		const columns = this.prepareRawReceiveColumnsBatch(blocks);
		if (columns) {
			return rawReceivePreparedFactsFromColumns(columns);
		}
		return this.native
			.prepare_raw_receive_batch(blocks)
			.map(rawReceivePreparedFactsFromRow);
	}

	prepareRawReceiveColumnsBatch(
		blocks: Uint8Array[],
		hashes?: string[],
		options?: { verifySignatures?: boolean },
	): NativeBackboneRawReceivePreparedFactsColumns | undefined {
		if (hashes && blocks.length !== hashes.length) {
			throw new Error("Expected equal raw receive block and hash lengths");
		}
		if (blocks.length === 0) {
			return [
				[],
				[],
				new Uint32Array(0),
				[],
				new BigUint64Array(0),
				new Uint32Array(0),
				[],
				[],
				new Uint8Array(0),
				[],
				[],
				new Uint32Array(0),
				new Uint8Array(0),
				new Uint32Array(0),
				new BigUint64Array(0),
			];
		}
		if (
			options?.verifySignatures === false &&
			hashes &&
			this.native.prepare_raw_receive_unverified_expected_columns_batch
		) {
			return this.native.prepare_raw_receive_unverified_expected_columns_batch(
				blocks,
				hashes,
			);
		}
		if (
			options?.verifySignatures === false &&
			!hashes &&
			this.native.prepare_raw_receive_unverified_columns_batch
		) {
			return this.native.prepare_raw_receive_unverified_columns_batch(blocks);
		}
		if (hashes && this.native.prepare_raw_receive_expected_columns_batch) {
			return this.native.prepare_raw_receive_expected_columns_batch(
				blocks,
				hashes,
			);
		}
		return this.native.prepare_raw_receive_columns_batch?.(blocks);
	}

	prepareRawReceiveExpectedColumnsBatch(
		blocks: Uint8Array[],
		hashes: string[],
		options?: { verifySignatures?: boolean },
	): NativeBackboneRawReceivePreparedFactsColumns | undefined {
		if (blocks.length !== hashes.length) {
			throw new Error("Expected equal raw receive block and hash lengths");
		}
		if (blocks.length === 0) {
			return this.prepareRawReceiveColumnsBatch(blocks, hashes, options);
		}
		if (
			options?.verifySignatures === false &&
			this.native.prepare_raw_receive_unverified_expected_compact_columns_batch
		) {
			return this.native.prepare_raw_receive_unverified_expected_compact_columns_batch(
				blocks,
				hashes,
			);
		}
		if (this.native.prepare_raw_receive_expected_compact_columns_batch) {
			return this.native.prepare_raw_receive_expected_compact_columns_batch(
				blocks,
				hashes,
			);
		}
		if (
			options?.verifySignatures === false &&
			this.native.prepare_raw_receive_unverified_expected_columns_batch
		) {
			return this.native.prepare_raw_receive_unverified_expected_columns_batch(
				blocks,
				hashes,
			);
		}
		if (this.native.prepare_raw_receive_expected_columns_batch) {
			return this.native.prepare_raw_receive_expected_columns_batch(
				blocks,
				hashes,
			);
		}
		return undefined;
	}

	prepareRawReceiveExpectedColumnsAndSelectionBatch(
		blocks: Uint8Array[],
		hashes: string[],
		options: {
			verifySignatures?: boolean;
			minReplicas: number;
			maxReplicas?: number;
			leaderOptions: NativeBackboneFindLeaderOptions;
			fromHash: string;
		},
	): NativeBackbonePreparedRawReceiveColumnsAndSelection | undefined {
		if (blocks.length !== hashes.length) {
			throw new Error("Expected equal raw receive block and hash lengths");
		}
		if (
			options.verifySignatures !== false ||
			!this.native
				.prepare_raw_receive_unverified_expected_compact_columns_and_selection_batch
		) {
			return undefined;
		}
		const row =
			this.native.prepare_raw_receive_unverified_expected_compact_columns_and_selection_batch(
				blocks,
				hashes,
				options.minReplicas,
				options.maxReplicas,
				...findLeaderArguments(options.leaderOptions),
				options.fromHash,
			);
		if (!row) {
			return undefined;
		}
		const [columns, selectionRow] = row;
		return {
			columns,
			selection: selectionRow
				? rawReceiveSelectionFromRow(this.resolution, selectionRow)
				: undefined,
		};
	}

	/**
	 * Stash-backed twin of `prepareRawReceiveExpectedColumnsBatch`: the entry
	 * block bytes come from the wire-sync stash inside wasm memory instead of
	 * a JS blocks array, so no bytes cross the JS/wasm boundary. Returns
	 * undefined when the stash entry is gone (callers fall back to the
	 * blocks-based path).
	 */
	prepareStashedRawReceiveExpectedColumnsBatch(
		session: NativeBackboneWireSyncSessionLike,
		id: Uint8Array,
		indexes: Uint32Array,
		hashes: string[],
		options?: { verifySignatures?: boolean },
	): NativeBackboneRawReceivePreparedFactsColumns | undefined {
		if (indexes.length !== hashes.length) {
			throw new Error("Expected equal raw receive index and hash lengths");
		}
		return this.native.prepare_stashed_raw_receive_expected_compact_columns_batch?.(
			session.handle as NativeWireSyncSessionHandle,
			id,
			indexes,
			hashes,
			options?.verifySignatures !== false,
		);
	}

	/** Stash-backed twin of `prepareRawReceiveExpectedColumnsAndSelectionBatch`. */
	prepareStashedRawReceiveExpectedColumnsAndSelectionBatch(
		session: NativeBackboneWireSyncSessionLike,
		id: Uint8Array,
		indexes: Uint32Array,
		hashes: string[],
		options: {
			verifySignatures?: boolean;
			minReplicas: number;
			maxReplicas?: number;
			leaderOptions: NativeBackboneFindLeaderOptions;
			fromHash: string;
		},
	): NativeBackbonePreparedRawReceiveColumnsAndSelection | undefined {
		if (indexes.length !== hashes.length) {
			throw new Error("Expected equal raw receive index and hash lengths");
		}
		if (
			options.verifySignatures !== false ||
			!this.native
				.prepare_stashed_raw_receive_expected_compact_columns_and_selection_batch
		) {
			return undefined;
		}
		const row =
			this.native.prepare_stashed_raw_receive_expected_compact_columns_and_selection_batch(
				session.handle as NativeWireSyncSessionHandle,
				id,
				indexes,
				hashes,
				options.minReplicas,
				options.maxReplicas,
				...findLeaderArguments(options.leaderOptions),
				options.fromHash,
			);
		if (!row) {
			return undefined;
		}
		const [columns, selectionRow] = row;
		return {
			columns,
			selection: selectionRow
				? rawReceiveSelectionFromRow(this.resolution, selectionRow)
				: undefined,
		};
	}

	/**
	 * Raw entry block bytes for a hash from the pending prepared-receive
	 * entries or the committed block store — the fallback for lazily
	 * materialized stash-backed heads whose stash entry was already released.
	 */
	rawReceiveBlockBytes(hash: string): Uint8Array | undefined {
		return this.native.raw_receive_block_bytes?.(hash);
	}

	clearPreparedRawReceiveEntries(hashes: Iterable<string>): number {
		return this.native.clear_prepared_raw_receive_entries(
			iterableToArray(hashes),
		);
	}

	verifyPreparedRawReceiveEntries(
		hashes: Iterable<string>,
	): boolean[] | undefined {
		return this.graph.verifyPreparedRawReceiveEntries(hashes);
	}

	planPreparedRawReceiveGroups(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
	): NativeBackboneRawReceiveGroupPlan[] | undefined {
		if (!this.native.plan_prepared_raw_receive_groups) {
			return undefined;
		}
		const rows = this.native.plan_prepared_raw_receive_groups(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
		);
		return rows?.map(rawReceiveGroupPlanFromRow);
	}

	planPreparedRawReceiveGroupIndexes(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
	): NativeBackboneRawReceiveGroupIndexPlan[] | undefined {
		if (!this.native.plan_prepared_raw_receive_group_indexes) {
			return undefined;
		}
		const rows = this.native.plan_prepared_raw_receive_group_indexes(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
		);
		return rows?.map(rawReceiveGroupIndexPlanFromRow);
	}

	planPreparedRawReceiveGroupLeaders(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
		leaderOptions?: NativeBackboneFindLeaderOptions,
	): NativeBackboneRawReceiveGroupLeaderPlan[] | undefined {
		if (!this.native.plan_prepared_raw_receive_group_leaders) {
			return undefined;
		}
		const rows = this.native.plan_prepared_raw_receive_group_leaders(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
			...findLeaderArguments(leaderOptions),
		);
		return rows?.map((row) =>
			rawReceiveGroupLeaderPlanFromRow(this.resolution, row),
		);
	}

	planPreparedRawReceiveGroupAssignments(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
		leaderOptions: NativeBackboneFindLeaderOptions,
		fromHash: string,
	): NativeBackboneRawReceiveGroupAssignmentPlan[] | undefined {
		if (!this.native.plan_prepared_raw_receive_group_assignments) {
			return undefined;
		}
		const rows = this.native.plan_prepared_raw_receive_group_assignments(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
			...findLeaderArguments(leaderOptions),
			fromHash,
		);
		return rows?.map((row) =>
			rawReceiveGroupAssignmentPlanFromRow(this.resolution, row),
		);
	}

	planPreparedRawReceiveFastDrop(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
		leaderOptions: NativeBackboneFindLeaderOptions,
		fromHash: string,
	): NativeBackboneRawReceiveFastDropPlan | undefined {
		if (!this.native.plan_prepared_raw_receive_fast_drop) {
			return undefined;
		}
		const row = this.native.plan_prepared_raw_receive_fast_drop(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
			...findLeaderArguments(leaderOptions),
			fromHash,
		);
		if (!row) {
			return undefined;
		}
		const [canDrop, groupCount, plannedHashCount] = row;
		return { canDrop, groupCount, plannedHashCount };
	}

	planPreparedRawReceiveSelection(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
		leaderOptions: NativeBackboneFindLeaderOptions,
		fromHash: string,
	): NativeBackboneRawReceiveSelectionPlan | undefined {
		if (!this.native.plan_prepared_raw_receive_selection) {
			return undefined;
		}
		const row = this.native.plan_prepared_raw_receive_selection(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
			...findLeaderArguments(leaderOptions),
			fromHash,
		);
		return row ? rawReceiveSelectionFromRow(this.resolution, row) : undefined;
	}

	selectPreparedRawReceiveHashes(
		hashes: Iterable<string>,
		options: { minReplicas: number; maxReplicas?: number },
		leaderOptions: NativeBackboneFindLeaderOptions,
		fromHash: string,
	): NativeBackboneRawReceiveSelectionPlan | undefined {
		if (!this.native.select_prepared_raw_receive_hashes) {
			return undefined;
		}
		const row = this.native.select_prepared_raw_receive_hashes(
			iterableToArray(hashes),
			options.minReplicas,
			options.maxReplicas,
			...findLeaderArguments(leaderOptions),
			fromHash,
		);
		return row ? rawReceiveSelectionFromRow(this.resolution, row) : undefined;
	}

	getEntryCoordinateHashes(): string[] {
		return this.native.entry_coordinate_hashes();
	}

	getEntryCoordinates(hash: string): Array<number | bigint> | undefined {
		const coordinates = this.native.get_entry_coordinates(hash);
		return coordinates
			? rowsToNumbers(this.resolution, coordinates)
			: undefined;
	}

	getEntryHashesForHashNumbers(
		hashNumbers: Iterable<bigint | number | string>,
	): Map<bigint, string[]> {
		const rows = this.native.entry_hashes_for_hash_numbers(
			[...hashNumbers].map(integerString),
		);
		return rowsToHashNumberMap(rows);
	}

	getEntryHashesForHashNumbersU64(
		hashNumbers: BigUint64Array,
	): Map<bigint, string[]> | undefined {
		if (
			typeof BigUint64Array === "undefined" ||
			typeof this.native.entry_hashes_for_hash_numbers_u64 !== "function"
		) {
			return undefined;
		}
		return rowsToHashNumberMap(
			this.native.entry_hashes_for_hash_numbers_u64(hashNumbers),
		);
	}

	getEntryHashListForHashNumbersU64(
		hashNumbers: BigUint64Array,
	): string[] | undefined {
		if (
			typeof BigUint64Array === "undefined" ||
			typeof this.native.entry_hashes_for_hash_numbers_flat_u64 !== "function"
		) {
			return undefined;
		}
		return this.native.entry_hashes_for_hash_numbers_flat_u64(hashNumbers);
	}

	/**
	 * Enumerate two hash-number segments, preserving one symbol per entry.
	 * Segments are [start, end), except nonzero start with end=0 includes the
	 * high ring endpoint. Equal endpoints remain empty; [1, 0) plus [0, 1)
	 * represents the full ring. This also applies to the typed/limited variants,
	 * not replication ownership ranges.
	 */
	getEntryHashNumbersInRange(range: {
		start1: bigint | number | string;
		end1: bigint | number | string;
		start2: bigint | number | string;
		end2: bigint | number | string;
	}): bigint[] {
		return rowsToNumbers(
			"u64",
			this.native.entry_hash_numbers_in_range(
				integerString(range.start1),
				integerString(range.end1),
				integerString(range.start2),
				integerString(range.end2),
			),
		) as bigint[];
	}

	getEntryHashNumbersInRangeU64(range: {
		start1: bigint | number | string;
		end1: bigint | number | string;
		start2: bigint | number | string;
		end2: bigint | number | string;
	}): BigUint64Array | undefined {
		if (
			typeof BigUint64Array === "undefined" ||
			typeof this.native.entry_hash_numbers_in_range_u64 !== "function"
		) {
			return undefined;
		}
		return this.native.entry_hash_numbers_in_range_u64(
			integerString(range.start1),
			integerString(range.end1),
			integerString(range.start2),
			integerString(range.end2),
		);
	}

	getEntryHashNumbersInRangeLimited(range: {
		start1: bigint | number | string;
		end1: bigint | number | string;
		start2: bigint | number | string;
		end2: bigint | number | string;
		limit: number;
	}): bigint[] | undefined {
		if (typeof this.native.entry_hash_numbers_in_range_limited !== "function") {
			return undefined;
		}
		return rowsToNumbers(
			"u64",
			this.native.entry_hash_numbers_in_range_limited(
				integerString(range.start1),
				integerString(range.end1),
				integerString(range.start2),
				integerString(range.end2),
				range.limit,
			),
		) as bigint[];
	}

	getEntryHashNumbersInRangeU64Limited(range: {
		start1: bigint | number | string;
		end1: bigint | number | string;
		start2: bigint | number | string;
		end2: bigint | number | string;
		limit: number;
	}): BigUint64Array | undefined {
		if (
			typeof BigUint64Array === "undefined" ||
			typeof this.native.entry_hash_numbers_in_range_u64_limited !== "function"
		) {
			return undefined;
		}
		return this.native.entry_hash_numbers_in_range_u64_limited(
			integerString(range.start1),
			integerString(range.end1),
			integerString(range.start2),
			integerString(range.end2),
			range.limit,
		);
	}

	countEntryCoordinatesInRanges(
		ranges: Iterable<{
			start1: bigint | number | string;
			end1: bigint | number | string;
			start2: bigint | number | string;
			end2: bigint | number | string;
		}>,
		options?: { includeAssignedToRangeBoundary?: boolean },
	): number {
		const start1: string[] = [];
		const end1: string[] = [];
		const start2: string[] = [];
		const end2: string[] = [];
		for (const range of ranges) {
			start1.push(integerString(range.start1));
			end1.push(integerString(range.end1));
			start2.push(integerString(range.start2));
			end2.push(integerString(range.end2));
		}
		return this.native.count_entry_coordinates_in_ranges(
			start1,
			end1,
			start2,
			end2,
			options?.includeAssignedToRangeBoundary === true,
		);
	}

	getEntryCoordinateFields(): NativeBackboneCoordinateFields[] {
		return this.native
			.entry_coordinate_fields()
			.map((row) => coordinateFieldsFromRow(this.resolution, row as unknown[]));
	}

	get coordinateIndexLength(): number {
		return this.native.coordinate_index_len();
	}

	get coordinateValueLength(): number {
		return this.native.coordinate_value_len();
	}

	hasCoordinateIndexHash(hash: string): boolean {
		return this.native.coordinate_index_has_hash(hash);
	}

	configureDocumentSchemaIr(
		schemaIr: Uint8Array,
	): NativeBackboneDocumentSchemaStats {
		const [rootFields, nodeCount, genericNodes] =
			this.native.configure_document_schema_ir(schemaIr);
		return { rootFields, nodeCount, genericNodes };
	}

	setDocumentByteElementIndexLimit(limit: number): void {
		this.native.set_document_byte_element_index_limit?.(limit);
	}

	setDocumentContextHeadField(field: number): void {
		this.native.set_document_context_head_field(field);
	}

	setDocumentContextFields(fields: {
		created: number;
		modified: number;
		head: number;
		gid: number;
		size: number;
	}): void {
		this.native.set_document_context_fields(
			fields.created,
			fields.modified,
			fields.head,
			fields.gid,
			fields.size,
		);
	}

	projectDocumentIndexSimple(
		encodedDocument: Uint8Array,
		plan: NativeBackboneSimpleDocumentProjectionPlan,
		context: NativeBackboneSimpleDocumentProjectionContext,
	): Uint8Array | undefined {
		try {
			return this.native.project_document_index_simple(
				encodedDocument,
				plan,
				integerString(context.created),
				integerString(context.modified),
				context.head ?? "",
				context.gid,
				context.size,
				context.signer,
			);
		} catch {
			return;
		}
	}

	setAppendProfileEnabled(enabled: boolean): void {
		this.native.set_append_profile_enabled(enabled);
	}

	resetAppendProfile(): void {
		this.native.reset_append_profile();
	}

	appendProfile(): NativeBackboneAppendProfile {
		const row = this.native.append_profile();
		return Object.fromEntries(
			nativeBackboneAppendProfileKeys.map((key, index) => [
				key,
				Number(row[index] ?? 0),
			]),
		) as NativeBackboneAppendProfile;
	}

	get documentIndexLength(): number {
		return this.native.document_index_len();
	}

	get documentValueLength(): number {
		return this.native.document_value_len();
	}

	documentExactStringFirstKey(
		field: number,
		value: string,
	): string | undefined {
		return this.native.document_exact_string_first_key(field, value);
	}

	documentValueBytes(key: string): Uint8Array | undefined {
		return this.native.document_value_bytes(key);
	}

	documentEntry(key: string): NativeBackboneDocumentEntry | undefined {
		return this.native.document_entry(key);
	}

	documentKeysExist(keys: Iterable<string>): Uint8Array {
		const batch = Array.isArray(keys) ? keys : Array.from(keys);
		if (batch.length === 0) {
			return new Uint8Array(0);
		}
		const exists = this.native.document_keys_exist;
		if (exists) {
			return exists.call(this.native, batch);
		}
		return Uint8Array.from(
			batch.map((key) => (this.documentEntry(key) ? 1 : 0)),
		);
	}

	documentFieldValue(
		key: string,
		field: number,
	): NativeBackboneDocumentFieldValue | undefined {
		return this.native.document_field_value(key, field);
	}

	documentContext(
		key: string,
	): [string, string, string, string, number] | undefined {
		return this.native.document_context(key);
	}

	documentContextBatch(
		keys: string[],
	): Array<[string, string, string, string, number] | undefined> {
		const batch = this.native.document_context_batch;
		return batch
			? batch.call(this.native, keys)
			: keys.map((key) => this.documentContext(key));
	}

	documentPreviousSignaturePublicKey(
		key: string,
	): { exists: boolean; publicKey?: Uint8Array } | undefined {
		const row = this.native.document_previous_signature_public_key?.(key);
		if (!row) {
			return;
		}
		const [exists, publicKey] = row;
		return { exists, publicKey };
	}

	documentContextsAndPreviousSignaturePublicKeys(keys: string[]):
		| Array<{
				context?: NativeBackboneDocumentContextFacts;
				publicKey?: Uint8Array;
		  }>
		| undefined {
		return this.native
			.document_context_previous_signature_public_key_batch?.(keys)
			.map(([contextRow, publicKey]) => ({
				context: documentContextFactsFromRow(contextRow),
				publicKey,
			}));
	}

	documentQuery(
		queryBytes: Uint8Array,
		sortBytes: Uint8Array,
	): NativeBackboneDocumentEntry[] {
		return this.native.document_query(queryBytes, sortBytes);
	}

	documentQueryPage(
		queryBytes: Uint8Array,
		sortBytes: Uint8Array,
		offset: number,
		limit: number,
	): NativeBackboneDocumentEntry[] {
		return this.native.document_query_page(
			queryBytes,
			sortBytes,
			offset,
			limit,
		);
	}

	private documentProjectionPlanId(
		plan: NativeBackboneSimpleDocumentProjectionPlan,
	): number {
		const cached = this.documentProjectionPlanIds.get(plan);
		if (cached !== undefined) {
			return cached;
		}
		const structuralKey = JSON.stringify(plan);
		const structuralCached =
			this.documentProjectionPlanStructuralIds.get(structuralKey);
		if (structuralCached !== undefined) {
			this.documentProjectionPlanIds.set(plan, structuralCached);
			return structuralCached;
		}
		const id = this.native.register_document_projection_plan(plan);
		this.documentProjectionPlanIds.set(plan, id);
		this.documentProjectionPlanStructuralIds.set(structuralKey, id);
		return id;
	}

	documentCount(queryBytes: Uint8Array): number {
		return this.native.document_count(queryBytes);
	}

	documentSum(
		queryBytes: Uint8Array,
		field: number,
	): ["none" | "i64" | "u64", string] {
		return this.native.document_sum(queryBytes, field);
	}

	putDocumentEncodedPartsStored(
		key: string,
		valuePrefixBytes: Uint8Array,
		valueSuffixBytes: Uint8Array,
		byteElementIndexLimit = 0,
	): void {
		this.native.put_document_encoded_parts_stored(
			key,
			valuePrefixBytes,
			valueSuffixBytes,
			byteElementIndexLimit,
		);
	}

	putDocumentEncodedPartsStoredBatch(
		values: Array<{
			key: string;
			valuePrefixBytes: Uint8Array;
			valueSuffixBytes: Uint8Array;
		}>,
		byteElementIndexLimit = 0,
	): void {
		if (values.length === 0) {
			return;
		}
		const keys = new Array<string>(values.length);
		const prefixes = new Array<Uint8Array>(values.length);
		const suffixes = new Array<Uint8Array>(values.length);
		for (let i = 0; i < values.length; i++) {
			const value = values[i]!;
			keys[i] = value.key;
			prefixes[i] = value.valuePrefixBytes;
			suffixes[i] = value.valueSuffixBytes;
		}
		this.native.put_document_encoded_parts_stored_batch(
			keys,
			prefixes,
			suffixes,
			byteElementIndexLimit,
		);
	}

	deleteDocument(key: string): boolean {
		return this.native.delete_document(key);
	}

	deleteDocuments(keys: Iterable<string>): number {
		const batch = Array.isArray(keys) ? keys : Array.from(keys);
		if (batch.length === 0) {
			return 0;
		}
		return this.native.delete_documents(batch);
	}

	deleteDocumentsResult(keys: Iterable<string>): Uint8Array {
		const batch = Array.isArray(keys) ? keys : Array.from(keys);
		if (batch.length === 0) {
			return new Uint8Array(0);
		}
		return this.native.delete_documents_result(batch);
	}

	clearDocumentIndex(): void {
		this.native.clear_document_index();
	}

	get documentPendingJournalLength(): number {
		return this.native.document_pending_journal_len();
	}

	get documentPendingJournalByteLength(): number {
		return this.native.document_pending_journal_byte_len();
	}

	get documentJournalEnabled(): boolean {
		return this.native.document_journal_enabled();
	}

	setDocumentJournalEnabled(enabled: boolean): void {
		this.native.set_document_journal_enabled(enabled);
	}

	documentJournalHeader(): Uint8Array {
		return this.native.document_journal_header();
	}

	documentJournal(): Uint8Array {
		return this.native.document_journal();
	}

	clearDocumentJournal(): void {
		this.native.clear_document_journal();
	}

	clearDocumentJournalPrefix(byteLength: number, recordCount: number): void {
		this.native.clear_document_journal_prefix(byteLength, recordCount);
	}

	documentSnapshot(): Uint8Array {
		return this.native.document_snapshot();
	}

	loadDocumentSnapshotAndJournal(
		snapshot?: Uint8Array,
		journal?: Uint8Array,
	): number {
		return this.native.load_document_snapshot_and_journal(
			snapshot ?? new Uint8Array(),
			journal ?? new Uint8Array(),
		);
	}

	get coordinatePendingJournalLength(): number {
		return this.native.coordinate_pending_journal_len();
	}

	get coordinatePendingJournalByteLength(): number {
		return this.native.coordinate_pending_journal_byte_len();
	}

	get coordinateJournalEnabled(): boolean {
		return this.native.coordinate_journal_enabled();
	}

	setCoordinateJournalEnabled(enabled: boolean): void {
		this.native.set_coordinate_journal_enabled(enabled);
	}

	coordinateJournalHeader(): Uint8Array {
		return this.native.coordinate_journal_header();
	}

	coordinateJournal(): Uint8Array {
		return this.native.coordinate_journal();
	}

	clearCoordinateJournal(): void {
		this.native.clear_coordinate_journal();
	}

	clearCoordinateJournalPrefix(byteLength: number, recordCount: number): void {
		this.native.clear_coordinate_journal_prefix(byteLength, recordCount);
	}

	coordinateSnapshot(): Uint8Array {
		return this.native.coordinate_snapshot();
	}

	loadCoordinateSnapshotAndJournal(
		snapshot?: Uint8Array,
		journal?: Uint8Array,
	): number {
		return this.native.load_coordinate_snapshot_and_journal(
			snapshot ?? new Uint8Array(),
			journal ?? new Uint8Array(),
		);
	}

	get documentSignerPendingJournalLength(): number {
		return this.native.document_signer_pending_journal_len();
	}

	get documentSignerPendingJournalByteLength(): number {
		return this.native.document_signer_pending_journal_byte_len();
	}

	get documentSignerJournalEnabled(): boolean {
		return this.native.document_signer_journal_enabled();
	}

	setDocumentSignerJournalEnabled(enabled: boolean): void {
		this.native.set_document_signer_journal_enabled(enabled);
	}

	documentSignerJournalHeader(): Uint8Array {
		return this.native.document_signer_journal_header();
	}

	documentSignerJournal(): Uint8Array {
		return this.native.document_signer_journal();
	}

	clearDocumentSignerJournal(): void {
		this.native.clear_document_signer_journal();
	}

	clearDocumentSignerJournalPrefix(
		byteLength: number,
		recordCount: number,
	): void {
		this.native.clear_document_signer_journal_prefix(byteLength, recordCount);
	}

	documentSignerSnapshot(): Uint8Array {
		return this.native.document_signer_snapshot();
	}

	loadDocumentSignerSnapshotAndJournal(
		snapshot?: Uint8Array,
		journal?: Uint8Array,
	): number {
		return this.native.load_document_signer_snapshot_and_journal(
			snapshot ?? new Uint8Array(),
			journal ?? new Uint8Array(),
		);
	}

	clear(): void {
		this.native.clear();
	}

	clearSharedLog(): void {
		this.native.clear_shared_log();
	}

	/** @internal */
	fullReplicaCandidatesFor(
		minReplicas: number,
		selfHash: string,
		includeStrict = true,
	): string[] {
		return this.native.full_replica_candidates_for(
			minReplicas,
			selfHash,
			includeStrict,
		);
	}

	getRoutingFullReplicaLeaders(
		replicas: number,
		options?: NativeBackboneFindLeaderOptions,
	): Map<string, NativeBackboneLeaderSample> | undefined {
		if (!this.native.get_routing_full_replica_leaders) {
			return undefined;
		}
		return rowsToSamples(
			this.native.get_routing_full_replica_leaders(
				replicas,
				...findLeaderArguments(options),
			),
		);
	}

	clearEntryCoordinates(): void {
		this.native.clear_entry_coordinates();
	}

	putRange(range: NativeBackboneRangeInput): void {
		this.native.put_range(
			range.id,
			range.hash,
			integerString(range.timestamp),
			integerString(range.start1),
			integerString(range.end1),
			integerString(range.start2),
			integerString(range.end2),
			integerString(range.width),
			range.mode,
		);
	}

	deleteRange(id: string): boolean {
		return this.native.delete_range(id);
	}

	putEntryCoordinates(
		hash: string,
		gid: string,
		coordinates: Iterable<bigint | number | string>,
		assignedToRangeBoundary: boolean,
		requestedReplicas: number,
		hashNumber: bigint | number | string,
	): void {
		this.native.put_entry_coordinates(
			hash,
			gid,
			integerString(hashNumber),
			[...coordinates].map(integerString),
			assignedToRangeBoundary,
			requestedReplicas,
		);
	}

	deleteEntryCoordinates(hash: string): boolean {
		return this.native.delete_entry_coordinates(hash);
	}

	deleteEntryCoordinatesBatch(hashes: Iterable<string>): void {
		this.native.delete_entry_coordinates_batch(iterableToArray(hashes));
	}

	commitEntryCoordinates(
		hash: string,
		gid: string,
		coordinates: Iterable<bigint | number | string>,
		nextHashes: Iterable<string>,
		assignedToRangeBoundary: boolean,
		requestedReplicas: number,
		hashNumber: bigint | number | string,
	): void {
		this.native.commit_entry_coordinates(
			hash,
			gid,
			integerString(hashNumber),
			[...coordinates].map(integerString),
			iterableToArray(nextHashes),
			assignedToRangeBoundary,
			requestedReplicas,
		);
	}

	commitEntryCoordinatesBatch(
		entries: Iterable<{
			hash: string;
			gid: string;
			coordinates: Iterable<bigint | number | string>;
			nextHashes: Iterable<string>;
			assignedToRangeBoundary: boolean;
			requestedReplicas: number;
			hashNumber: bigint | number | string;
		}>,
	): void {
		const rows = [...entries].map((entry) => {
			const coordinates = [...entry.coordinates].map(integerString);
			return {
				hash: entry.hash,
				gid: entry.gid,
				hashNumber: integerString(entry.hashNumber),
				coordinates,
				nextHashes: iterableToArray(entry.nextHashes),
				assignedToRangeBoundary: entry.assignedToRangeBoundary ? 1 : 0,
				requestedReplicas: entry.requestedReplicas,
			};
		});
		if (rows.length === 0) {
			return;
		}
		this.commitEntryCoordinatesColumnsBatch({
			hashes: rows.map((row) => row.hash),
			gids: rows.map((row) => row.gid),
			hashNumbers: rows.map((row) => row.hashNumber),
			coordinateBatches: rows.map((row) => row.coordinates),
			nextHashBatches: rows.map((row) => row.nextHashes),
			assignedToRangeBoundaries: new Uint8Array(
				rows.map((row) => row.assignedToRangeBoundary),
			),
			requestedReplicas: rows.map((row) => row.requestedReplicas),
		});
	}

	commitEntryCoordinatesColumnsBatch(
		columns: NativeBackboneCoordinateCommitColumns,
	): void {
		const { hashes, gids, nextHashBatches, assignedToRangeBoundaries } =
			columns;
		if (hashes.length === 0) {
			return;
		}
		validateNativeBackboneCoordinateCommitColumns(columns);
		if (
			this.native.commit_entry_coordinates_batch_u64 &&
			hasNativeBackboneNumericCoordinateCommitColumns(columns)
		) {
			this.native.commit_entry_coordinates_batch_u64(
				hashes,
				gids,
				columns.hashNumberValues,
				columns.coordinateCounts,
				columns.coordinateValues,
				nextHashBatches,
				assignedToRangeBoundaries,
				columns.requestedReplicaValues,
			);
			return;
		}
		const coordinateStringColumns =
			nativeBackboneCoordinateCommitStringColumns(columns);
		if (!this.native.commit_entry_coordinates_batch) {
			for (let i = 0; i < hashes.length; i++) {
				this.native.commit_entry_coordinates(
					hashes[i]!,
					gids[i]!,
					coordinateStringColumns.hashNumbers[i]!,
					coordinateStringColumns.coordinateBatches[i]!,
					nextHashBatches[i]!,
					assignedToRangeBoundaries[i] === 1,
					coordinateStringColumns.requestedReplicas[i]!,
				);
			}
			return;
		}
		this.native.commit_entry_coordinates_batch(
			hashes,
			gids,
			coordinateStringColumns.hashNumbers,
			coordinateStringColumns.coordinateBatches,
			nextHashBatches,
			assignedToRangeBoundaries,
			coordinateStringColumns.requestedReplicas,
		);
	}

	addGidPeers(gid: string, peers: Iterable<string>, reset = false): number {
		return this.native.add_gid_peers(gid, iterableToArray(peers), reset);
	}

	removeGidPeer(peer: string, gid?: string): void {
		this.native.remove_gid_peer(peer, gid);
	}

	removeGidPeers(peer: string, gids: Iterable<string>): void {
		const gidArray = iterableToArray(gids);
		if (this.native.remove_gid_peers) {
			this.native.remove_gid_peers(peer, gidArray);
			return;
		}
		for (const gid of gidArray) {
			this.native.remove_gid_peer(peer, gid);
		}
	}

	deleteGidPeers(gid: string): boolean {
		return this.native.delete_gid_peers(gid);
	}

	clearGidPeers(): void {
		this.native.clear_gid_peers();
	}

	markEntriesKnownByPeer(hashes: Iterable<string>, peer: string): void {
		this.native.mark_entries_known_by_peer(iterableToArray(hashes), peer);
	}

	removeEntriesKnownByPeer(hashes: Iterable<string>, peer: string): void {
		this.native.remove_entries_known_by_peer(iterableToArray(hashes), peer);
	}

	removePeerFromEntryKnownPeers(peer: string): void {
		this.native.remove_peer_from_entry_known_peers(peer);
	}

	clearEntryKnownPeers(): void {
		this.native.clear_entry_known_peers();
	}

	getGrid(
		from: bigint | number | string,
		count: number,
	): Array<number | bigint> {
		return rowsToNumbers(
			this.resolution,
			this.native.get_grid(integerString(from), count),
		);
	}

	getGidCoordinates(gid: string, count: number): Array<number | bigint> {
		return rowsToNumbers(
			this.resolution,
			this.native.get_gid_coordinates(gid, count),
		);
	}

	findLeaders(
		cursors: Iterable<bigint | number | string>,
		replicas: number,
		options?: NativeBackboneFindLeaderOptions,
	): Map<string, NativeBackboneLeaderSample> {
		const rows = this.native.find_leaders(
			[...cursors].map(integerString),
			replicas,
			...findLeaderArguments(options),
		);
		return rowsToSamples(rows) ?? new Map();
	}

	findLeadersBatch(
		items: Iterable<NativeBackboneLeaderCursorBatchInput>,
		options?: NativeBackboneFindLeaderOptions,
	): Array<Map<string, NativeBackboneLeaderSample>> {
		const entries = [...items];
		const rows = this.native.find_leaders_batch(
			entries.map((entry) => [...entry.cursors].map(integerString)),
			entries.map((entry) => entry.replicas),
			...findLeaderArguments(options),
		);
		return rows.map((row) => rowsToSamples(row) ?? new Map());
	}

	planLeadersForGid(
		gid: string,
		replicas: number,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneLeaderPlan {
		const [coordinateRows, leaderRows] = this.native.plan_entry_leaders_for_gid(
			gid,
			replicas,
			...findLeaderArguments(options),
		);
		return lazyLeaderPlanFromRows(this.resolution, coordinateRows, leaderRows);
	}

	planLeadersForGidsBatch(
		items: Iterable<NativeBackboneLeaderGidBatchInput>,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneLeaderPlan[] {
		const entries = [...items];
		const rows = this.native.plan_leaders_for_gids_batch(
			entries.map((entry) => entry.gid),
			entries.map((entry) => entry.replicas),
			...findLeaderArguments(options),
		);
		return rows.map(([coordinateRows, leaderRows]) =>
			lazyLeaderPlanFromRows(this.resolution, coordinateRows, leaderRows),
		);
	}

	planLeaderSamplesForGidsBatch(
		items: Iterable<NativeBackboneLeaderGidBatchInput>,
		options?: NativeBackboneFindLeaderOptions,
	): Array<Map<string, NativeBackboneLeaderSample>> | undefined {
		if (!this.native.plan_leader_samples_for_gids_batch) {
			return undefined;
		}
		const entries = iterableToArray(items);
		const rows = this.native.plan_leader_samples_for_gids_batch(
			entries.map((entry) => entry.gid),
			entries.map((entry) => entry.replicas),
			...findLeaderArguments(options),
		);
		return rows.map(
			(leaderRows) => rowsToSamples(leaderRows as unknown[]) ?? new Map(),
		);
	}

	planRequestPruneLeaderHints(
		hashes: Iterable<string>,
		skipHashes: Iterable<string>,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneRequestPruneHints | undefined {
		if (!this.native.plan_request_prune_leader_hints) {
			return undefined;
		}
		const [
			entryRows,
			presentBlockHashes,
			localLeaderHashes,
			peerHistoryGids,
			peerHistoryRemovedHashes,
		] = this.native.plan_request_prune_leader_hints(
			[...hashes],
			[...skipHashes],
			...findLeaderArguments(options),
		) as [unknown[], string[], string[], string[], string[]];
		const entries = new Map<
			string,
			{ hash: string; gid: string; data?: Uint8Array; replicas?: number }
		>();
		const replicaCounts = new Map<string, number>();
		for (const row of entryRows) {
			const entry = requestPruneEntryFromRow(row);
			entries.set(entry.hash, entry);
			if (entry.replicas != null) {
				replicaCounts.set(entry.hash, entry.replicas);
			}
		}
		return {
			entries,
			presentBlockHashes: new Set(presentBlockHashes),
			localLeaderHashes: new Set(localLeaderHashes),
			replicaCounts,
			peerHistoryGids,
			peerHistoryRemovedHashes: new Set(peerHistoryRemovedHashes),
		};
	}

	planRequestPruneLeaderHintColumns(
		hashes: Iterable<string>,
		skipHashes: Iterable<string>,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneRequestPruneHintColumns | undefined {
		if (!this.native.plan_request_prune_leader_hint_columns) {
			return undefined;
		}
		const [
			gids,
			data,
			presentBlockFlags,
			localLeaderFlags,
			replicaCounts,
			peerHistoryGids,
			peerHistoryRemovedFlags,
		] = this.native.plan_request_prune_leader_hint_columns(
			iterableToArray(hashes),
			iterableToArray(skipHashes),
			...findLeaderArguments(options),
		) as [
			Array<string | undefined>,
			Array<Uint8Array | undefined>,
			Uint8Array,
			Uint8Array,
			Uint32Array,
			string[],
			Uint8Array,
		];
		return {
			gids,
			data,
			presentBlockFlags,
			localLeaderFlags,
			replicaCounts,
			peerHistoryGids,
			peerHistoryRemovedFlags,
		};
	}

	planRequestPruneAllConfirmed(
		hashes: Iterable<string>,
		prunePeer: string,
		options?: NativeBackboneFindLeaderOptions & {
			omitPeerHistoryGids?: boolean;
		},
	): NativeBackboneRequestPruneAllConfirmed | undefined {
		const hashArray = iterableToArray(hashes);
		if (
			options?.omitPeerHistoryGids === true &&
			this.native.plan_request_prune_all_confirmed_no_gid_return
		) {
			return {
				allConfirmed:
					this.native.plan_request_prune_all_confirmed_no_gid_return(
						hashArray,
						prunePeer,
						...findLeaderArguments(options),
					),
				peerHistoryGids: [],
			};
		}
		if (!this.native.plan_request_prune_all_confirmed) {
			return undefined;
		}
		const [allConfirmed, peerHistoryGids] =
			this.native.plan_request_prune_all_confirmed(
				hashArray,
				prunePeer,
				...findLeaderArguments(options),
			) as [boolean, string[]];
		return {
			allConfirmed,
			peerHistoryGids,
		};
	}

	planEntryAssignmentForGid(
		gid: string,
		replicas: number,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneEntryAssignmentPlan {
		const [coordinateRows, leaderRows, assignedToRangeBoundary] =
			this.native.plan_entry_assignment_for_gid(
				gid,
				replicas,
				...findLeaderArguments(options),
			);
		return {
			coordinates: rowsToNumbers(this.resolution, coordinateRows),
			leaders: rowsToSamples(leaderRows) ?? new Map(),
			assignedToRangeBoundary,
		};
	}

	planRepairDispatchForEntries(
		input: NativeBackboneRepairDispatchInput,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneRepairDispatchPlan {
		const entries = [...input.entries];
		const pendingModes = [...input.pendingModes];
		const rows = this.native.plan_repair_dispatch_for_entries(
			entries.map((entry) => entry.hash),
			entries.map((entry) => entry.gid),
			entries.map((entry) => entry.requestedReplicas),
			entries.map((entry) => [...entry.coordinates].map(integerString)),
			pendingModes,
			pendingModes.map((mode) => [
				...(input.pendingPeersByMode.get(mode) ?? []),
			]),
			pendingModes.map((mode) => {
				const optimisticByGid = input.optimisticPeersByMode?.get(mode);
				return entries.map((entry) => [
					...(optimisticByGid?.get(entry.gid) ?? []),
				]);
			}),
			input.fullReplicaRepairCandidates
				? [...input.fullReplicaRepairCandidates]
				: [],
			input.fullReplicaRepairCandidateCount,
			...findLeaderArguments({
				...options,
				selfHash: input.selfHash,
			}),
		);
		return rowsToRepairDispatchPlan(rows);
	}

	planRepairDispatchForResidentEntries(
		input: NativeBackboneResidentRepairDispatchInput,
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneRepairDispatchPlan {
		const pendingModes = [...input.pendingModes];
		const optimisticGidsByMode: string[][] = [];
		const optimisticPeersByGidByMode: string[][][] = [];
		for (const mode of pendingModes) {
			const optimisticByGid = input.optimisticPeersByMode?.get(mode);
			const gids: string[] = [];
			const peersByGid: string[][] = [];
			if (optimisticByGid) {
				for (const [gid, peers] of optimisticByGid) {
					gids.push(gid);
					peersByGid.push([...peers]);
				}
			}
			optimisticGidsByMode.push(gids);
			optimisticPeersByGidByMode.push(peersByGid);
		}

		const rows = this.native.plan_repair_dispatch_for_resident_entries(
			pendingModes,
			pendingModes.map((mode) => [
				...(input.pendingPeersByMode.get(mode) ?? []),
			]),
			optimisticGidsByMode,
			optimisticPeersByGidByMode,
			input.fullReplicaRepairCandidates
				? [...input.fullReplicaRepairCandidates]
				: [],
			input.fullReplicaRepairCandidateCount,
			...findLeaderArguments({
				...options,
				selfHash: input.selfHash,
			}),
		);
		return rowsToRepairDispatchPlan(rows);
	}

	planLocalAppendForGidCompact(
		input: {
			entryHash: string;
			gid: string;
			hashNumber?: bigint | number | string;
			nextHashes?: Iterable<string>;
			replicas: number;
			selfHash: string;
		},
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneAppendPlan {
		const [leaderRows, isLeader, assignedToRangeBoundary, coordinatePlanRow] =
			this.native.plan_local_append_for_gid_compact(
				input.entryHash,
				input.gid,
				integerString(input.hashNumber ?? 0),
				iterableToArray(input.nextHashes),
				input.replicas,
				...findLeaderArguments({
					...options,
					selfHash: input.selfHash,
				}),
			);
		const coordinate = appendCoordinatePlanFromRow(
			this.resolution,
			coordinatePlanRow,
		);
		let coordinates: Array<number | bigint> | undefined;
		return {
			get coordinates() {
				return (coordinates ??= coordinate.coordinates);
			},
			set coordinates(value: Array<number | bigint>) {
				coordinates = value;
			},
			leaders: rowsToSamples(leaderRows),
			isLeader,
			assignedToRangeBoundary,
			coordinate,
		};
	}

	commitLocalAppendForGidCompact(
		input: {
			entryHash: string;
			gid: string;
			hashNumber?: bigint | number | string;
			nextHashes?: Iterable<string>;
			deleteHashes?: Iterable<string>;
			replicas: number;
			selfHash: string;
		},
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneAppendPlan {
		const [leaderRows, isLeader, assignedToRangeBoundary, coordinatePlanRow] =
			this.native.commit_local_append_for_gid_compact(
				input.entryHash,
				input.gid,
				integerString(input.hashNumber ?? 0),
				iterableToArray(input.nextHashes),
				iterableToArray(input.deleteHashes),
				input.replicas,
				...findLeaderArguments({
					...options,
					selfHash: input.selfHash,
				}),
			);
		const coordinate = appendCoordinatePlanFromRow(
			this.resolution,
			coordinatePlanRow,
		);
		let coordinates: Array<number | bigint> | undefined;
		return {
			get coordinates() {
				return (coordinates ??= coordinate.coordinates);
			},
			set coordinates(value: Array<number | bigint>) {
				coordinates = value;
			},
			leaders: rowsToSamples(leaderRows),
			isLeader,
			assignedToRangeBoundary,
			coordinate,
		};
	}

	planAppendForGid(
		input: {
			entryHash: string;
			gid: string;
			hashNumber?: bigint | number | string;
			nextHashes?: Iterable<string>;
			replicas: number;
			fullReplicaCandidates?: Iterable<string>;
			fallbackRecipients?: Iterable<string>;
			selfHash: string;
			deliveryEnabled: boolean;
			reliabilityAck: boolean;
			minAcks?: number;
			requireRecipients: boolean;
		},
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneAppendPlan {
		const [
			coordinateRows,
			leaderRows,
			isLeader,
			assignedToRangeBoundary,
			delivery,
			coordinatePlanRow,
		] = this.native.plan_append_for_gid(
			input.entryHash,
			input.gid,
			integerString(input.hashNumber ?? 0),
			iterableToArray(input.nextHashes),
			input.replicas,
			iterableToArray(input.fullReplicaCandidates),
			iterableToArray(input.fallbackRecipients),
			input.selfHash,
			input.deliveryEnabled,
			input.reliabilityAck,
			input.minAcks,
			input.requireRecipients,
			...findLeaderArguments({
				...options,
				selfHash: input.selfHash,
			}),
		);
		return {
			coordinates: rowsToNumbers(this.resolution, coordinateRows),
			leaders: rowsToSamples(leaderRows),
			isLeader,
			assignedToRangeBoundary,
			delivery: appendDeliveryPlanFromRow(delivery),
			coordinate: appendCoordinatePlanFromRow(
				this.resolution,
				coordinatePlanRow,
			),
		};
	}

	planAppendForGidsBatch(
		input: {
			entries: Iterable<NativeBackboneAppendEntryBatchInput>;
			fullReplicaCandidates?: Iterable<string>;
			fallbackRecipients?: Iterable<string>;
			selfHash: string;
			deliveryEnabled: boolean;
			reliabilityAck: boolean;
			minAcks?: number;
			requireRecipients: boolean;
		},
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneAppendPlan[] {
		const entries = [...input.entries];
		const rows = this.native.plan_append_for_gids_batch(
			entries.map((entry) => entry.entryHash),
			entries.map((entry) => entry.gid),
			entries.map((entry) => integerString(entry.hashNumber ?? 0)),
			entries.map((entry) => iterableToArray(entry.nextHashes)),
			entries.map((entry) => entry.replicas),
			iterableToArray(input.fullReplicaCandidates),
			iterableToArray(input.fallbackRecipients),
			input.selfHash,
			input.deliveryEnabled,
			input.reliabilityAck,
			input.minAcks,
			input.requireRecipients,
			...findLeaderArguments({
				...options,
				selfHash: input.selfHash,
			}),
		);
		return rows.map(
			([
				coordinateRows,
				leaderRows,
				isLeader,
				assignedToRangeBoundary,
				delivery,
				coordinatePlanRow,
			]) => ({
				coordinates: rowsToNumbers(this.resolution, coordinateRows),
				leaders: rowsToSamples(leaderRows),
				isLeader,
				assignedToRangeBoundary,
				delivery: appendDeliveryPlanFromRow(delivery),
				coordinate: appendCoordinatePlanFromRow(
					this.resolution,
					coordinatePlanRow,
				),
			}),
		);
	}

	planReceiveCoordinatesForGidsBatch(
		input: {
			entries: Iterable<NativeBackboneAppendEntryBatchInput>;
			selfHash: string;
		},
		options?: NativeBackboneFindLeaderOptions,
	): NativeBackboneReceiveCoordinatePlan[] {
		const entries = [...input.entries];
		const rows = this.native.plan_receive_coordinates_for_gids_batch(
			entries.map((entry) => entry.entryHash),
			entries.map((entry) => entry.gid),
			entries.map((entry) => integerString(entry.hashNumber ?? 0)),
			entries.map((entry) => iterableToArray(entry.nextHashes)),
			entries.map((entry) => entry.replicas),
			...findLeaderArguments({
				...options,
				selfHash: input.selfHash,
			}),
		);
		return rows.map(
			([
				coordinateRows,
				leaderRows,
				isLeader,
				assignedToRangeBoundary,
				coordinatePlanRow,
			]) => ({
				coordinates: rowsToNumbers(this.resolution, coordinateRows),
				leaders: rowsToSamples(leaderRows),
				isLeader,
				assignedToRangeBoundary,
				coordinate: appendCoordinatePlanFromRow(
					this.resolution,
					coordinatePlanRow,
				),
			}),
		);
	}

	appendPlainNoNextTransaction(
		input: NativeBackboneAppendInput,
	): NativeBackboneAppendResult {
		return this.preparePlainCommittedNoNextStorageAppendTransaction(input);
	}

	preparePlainNoNextStorageAppendTransaction(
		input: NativeBackboneStorageAppendInput,
	): NativeBackboneStorageAppendResult {
		const baseArgs = nativeNoNextStorageAppendArgs(input);
		const documentIndexArgs = nativeDocumentIndexArgs(input.documentIndex);
		const row =
			input.trimLengthTo == null
				? documentIndexArgs
					? this.native.prepare_plain_no_next_storage_append_document_index_transaction(
							...baseArgs,
							...documentIndexArgs,
						)
					: this.native.prepare_plain_no_next_storage_append_transaction(
							...baseArgs,
						)
				: documentIndexArgs
					? this.native.prepare_plain_no_next_storage_append_document_index_transaction_trim(
							...baseArgs,
							...documentIndexArgs,
							input.trimLengthTo,
						)
					: this.native.prepare_plain_no_next_storage_append_transaction_trim(
							...baseArgs,
							input.trimLengthTo,
						);
		return storageAppendResultFromRow(this.resolution, row);
	}

	preparePlainStorageAppendTransaction(
		input: NativeBackboneStorageAppendInput,
	): NativeBackboneStorageAppendResult {
		const baseArgs = nativeStorageAppendArgs(input);
		const documentIndexArgs = nativeDocumentIndexArgs(input.documentIndex);
		const row =
			input.trimLengthTo == null
				? documentIndexArgs
					? this.native.prepare_plain_storage_append_document_index_transaction(
							...baseArgs,
							...documentIndexArgs,
						)
					: this.native.prepare_plain_storage_append_transaction(...baseArgs)
				: documentIndexArgs
					? this.native.prepare_plain_storage_append_document_index_transaction_trim(
							...baseArgs,
							...documentIndexArgs,
							input.trimLengthTo,
						)
					: this.native.prepare_plain_storage_append_transaction_trim(
							...baseArgs,
							input.trimLengthTo,
						);
		return storageAppendResultFromRow(this.resolution, row);
	}

	preparePlainCommittedStorageAppendTransaction(
		input: NativeBackboneStorageAppendInput,
	): NativeBackboneAppendResult {
		if (input.documentDeleteKey && input.documentIndex) {
			throw new Error(
				"Native backbone append cannot both put and delete a document index row",
			);
		}
		if (input.documentDeleteKey) {
			const baseArgs = nativeStorageAppendArgs(input);
			const row =
				input.trimLengthTo == null
					? this.native.prepare_plain_committed_storage_append_document_delete_transaction(
							...baseArgs,
							input.documentDeleteKey,
						)
					: this.native.prepare_plain_committed_storage_append_document_delete_transaction_trim(
							...baseArgs,
							input.documentDeleteKey,
							input.trimLengthTo,
						);
			return committedStorageAppendResultFromRow(this.resolution, row);
		}
		const documentIndex = input.documentIndex;
		if (documentIndex?.useLatestContext) {
			if (input.resolveTrimmedEntries === false) {
				const requiredPreviousSignerPublicKey =
					documentIndex.requiredPreviousSignerPublicKey;
				if (requiredPreviousSignerPublicKey) {
					const nativeCompactRequired =
						this.native
							.prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_transaction;
					if (nativeCompactRequired) {
						const row = nativeCompactRequired.call(
							this.native,
							BigInt(input.wallTime),
							input.logical ?? 0,
							input.gid,
							input.type ?? 0,
							input.metaData,
							input.payloadData,
							input.replicas,
							input.roleAgeMs ?? 0,
							integerString(input.now ?? Date.now()),
							input.selfHash ?? "",
							input.selfReplicating ?? true,
							documentIndex.key,
							documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
							documentIndex.byteElementIndexLimit ?? 0,
							documentIndex.deleteTrimmedHeads === true,
							documentIndex.projection?.plan,
							documentIndex.projection?.encodedDocument,
							documentIndex.projection?.signer,
							requiredPreviousSignerPublicKey,
							input.trimLengthTo,
						);
						return compactCommittedLatestStorageAppendResultFromRow(
							this.resolution,
							row,
						);
					}
				}
				const projection = documentIndex.projection;
				if (projection) {
					const projectionPlanId = this.documentProjectionPlanId(
						projection.plan,
					);
					const nativeCompactPlainPutPayload =
						documentIndex.usePlainPutPayload === true
							? this.native
									.prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_plain_put_payload_transaction
							: undefined;
					if (nativeCompactPlainPutPayload) {
						const row = nativeCompactPlainPutPayload.call(
							this.native,
							BigInt(input.wallTime),
							input.logical ?? 0,
							input.gid,
							input.type ?? 0,
							input.metaData,
							input.payloadData,
							input.replicas,
							input.roleAgeMs ?? 0,
							integerString(input.now ?? Date.now()),
							input.selfHash ?? "",
							input.selfReplicating ?? true,
							documentIndex.key,
							documentIndex.byteElementIndexLimit ?? 0,
							documentIndex.deleteTrimmedHeads === true,
							projectionPlanId,
							projection.signer,
							input.trimLengthTo,
						);
						return compactCommittedLatestStorageAppendResultFromRow(
							this.resolution,
							row,
						);
					}
					const nativeCompactCached =
						this.native
							.prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_transaction;
					if (nativeCompactCached) {
						const row = nativeCompactCached.call(
							this.native,
							BigInt(input.wallTime),
							input.logical ?? 0,
							input.gid,
							input.type ?? 0,
							input.metaData,
							input.payloadData,
							input.replicas,
							input.roleAgeMs ?? 0,
							integerString(input.now ?? Date.now()),
							input.selfHash ?? "",
							input.selfReplicating ?? true,
							documentIndex.key,
							documentIndex.byteElementIndexLimit ?? 0,
							documentIndex.deleteTrimmedHeads === true,
							projectionPlanId,
							projection.encodedDocument,
							projection.signer,
							input.trimLengthTo,
						);
						return compactCommittedLatestStorageAppendResultFromRow(
							this.resolution,
							row,
						);
					}
				}
				if (
					!requiredPreviousSignerPublicKey &&
					documentIndex.usePlainPutPayload === true
				) {
					const nativeCompactPlainPutPayload =
						this.native
							.prepare_plain_committed_storage_append_document_index_latest_compact_plain_put_payload_transaction;
					if (nativeCompactPlainPutPayload) {
						const row = nativeCompactPlainPutPayload.call(
							this.native,
							BigInt(input.wallTime),
							input.logical ?? 0,
							input.gid,
							input.type ?? 0,
							input.metaData,
							input.payloadData,
							input.replicas,
							input.roleAgeMs ?? 0,
							integerString(input.now ?? Date.now()),
							input.selfHash ?? "",
							input.selfReplicating ?? true,
							documentIndex.key,
							documentIndex.byteElementIndexLimit ?? 0,
							documentIndex.deleteTrimmedHeads === true,
							input.trimLengthTo,
						);
						return compactCommittedLatestStorageAppendResultFromRow(
							this.resolution,
							row,
						);
					}
				}
				const nativeCompact =
					this.native
						.prepare_plain_committed_storage_append_document_index_latest_compact_transaction;
				if (nativeCompact) {
					const row = nativeCompact.call(
						this.native,
						BigInt(input.wallTime),
						input.logical ?? 0,
						input.gid,
						input.type ?? 0,
						input.metaData,
						input.payloadData,
						input.replicas,
						input.roleAgeMs ?? 0,
						integerString(input.now ?? Date.now()),
						input.selfHash ?? "",
						input.selfReplicating ?? true,
						documentIndex.key,
						documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
						documentIndex.byteElementIndexLimit ?? 0,
						documentIndex.deleteTrimmedHeads === true,
						documentIndex.projection?.plan,
						documentIndex.projection?.encodedDocument,
						documentIndex.projection?.signer,
						input.trimLengthTo,
					);
					return compactCommittedLatestStorageAppendResultFromRow(
						this.resolution,
						row,
					);
				}
			}
			const requiredPreviousSignerPublicKey =
				documentIndex.requiredPreviousSignerPublicKey;
			if (requiredPreviousSignerPublicKey) {
				const requiredPreviousSignerTransaction =
					this.native
						.prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_transaction;
				if (!requiredPreviousSignerTransaction) {
					throw new Error(
						"Native backbone requires previous-signer policy transaction support",
					);
				}
				const row = requiredPreviousSignerTransaction.call(
					this.native,
					BigInt(input.wallTime),
					input.logical ?? 0,
					input.gid,
					input.type ?? 0,
					input.metaData,
					input.payloadData,
					input.replicas,
					input.roleAgeMs ?? 0,
					integerString(input.now ?? Date.now()),
					input.selfHash ?? "",
					input.selfReplicating ?? true,
					input.resolveTrimmedEntries !== false,
					documentIndex.key,
					documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
					documentIndex.byteElementIndexLimit ?? 0,
					documentIndex.deleteTrimmedHeads === true,
					documentIndex.projection?.plan,
					documentIndex.projection?.encodedDocument,
					documentIndex.projection?.signer,
					requiredPreviousSignerPublicKey,
					input.trimLengthTo,
				);
				return committedStorageAppendResultFromRow(this.resolution, row);
			}
			const projection = documentIndex.projection;
			if (projection) {
				const row =
					this.native.prepare_plain_committed_storage_append_document_index_latest_cached_plan_transaction(
						BigInt(input.wallTime),
						input.logical ?? 0,
						input.gid,
						input.type ?? 0,
						input.metaData,
						input.payloadData,
						input.replicas,
						input.roleAgeMs ?? 0,
						integerString(input.now ?? Date.now()),
						input.selfHash ?? "",
						input.selfReplicating ?? true,
						input.resolveTrimmedEntries !== false,
						documentIndex.key,
						documentIndex.byteElementIndexLimit ?? 0,
						documentIndex.deleteTrimmedHeads === true,
						this.documentProjectionPlanId(projection.plan),
						projection.encodedDocument,
						projection.signer,
						input.trimLengthTo,
					);
				return committedStorageAppendResultFromRow(this.resolution, row);
			}
			const row =
				this.native.prepare_plain_committed_storage_append_document_index_latest_transaction(
					BigInt(input.wallTime),
					input.logical ?? 0,
					input.gid,
					input.type ?? 0,
					input.metaData,
					input.payloadData,
					input.replicas,
					input.roleAgeMs ?? 0,
					integerString(input.now ?? Date.now()),
					input.selfHash ?? "",
					input.selfReplicating ?? true,
					input.resolveTrimmedEntries !== false,
					documentIndex.key,
					documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
					documentIndex.byteElementIndexLimit ?? 0,
					documentIndex.deleteTrimmedHeads === true,
					documentIndex.projection?.plan,
					documentIndex.projection?.encodedDocument,
					documentIndex.projection?.signer,
					input.trimLengthTo,
				);
			return committedStorageAppendResultFromRow(this.resolution, row);
		}
		const baseArgs = nativeStorageAppendArgs(input);
		const documentIndexArgs = nativeDocumentIndexArgs(documentIndex);
		const row =
			input.trimLengthTo == null
				? documentIndexArgs
					? this.native.prepare_plain_committed_storage_append_document_index_transaction(
							...baseArgs,
							...documentIndexArgs,
						)
					: this.native.prepare_plain_committed_storage_append_transaction(
							...baseArgs,
						)
				: documentIndexArgs
					? this.native.prepare_plain_committed_storage_append_document_index_transaction_trim(
							...baseArgs,
							...documentIndexArgs,
							input.trimLengthTo,
						)
					: this.native.prepare_plain_committed_storage_append_transaction_trim(
							...baseArgs,
							input.trimLengthTo,
						);
		return committedStorageAppendResultFromRow(this.resolution, row);
	}

	preparePlainCommittedStorageAppendDocumentIndexLatestBatchTransaction(
		input: NativeBackboneCommittedLatestDocumentIndexBatchInput,
	): NativeBackboneAppendResult[] | undefined {
		if (input.entries.length === 0) {
			return [];
		}
		const useCompact = input.resolveTrimmedEntries === false;
		const requiredPreviousSignerPublicKeys = input.entries
			.map((entry) => entry.documentIndex.requiredPreviousSignerPublicKey)
			.filter((key): key is Uint8Array => !!key);
		const requiredPreviousSignerPublicKey = requiredPreviousSignerPublicKeys[0];
		if (
			requiredPreviousSignerPublicKeys.length > 0 &&
			requiredPreviousSignerPublicKeys.length !== input.entries.length
		) {
			return undefined;
		}
		if (
			requiredPreviousSignerPublicKey &&
			requiredPreviousSignerPublicKeys.some(
				(key) =>
					key.byteLength !== requiredPreviousSignerPublicKey.byteLength ||
					key.some(
						(byte, index) => byte !== requiredPreviousSignerPublicKey[index],
					),
			)
		) {
			return undefined;
		}
		const projected = input.entries.every(
			(entry) => entry.documentIndex.projection,
		);
		if (projected) {
			const usePlainPutPayload = input.entries.every(
				(entry) => entry.documentIndex.usePlainPutPayload === true,
			);
			const baseArgs = [
				new BigUint64Array(
					input.entries.map((entry) => BigInt(entry.wallTime)),
				),
				new Uint32Array(input.entries.map((entry) => entry.logical ?? 0)),
				input.entries.map((entry) => entry.gid),
				input.type ?? 0,
				input.entries.map((entry) => entry.metaData),
				input.entries.map((entry) => entry.payloadData),
				input.replicas,
				input.roleAgeMs ?? 0,
				integerString(input.now ?? Date.now()),
				input.selfHash ?? "",
				input.selfReplicating ?? true,
			] as const;
			const documentPlanArgs = [
				input.entries.map((entry) => entry.documentIndex.key),
				input.documentByteElementIndexLimit ?? 0,
				input.documentDeleteTrimmedHeads === true,
				new Uint32Array(
					input.entries.map((entry) =>
						this.documentProjectionPlanId(entry.documentIndex.projection!.plan),
					),
				),
			] as const;
			const documentEncodedDocuments = input.entries.map(
				(entry) => entry.documentIndex.projection!.encodedDocument,
			);
			const documentSigners = input.entries.map(
				(entry) => entry.documentIndex.projection!.signer,
			);
			const nativeCompactCachedBatch =
				this.native
					.prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_batch_transaction;
			const nativeCompactCachedPlainPayloadBatch =
				this.native
					.prepare_plain_committed_storage_append_document_index_latest_cached_plan_compact_plain_put_payload_batch_transaction;
			if (requiredPreviousSignerPublicKey) {
				if (useCompact) {
					const nativeRequiredCompactCachedBatch =
						this.native
							.prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_cached_plan_compact_batch_transaction;
					if (!nativeRequiredCompactCachedBatch) {
						return undefined;
					}
					const rows = nativeRequiredCompactCachedBatch.call(
						this.native,
						...baseArgs,
						...documentPlanArgs,
						documentEncodedDocuments,
						documentSigners,
						requiredPreviousSignerPublicKey,
						input.trimLengthTo,
					);
					return rows.map((row) =>
						compactCommittedLatestStorageAppendResultFromRow(
							this.resolution,
							row,
						),
					);
				}
				const nativeRequiredCachedBatch =
					this.native
						.prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_cached_plan_batch_transaction;
				if (!nativeRequiredCachedBatch) {
					return undefined;
				}
				const rows = nativeRequiredCachedBatch.call(
					this.native,
					...baseArgs,
					input.resolveTrimmedEntries !== false,
					...documentPlanArgs,
					documentEncodedDocuments,
					documentSigners,
					requiredPreviousSignerPublicKey,
					input.trimLengthTo,
				);
				return rows.map((row) =>
					committedStorageAppendResultFromRow(this.resolution, row),
				);
			}
			if (
				useCompact &&
				usePlainPutPayload &&
				nativeCompactCachedPlainPayloadBatch
			) {
				const rows = nativeCompactCachedPlainPayloadBatch.call(
					this.native,
					...baseArgs,
					...documentPlanArgs,
					documentSigners,
					input.trimLengthTo,
				);
				return rows.map((row) =>
					compactCommittedLatestStorageAppendResultFromRow(
						this.resolution,
						row,
					),
				);
			}
			if (useCompact && nativeCompactCachedBatch) {
				const rows = nativeCompactCachedBatch.call(
					this.native,
					...baseArgs,
					...documentPlanArgs,
					documentEncodedDocuments,
					documentSigners,
					input.trimLengthTo,
				);
				return rows.map((row) =>
					compactCommittedLatestStorageAppendResultFromRow(
						this.resolution,
						row,
					),
				);
			}
			const nativeCachedBatch =
				this.native
					.prepare_plain_committed_storage_append_document_index_latest_cached_plan_batch_transaction;
			if (!nativeCachedBatch) {
				return undefined;
			}
			const rows = nativeCachedBatch.call(
				this.native,
				...baseArgs,
				input.resolveTrimmedEntries !== false,
				...documentPlanArgs,
				documentEncodedDocuments,
				documentSigners,
				input.trimLengthTo,
			);
			return rows.map((row) =>
				committedStorageAppendResultFromRow(this.resolution, row),
			);
		}
		if (
			input.entries.some((entry) => entry.documentIndex.projection) ||
			input.entries.some((entry) => !entry.documentIndex.valuePrefixBytes)
		) {
			return undefined;
		}
		const baseArgs = [
			new BigUint64Array(input.entries.map((entry) => BigInt(entry.wallTime))),
			new Uint32Array(input.entries.map((entry) => entry.logical ?? 0)),
			input.entries.map((entry) => entry.gid),
			input.type ?? 0,
			input.entries.map((entry) => entry.metaData),
			input.entries.map((entry) => entry.payloadData),
			input.replicas,
			input.roleAgeMs ?? 0,
			integerString(input.now ?? Date.now()),
			input.selfHash ?? "",
			input.selfReplicating ?? true,
		] as const;
		const documentKeys = input.entries.map((entry) => entry.documentIndex.key);
		const usePlainPutPayload = input.entries.every(
			(entry) => entry.documentIndex.usePlainPutPayload === true,
		);
		if (!requiredPreviousSignerPublicKey && useCompact && usePlainPutPayload) {
			const nativeCompactPlainPutPayloadBatch =
				this.native
					.prepare_plain_committed_storage_append_document_index_latest_compact_plain_put_payload_batch_transaction;
			if (nativeCompactPlainPutPayloadBatch) {
				const rows = nativeCompactPlainPutPayloadBatch.call(
					this.native,
					...baseArgs,
					documentKeys,
					input.documentByteElementIndexLimit ?? 0,
					input.documentDeleteTrimmedHeads === true,
					input.trimLengthTo,
				);
				return rows.map((row) =>
					compactCommittedLatestStorageAppendResultFromRow(
						this.resolution,
						row,
					),
				);
			}
		}
		const documentValuePrefixBytes = input.entries.map(
			(entry) => entry.documentIndex.valuePrefixBytes!,
		);
		const documentByteElementIndexLimit =
			input.documentByteElementIndexLimit ?? 0;
		const documentDeleteTrimmedHeads =
			input.documentDeleteTrimmedHeads === true;
		const documentArgs = [
			documentKeys,
			documentValuePrefixBytes,
			documentByteElementIndexLimit,
			documentDeleteTrimmedHeads,
			input.trimLengthTo,
		] as const;
		if (requiredPreviousSignerPublicKey) {
			if (useCompact) {
				const nativeRequiredCompactBatch =
					this.native
						.prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_compact_batch_transaction;
				if (!nativeRequiredCompactBatch) {
					return undefined;
				}
				const rows = nativeRequiredCompactBatch.call(
					this.native,
					...baseArgs,
					documentKeys,
					documentValuePrefixBytes,
					documentByteElementIndexLimit,
					documentDeleteTrimmedHeads,
					requiredPreviousSignerPublicKey,
					input.trimLengthTo,
				);
				return rows.map((row) =>
					compactCommittedLatestStorageAppendResultFromRow(
						this.resolution,
						row,
					),
				);
			}
			const nativeRequiredBatch =
				this.native
					.prepare_plain_committed_storage_append_document_index_latest_required_previous_signer_batch_transaction;
			if (!nativeRequiredBatch) {
				return undefined;
			}
			const rows = nativeRequiredBatch.call(
				this.native,
				...baseArgs,
				input.resolveTrimmedEntries !== false,
				documentKeys,
				documentValuePrefixBytes,
				documentByteElementIndexLimit,
				documentDeleteTrimmedHeads,
				requiredPreviousSignerPublicKey,
				input.trimLengthTo,
			);
			return rows.map((row) =>
				committedStorageAppendResultFromRow(this.resolution, row),
			);
		}
		const nativeCompactBatch =
			this.native
				.prepare_plain_committed_storage_append_document_index_latest_compact_batch_transaction;
		if (useCompact && nativeCompactBatch) {
			const rows = nativeCompactBatch.call(
				this.native,
				...baseArgs,
				...documentArgs,
			);
			return rows.map((row) =>
				compactCommittedLatestStorageAppendResultFromRow(this.resolution, row),
			);
		}
		const nativeBatch =
			this.native
				.prepare_plain_committed_storage_append_document_index_latest_batch_transaction;
		if (!nativeBatch) {
			return undefined;
		}
		const rows = nativeBatch.call(
			this.native,
			...baseArgs,
			input.resolveTrimmedEntries !== false,
			...documentArgs,
		);
		return rows.map((row) =>
			committedStorageAppendResultFromRow(this.resolution, row),
		);
	}

	preparePlainCommittedNoNextStorageAppendTransaction(
		input: NativeBackboneStorageAppendInput,
	): NativeBackboneAppendResult {
		const baseArgs = nativeNoNextStorageAppendArgs(input);
		const projection = input.documentIndex?.projection;
		if (input.documentIndex && projection) {
			const documentIndexArgs = [
				input.documentIndex.key,
				input.documentIndex.existingCreated == null
					? ""
					: integerString(input.documentIndex.existingCreated),
				input.documentIndex.byteElementIndexLimit ?? 0,
				input.documentIndex.deleteTrimmedHeads === true,
				this.documentProjectionPlanId(projection.plan),
				projection.encodedDocument,
				projection.signer,
			] as const;
			const row =
				input.trimLengthTo == null
					? this.native.prepare_plain_committed_no_next_storage_append_document_index_cached_plan_transaction(
							...baseArgs,
							...documentIndexArgs,
						)
					: this.native.prepare_plain_committed_no_next_storage_append_document_index_cached_plan_transaction_trim(
							...baseArgs,
							...documentIndexArgs,
							input.trimLengthTo,
						);
			return committedStorageAppendResultFromRow(this.resolution, row);
		}
		const documentIndexArgs = nativeDocumentIndexArgs(input.documentIndex);
		const row =
			input.trimLengthTo == null
				? documentIndexArgs
					? this.native.prepare_plain_committed_no_next_storage_append_document_index_transaction(
							...baseArgs,
							...documentIndexArgs,
						)
					: this.native.prepare_plain_committed_no_next_storage_append_transaction(
							...baseArgs,
						)
				: documentIndexArgs
					? this.native.prepare_plain_committed_no_next_storage_append_document_index_transaction_trim(
							...baseArgs,
							...documentIndexArgs,
							input.trimLengthTo,
						)
					: this.native.prepare_plain_committed_no_next_storage_append_transaction_trim(
							...baseArgs,
							input.trimLengthTo,
						);
		return committedStorageAppendResultFromRow(this.resolution, row);
	}

	preparePlainCommittedNoNextStorageAppendDocumentIndexCompactTransaction(
		input: NativeBackboneStorageAppendInput,
	): NativeBackboneAppendResult {
		const documentIndex = input.documentIndex;
		if (!documentIndex) {
			return this.preparePlainCommittedNoNextStorageAppendTransaction(input);
		}
		const projection = documentIndex.projection;
		if (projection) {
			const projectionPlanId = this.documentProjectionPlanId(projection.plan);
			const plainPutPayload =
				documentIndex.usePlainPutPayload === true
					? this.native
							.prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_plain_put_payload_transaction
					: undefined;
			const row = plainPutPayload
				? plainPutPayload.call(
						this.native,
						BigInt(input.wallTime),
						input.logical ?? 0,
						input.gid,
						input.type ?? 0,
						input.metaData,
						input.payloadData,
						input.replicas,
						input.roleAgeMs ?? 0,
						integerString(input.now ?? Date.now()),
						input.selfHash ?? "",
						input.selfReplicating ?? true,
						documentIndex.key,
						documentIndex.existingCreated == null
							? ""
							: integerString(documentIndex.existingCreated),
						documentIndex.byteElementIndexLimit ?? 0,
						documentIndex.deleteTrimmedHeads === true,
						projectionPlanId,
						projection.signer,
						input.trimLengthTo,
					)
				: this.native.prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_transaction(
						BigInt(input.wallTime),
						input.logical ?? 0,
						input.gid,
						input.type ?? 0,
						input.metaData,
						input.payloadData,
						input.replicas,
						input.roleAgeMs ?? 0,
						integerString(input.now ?? Date.now()),
						input.selfHash ?? "",
						input.selfReplicating ?? true,
						documentIndex.key,
						documentIndex.existingCreated == null
							? ""
							: integerString(documentIndex.existingCreated),
						documentIndex.byteElementIndexLimit ?? 0,
						documentIndex.deleteTrimmedHeads === true,
						projectionPlanId,
						projection.encodedDocument,
						projection.signer,
						input.trimLengthTo,
					);
			return compactCommittedNoNextStorageAppendResultFromRow(
				this.resolution,
				row,
			);
		}
		if (documentIndex.usePlainPutPayload === true) {
			const plainPutPayload =
				this.native
					.prepare_plain_committed_no_next_storage_append_document_index_compact_plain_put_payload_transaction;
			if (plainPutPayload) {
				const row = plainPutPayload.call(
					this.native,
					BigInt(input.wallTime),
					input.logical ?? 0,
					input.gid,
					input.type ?? 0,
					input.metaData,
					input.payloadData,
					input.replicas,
					input.roleAgeMs ?? 0,
					integerString(input.now ?? Date.now()),
					input.selfHash ?? "",
					input.selfReplicating ?? true,
					documentIndex.key,
					documentIndex.existingCreated == null
						? ""
						: integerString(documentIndex.existingCreated),
					documentIndex.byteElementIndexLimit ?? 0,
					documentIndex.deleteTrimmedHeads === true,
					input.trimLengthTo,
				);
				return compactCommittedNoNextStorageAppendResultFromRow(
					this.resolution,
					row,
				);
			}
		}
		const row =
			this.native.prepare_plain_committed_no_next_storage_append_document_index_compact_transaction(
				BigInt(input.wallTime),
				input.logical ?? 0,
				input.gid,
				input.type ?? 0,
				input.metaData,
				input.payloadData,
				input.replicas,
				input.roleAgeMs ?? 0,
				integerString(input.now ?? Date.now()),
				input.selfHash ?? "",
				input.selfReplicating ?? true,
				documentIndex.key,
				documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
				documentIndex.existingCreated == null
					? ""
					: integerString(documentIndex.existingCreated),
				documentIndex.byteElementIndexLimit ?? 0,
				documentIndex.deleteTrimmedHeads === true,
				input.trimLengthTo,
			);
		return compactCommittedNoNextStorageAppendResultFromRow(
			this.resolution,
			row,
		);
	}

	preparePlainCommittedNoNextStorageAppendDocumentIndexCompactBatchTransaction(
		input: NativeBackboneCommittedNoNextDocumentIndexBatchInput,
	): NativeBackboneAppendResult[] | undefined {
		if (input.entries.length === 0) {
			return [];
		}
		const projected = input.entries.every(
			(entry) => entry.documentIndex.projection,
		);
		if (projected) {
			const usePlainPutPayload = input.entries.every(
				(entry) => entry.documentIndex.usePlainPutPayload === true,
			);
			const baseArgs = [
				new BigUint64Array(
					input.entries.map((entry) => BigInt(entry.wallTime)),
				),
				new Uint32Array(input.entries.map((entry) => entry.logical ?? 0)),
				input.entries.map((entry) => entry.gid),
				input.type ?? 0,
				input.entries.map((entry) => entry.metaData),
				input.entries.map((entry) => entry.payloadData),
				input.replicas,
				input.roleAgeMs ?? 0,
				integerString(input.now ?? Date.now()),
				input.selfHash ?? "",
				input.selfReplicating ?? true,
				input.entries.map((entry) => entry.documentIndex.key),
				input.entries.map((entry) =>
					entry.documentIndex.existingCreated == null
						? ""
						: integerString(entry.documentIndex.existingCreated),
				),
				input.documentByteElementIndexLimit ?? 0,
				input.documentDeleteTrimmedHeads === true,
				new Uint32Array(
					input.entries.map((entry) =>
						this.documentProjectionPlanId(entry.documentIndex.projection!.plan),
					),
				),
			] as const;
			const rows = usePlainPutPayload
				? this.native.prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_plain_put_payload_batch_transaction?.call(
						this.native,
						...baseArgs,
						input.entries.map(
							(entry) => entry.documentIndex.projection!.signer,
						),
						input.trimLengthTo,
					)
				: this.native.prepare_plain_committed_no_next_storage_append_document_index_cached_plan_compact_batch_transaction?.call(
						this.native,
						...baseArgs,
						input.entries.map(
							(entry) => entry.documentIndex.projection!.encodedDocument,
						),
						input.entries.map(
							(entry) => entry.documentIndex.projection!.signer,
						),
						input.trimLengthTo,
					);
			if (!rows) {
				return undefined;
			}
			return rows.map((row) =>
				compactCommittedNoNextStorageAppendResultFromRow(this.resolution, row),
			);
		}
		if (
			input.entries.some((entry) => entry.documentIndex.projection) ||
			input.entries.some((entry) => !entry.documentIndex.valuePrefixBytes)
		) {
			return undefined;
		}
		const usePlainPutPayload = input.entries.every(
			(entry) => entry.documentIndex.usePlainPutPayload === true,
		);
		if (usePlainPutPayload) {
			const nativeBatch =
				this.native
					.prepare_plain_committed_no_next_storage_append_document_index_compact_plain_put_payload_batch_transaction;
			if (nativeBatch) {
				const rows = nativeBatch.call(
					this.native,
					new BigUint64Array(
						input.entries.map((entry) => BigInt(entry.wallTime)),
					),
					new Uint32Array(input.entries.map((entry) => entry.logical ?? 0)),
					input.entries.map((entry) => entry.gid),
					input.type ?? 0,
					input.entries.map((entry) => entry.metaData),
					input.entries.map((entry) => entry.payloadData),
					input.replicas,
					input.roleAgeMs ?? 0,
					integerString(input.now ?? Date.now()),
					input.selfHash ?? "",
					input.selfReplicating ?? true,
					input.entries.map((entry) => entry.documentIndex.key),
					input.entries.map((entry) =>
						entry.documentIndex.existingCreated == null
							? ""
							: integerString(entry.documentIndex.existingCreated),
					),
					input.documentByteElementIndexLimit ?? 0,
					input.documentDeleteTrimmedHeads === true,
					input.trimLengthTo,
				);
				return rows.map((row) =>
					compactCommittedNoNextStorageAppendResultFromRow(
						this.resolution,
						row,
					),
				);
			}
		}
		const nativeBatch =
			this.native
				.prepare_plain_committed_no_next_storage_append_document_index_compact_batch_transaction;
		if (!nativeBatch) {
			return undefined;
		}
		const rows = nativeBatch.call(
			this.native,
			new BigUint64Array(input.entries.map((entry) => BigInt(entry.wallTime))),
			new Uint32Array(input.entries.map((entry) => entry.logical ?? 0)),
			input.entries.map((entry) => entry.gid),
			input.type ?? 0,
			input.entries.map((entry) => entry.metaData),
			input.entries.map((entry) => entry.payloadData),
			input.replicas,
			input.roleAgeMs ?? 0,
			integerString(input.now ?? Date.now()),
			input.selfHash ?? "",
			input.selfReplicating ?? true,
			input.entries.map((entry) => entry.documentIndex.key),
			input.entries.map(
				(entry) => entry.documentIndex.valuePrefixBytes ?? EMPTY_UINT8_ARRAY,
			),
			input.entries.map((entry) =>
				entry.documentIndex.existingCreated == null
					? ""
					: integerString(entry.documentIndex.existingCreated),
			),
			input.documentByteElementIndexLimit ?? 0,
			input.documentDeleteTrimmedHeads === true,
			input.trimLengthTo,
		);
		return rows.map((row) =>
			compactCommittedNoNextStorageAppendResultFromRow(this.resolution, row),
		);
	}
}

export class NativeBackboneMemoryCoordinatePersistenceStore
	implements NativeBackboneCoordinatePersistenceStore
{
	readonly files = new Map<string, Uint8Array>();

	async read(name: string): Promise<Uint8Array | undefined> {
		const file = this.files.get(validateCoordinatePersistenceName(name));
		return file ? copyBytes(file) : undefined;
	}

	async readLimited(
		name: string,
		maxBytes: number,
	): Promise<Uint8Array | undefined> {
		const validName = validateCoordinatePersistenceName(name);
		const limit = validateCoordinatePersistenceReadMaxBytes(maxBytes);
		const file = this.files.get(validName);
		if (file) {
			assertCoordinatePersistenceReadWithinLimit(
				validName,
				limit,
				file.byteLength,
			);
		}
		return file ? copyBytes(file) : undefined;
	}

	async write(name: string, bytes: Uint8Array): Promise<void> {
		this.files.set(validateCoordinatePersistenceName(name), copyBytes(bytes));
	}

	async append(name: string, bytes: Uint8Array): Promise<void> {
		const validName = validateCoordinatePersistenceName(name);
		const existing = this.files.get(validName);
		this.files.set(
			validName,
			existing ? concatBytes([existing, bytes]) : copyBytes(bytes),
		);
	}

	async remove(name: string): Promise<void> {
		this.files.delete(validateCoordinatePersistenceName(name));
	}

	async flush(_name?: string): Promise<void> {}
}

export class NativeBackboneNodeCoordinatePersistenceStore
	implements NativeBackboneCoordinatePersistenceStore
{
	private readonly appendHandles = new Map<
		string,
		Promise<NativeBackboneNodeAppendFileHandle>
	>();
	private readonly filePaths = new Map<string, string>();
	private directoryEnsured = false;
	private appendFailure: unknown;
	readonly readLimited?: (
		name: string,
		maxBytes: number,
	) => Promise<Uint8Array | undefined>;
	readonly durableBarrier?: (name?: string) => Promise<void>;
	readonly atomicReplace?: (name: string, bytes: Uint8Array) => Promise<void>;

	constructor(
		private readonly directory: string,
		private readonly fs?: NativeBackboneNodeFs,
	) {
		// The default Node backend has FileHandle.sync. Injected test/custom
		// backends only advertise durability when they at least expose open(); the
		// barrier itself verifies sync on every opened handle before ACK.
		if (!fs || typeof fs.open === "function") {
			this.durableBarrier = (name) => this.syncDurably(name);
		}
		if (!fs || typeof fs.openBoundedRead === "function") {
			this.readLimited = (name, maxBytes) =>
				this.readWithinLimit(name, maxBytes);
		}
		if (
			!fs ||
			(typeof fs.open === "function" && typeof fs.rename === "function")
		) {
			this.atomicReplace = (name, bytes) => this.replaceAtomically(name, bytes);
		}
	}

	private async nodeFs(): Promise<NativeBackboneNodeFs> {
		return this.fs ?? (await importNodeFs());
	}

	private async filePath(name: string): Promise<string> {
		const validName = validateCoordinatePersistenceName(name);
		let path = this.filePaths.get(validName);
		if (path === undefined) {
			path = (await importNodePathJoin())(this.directory, validName);
			this.filePaths.set(validName, path);
		}
		return path;
	}

	private async ensureDirectory(): Promise<NativeBackboneNodeFs> {
		const fs = await this.nodeFs();
		if (!this.directoryEnsured) {
			await fs.mkdir(this.directory, { recursive: true });
			this.directoryEnsured = true;
		}
		return fs;
	}

	private async closeAppendHandle(path: string): Promise<void> {
		const handle = this.appendHandles.get(path);
		if (!handle) {
			return;
		}
		this.appendHandles.delete(path);
		await (await handle).close();
	}

	private async appendHandle(
		fs: NativeBackboneNodeFs,
		path: string,
	): Promise<NativeBackboneNodeAppendFileHandle | undefined> {
		if (!fs.open) {
			return undefined;
		}
		let handle = this.appendHandles.get(path);
		if (!handle) {
			handle = fs.open(path, "a");
			this.appendHandles.set(path, handle);
		}
		return handle;
	}

	async read(name: string): Promise<Uint8Array | undefined> {
		const fs = await this.nodeFs();
		try {
			return await fs.readFile(await this.filePath(name));
		} catch (error) {
			if (isNotFoundError(error)) {
				return undefined;
			}
			throw error;
		}
	}

	private async readWithinLimit(
		name: string,
		maxBytes: number,
	): Promise<Uint8Array | undefined> {
		const validName = validateCoordinatePersistenceName(name);
		const limit = validateCoordinatePersistenceReadMaxBytes(maxBytes);
		const fs = await this.nodeFs();
		const path = await this.filePath(validName);
		let handle: NativeBackboneNodeBoundedReadFileHandle | undefined;
		try {
			if (this.fs) {
				handle = await this.fs.openBoundedRead!(path);
			} else {
				if (!fs.open) {
					throw new Error(
						"Default Node coordinate persistence does not expose FileHandle.open",
					);
				}
				const opened = await fs.open(path, "r");
				if (!opened.stat || !opened.read) {
					await opened.close();
					throw new Error(
						"Default Node coordinate persistence bounded reads require FileHandle.stat and FileHandle.read",
					);
				}
				handle = opened as NativeBackboneNodeBoundedReadFileHandle;
			}
		} catch (error) {
			if (isNotFoundError(error)) {
				return undefined;
			}
			throw error;
		}
		try {
			const initial = await handle.stat({ bigint: true });
			if (typeof initial.size !== "bigint" || initial.size < 0n) {
				throw new Error(
					"Node coordinate persistence returned an invalid bigint file size",
				);
			}
			assertCoordinatePersistenceReadWithinLimit(
				validName,
				limit,
				initial.size,
			);
			if (initial.size > BigInt(Number.MAX_SAFE_INTEGER)) {
				throw new RangeError(
					"Node coordinate persistence file is too large to materialize safely",
				);
			}
			const byteLength = Number(initial.size);
			const bytes = new Uint8Array(byteLength);
			let offset = 0;
			while (offset < byteLength) {
				const { bytesRead } = await handle.read(
					bytes,
					offset,
					byteLength - offset,
					offset,
				);
				if (
					!Number.isSafeInteger(bytesRead) ||
					bytesRead <= 0 ||
					bytesRead > byteLength - offset
				) {
					throw new Error(
						"Node coordinate persistence file changed during a bounded read",
					);
				}
				offset += bytesRead;
			}
			const growthProbe = new Uint8Array(1);
			const { bytesRead: growthBytes } = await handle.read(
				growthProbe,
				0,
				1,
				byteLength,
			);
			if (
				!Number.isSafeInteger(growthBytes) ||
				growthBytes < 0 ||
				growthBytes > 1
			) {
				throw new Error(
					"Node coordinate persistence returned invalid bounded read progress",
				);
			}
			const final = await handle.stat({ bigint: true });
			if (typeof final.size !== "bigint" || final.size < 0n) {
				throw new Error(
					"Node coordinate persistence returned an invalid bigint file size",
				);
			}
			if (growthBytes !== 0 || final.size > initial.size) {
				assertCoordinatePersistenceReadWithinLimit(
					validName,
					limit,
					final.size > initial.size ? final.size : initial.size + 1n,
				);
				throw new Error(
					"Node coordinate persistence file changed during a bounded read",
				);
			}
			if (final.size !== initial.size) {
				throw new Error(
					"Node coordinate persistence file changed during a bounded read",
				);
			}
			return bytes;
		} finally {
			await handle.close();
		}
	}

	async write(name: string, bytes: Uint8Array): Promise<void> {
		const fs = await this.ensureDirectory();
		const path = await this.filePath(name);
		await this.closeAppendHandle(path);
		await fs.writeFile(path, bytes);
	}

	private async replaceAtomically(
		name: string,
		bytes: Uint8Array,
	): Promise<void> {
		const fs = await this.ensureDirectory();
		if (!fs.open || !fs.rename) {
			throw new Error(
				"Node coordinate persistence does not expose atomic file replacement",
			);
		}
		const validName = validateCoordinatePersistenceName(name);
		const temporaryName = validateCoordinatePersistenceName(`${validName}.tmp`);
		const path = await this.filePath(validName);
		const temporaryPath = await this.filePath(temporaryName);
		await this.closeAppendHandle(path);
		await this.closeAppendHandle(temporaryPath);
		await fs.rm(temporaryPath, { force: true });
		await fs.writeFile(temporaryPath, bytes);
		let temporaryHandle: NativeBackboneNodeAppendFileHandle | undefined;
		try {
			// Windows fsync requires a writable handle; r+ preserves existing bytes.
			temporaryHandle = await fs.open(temporaryPath, "r+");
			if (typeof temporaryHandle.sync !== "function") {
				throw new Error(
					"Node coordinate persistence atomic replacement does not expose FileHandle.sync",
				);
			}
			await temporaryHandle.sync();
		} finally {
			await temporaryHandle?.close();
		}
		await fs.rename(temporaryPath, path);
		let directoryHandle: NativeBackboneNodeAppendFileHandle | undefined;
		try {
			directoryHandle = await fs.open(this.directory, "r");
			if (typeof directoryHandle.sync !== "function") {
				throw new Error(
					"Node coordinate persistence atomic replacement does not expose directory sync",
				);
			}
			await directoryHandle.sync();
		} finally {
			await directoryHandle?.close();
		}
	}

	async append(name: string, bytes: Uint8Array): Promise<void> {
		if (this.appendFailure !== undefined) {
			throw this.appendFailure;
		}
		const fs = await this.ensureDirectory();
		const path = await this.filePath(name);
		const handle = await this.appendHandle(fs, path);
		if (handle) {
			let offset = 0;
			while (offset < bytes.byteLength) {
				let result: { bytesWritten: number };
				try {
					result = await handle.write(bytes.subarray(offset));
				} catch (error) {
					// FileHandle.write does not expose progress on rejection, even for the
					// first call, so a partial tail can not be ruled out.
					this.appendFailure ??= error;
					throw this.appendFailure;
				}
				try {
					offset += validateCoordinatePersistenceWriteProgress(
						result.bytesWritten,
						bytes.byteLength - offset,
						"Node coordinate WAL",
					);
				} catch (error) {
					this.appendFailure ??= error;
					throw this.appendFailure;
				}
			}
			return;
		}
		try {
			await fs.appendFile(path, bytes);
		} catch (error) {
			// appendFile does not report partial progress. Conservatively prevent a
			// later append from landing behind a possibly torn tail.
			this.appendFailure ??= error;
			throw this.appendFailure;
		}
	}

	async remove(name: string): Promise<void> {
		const fs = await this.nodeFs();
		const path = await this.filePath(name);
		await this.closeAppendHandle(path);
		try {
			await fs.rm(path, { force: true });
		} catch (error) {
			if (!isNotFoundError(error)) {
				throw error;
			}
		}
	}

	async flush(name?: string): Promise<void> {
		if (!this.durableBarrier) {
			return;
		}
		try {
			await this.durableBarrier(name);
		} catch (error) {
			// Ordinary buffering reads flush a named queue before discovering whether
			// the backing file exists. Missing files are expected there; strict ACK
			// paths call durableBarrier directly and therefore remain fail-closed.
			if (!name || !isNotFoundError(error)) {
				throw error;
			}
		}
	}

	private async syncDurably(name?: string): Promise<void> {
		const fs = await this.nodeFs();
		if (!fs.open) {
			throw new Error(
				"Node coordinate persistence does not expose a durable FileHandle.sync barrier",
			);
		}
		const syncHandle = async (
			handle: NativeBackboneNodeAppendFileHandle,
			target: string,
		): Promise<void> => {
			if (typeof handle.sync !== "function") {
				throw new Error(
					`Node coordinate persistence ${target} does not expose FileHandle.sync`,
				);
			}
			await handle.sync();
		};
		if (name) {
			const path = await this.filePath(name);
			const appendHandle = this.appendHandles.get(path);
			if (appendHandle) {
				await syncHandle(await appendHandle, `file ${name}`);
			} else {
				let handle: NativeBackboneNodeAppendFileHandle | undefined;
				try {
					// Reopened files have no cached writable append handle. Do not create
					// or truncate them, but retain the write access Windows fsync needs.
					handle = await fs.open(path, "r+");
					await syncHandle(handle, `file ${name}`);
				} finally {
					await handle?.close();
				}
			}
		} else {
			await Promise.all(
				[...this.appendHandles.entries()].map(async ([path, handle]) =>
					syncHandle(await handle, `file ${path}`),
				),
			);
		}
		let directoryHandle: NativeBackboneNodeAppendFileHandle | undefined;
		try {
			directoryHandle = await fs.open(this.directory, "r");
			await syncHandle(directoryHandle, "directory");
		} catch (error) {
			if (!isNotFoundError(error) && !isUnsupportedDirectorySyncError(error)) {
				throw error;
			}
		} finally {
			await directoryHandle?.close();
		}
	}

	async close(): Promise<void> {
		this.directoryEnsured = false;
		const handles = [...this.appendHandles.values()];
		this.appendHandles.clear();
		await Promise.all(handles.map(async (handle) => (await handle).close()));
	}
}

export class NativeBackboneOPFSCoordinatePersistenceStore
	implements NativeBackboneCoordinatePersistenceStore
{
	private appendFailure: unknown;

	constructor(private readonly directory: NativeBackboneOPFSDirectoryHandle) {}

	static async create(options?: {
		root?: NativeBackboneOPFSDirectoryHandle;
		directory?: string | string[];
	}): Promise<NativeBackboneOPFSCoordinatePersistenceStore> {
		const root = options?.root ?? (await this.defaultRoot());
		let directory = root;
		for (const part of this.directoryParts(options?.directory)) {
			directory = await directory.getDirectoryHandle(part, { create: true });
		}
		return new NativeBackboneOPFSCoordinatePersistenceStore(directory);
	}

	private static async defaultRoot(): Promise<NativeBackboneOPFSDirectoryHandle> {
		const storage = (
			globalThis as {
				navigator?: {
					storage?: {
						getDirectory?: () => Promise<NativeBackboneOPFSDirectoryHandle>;
					};
				};
			}
		).navigator?.storage;
		const root = await storage?.getDirectory?.();
		if (!root) {
			throw new Error("OPFS getDirectory is not available in this runtime");
		}
		return root;
	}

	private static directoryParts(directory?: string | string[]): string[] {
		if (!directory) {
			return [];
		}
		const parts = Array.isArray(directory)
			? directory
			: directory.split("/").filter(Boolean);
		return parts.map(validateCoordinatePersistenceName);
	}

	async read(name: string): Promise<Uint8Array | undefined> {
		try {
			const handle = await this.directory.getFileHandle(
				validateCoordinatePersistenceName(name),
				{ create: false },
			);
			const file = await handle.getFile();
			return new Uint8Array(await file.arrayBuffer());
		} catch (error) {
			if (isNotFoundError(error)) {
				return undefined;
			}
			throw error;
		}
	}

	async readLimited(
		name: string,
		maxBytes: number,
	): Promise<Uint8Array | undefined> {
		const validName = validateCoordinatePersistenceName(name);
		const limit = validateCoordinatePersistenceReadMaxBytes(maxBytes);
		try {
			const handle = await this.directory.getFileHandle(validName, {
				create: false,
			});
			const file = await handle.getFile();
			if (!Number.isSafeInteger(file.size) || file.size < 0) {
				throw new Error(
					"OPFS coordinate persistence returned an invalid file size",
				);
			}
			assertCoordinatePersistenceReadWithinLimit(validName, limit, file.size);
			const buffer = await file.arrayBuffer();
			if (buffer.byteLength !== file.size) {
				throw new Error(
					"OPFS coordinate persistence file changed during a bounded read",
				);
			}
			return new Uint8Array(buffer);
		} catch (error) {
			if (isNotFoundError(error)) {
				return undefined;
			}
			throw error;
		}
	}

	async write(name: string, bytes: Uint8Array): Promise<void> {
		const handle = await this.directory.getFileHandle(
			validateCoordinatePersistenceName(name),
			{ create: true },
		);
		const writable = await handle.createWritable();
		try {
			await writable.write(bytes);
		} finally {
			await writable.close();
		}
	}

	async append(name: string, bytes: Uint8Array): Promise<void> {
		if (this.appendFailure !== undefined) {
			throw this.appendFailure;
		}
		const handle = await this.directory.getFileHandle(
			validateCoordinatePersistenceName(name),
			{ create: true },
		);
		if (handle.createSyncAccessHandle) {
			let access: NativeBackboneOPFSSyncAccessHandle | undefined;
			try {
				access = await handle.createSyncAccessHandle();
			} catch {
				// Main-thread OPFS and some browser contexts do not expose sync handles.
			}
			if (access) {
				const originalSize = access.getSize();
				let offset = 0;
				try {
					while (offset < bytes.byteLength) {
						offset += validateCoordinatePersistenceWriteProgress(
							access.write(bytes.subarray(offset), {
								at: originalSize + offset,
							}),
							bytes.byteLength - offset,
							"OPFS coordinate WAL",
						);
					}
					access.flush?.();
					return;
				} catch (error) {
					try {
						access.truncate?.(originalSize);
						access.flush?.();
					} catch {
						// The sticky error below prevents appending behind a torn tail.
					}
					this.appendFailure ??= error;
					throw this.appendFailure;
				} finally {
					access.close();
				}
			}
		}
		const file = await handle.getFile();
		const writable = await handle.createWritable({ keepExistingData: true });
		try {
			await writable.seek(file.size);
			await writable.write(bytes);
			await writable.close();
		} catch (error) {
			try {
				await writable.close();
			} catch {
				// Preserve the first error; the adapter is terminal either way.
			}
			// Async OPFS reports no write progress, so failure may leave a torn tail.
			this.appendFailure ??= error;
			throw this.appendFailure;
		}
	}

	async remove(name: string): Promise<void> {
		try {
			await this.directory.removeEntry(validateCoordinatePersistenceName(name));
		} catch (error) {
			if (!isNotFoundError(error)) {
				throw error;
			}
		}
	}

	async flush(_name?: string): Promise<void> {}

	async durableBarrier(name?: string): Promise<void> {
		if (!name) {
			throw new Error(
				"OPFS coordinate persistence requires a named durable barrier",
			);
		}
		const handle = await this.directory.getFileHandle(
			validateCoordinatePersistenceName(name),
			{ create: false },
		);
		if (!handle.createSyncAccessHandle) {
			throw new Error(
				"OPFS coordinate persistence durable barriers require createSyncAccessHandle",
			);
		}
		const access = await handle.createSyncAccessHandle();
		try {
			if (typeof access.flush !== "function") {
				throw new Error(
					"OPFS coordinate persistence sync handle does not expose flush",
				);
			}
			access.flush();
		} finally {
			access.close();
		}
	}
}

const nodeCoordinateStoreFlush =
	NativeBackboneNodeCoordinatePersistenceStore.prototype.flush;

export class NativeBackboneBufferedCoordinatePersistenceStore
	implements NativeBackboneCoordinatePersistenceStore
{
	private readonly buffers = new Map<string, Uint8Array[]>();
	private bufferedBytes = 0;
	readonly readLimited?: (
		name: string,
		maxBytes: number,
	) => Promise<Uint8Array | undefined>;
	readonly supportsRemoval: boolean;
	readonly durableBarrier?: (name?: string) => Promise<void>;
	readonly atomicReplace?: (name: string, bytes: Uint8Array) => Promise<void>;

	constructor(
		private readonly inner: NativeBackboneCoordinatePersistenceStore,
		private readonly options: { maxBufferedBytes?: number } = {},
	) {
		this.supportsRemoval =
			inner.supportsRemoval ?? typeof inner.remove === "function";
		if (typeof inner.readLimited === "function") {
			const innerReadLimited = inner.readLimited.bind(inner);
			this.readLimited = (name, maxBytes) =>
				this.readWithinLimit(name, maxBytes, innerReadLimited);
		}
		if (typeof inner.durableBarrier === "function") {
			this.durableBarrier = async (name) => {
				// The stock Node flush is already a (missing-file-tolerant) sync.
				// Drain our buffers and run just the strict barrier. Other stores or
				// overrides may need a distinct flush before they can sync.
				if (
					inner instanceof NativeBackboneNodeCoordinatePersistenceStore &&
					inner.flush === nodeCoordinateStoreFlush &&
					this.flush === bufferedCoordinateStoreFlush
				) {
					await this.drainBuffers(name);
				} else {
					await this.flush(name);
				}
				await inner.durableBarrier!(name);
			};
		}
		if (typeof inner.atomicReplace === "function") {
			this.atomicReplace = async (name, bytes) => {
				await this.flush(name);
				await inner.atomicReplace!(name, bytes);
			};
		}
	}

	private buffer(name: string): Uint8Array[] {
		const validName = validateCoordinatePersistenceName(name);
		let buffer = this.buffers.get(validName);
		if (!buffer) {
			buffer = [];
			this.buffers.set(validName, buffer);
		}
		return buffer;
	}

	async read(name: string): Promise<Uint8Array | undefined> {
		await this.flush(name);
		return this.inner.read(name);
	}

	private async readWithinLimit(
		name: string,
		maxBytes: number,
		innerReadLimited: (
			name: string,
			maxBytes: number,
		) => Promise<Uint8Array | undefined>,
	): Promise<Uint8Array | undefined> {
		const validName = validateCoordinatePersistenceName(name);
		const limit = validateCoordinatePersistenceReadMaxBytes(maxBytes);
		const pending = this.buffers.get(validName);
		if (!pending || pending.length === 0) {
			return innerReadLimited(validName, limit);
		}
		const pendingLength = pending.length;
		let pendingBytes = 0n;
		for (const chunk of pending) {
			pendingBytes += BigInt(chunk.byteLength);
		}
		assertCoordinatePersistenceReadWithinLimit(validName, limit, pendingBytes);
		const remaining = limit - Number(pendingBytes);
		let existingBytes: number | undefined;
		try {
			existingBytes = (await innerReadLimited(validName, remaining))
				?.byteLength;
		} catch (error) {
			if (error instanceof NativeBackboneCoordinatePersistenceReadLimitError) {
				throw new NativeBackboneCoordinatePersistenceReadLimitError(
					validName,
					limit,
					pendingBytes + error.observedBytes,
				);
			}
			throw error;
		}
		let confirmedPendingBytes = 0n;
		for (const chunk of pending) {
			confirmedPendingBytes += BigInt(chunk.byteLength);
		}
		if (
			this.buffers.get(validName) !== pending ||
			pending.length !== pendingLength ||
			confirmedPendingBytes !== pendingBytes
		) {
			throw new Error(
				"Native backbone coordinate persistence pending bytes changed during a bounded read",
			);
		}
		assertCoordinatePersistenceReadWithinLimit(
			validName,
			limit,
			pendingBytes + BigInt(existingBytes ?? 0),
		);
		await this.flush(validName);
		return innerReadLimited(validName, limit);
	}

	async write(name: string, bytes: Uint8Array): Promise<void> {
		await this.flush(name);
		await this.inner.write(name, bytes);
	}

	async append(name: string, bytes: Uint8Array): Promise<void> {
		// Ownership of `bytes` is handed over by the persistence store
		// contract, so the chunk is buffered without a defensive copy.
		this.buffer(name).push(bytes);
		this.bufferedBytes += bytes.byteLength;
		if (
			this.options.maxBufferedBytes != null &&
			this.bufferedBytes >= this.options.maxBufferedBytes
		) {
			await this.flush();
		}
	}

	async remove(name: string): Promise<void> {
		// Chunks buffered for a file that is being removed would be deleted
		// right after being written; discard them instead of flushing.
		const validName = validateCoordinatePersistenceName(name);
		const chunks = this.buffers.get(validName);
		if (chunks) {
			this.buffers.delete(validName);
			for (const chunk of chunks) {
				this.bufferedBytes -= chunk.byteLength;
			}
		}
		if (!this.inner.remove) {
			throw new Error(
				"Native backbone coordinate persistence store does not support removal",
			);
		}
		await this.inner.remove(name);
	}

	private async drainBuffers(name?: string): Promise<void> {
		const names = name
			? [validateCoordinatePersistenceName(name)]
			: [...this.buffers.keys()];
		for (const fileName of names) {
			const chunks = this.buffers.get(fileName);
			if (!chunks || chunks.length === 0) {
				continue;
			}
			this.buffers.delete(fileName);
			const bytes = chunks.length === 1 ? chunks[0]! : concatBytes(chunks);
			this.bufferedBytes -= bytes.byteLength;
			await this.inner.append(fileName, bytes);
		}
	}

	async flush(name?: string): Promise<void> {
		await this.drainBuffers(name);
		await this.inner.flush?.(name);
	}

	async close(options?: { flush?: boolean }): Promise<void> {
		if (options?.flush === false) {
			this.buffers.clear();
			this.bufferedBytes = 0;
		} else {
			await this.flush();
		}
		await this.inner.close?.(options);
	}
}

const bufferedCoordinateStoreFlush =
	NativeBackboneBufferedCoordinatePersistenceStore.prototype.flush;

export class NativeBackboneCoordinatePersistence {
	readonly flushOnAppend: boolean;
	private readonly coalesceAppendFlush: boolean;
	readonly flushMaxPendingBytes?: number;
	readonly flushIntervalMs?: number;
	readonly compactMaxJournalBytes?: number;
	readonly compactMaxJournalRecords?: number;
	readonly crashSafeCompaction: boolean;
	readonly durableBarrier: boolean;
	readonly supportsDrop: boolean;
	readonly dropIsTerminal = true;
	private readonly snapshotFile: string;
	private readonly journalFile: string;
	private readonly documentSnapshotFile: string;
	private readonly documentJournalFile: string;
	private readonly documentSignerSnapshotFile: string;
	private readonly documentSignerJournalFile: string;
	private readonly checkpointConfigurationChecksum: number;
	private readonly checkpointStateFile: string;
	private readonly checkpointFiles: Record<
		NativeBackboneCoordinateCheckpointSlot,
		string
	>;
	private readonly checkpointJournalFiles: Record<
		NativeBackboneCoordinateCheckpointSlot,
		{
			coordinate: string;
			document: string;
			signer: string;
		}
	>;
	private journalInitialized: boolean | undefined;
	private journalByteLength = 0;
	private journalRecordCount = 0;
	private documentJournalInitialized: boolean | undefined;
	private documentJournalByteLength = 0;
	private documentJournalRecordCount = 0;
	private documentSignerJournalInitialized: boolean | undefined;
	private documentSignerJournalByteLength = 0;
	private documentSignerJournalRecordCount = 0;
	private checkpointHighwater = 0n;
	private checkpointCompleted?: NativeBackboneCoordinateCheckpointAuthority;
	private checkpointPending?: NativeBackboneCoordinateCheckpointAuthority;
	private lastFlushMs = Date.now();
	private persistenceQueue: Promise<unknown> | undefined;
	private persistenceLifecycle:
		| "active"
		| "hydrating"
		| "dropping"
		| "dropped"
		| "closing"
		| "closed" = "active";
	private dropInitiatedOnGeneration = false;
	private persistenceFailure: unknown;
	private closeMode: "flush" | "withoutFlush" | undefined;
	private closeFlushCompleted = false;
	private closeStoreCompleted = false;
	private closePromise: Promise<void> | undefined;

	constructor(
		private readonly store: NativeBackboneCoordinatePersistenceStore,
		options: NativeBackboneCoordinatePersistenceOptions = {},
	) {
		this.durableBarrier = typeof store.durableBarrier === "function";
		this.supportsDrop =
			(store.supportsRemoval ?? typeof store.remove === "function") &&
			typeof store.remove === "function";
		this.snapshotFile = validateCoordinatePersistenceName(
			options.snapshot ?? nativeBackboneCoordinatePersistenceFiles.snapshot,
		);
		this.journalFile = validateCoordinatePersistenceName(
			options.journal ?? nativeBackboneCoordinatePersistenceFiles.journal,
		);
		this.documentSnapshotFile = validateCoordinatePersistenceName(
			options.documentSnapshot ??
				nativeBackboneCoordinatePersistenceFiles.documentSnapshot,
		);
		this.documentJournalFile = validateCoordinatePersistenceName(
			options.documentJournal ??
				nativeBackboneCoordinatePersistenceFiles.documentJournal,
		);
		this.documentSignerSnapshotFile = validateCoordinatePersistenceName(
			options.documentSignerSnapshot ??
				nativeBackboneCoordinatePersistenceFiles.documentSignerSnapshot,
		);
		this.documentSignerJournalFile = validateCoordinatePersistenceName(
			options.documentSignerJournal ??
				nativeBackboneCoordinatePersistenceFiles.documentSignerJournal,
		);
		this.checkpointConfigurationChecksum = coordinateJournalChecksum(
			new TextEncoder().encode(
				JSON.stringify([
					this.snapshotFile,
					this.journalFile,
					this.documentSnapshotFile,
					this.documentJournalFile,
					this.documentSignerSnapshotFile,
					this.documentSignerJournalFile,
				]),
			),
		);
		this.checkpointStateFile = validateCoordinatePersistenceName(
			`${this.snapshotFile}.checkpoint-state`,
		);
		this.checkpointFiles = {
			a: validateCoordinatePersistenceName(`${this.snapshotFile}.checkpoint-a`),
			b: validateCoordinatePersistenceName(`${this.snapshotFile}.checkpoint-b`),
		};
		this.checkpointJournalFiles = {
			a: {
				coordinate: validateCoordinatePersistenceName(
					`${this.journalFile}.checkpoint-a`,
				),
				document: validateCoordinatePersistenceName(
					`${this.documentJournalFile}.checkpoint-a`,
				),
				signer: validateCoordinatePersistenceName(
					`${this.documentSignerJournalFile}.checkpoint-a`,
				),
			},
			b: {
				coordinate: validateCoordinatePersistenceName(
					`${this.journalFile}.checkpoint-b`,
				),
				document: validateCoordinatePersistenceName(
					`${this.documentJournalFile}.checkpoint-b`,
				),
				signer: validateCoordinatePersistenceName(
					`${this.documentSignerJournalFile}.checkpoint-b`,
				),
			},
		};
		if (
			this.configuredFiles().includes(
				nativeBackboneCoordinateDropTombstoneFile,
			) ||
			new Set(this.configuredFiles()).size !== this.configuredFiles().length
		) {
			throw new Error(
				"Native backbone coordinate persistence files conflict with one another or with its drop tombstone",
			);
		}
		this.crashSafeCompaction =
			typeof store.atomicReplace === "function" &&
			this.supportsDrop &&
			this.durableBarrier;
		this.flushOnAppend = options.flushOnAppend ?? true;
		this.coalesceAppendFlush =
			this.flushOnAppend && options.coalesceAppendFlush === true;
		this.flushMaxPendingBytes = resolveCoordinateFlushMaxPendingBytes(options);
		if (options.flushIntervalMs != null) {
			this.flushIntervalMs = Math.max(0, options.flushIntervalMs);
		}
		if (
			(options.compactMaxJournalBytes != null ||
				options.compactMaxJournalRecords != null) &&
			!this.crashSafeCompaction
		) {
			throw new Error(nativeBackboneCoordinateCompactionDisabledMessage);
		}
		if (options.compactMaxJournalBytes != null) {
			this.compactMaxJournalBytes = validateCoordinateCompactionThreshold(
				options.compactMaxJournalBytes,
				"compactMaxJournalBytes",
			);
		}
		if (options.compactMaxJournalRecords != null) {
			this.compactMaxJournalRecords = validateCoordinateCompactionThreshold(
				options.compactMaxJournalRecords,
				"compactMaxJournalRecords",
			);
		}
	}

	/** Durable operation-intent capability for strict shared-log transactions. */
	get intentStore(): NativeBackboneCoordinatePersistenceStore {
		return this.store;
	}

	private legacyConfiguredFiles(): string[] {
		return [
			this.snapshotFile,
			this.journalFile,
			this.documentSnapshotFile,
			this.documentJournalFile,
			this.documentSignerSnapshotFile,
			this.documentSignerJournalFile,
		];
	}

	private configuredFiles(): string[] {
		return [
			...this.legacyConfiguredFiles(),
			this.checkpointStateFile,
			this.checkpointFiles.a,
			this.checkpointFiles.b,
			this.checkpointJournalFiles.a.coordinate,
			this.checkpointJournalFiles.a.document,
			this.checkpointJournalFiles.a.signer,
			this.checkpointJournalFiles.b.coordinate,
			this.checkpointJournalFiles.b.document,
			this.checkpointJournalFiles.b.signer,
			`${this.checkpointStateFile}.tmp`,
			`${this.checkpointFiles.a}.tmp`,
			`${this.checkpointFiles.b}.tmp`,
			`${this.journalFile}.tmp`,
			`${nativeBackboneCoordinateDropTombstoneFile}.tmp`,
		];
	}

	private checkpointSlot(
		generation: bigint,
	): NativeBackboneCoordinateCheckpointSlot {
		return generation % 2n === 1n ? "a" : "b";
	}

	private activeJournalFiles(): {
		coordinate: string;
		document: string;
		signer: string;
	} {
		const completed = this.checkpointCompleted;
		return completed
			? this.checkpointJournalFiles[this.checkpointSlot(completed.generation)]
			: {
					coordinate: this.journalFile,
					document: this.documentJournalFile,
					signer: this.documentSignerJournalFile,
				};
	}

	private assertLifecycleActive(operation: string): void {
		if (this.persistenceLifecycle !== "active") {
			throw new Error(
				`Native backbone coordinate persistence can not ${operation} while ${this.persistenceLifecycle}`,
			);
		}
	}

	private assertActive(operation: string): void {
		this.assertPersistenceHealthy();
		this.assertLifecycleActive(operation);
		if (this.dropInitiatedOnGeneration) {
			throw new Error(
				`Native backbone coordinate persistence can not ${operation} after drop was initiated; retry drop or resume drop first`,
			);
		}
	}

	private assertPersistenceHealthy(): void {
		if (this.persistenceFailure !== undefined) {
			throw this.persistenceFailure;
		}
	}

	private resetJournalTracking(): void {
		this.journalInitialized = undefined;
		this.journalByteLength = 0;
		this.journalRecordCount = 0;
		this.documentJournalInitialized = undefined;
		this.documentJournalByteLength = 0;
		this.documentJournalRecordCount = 0;
		this.documentSignerJournalInitialized = undefined;
		this.documentSignerJournalByteLength = 0;
		this.documentSignerJournalRecordCount = 0;
		this.checkpointHighwater = 0n;
		this.checkpointCompleted = undefined;
		this.checkpointPending = undefined;
		this.lastFlushMs = Date.now();
	}

	private async persistDropTombstone(
		files: readonly string[],
		preferAtomicReplace = false,
	): Promise<void> {
		const bytes = nativeBackboneCoordinateDropTombstoneBytes(files);
		if (preferAtomicReplace && this.store.atomicReplace) {
			await this.store.atomicReplace(
				nativeBackboneCoordinateDropTombstoneFile,
				bytes,
			);
			return;
		}
		await this.store.write(nativeBackboneCoordinateDropTombstoneFile, bytes);
		await this.barrierFile(nativeBackboneCoordinateDropTombstoneFile);
	}

	private async eraseDropFiles(files: readonly string[]): Promise<void> {
		if (!this.supportsDrop || !this.store.remove) {
			throw new Error(
				"Native backbone coordinate persistence store does not support removal",
			);
		}
		const removals = await Promise.allSettled(
			files.map((name) => this.store.remove!(name)),
		);
		const failures = removals.flatMap((result) =>
			result.status === "rejected" ? [result.reason] : [],
		);
		if (failures.length > 0) {
			throw new AggregateError(
				failures,
				"Failed to erase native backbone coordinate persistence namespace",
			);
		}
		await this.store.flush?.();
		await this.store.remove(nativeBackboneCoordinateDropTombstoneFile);
		await this.store.flush?.();
	}

	async drop(additionalFiles: readonly string[] = []): Promise<void> {
		// Drop is the recovery escape hatch for a persistence generation that has
		// already failed closed, so only the lifecycle (not persistenceFailure)
		// gates this destructive operation.
		this.assertLifecycleActive("drop");
		const files = [
			...new Set([
				...this.configuredFiles(),
				...additionalFiles.map(validateCoordinatePersistenceName),
			]),
		];
		if (files.includes(nativeBackboneCoordinateDropTombstoneFile)) {
			throw new Error(
				"Native backbone drop targets can not include the drop tombstone",
			);
		}
		if (!this.supportsDrop || !this.store.remove) {
			throw new Error(
				"Native backbone coordinate persistence store does not support removal",
			);
		}
		// Flip synchronously so no later append/compact can enqueue behind this
		// erase and recreate a file after its removal.
		this.dropInitiatedOnGeneration = true;
		this.persistenceLifecycle = "dropping";
		await this.enqueuePersistence(async () => {
			await this.persistDropTombstone(files);
			await this.eraseDropFiles(files);
			this.resetJournalTracking();
			this.persistenceLifecycle = "dropped";
		});
	}

	async resumeDrop(): Promise<boolean> {
		if (this.persistenceLifecycle === "dropped") {
			return true;
		}
		if (this.closeMode !== undefined) {
			throw new Error(
				"Native backbone coordinate persistence can not resume drop after close was initiated",
			);
		}
		const resumesInProgress = this.persistenceLifecycle === "dropping";
		const completesInitiatedDrop = this.dropInitiatedOnGeneration;
		if (!resumesInProgress) {
			if (completesInitiatedDrop) {
				this.assertLifecycleActive("resume drop");
			} else {
				this.assertActive("resume drop");
			}
		}
		this.persistenceLifecycle = "dropping";
		return this.enqueuePersistence(async () => {
			// A concurrent drop may have completed before this queued recovery runs.
			// Preserve its terminal lifecycle instead of reactivating the generation.
			if (this.persistenceLifecycle === "dropped") {
				return true;
			}
			return this.resumeDropInternal(
				completesInitiatedDrop ? "dropped" : "active",
			);
		});
	}

	private async barrierFile(name: string): Promise<void> {
		if (this.store.durableBarrier) {
			await this.store.durableBarrier(name);
		} else {
			await this.store.flush?.(name);
		}
	}

	private async hasDurableLegacyMigrationSentinel(): Promise<boolean> {
		const existing = await this.store.read(this.journalFile);
		if (
			existing &&
			existing.byteLength ===
				nativeBackboneCoordinateLegacyMigrationSentinel.byteLength &&
			nativeBackboneCoordinateLegacyMigrationSentinel.every(
				(byte, index) => existing[index] === byte,
			)
		) {
			// A previous process may have observed the bytes from page cache before
			// its durability barrier rejected. Cross a fresh barrier on every reopen
			// before any post-checkpoint WAL append can be admitted.
			await this.barrierFile(this.journalFile);
			return true;
		}
		return false;
	}

	private async installLegacyMigrationSentinel(): Promise<void> {
		if (await this.hasDurableLegacyMigrationSentinel()) {
			return;
		}
		if (!this.store.atomicReplace) {
			throw new Error(
				"Native backbone completed checkpoint can not install its downgrade sentinel atomically",
			);
		}
		await this.store.atomicReplace(
			this.journalFile,
			nativeBackboneCoordinateLegacyMigrationSentinel,
		);
	}

	private async requireLegacyMigrationSentinel(): Promise<void> {
		if (await this.hasDurableLegacyMigrationSentinel()) {
			return;
		}
		throw new Error(
			"Native backbone completed checkpoint downgrade sentinel is missing or has been replaced; refusing to overwrite possible legacy writes",
		);
	}

	async hydrate(backbone: NativePeerbitBackbone): Promise<number> {
		this.assertActive("hydrate");
		// Claim the lifecycle synchronously. close() queues after this complete
		// read/validate/load operation; drop() rejects before erasing anything.
		this.persistenceLifecycle = "hydrating";
		return this.enqueuePersistence(async () => {
			try {
				this.assertHydrating();
				await this.resumeDropInternal("hydrating");
				this.assertHydrating();
				const checkpointStateBytes = await this.store.read(
					this.checkpointStateFile,
				);
				this.assertHydrating();
				let checkpointState:
					| NativeBackboneCoordinateCheckpointState
					| undefined;
				if (checkpointStateBytes) {
					try {
						checkpointState = parseNativeBackboneCoordinateCheckpointState(
							checkpointStateBytes,
							this.checkpointStateFile,
						);
						if (
							checkpointState.configurationChecksum !==
							this.checkpointConfigurationChecksum
						) {
							throw new Error(
								"Native backbone checkpoint authority does not match the configured persistence files",
							);
						}
					} catch (error) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
				}
				this.checkpointHighwater = checkpointState?.highwater ?? 0n;
				this.checkpointPending = checkpointState?.pending;
				this.checkpointCompleted = checkpointState?.completed;
				let checkpointAuthority = this.checkpointCompleted;
				let promotePendingCheckpoint = false;
				if (!checkpointAuthority && this.checkpointPending) {
					try {
						// On the first generation only, the sentinel is the durable stage
						// boundary: publication writes it after the pending checkpoint and its
						// WAL headers, but before completed authority. A pre-checkpoint reader
						// can no longer consume legacy state, so recovery may validate and
						// promote the staged generation. Once a completed generation exists the
						// sentinel predates later pending work and is not a promotion signal.
						if (await this.hasDurableLegacyMigrationSentinel()) {
							checkpointAuthority = this.checkpointPending;
							promotePendingCheckpoint = true;
						}
					} catch (error) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
				}

				let snapshot: Uint8Array | undefined;
				let journal: Uint8Array | undefined;
				let documentSnapshot: Uint8Array | undefined;
				let documentJournal: Uint8Array | undefined;
				let documentSignerSnapshot: Uint8Array | undefined;
				let documentSignerJournal: Uint8Array | undefined;
				let journalNames = {
					coordinate: this.journalFile,
					document: this.documentJournalFile,
					signer: this.documentSignerJournalFile,
				};
				if (checkpointAuthority) {
					const authority = checkpointAuthority;
					const authorityKind = promotePendingCheckpoint
						? "promotable pending"
						: "completed";
					const slot = this.checkpointSlot(authority.generation);
					const checkpointFile = this.checkpointFiles[slot];
					journalNames = this.checkpointJournalFiles[slot];
					const [
						checkpointBytes,
						coordinateJournal,
						valueJournal,
						signerJournal,
					] = await Promise.all([
						this.store.read(checkpointFile),
						this.store.read(journalNames.coordinate),
						this.store.read(journalNames.document),
						this.store.read(journalNames.signer),
					]);
					this.assertHydrating();
					try {
						if (
							!checkpointBytes ||
							checkpointBytes.byteLength !== authority.byteLength ||
							coordinateJournalChecksum(checkpointBytes) !== authority.checksum
						) {
							throw new Error(
								`Native backbone ${authorityKind} checkpoint authority is missing or corrupt`,
							);
						}
						if (!coordinateJournal || !valueJournal || !signerJournal) {
							throw new Error(
								`Native backbone ${authorityKind} checkpoint WAL generation is incomplete`,
							);
						}
						const checkpoint = parseNativeBackboneCoordinateCheckpoint(
							checkpointBytes,
							checkpointFile,
						);
						if (
							checkpoint.generation !== authority.generation ||
							checkpoint.configurationChecksum !==
								this.checkpointConfigurationChecksum
						) {
							throw new Error(
								`Native backbone checkpoint generation or configuration does not match its ${authorityKind} authority`,
							);
						}
						snapshot = checkpoint.coordinateSnapshot;
						documentSnapshot = checkpoint.documentSnapshot;
						documentSignerSnapshot = checkpoint.documentSignerSnapshot;
						journal = coordinateJournal;
						documentJournal = valueJournal;
						documentSignerJournal = signerJournal;
					} catch (error) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
				} else {
					[
						snapshot,
						journal,
						documentSnapshot,
						documentJournal,
						documentSignerSnapshot,
						documentSignerJournal,
					] = await Promise.all([
						this.store.read(this.snapshotFile),
						this.store.read(this.journalFile),
						this.store.read(this.documentSnapshotFile),
						this.store.read(this.documentJournalFile),
						this.store.read(this.documentSignerSnapshotFile),
						this.store.read(this.documentSignerJournalFile),
					]);
					this.assertHydrating();
				}
				try {
					if (
						checkpointAuthority &&
						(!journal ||
							!hasCoordinateJournalMagic(journal) ||
							!documentJournal ||
							!hasCoordinateJournalMagic(documentJournal) ||
							!documentSignerJournal ||
							!hasCoordinateJournalMagic(documentSignerJournal))
					) {
						throw new Error(
							`Native backbone ${promotePendingCheckpoint ? "promotable pending" : "completed"} checkpoint WAL generation has a missing or invalid header`,
						);
					}
					validateCoordinateJournal(journal, journalNames.coordinate);
					validateCoordinateJournal(documentJournal, journalNames.document);
					validateCoordinateJournal(documentSignerJournal, journalNames.signer);
				} catch (error) {
					this.persistenceFailure ??= error;
					throw this.persistenceFailure;
				}
				if (checkpointAuthority && !promotePendingCheckpoint) {
					try {
						// Completed authority is never permission to overwrite an ordinary
						// legacy WAL: it may contain writes made by a downgraded process in the
						// publication cut. Require the exact durable sentinel before loading.
						await this.requireLegacyMigrationSentinel();
						this.assertHydrating();
					} catch (error) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
				}
				let operations: number;
				let documentOperations: number;
				let documentSignerOperations: number;
				try {
					this.assertHydrating();
					operations = backbone.loadCoordinateSnapshotAndJournal(
						snapshot,
						journal,
					);
					this.assertHydrating();
					documentOperations = backbone.loadDocumentSnapshotAndJournal(
						documentSnapshot,
						documentJournal,
					);
					this.assertHydrating();
					documentSignerOperations =
						backbone.loadDocumentSignerSnapshotAndJournal(
							documentSignerSnapshot,
							documentSignerJournal,
						);
				} catch (error) {
					if (
						journal?.byteLength ||
						documentJournal?.byteLength ||
						documentSignerJournal?.byteLength
					) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
					throw error;
				}
				if (promotePendingCheckpoint) {
					try {
						const authority = checkpointAuthority!;
						if (!this.store.atomicReplace) {
							throw new Error(
								"Native backbone pending checkpoint can not publish completed authority atomically",
							);
						}
						await this.store.atomicReplace(
							this.checkpointStateFile,
							encodeNativeBackboneCoordinateCheckpointState({
								configurationChecksum: this.checkpointConfigurationChecksum,
								highwater: authority.generation,
								completed: authority,
							}),
						);
						this.checkpointCompleted = authority;
						this.checkpointPending = undefined;
						this.assertHydrating();
					} catch (error) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
				}
				if (this.checkpointCompleted || this.checkpointPending) {
					try {
						await this.cleanupRetiredCheckpointFiles();
						this.assertHydrating();
					} catch (error) {
						this.persistenceFailure ??= error;
						throw this.persistenceFailure;
					}
				}
				this.assertHydrating();
				this.journalInitialized = !!journal && journal.byteLength > 0;
				this.journalByteLength = journal?.byteLength ?? 0;
				this.journalRecordCount = operations;
				this.documentJournalInitialized =
					!!documentJournal && documentJournal.byteLength > 0;
				this.documentJournalByteLength = documentJournal?.byteLength ?? 0;
				this.documentJournalRecordCount = documentOperations;
				this.documentSignerJournalInitialized =
					!!documentSignerJournal && documentSignerJournal.byteLength > 0;
				this.documentSignerJournalByteLength =
					documentSignerJournal?.byteLength ?? 0;
				this.documentSignerJournalRecordCount = documentSignerOperations;
				backbone.setCoordinateJournalEnabled(true);
				backbone.setDocumentJournalEnabled(true);
				backbone.setDocumentSignerJournalEnabled(true);
				this.lastFlushMs = Date.now();
				this.persistenceLifecycle = this.closePromise ? "closing" : "active";
				return operations + documentOperations + documentSignerOperations;
			} catch (error) {
				if (this.persistenceLifecycle === "hydrating") {
					this.persistenceLifecycle = this.closePromise ? "closing" : "active";
				}
				throw error;
			}
		});
	}

	private assertHydrating(): void {
		if (this.persistenceLifecycle !== "hydrating") {
			throw new Error(
				`Native backbone coordinate persistence hydrate was interrupted while ${this.persistenceLifecycle}`,
			);
		}
	}

	private async resumeDropInternal(
		finalLifecycle: "active" | "hydrating" | "dropped",
	): Promise<boolean> {
		const bytes = await this.store.read(
			nativeBackboneCoordinateDropTombstoneFile,
		);
		if (!bytes) {
			// A failed drop can stop before its tombstone is durable. Restore the
			// generation to active so the caller can start a complete drop; only a
			// tombstone-backed erase may finish it as dropped.
			this.persistenceLifecycle =
				finalLifecycle === "hydrating"
					? "hydrating"
					: this.closePromise
						? "closing"
						: "active";
			return false;
		}
		let tombstone: NativeBackboneCoordinateDropTombstoneBody;
		let expandedFiles: string[];
		try {
			tombstone = parseNativeBackboneCoordinateDropTombstone(bytes);
			for (const file of this.legacyConfiguredFiles()) {
				if (!tombstone.files.includes(file)) {
					throw new Error(
						"Native backbone drop tombstone does not cover the configured namespace",
					);
				}
			}
			expandedFiles = [
				...new Set([...tombstone.files, ...this.configuredFiles()]),
			];
		} catch (error) {
			// Corruption must never hydrate stale files, but an explicit drop must
			// remain available to overwrite the bad marker and erase the namespace.
			this.persistenceFailure ??= error;
			this.persistenceLifecycle = this.closePromise ? "closing" : "active";
			throw this.persistenceFailure;
		}
		if (expandedFiles.length !== tombstone.files.length) {
			// Older valid markers only knew the six snapshot/WAL files. Widen the
			// destructive intent durably before erasing any checkpoint generation,
			// while preserving additional namespace files recorded by that version.
			await this.persistDropTombstone(expandedFiles, true);
			tombstone = { ...tombstone, files: expandedFiles };
		}
		// A prior replacement attempt may have made the expanded bytes visible before
		// its durability barrier rejected. Cross a fresh barrier on every recovery
		// before allowing any target removal.
		await this.barrierFile(nativeBackboneCoordinateDropTombstoneFile);
		await this.eraseDropFiles(tombstone.files);
		this.resetJournalTracking();
		this.persistenceLifecycle =
			finalLifecycle === "dropped"
				? "dropped"
				: finalLifecycle === "hydrating"
					? "hydrating"
					: this.closePromise
						? "closing"
						: "active";
		return true;
	}

	shouldFlushJournalOnAppend(
		backbone: NativePeerbitBackbone,
		now = Date.now(),
	): boolean {
		if (this.flushOnAppend !== false) {
			return true;
		}
		const pendingLength =
			backbone.coordinatePendingJournalLength +
			backbone.documentPendingJournalLength +
			backbone.documentSignerPendingJournalLength;
		if (pendingLength === 0) {
			return false;
		}
		if (
			this.flushMaxPendingBytes != null &&
			backbone.coordinatePendingJournalByteLength +
				backbone.documentPendingJournalByteLength +
				backbone.documentSignerPendingJournalByteLength >=
				this.flushMaxPendingBytes
		) {
			return true;
		}
		return (
			this.flushIntervalMs != null &&
			now - this.lastFlushMs >= this.flushIntervalMs
		);
	}

	flushJournalOnAppend(
		backbone: NativePeerbitBackbone,
	): number | Promise<number> {
		this.assertActive("flush on append");
		if (!this.shouldFlushJournalOnAppend(backbone)) {
			return 0;
		}
		if (this.coalesceAppendFlush && !this.persistenceQueue) {
			// Reserve the queue before yielding so close, drop and explicit flushes
			// cannot overtake us. Bursts can then share one durable prefix instead
			// of syncing the first append separately. Later callers still queue
			// their own cuts, including any suffix added during this write.
			return this.enqueuePersistence(async () => {
				await Promise.resolve();
				return this.flushJournalInternal(backbone);
			});
		}
		return this.flushJournal(backbone);
	}

	flushJournal(backbone: NativePeerbitBackbone): Promise<number> {
		this.assertActive("flush");
		// Serialized with compact() so a flush never clears records appended to
		// the wasm journal while a previous flush was awaiting its disk write.
		return this.enqueuePersistence(() => {
			// A call can be admitted while an earlier queued write is still in flight.
			// Re-check the sticky failure at execution time so no suffix can ACK after
			// that earlier write or authority switch failed.
			this.assertPersistenceHealthy();
			return this.flushJournalInternal(backbone);
		});
	}

	private enqueuePersistence<T>(fn: () => Promise<T>): Promise<T> {
		// Runs `fn` immediately when no other persistence operation is in
		// flight so the common uncontended flush starts synchronously; queued
		// operations still run strictly one at a time, in order.
		const next = this.persistenceQueue ? this.persistenceQueue.then(fn) : fn();
		const tail: Promise<void> = next.then(
			() => undefined,
			() => undefined,
		);
		this.persistenceQueue = tail;
		void tail.then(() => {
			if (this.persistenceQueue === tail) {
				this.persistenceQueue = undefined;
			}
		});
		return next;
	}

	private shouldCompactJournal(
		additionalBytes: number,
		additionalRecords: number,
	): boolean {
		return (
			(this.compactMaxJournalBytes != null &&
				this.journalByteLength +
					this.documentJournalByteLength +
					this.documentSignerJournalByteLength +
					additionalBytes >=
					this.compactMaxJournalBytes) ||
			(this.compactMaxJournalRecords != null &&
				this.journalRecordCount +
					this.documentJournalRecordCount +
					this.documentSignerJournalRecordCount +
					additionalRecords >=
					this.compactMaxJournalRecords)
		);
	}

	private nextCheckpointGeneration(): bigint {
		let generation = this.checkpointHighwater + 1n;
		const active = this.checkpointCompleted;
		if (
			active &&
			this.checkpointSlot(generation) === this.checkpointSlot(active.generation)
		) {
			generation += 1n;
		}
		if (generation > nativeBackboneCoordinateMaxU64) {
			throw new RangeError(
				"Native backbone checkpoint generation highwater is exhausted",
			);
		}
		return generation;
	}

	private async publishCheckpoint(checkpoint: {
		coordinateSnapshot: Uint8Array;
		documentSnapshot: Uint8Array;
		documentSignerSnapshot: Uint8Array;
	}): Promise<void> {
		if (
			!this.crashSafeCompaction ||
			!this.store.atomicReplace ||
			!this.store.remove
		) {
			throw new Error(nativeBackboneCoordinateCompactionDisabledMessage);
		}
		const generation = this.nextCheckpointGeneration();
		const slot = this.checkpointSlot(generation);
		const checkpointBytes = encodeNativeBackboneCoordinateCheckpoint({
			configurationChecksum: this.checkpointConfigurationChecksum,
			generation,
			...checkpoint,
		});
		const authority: NativeBackboneCoordinateCheckpointAuthority = {
			generation,
			byteLength: checkpointBytes.byteLength,
			checksum: coordinateJournalChecksum(checkpointBytes),
		};
		const pendingState: NativeBackboneCoordinateCheckpointState = {
			configurationChecksum: this.checkpointConfigurationChecksum,
			highwater: generation,
			pending: authority,
			completed: this.checkpointCompleted,
		};
		await this.store.atomicReplace(
			this.checkpointStateFile,
			encodeNativeBackboneCoordinateCheckpointState(pendingState),
		);
		this.checkpointHighwater = generation;
		this.checkpointPending = authority;

		const targetJournals = this.checkpointJournalFiles[slot];
		for (const file of [
			targetJournals.coordinate,
			targetJournals.document,
			targetJournals.signer,
		]) {
			await this.store.remove(file);
		}
		const journalHeaders = [
			[targetJournals.coordinate, nativeBackboneCoordinateJournalMagic],
			[targetJournals.document, nativeBackboneCoordinateJournalMagic],
			[targetJournals.signer, nativeBackboneCoordinateJournalMagic],
		] as const;
		for (const [file, header] of journalHeaders) {
			await this.store.write(file, header);
			await this.barrierFile(file);
		}
		await this.store.atomicReplace(this.checkpointFiles[slot], checkpointBytes);

		// A prior release does not understand checkpoint authority. The sentinel is
		// the first-generation publication boundary: install and durably revalidate
		// it before completed authority becomes visible. On later generations it
		// must already be exact; never overwrite possible writes from a downgrade.
		if (this.checkpointCompleted) {
			await this.requireLegacyMigrationSentinel();
		} else {
			await this.installLegacyMigrationSentinel();
		}

		const completedState: NativeBackboneCoordinateCheckpointState = {
			configurationChecksum: this.checkpointConfigurationChecksum,
			highwater: generation,
			completed: authority,
		};
		await this.store.atomicReplace(
			this.checkpointStateFile,
			encodeNativeBackboneCoordinateCheckpointState(completedState),
		);

		// The completed authority is now the only writable generation. Update all
		// in-memory routing synchronously before another queued flush can start.
		this.checkpointCompleted = authority;
		this.checkpointPending = undefined;
		this.journalInitialized = true;
		this.documentJournalInitialized = true;
		this.documentSignerJournalInitialized = true;
		this.journalByteLength = nativeBackboneCoordinateJournalMagic.byteLength;
		this.documentJournalByteLength =
			nativeBackboneCoordinateJournalMagic.byteLength;
		this.documentSignerJournalByteLength =
			nativeBackboneCoordinateJournalMagic.byteLength;
		this.journalRecordCount = 0;
		this.documentJournalRecordCount = 0;
		this.documentSignerJournalRecordCount = 0;
	}

	private async cleanupRetiredCheckpointFiles(): Promise<void> {
		if (
			!this.store.remove ||
			(!this.checkpointCompleted && !this.checkpointPending)
		) {
			return;
		}
		const retiredSlot: NativeBackboneCoordinateCheckpointSlot = this
			.checkpointCompleted
			? this.checkpointSlot(this.checkpointCompleted.generation) === "a"
				? "b"
				: "a"
			: this.checkpointSlot(this.checkpointPending!.generation);
		const retiredJournals = this.checkpointJournalFiles[retiredSlot];
		const files = [
			...(this.checkpointCompleted
				? [
						this.snapshotFile,
						this.documentSnapshotFile,
						this.documentJournalFile,
						this.documentSignerSnapshotFile,
						this.documentSignerJournalFile,
					]
				: []),
			this.checkpointFiles[retiredSlot],
			`${this.checkpointFiles[retiredSlot]}.tmp`,
			retiredJournals.coordinate,
			retiredJournals.document,
			retiredJournals.signer,
		];
		const removals = await Promise.allSettled(
			files.map((file) => this.store.remove!(file)),
		);
		if (removals.every((result) => result.status === "fulfilled")) {
			try {
				await this.store.durableBarrier?.();
			} catch {
				// Cleanup is retryable debt. Publication and the caller's ACK already
				// belong to the new generation, so never turn this into an ambiguous
				// append failure after the authority switch.
			}
		}
	}

	private async flushJournalInternal(
		backbone: NativePeerbitBackbone,
		forceCheckpoint = false,
	): Promise<number> {
		this.assertPersistenceHealthy();
		let written = 0;
		let persistenceMutationStarted = false;
		let coordinateBytes: Uint8Array | undefined;
		let documentBytes: Uint8Array | undefined;
		let signerBytes: Uint8Array | undefined;
		const coordinateRecords = backbone.coordinateJournal();
		const coordinateRecordCount = backbone.coordinatePendingJournalLength;
		const documentRecords = backbone.documentJournal();
		const documentRecordCount = backbone.documentPendingJournalLength;
		const signerRecords = backbone.documentSignerJournal();
		const signerRecordCount = backbone.documentSignerPendingJournalLength;
		const additionalBytes =
			coordinateRecords.byteLength +
			documentRecords.byteLength +
			signerRecords.byteLength +
			(coordinateRecords.byteLength > 0 && this.journalInitialized !== true
				? backbone.coordinateJournalHeader().byteLength
				: 0) +
			(documentRecords.byteLength > 0 &&
			this.documentJournalInitialized !== true
				? backbone.documentJournalHeader().byteLength
				: 0) +
			(signerRecords.byteLength > 0 &&
			this.documentSignerJournalInitialized !== true
				? backbone.documentSignerJournalHeader().byteLength
				: 0);
		const additionalRecords =
			coordinateRecordCount + documentRecordCount + signerRecordCount;
		const checkpointRequested =
			forceCheckpoint ||
			(this.crashSafeCompaction &&
				this.shouldCompactJournal(additionalBytes, additionalRecords));
		// These three synchronous copies and the journal prefixes above are one
		// logical cut. No mutation can slip into the checkpoint without also being
		// represented by one of the captured prefixes.
		const checkpoint = checkpointRequested
			? {
					coordinateSnapshot: backbone.coordinateSnapshot(),
					documentSnapshot: backbone.documentSnapshot(),
					documentSignerSnapshot: backbone.documentSignerSnapshot(),
				}
			: undefined;
		try {
			const activeJournals = this.activeJournalFiles();
			if (coordinateRecords.byteLength > 0) {
				if (this.journalInitialized === undefined) {
					const existing = await this.store.read(activeJournals.coordinate);
					this.journalInitialized = !!existing && existing.byteLength > 0;
				}
				coordinateBytes = this.journalInitialized
					? coordinateRecords
					: concatBytes([
							backbone.coordinateJournalHeader(),
							coordinateRecords,
						]);
				await this.store.append(activeJournals.coordinate, coordinateBytes);
				persistenceMutationStarted = true;
				written += coordinateRecords.byteLength;
			}
			if (documentRecords.byteLength > 0) {
				if (this.documentJournalInitialized === undefined) {
					const existing = await this.store.read(activeJournals.document);
					this.documentJournalInitialized =
						!!existing && existing.byteLength > 0;
				}
				documentBytes = this.documentJournalInitialized
					? documentRecords
					: concatBytes([backbone.documentJournalHeader(), documentRecords]);
				await this.store.append(activeJournals.document, documentBytes);
				persistenceMutationStarted = true;
				written += documentRecords.byteLength;
			}
			if (signerRecords.byteLength > 0) {
				if (this.documentSignerJournalInitialized === undefined) {
					const existing = await this.store.read(activeJournals.signer);
					this.documentSignerJournalInitialized =
						!!existing && existing.byteLength > 0;
				}
				signerBytes = this.documentSignerJournalInitialized
					? signerRecords
					: concatBytes([
							backbone.documentSignerJournalHeader(),
							signerRecords,
						]);
				await this.store.append(activeJournals.signer, signerBytes);
				persistenceMutationStarted = true;
				written += signerRecords.byteLength;
			}
			if (written === 0 && !checkpoint) {
				this.lastFlushMs = Date.now();
				return 0;
			}

			// `append` may only enqueue bytes in a buffered store. Drain and fsync
			// every affected WAL before clearing its wasm prefix or returning an ACK.
			for (const file of [
				coordinateBytes ? activeJournals.coordinate : undefined,
				documentBytes ? activeJournals.document : undefined,
				signerBytes ? activeJournals.signer : undefined,
			]) {
				if (file) {
					await this.barrierFile(file);
				}
			}

			if (coordinateBytes) {
				this.journalInitialized = true;
				this.journalByteLength += coordinateBytes.byteLength;
				this.journalRecordCount += coordinateRecordCount;
			}
			if (documentBytes) {
				this.documentJournalInitialized = true;
				this.documentJournalByteLength += documentBytes.byteLength;
				this.documentJournalRecordCount += documentRecordCount;
			}
			if (signerBytes) {
				this.documentSignerJournalInitialized = true;
				this.documentSignerJournalByteLength += signerBytes.byteLength;
				this.documentSignerJournalRecordCount += signerRecordCount;
			}

			if (checkpoint) {
				persistenceMutationStarted = true;
				await this.publishCheckpoint(checkpoint);
			}

			backbone.clearCoordinateJournalPrefix(
				coordinateRecords.byteLength,
				coordinateRecordCount,
			);
			backbone.clearDocumentJournalPrefix(
				documentRecords.byteLength,
				documentRecordCount,
			);
			backbone.clearDocumentSignerJournalPrefix(
				signerRecords.byteLength,
				signerRecordCount,
			);
			if (checkpoint) {
				await this.cleanupRetiredCheckpointFiles();
			}
			this.lastFlushMs = Date.now();
			return written;
		} catch (error) {
			if (persistenceMutationStarted) {
				this.persistenceFailure ??= error;
				throw this.persistenceFailure;
			}
			throw error;
		}
	}

	async compact(backbone: NativePeerbitBackbone): Promise<void> {
		this.assertActive("compact");
		if (!this.crashSafeCompaction) {
			throw new Error(nativeBackboneCoordinateCompactionDisabledMessage);
		}
		await this.enqueuePersistence(async () => {
			this.assertPersistenceHealthy();
			await this.flushJournalInternal(backbone, true);
		});
	}

	close(): Promise<void> {
		if (this.closePromise) {
			return this.closePromise;
		}
		const closeMode: "flush" | "withoutFlush" =
			this.closeMode ??
			(this.persistenceLifecycle === "active" && !this.dropInitiatedOnGeneration
				? "flush"
				: "withoutFlush");
		this.closeMode = closeMode;
		// Close wins once invoked from an active generation. The synchronous
		// transition rejects any later drop/hydrate/flush before the terminal
		// store close starts, including for stores that forbid all post-close I/O.
		if (this.persistenceLifecycle === "active") {
			this.persistenceLifecycle = "closing";
		}
		const closeAttempt = this.enqueuePersistence(async () => {
			if (closeMode === "flush") {
				this.persistenceLifecycle = "closing";
				if (!this.closeFlushCompleted) {
					await this.store.flush?.();
					this.closeFlushCompleted = true;
				}
				if (!this.closeStoreCompleted) {
					await this.store.close?.();
					this.closeStoreCompleted = true;
				}
				this.persistenceLifecycle = "closed";
				return;
			}
			// A drop already in flight wins. Drain no buffered bytes after its
			// tombstone erase and preserve the dropped terminal lifecycle.
			if (!this.closeStoreCompleted) {
				await this.store.close?.({ flush: false });
				this.closeStoreCompleted = true;
			}
			if (this.persistenceLifecycle !== "dropped") {
				this.persistenceLifecycle = "closed";
			}
		});
		this.closePromise = closeAttempt;
		void closeAttempt.catch(() => {
			// A rejected close is only the failed attempt, not terminal progress.
			// Retain completed stages above, but let the exact owner retry the first
			// incomplete store operation.
			if (this.closePromise === closeAttempt) {
				this.closePromise = undefined;
			}
		});
		return closeAttempt;
	}
}

const resolveNodeWriteBufferMaxBytes = (
	options: NativeBackboneNodeCoordinatePersistenceOptions,
): number | undefined =>
	options.writeBufferMaxBytes != null
		? Math.max(0, options.writeBufferMaxBytes)
		: options.flushOnAppend === false
			? resolveCoordinateFlushMaxPendingBytes(options)
			: undefined;

export class NativeBackboneNodeCoordinatePersistence extends NativeBackboneCoordinatePersistence {
	private readonly writeBuffer?: NativeBackboneBufferedCoordinatePersistenceStore;

	constructor(
		directory: string,
		options: NativeBackboneNodeCoordinatePersistenceOptions = {},
	) {
		const writeBufferMaxBytes = resolveNodeWriteBufferMaxBytes(options);
		const nodeStore = new NativeBackboneNodeCoordinatePersistenceStore(
			directory,
			options.fs,
		);
		const writeBuffer =
			writeBufferMaxBytes != null
				? new NativeBackboneBufferedCoordinatePersistenceStore(nodeStore, {
						maxBufferedBytes: writeBufferMaxBytes,
					})
				: undefined;
		super(writeBuffer ?? nodeStore, options);
		this.writeBuffer = writeBuffer;
	}

	async flushJournalWriteBuffer(fileName?: string): Promise<void> {
		if (fileName) {
			validateCoordinatePersistenceName(fileName);
		}
		await this.writeBuffer?.flush(fileName);
	}
}

const isNativeBackboneCoordinatePersistenceAdapter = (
	value: NativeBackboneCoordinatePersistenceConfig,
): value is NativeBackboneCoordinatePersistenceAdapter =>
	typeof (value as NativeBackboneCoordinatePersistenceAdapter).hydrate ===
		"function" &&
	typeof (value as NativeBackboneCoordinatePersistenceAdapter).flushJournal ===
		"function";

export const createNativeBackboneCoordinatePersistence = (
	config: NativeBackboneCoordinatePersistenceConfig,
): NativeBackboneCoordinatePersistenceAdapter => {
	if (isNativeBackboneCoordinatePersistenceAdapter(config)) {
		return config;
	}
	const { store, buffered, ...options } = config;
	const resolvedStore =
		buffered === true
			? new NativeBackboneBufferedCoordinatePersistenceStore(store)
			: buffered
				? new NativeBackboneBufferedCoordinatePersistenceStore(store, buffered)
				: store;
	return new NativeBackboneCoordinatePersistence(resolvedStore, options);
};

export const createBufferedNativeBackboneCoordinatePersistence = (
	store: NativeBackboneCoordinatePersistenceStore,
	options: NativeBackboneBufferedCoordinatePersistenceOptions = {},
): NativeBackboneCoordinatePersistenceAdapter => {
	const maxBufferedBytes =
		options.maxBufferedBytes ??
		options.flushMaxPendingBytes ??
		defaultNativeBackboneCoordinateFlushMaxPendingBytes;
	const flushMaxPendingBytes = options.flushMaxPendingBytes ?? maxBufferedBytes;
	return new NativeBackboneCoordinatePersistence(
		new NativeBackboneBufferedCoordinatePersistenceStore(store, {
			maxBufferedBytes,
		}),
		{
			snapshot: options.snapshot,
			journal: options.journal,
			documentSnapshot: options.documentSnapshot,
			documentJournal: options.documentJournal,
			documentSignerSnapshot: options.documentSignerSnapshot,
			documentSignerJournal: options.documentSignerJournal,
			flushOnAppend: false,
			flushMaxPendingBytes,
			flushIntervalMs: options.flushIntervalMs,
			compactMaxJournalBytes: options.compactMaxJournalBytes,
			compactMaxJournalRecords: options.compactMaxJournalRecords,
		},
	);
};

export const createBufferedNativeBackboneNodeCoordinatePersistence = (
	directory: string,
	options: NativeBackboneNodeCoordinatePersistenceOptions = {},
): NativeBackboneCoordinatePersistenceAdapter => {
	const flushMaxPendingBytes =
		options.flushMaxPendingBytes ??
		defaultNativeBackboneCoordinateFlushMaxPendingBytes;
	return new NativeBackboneNodeCoordinatePersistence(directory, {
		...options,
		flushOnAppend: false,
		flushMaxPendingBytes,
		writeBufferMaxBytes: options.writeBufferMaxBytes ?? flushMaxPendingBytes,
	});
};

export const createNativePeerbitBackbone = NativePeerbitBackbone.create;
