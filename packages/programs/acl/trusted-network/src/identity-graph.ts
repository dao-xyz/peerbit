import { field, fixedArray, serialize, variant } from "@dao-xyz/borsh";
import { PublicSignKey, sha256Sync } from "@peerbit/crypto";
import {
	Documents,
	type DocumentsLike,
	SearchRequest,
	StringMatch,
} from "@peerbit/document";
import { concat } from "uint8arrays";

export type RelationResolver = {
	resolve: (
		key: PublicSignKey,
		db: DocumentsLike<IdentityRelation, FromTo>,
	) => Promise<IdentityRelation[]>;
	next: (relation: IdentityRelation) => PublicSignKey;
};

const LOCAL_ONLY_QUERY = { remote: false, local: true } as const;

const searchRelations = async (
	db: DocumentsLike<IdentityRelation, FromTo>,
	query: { key: "from" | "to"; value: string },
	options?: typeof LOCAL_ONLY_QUERY,
): Promise<IdentityRelation[]> => {
	// search() caps results at the request's fetch count, even for local grants.
	const request = new SearchRequest({ query: [new StringMatch(query)] });
	const iterator = db.index.iterate(request, options);
	try {
		return await iterator.all();
	} finally {
		await iterator.close();
	}
};

export const getFromByTo: RelationResolver = {
	resolve: async (
		to: PublicSignKey,
		db: DocumentsLike<IdentityRelation, FromTo>,
	) => {
		return searchRelations(db, { key: "to", value: to.hashcode() });
	},
	next: (relation) => relation.from,
};

export const getToByFrom: RelationResolver = {
	resolve: async (
		from: PublicSignKey,
		db: DocumentsLike<IdentityRelation, FromTo>,
	) => {
		return searchRelations(db, { key: "from", value: from.hashcode() });
	},
	next: (relation) => relation.to,
};

// Local-only resolvers for access control checks. These must be conservative and non-blocking.
export const getFromByToLocalOnly: RelationResolver = {
	resolve: async (
		to: PublicSignKey,
		db: DocumentsLike<IdentityRelation, FromTo>,
	) => {
		return searchRelations(
			db,
			{ key: "to", value: to.hashcode() },
			LOCAL_ONLY_QUERY,
		);
	},
	next: (relation) => relation.from,
};

export const getToByFromLocalOnly: RelationResolver = {
	resolve: async (
		from: PublicSignKey,
		db: DocumentsLike<IdentityRelation, FromTo>,
	) => {
		return searchRelations(
			db,
			{ key: "from", value: from.hashcode() },
			LOCAL_ONLY_QUERY,
		);
	},
	next: (relation) => relation.to,
};

export async function* getPathGenerator(
	from: PublicSignKey,
	db: DocumentsLike<IdentityRelation, FromTo>,
	resolver: RelationResolver,
) {
	let iter = [from];
	const visited = new Set<string>();
	while (iter.length > 0) {
		const newIter: PublicSignKey[] = [];
		for (const value of iter) {
			const hash = value.hashcode();
			if (visited.has(hash)) {
				continue;
			}
			visited.add(hash);
			const results = await resolver.resolve(value, db);
			for (const result of results) {
				if (result instanceof IdentityRelation) {
					yield result;

					newIter.push(resolver.next(result));
				}
			}
		}
		iter = newIter;
	}
}

/**
 * Get path, to target.
 * @param start
 * @param target
 * @param db
 * @returns
 */
export const hasPathToTarget = async (
	start: PublicSignKey,
	target: (key: PublicSignKey) => boolean,
	db: DocumentsLike<IdentityRelation, FromTo>,
	resolver: RelationResolver,
): Promise<boolean> => {
	if (!db) {
		throw new Error("Not initalized");
	}

	const current = start;
	if (target(current)) {
		return true;
	}

	const iterator = getPathGenerator(current, db, resolver);
	for await (const relation of iterator) {
		if (target(resolver.next(relation))) {
			return true;
		}
	}
	return false;
};

@variant(0)
export abstract class AbstractRelation {
	@field({ type: fixedArray("u8", 32) })
	id: Uint8Array;
}

@variant(0)
export class IdentityRelation extends AbstractRelation {
	@field({ type: PublicSignKey })
	_from: PublicSignKey;

	@field({ type: PublicSignKey })
	_to: PublicSignKey;

	constructor(properties?: {
		to: PublicSignKey; // signed by truster
		from: PublicSignKey;
	}) {
		super();
		if (properties) {
			this._from = properties.from;
			this._to = properties.to;
			this.initializeId();
		}
	}

	get from(): PublicSignKey {
		return this._from;
	}

	get to(): PublicSignKey {
		return this._to;
	}

	initializeId() {
		this.id = IdentityRelation.id(this.to, this.from);
	}

	static id(to: PublicSignKey, from: PublicSignKey) {
		return sha256Sync(concat([serialize(to), serialize(from)]));
	}
}

export const hasPath = async (
	start: PublicSignKey,
	end: PublicSignKey,
	db: DocumentsLike<IdentityRelation, FromTo>,
	resolver: RelationResolver,
): Promise<boolean> => {
	return hasPathToTarget(start, (key) => end.equals(key), db, resolver);
};

export const getRelation = async (
	from: PublicSignKey,
	to: PublicSignKey,
	db: DocumentsLike<IdentityRelation, FromTo>,
): Promise<IdentityRelation | undefined> => {
	// This is used as a local existence check before writing relations.
	// Avoid remote queries which can hang under churn or cold-start.
	const relation = await db.index.get(new IdentityRelation({ from, to }).id, {
		remote: false,
		local: true,
	} as any);
	// A row admitted before relation ids were bound can hold another pair at
	// this id. Treat it as absent so the rightful truster can put over it.
	return relation?.from.equals(from) && relation.to.equals(to)
		? relation
		: undefined;
};

@variant(0)
export class FromTo {
	@field({ type: fixedArray("u8", 32) })
	id: Uint8Array;

	@field({ type: "string" })
	from: string;

	@field({ type: "string" })
	to: string;

	constructor(props: IdentityRelation, _context?: any) {
		this.from = props.from.hashcode();
		this.to = props.to.hashcode();
		this.id = props.id;
	}
}

export const createIdentityGraphStore = (id?: Uint8Array) =>
	new Documents<IdentityRelation, FromTo>({
		id,
	});
