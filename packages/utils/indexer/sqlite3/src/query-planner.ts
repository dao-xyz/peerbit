import {
	And,
	BoolQuery,
	ByteMatchQuery,
	Compare,
	IntegerCompare,
	IsNull,
	Nested,
	Not,
	Or,
	type Query,
	type Sort,
	StringMatch,
	StringMatchMethod,
} from "@peerbit/indexer-interface";
import { escapeColumnName } from "./schema.js";

type IndexColumn = {
	name: string;
	collation?: "NOCASE";
};

export type PlannableQuery = { query: Query[]; sort: Sort[] };

const PARENT_TABLE_ID = "__parent_id";

const getIndexColumnKey = (field: IndexColumn) =>
	`${field.name}${field.collation ? `_collate_${field.collation.toLowerCase()}` : ""}`;
export const createIndexKey = (tableName: string, fields: IndexColumn[]) =>
	`${tableName}_index_${fields.map((x) => getIndexColumnKey(x).replace(/[^a-zA-Z0-9_]/g, "_")).join("_")}`;
const createIndexColumnSQL = (field: IndexColumn) =>
	`${escapeColumnName(field.name)}${field.collation ? ` COLLATE ${field.collation}` : ""}`;

export const flattenQuery = function* (props?: {
	query: Query[];
	sort?: Sort[] | Sort;
}): Generator<{ query: Query[]; sort?: Sort[] | Sort } | undefined> {
	if (!props) {
		return yield props;
	}
	// if query contains OR statements, split query into multiple queries so we can run each query with union and then sort

	// TODO this only works atm for one OR statement in the query
	let ors: Query[] = [];
	let ands: Query[] = [];
	let stack = [...props.query];
	let foundOr = false;
	for (const q of stack) {
		if (q instanceof Or) {
			if (foundOr) {
				// multiple ORs are not supported
				yield props;
				return;
			}

			ors = q.or;
			foundOr = true;
		} else if (q instanceof And) {
			for (const a of q.and) {
				stack.push(a);
			}
		} else {
			ands.push(q);
		}
	}

	let maxFlatten = 4; // max 4 ORs else the query will be too big
	if (ors.length === 0 || ors.length >= maxFlatten) {
		yield {
			query: ors.length === 0 ? ands : props.query,
			sort: props.sort,
		};
		return;
	}
	for (const or of ors) {
		yield {
			query: [...ands, ...(Array.isArray(or) ? or : [or])],
			sort: props.sort,
		};
	}
};

const queryKeyToColumnName = (key: string[]) => {
	if (key.length > 2) {
		return `${key.slice(0, -1).join("_")}__${key[key.length - 1]}`;
	}
	return key.join("__");
};

const pushUniqueColumn = (list: IndexColumn[], column: IndexColumn) => {
	const key = getIndexColumnKey(column);
	if (!list.some((x) => getIndexColumnKey(x) === key)) {
		list.push(column);
	}
};

const getIndexableQueryColumns = (
	query: Query[],
	availableColumns: Set<string>,
) => {
	const equality: IndexColumn[] = [];
	const range: IndexColumn[] = [];

	const visit = (item: Query, path: string[] = []) => {
		if (item instanceof And) {
			for (const condition of item.and) {
				visit(condition, path);
			}
			return;
		}
		if (item instanceof Or) {
			for (const condition of item.or) {
				visit(condition, path);
			}
			return;
		}
		if (item instanceof Not) {
			return;
		}
		if (item instanceof Nested) {
			for (const condition of item.query) {
				visit(condition, [...path, ...item.path]);
			}
			return;
		}

		let key: string[] | undefined;
		let target: IndexColumn[] | undefined;
		let collation: IndexColumn["collation"] | undefined;
		if (item instanceof IntegerCompare) {
			key = item.key;
			target = item.compare === Compare.Equal ? equality : range;
		} else if (item instanceof StringMatch) {
			key = item.key;
			if (item.method === StringMatchMethod.contains) {
				return;
			}
			target = item.method === StringMatchMethod.exact ? equality : range;
			collation = item.caseInsensitive ? "NOCASE" : undefined;
		} else if (
			item instanceof ByteMatchQuery ||
			item instanceof BoolQuery ||
			item instanceof IsNull
		) {
			key = item.key;
			target = equality;
		}

		if (!key || !target) {
			return;
		}
		const columnName = queryKeyToColumnName([...path, ...key]);
		if (availableColumns.has(columnName)) {
			pushUniqueColumn(target, { name: columnName, collation });
		}
	};

	for (const item of query) {
		visit(item);
	}

	return { equality, range };
};

const getSortableColumns = (sort: Sort[], availableColumns: Set<string>) => {
	const out: IndexColumn[] = [];
	for (const item of sort) {
		const columnName = queryKeyToColumnName(item.key);
		if (availableColumns.has(columnName)) {
			pushUniqueColumn(out, { name: columnName });
		}
	}
	return out;
};

/**
 * The index that serves `query` on one table. Every index is written with every
 * row, so there is one: the columns compared for equality, in name order so that
 * queries share it, then the sort, the ranges and the other columns. The sort
 * goes before a range on another column: a page then reads index entries until
 * it is full, and never sorts every match.
 *
 * A child table is reached by value here, and through its parent by the index
 * every child table starts with. An index ends at the primary key, which SQLite
 * appends to each one; one that would start with it is empty: not needed.
 */
const indexFor = (
	query: PlannableQuery,
	columns: string[],
	primaryKey: string | undefined,
): IndexColumn[] => {
	const available = new Set(columns);
	const { equality, range } = getIndexableQueryColumns(query.query, available);
	const named = (names: string[]) => names.map((name) => ({ name }));
	const index: IndexColumn[] = [];
	for (const column of [
		...equality.sort((a, b) =>
			getIndexColumnKey(a) < getIndexColumnKey(b) ? -1 : 1,
		),
		...getSortableColumns(query.sort, available),
		...range,
		...named(columns.filter((name) => name !== PARENT_TABLE_ID)),
		...named(columns.filter((name) => name === PARENT_TABLE_ID)),
	]) {
		if (column.name === primaryKey) {
			break;
		}
		// Once is enough: a compared column comes first, with its collation.
		if (!index.some((existing) => existing.name === column.name)) {
			index.push(column);
		}
	}
	return index;
};

export type PlanningSession = ReturnType<QueryPlanner["scope"]>;

/** Creates the index a query needs the first time a query needs it. */
export class QueryPlanner {
	/** Creation by index name: settled for an index that exists. */
	private readonly created = new Map<string, Promise<void>>();

	constructor(
		readonly props: { exec: (query: string) => Promise<any> | any },
	) {}

	async stop() {
		await Promise.allSettled(this.created.values());
		this.created.clear();
	}

	/** Plans one query: resolve its tables, create what is missing, prepare. */
	scope(query: PlannableQuery) {
		const needed = new Map<string, { table: string; index: IndexColumn[] }>();
		return {
			/**
			 * The index that a statement names with INDEXED BY, or undefined to let
			 * SQLite choose: the primary key, or whether to reach a child table by
			 * value or through its parent.
			 */
			resolveIndex: (
				table: string,
				columns: string[],
				primaryKey?: string,
			): string | undefined => {
				const index = indexFor(query, columns, primaryKey);
				if (index.length === 0) {
					return undefined;
				}
				const name = createIndexKey(table, index);
				needed.set(name, { table, index });
				return index.length > 1 && columns.includes(PARENT_TABLE_ID)
					? undefined
					: name;
			},
			beforePrepare: async (): Promise<void> => {
				const missing = [...needed].filter(([name]) => !this.created.has(name));
				if (missing.length > 0) {
					const creation = Promise.resolve(
						this.props.exec(
							[
								...missing.map(
									([name, { table, index }]) =>
										`create index if not exists ${name} on ${table} (${index.map(createIndexColumnSQL).join(", ")})`,
								),
								"PRAGMA optimize",
							].join(";"),
						),
					).then(() => undefined);
					for (const [name] of missing) {
						this.created.set(name, creation);
						// A later query retries what failed.
						creation.catch(() => this.created.delete(name));
					}
				}
				await Promise.all(
					[...needed.keys()].map((name) => this.created.get(name)),
				);
			},
		};
	}
}
