import { field, variant, vec } from "@dao-xyz/borsh";
import {
	And,
	Compare,
	IntegerCompare,
	Or,
	type Query,
	Sort,
	SortDirection,
	StringMatch,
	StringMatchMethod,
	id,
	toQuery,
} from "@peerbit/indexer-interface";
import { expect } from "chai";
import pDefer from "p-defer";
import type { SQLiteIndices } from "../src/engine.js";
import { QueryPlanner, flattenQuery } from "../src/query-planner.js";
import { setup } from "./utils.js";

const compare = (key: string, compare: Compare, value = 1) =>
	new IntegerCompare({ key, compare, value });
const equal = (key: string) => compare(key, Compare.Equal);
const above = (key: string) => compare(key, Compare.Greater);
const by = (key: string) => new Sort({ key, direction: SortDirection.ASC });

describe("QueryPlanner", () => {
	/** What one query creates on table `t`, and the index it names. */
	const plan = async (
		query: { query: Query[]; sort?: Sort[] },
		columns: string[],
		primaryKey?: string,
	) => {
		const executed: string[] = [];
		const planner = new QueryPlanner({
			exec: async (sql) => {
				executed.push(...sql.split(";"));
			},
		});
		const scope = planner.scope({ query: query.query, sort: query.sort ?? [] });
		const named = scope.resolveIndex("t", columns, primaryKey);
		await scope.beforePrepare();
		return {
			named,
			created: executed
				.filter((sql) => sql.startsWith("create index"))
				.map((sql) => sql.slice(sql.indexOf("("))),
		};
	};

	it("creates one index: equality, then sort, then ranges", async () => {
		expect(
			await plan({ query: [above("c"), equal("b"), equal("a")] }, [
				"c",
				"b",
				"a",
			]),
		).to.deep.equal({ named: "t_index_a_b_c", created: ['("a", "b", "c")'] });
		expect(
			await plan({ query: [equal("a"), above("c")], sort: [by("c")] }, [
				"c",
				"a",
			]),
		).to.deep.equal({ named: "t_index_a_c", created: ['("a", "c")'] });
	});

	it("shares an index between queries that compare the same columns", async () => {
		const executed: string[] = [];
		const planner = new QueryPlanner({
			exec: (sql) => {
				executed.push(sql);
			},
		});
		const names = new Set<string | undefined>();
		for (const columns of [
			["a", "b"],
			["b", "a"],
		]) {
			const scope = planner.scope({ query: columns.map(equal), sort: [] });
			names.add(scope.resolveIndex("t", columns));
			await scope.beforePrepare();
		}
		expect([...names]).to.deep.equal(["t_index_a_b"]);
		expect(executed).to.have.length(1);
	});

	it("puts the sort before a range on another column", async () => {
		expect(
			await plan({ query: [equal("a"), above("b")], sort: [by("c")] }, [
				"c",
				"a",
				"b",
			]),
		).to.deep.equal({ named: "t_index_a_c_b", created: ['("a", "c", "b")'] });
	});

	it("ends an index at the primary key", async () => {
		expect(
			await plan(
				{ query: [equal("a")], sort: [by("id")] },
				["id", "a", "b"],
				"id",
			),
		).to.deep.equal({ named: "t_index_a", created: ['("a")'] });
		expect(
			await plan({ query: [equal("id"), above("a")] }, ["id", "a"], "id"),
		).to.deep.equal({ named: undefined, created: [] });
	});

	it("reaches child rows by value and leaves the choice to SQLite", async () => {
		// The query names the field, the child table its column.
		expect(
			await plan({ query: [equal("refs")] }, ["value", "__parent_id"]),
		).to.deep.equal({
			named: undefined,
			created: ['("value", "__parent_id")'],
		});
		expect(await plan({ query: [] }, ["__parent_id"])).to.deep.equal({
			named: "t_index___parent_id",
			created: ['("__parent_id")'],
		});
	});

	it("keeps the collation of a case insensitive match", async () => {
		expect(
			await plan(
				{
					query: [
						new StringMatch({
							key: "a",
							value: "x",
							method: StringMatchMethod.prefix,
							caseInsensitive: true,
						}),
					],
				},
				["a"],
			),
		).to.deep.equal({
			named: "t_index_a_collate_nocase",
			created: ['("a" COLLATE NOCASE)'],
		});
	});

	it("does not mutate the columns", async () => {
		const columns = ["b", "a"];
		await plan({ query: [equal("a"), equal("b")] }, columns);
		expect(columns).to.deep.equal(["b", "a"]);
	});

	it("creates an index once for concurrent queries", async () => {
		const gate = pDefer<void>();
		const executed: string[] = [];
		const planner = new QueryPlanner({
			exec: async (sql) => {
				executed.push(sql);
				await gate.promise;
			},
		});
		const scopes = [equal("a"), equal("a")].map((query) => {
			const scope = planner.scope({ query: [query], sort: [] });
			scope.resolveIndex("t", ["a"]);
			return scope;
		});
		let settled = 0;
		const prepared = scopes.map((scope) =>
			scope.beforePrepare().then(() => settled++),
		);
		await Promise.resolve();
		expect(executed).to.have.length(1);
		expect(settled).to.equal(0);
		gate.resolve();
		await Promise.all(prepared);
		expect(settled).to.equal(2);
	});

	it("fails every query that needs an index it could not create, then retries", async () => {
		let fail = true;
		const planner = new QueryPlanner({
			exec: async () => {
				if (fail) throw new Error("disk full");
			},
		});
		const prepare = () => {
			const scope = planner.scope({ query: [equal("a")], sort: [] });
			scope.resolveIndex("t", ["a"]);
			return scope.beforePrepare();
		};
		const outcomes = await Promise.allSettled([prepare(), prepare()]);
		expect(outcomes.map((x) => x.status)).to.deep.equal([
			"rejected",
			"rejected",
		]);
		fail = false;
		await prepare();
		await planner.stop();
	});
});

@variant("query_planner_document")
class PlannedDocument {
	@id({ type: "string" })
	id: string;

	@field({ type: "u32" })
	kind: number;

	@field({ type: "u32" })
	owner: number;

	@field({ type: vec("u32") })
	refs: number[];

	constructor(id: string, kind: number, owner: number, refs: number[]) {
		this.id = id;
		this.kind = kind;
		this.owner = owner;
		this.refs = refs;
	}
}

describe("planned statements", () => {
	it("seek in the index the planner created, already in order", async () => {
		const { indices, store } = await setup({ schema: PlannedDocument });
		for (let i = 0; i < 200; i++) {
			await store.put(
				new PlannedDocument(`${1000 + i}`, i % 4, i % 10, [i, i + 1]),
			);
		}
		const db = (indices as SQLiteIndices).properties.db;
		const statements: string[] = [];
		const prepare = db.prepare.bind(db);
		db.prepare = ((sql: string, id?: string) => {
			statements.push(sql);
			return prepare(sql, id);
		}) as typeof db.prepare;
		const search = async (query: Query[], sort?: Sort) => {
			statements.length = 0;
			const iterator = store.iterate({ query, sort });
			const ids = (await iterator.next(3)).map((row) => row.id.primitive);
			await iterator.close();
			const sql = statements.find((x) => /^select/i.test(x))!;
			const explain = await prepare(`explain query plan ${sql}`);
			const steps: { detail: string }[] = await explain.all(
				new Array((sql.match(/\?/g) ?? []).length).fill(1),
			);
			await explain.finalize?.();
			return { ids, steps: steps.map((step) => step.detail).join("\n") };
		};

		const sorted = await search([equal("kind")], by("id"));
		expect(sorted.ids).to.deep.equal(["1001", "1005", "1009"]);
		expect(sorted.steps).to.match(/USING (COVERING )?INDEX \w+_index_kind /);
		expect(sorted.steps).to.not.contain("ORDER BY");

		const both = await search([equal("owner"), equal("kind")]);
		expect(both.ids).to.deep.equal(["1001", "1021", "1041"]);
		expect(both.steps).to.match(/_index_kind_owner \(kind=\? AND owner=\?\)/);

		const byRef = await search([compare("refs", Compare.Equal, 7)]);
		expect(byRef.ids).to.deep.equal(["1006", "1007"]);

		const names = await prepare(
			"select name from sqlite_master where type = 'index' and sql is not null order by name",
		);
		const rows: { name: string }[] = await names.all([]);
		await names.finalize?.();
		expect(rows.map((row) => row.name.split("_index_")[1])).to.deep.equal([
			"__parent_id",
			"value___parent_id",
			"kind",
			"kind_owner",
		]);
	});
});

const generatorAsList = <T>(gen: Generator<T>) => {
	let result: T[] = [];
	for (const value of gen) {
		result.push(value);
	}
	return result;
};
describe("flattenQuery", () => {
	it("or, and", () => {
		let or = new Or([
			new IntegerCompare({
				compare: Compare.Equal,
				key: "key1",
				value: 1,
			}),
			new IntegerCompare({
				compare: Compare.Equal,
				key: "key2",
				value: 2,
			}),
		]);

		let result = generatorAsList(
			flattenQuery({
				query: [
					or,
					new IntegerCompare({
						compare: Compare.Equal,
						key: "key3",
						value: 3,
					}),
				],
				sort: [],
			}),
		);

		expect(result).to.have.length(2);
		expect(
			result[0]!.query.map((x) => (x as IntegerCompare).key[0]),
		).to.have.members(["key1", "key3"]);
		expect(
			result[1]!.query.map((x) => (x as IntegerCompare).key[0]),
		).to.have.members(["key2", "key3"]);
	});

	it("only flattens ors less than size 4", async () => {
		let or = new Or([
			new IntegerCompare({
				compare: Compare.Equal,
				key: "key1",
				value: 1,
			}),
			new IntegerCompare({
				compare: Compare.Equal,
				key: "key2",
				value: 2,
			}),
			new IntegerCompare({
				compare: Compare.Equal,
				key: "key3",
				value: 3,
			}),
			new IntegerCompare({
				compare: Compare.Equal,
				key: "key3",
				value: 4,
			}),
		]);

		let result = generatorAsList(
			flattenQuery({
				query: [
					or,
					new IntegerCompare({
						compare: Compare.Equal,
						key: "key4",

						value: 4,
					}),
				],
				sort: [],
			}),
		);

		expect(result).to.have.length(1);
	});

	it("and, and", () => {
		let result = generatorAsList(
			flattenQuery({
				query: [
					new And([
						new IntegerCompare({
							compare: Compare.Equal,
							key: "key1",
							value: 1,
						}),
						new IntegerCompare({
							compare: Compare.Equal,
							key: "key2",
							value: 2,
						}),
					]),
					new And([
						new IntegerCompare({
							compare: Compare.Equal,
							key: "key3",
							value: 3,
						}),
						new IntegerCompare({
							compare: Compare.Equal,
							key: "key4",
							value: 4,
						}),
					]),
				],
				sort: [],
			}),
		);

		expect(result).to.have.length(1);
		expect(result[0]!.query).to.have.length(4);
		expect(
			result[0]!.query.map((x) => (x as IntegerCompare).key[0]),
		).to.deep.eq(["key1", "key2", "key3", "key4"]);
	});

	it("and(or, and)", () => {
		let result = generatorAsList(
			flattenQuery({
				query: [
					new And([
						new Or([
							new IntegerCompare({
								compare: Compare.Equal,
								key: "key1",
								value: 1,
							}),
							new IntegerCompare({
								compare: Compare.Equal,
								key: "key2",
								value: 2,
							}),
						]),
						new IntegerCompare({
							compare: Compare.Equal,
							key: "key3",
							value: 3,
						}),
					]),
					new IntegerCompare({
						compare: Compare.Equal,
						key: "key4",
						value: 4,
					}),
				],
				sort: [],
			}),
		);

		expect(result).to.have.length(2);
		expect(
			result[0]!.query.map((x) => (x as IntegerCompare).key[0]),
		).to.have.members(["key1", "key3", "key4"]);
		expect(
			result[1]!.query.map((x) => (x as IntegerCompare).key[0]),
		).to.have.members(["key2", "key3", "key4"]);
	});

	it("or(and(and)), and", () => {
		const ors: And[] = [];
		for (const point of [1, 2]) {
			ors.push(
				new And([
					new And([
						new IntegerCompare({
							key: "key1",
							compare: Compare.LessOrEqual,
							value: point,
						}),
						new IntegerCompare({
							key: "key2",
							compare: Compare.Greater,
							value: point,
						}),
					]),
					new And([
						new IntegerCompare({
							key: "key3",
							compare: Compare.LessOrEqual,
							value: point,
						}),
						new IntegerCompare({
							key: "key4",
							compare: Compare.Greater,
							value: point,
						}),
					]),
				]),
			);
		}
		let complicatedQuery = [
			new Or(ors),
			new IntegerCompare({
				key: "key5",
				compare: Compare.Greater,
				value: 0,
			}),
		];

		let result = generatorAsList(
			flattenQuery({
				query: toQuery(complicatedQuery),
				sort: [],
			}),
		);

		expect(result).to.have.length(2);

		const checkResult = (result: Query[], value: number) => {
			expect(result).to.have.length(2);
			expect((result[0] as IntegerCompare).key[0]).to.eq("key5");
			const and = result[1] as And;
			const andAnd = and.and.map((x) => (x as And).and).flat(); // stuff inside or is not flattened
			expect(andAnd.map((x) => (x as IntegerCompare).value.value)).to.deep.eq([
				value,
				value,
				value,
				value,
			]);
		};
		checkResult(result[0]!.query, 1);
		checkResult(result[1]!.query, 2);
	});
});
