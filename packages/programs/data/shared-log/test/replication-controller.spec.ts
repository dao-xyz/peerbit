import { expect } from "chai";
import { ReplicationController } from "../src/replication-controller.js";

describe("ReplicationController", () => {
	describe("several devices", () => {
		type Device = {
			width?: number;
			fixed?: boolean;
			storage?: number;
			cpu?: { max: number; usage: number };
		};

		/** Lets devices adjust one after another. Everything has a size of 1. */
		const adjust = (devices: Device[], steps = 20) => {
			const controllers = devices.map(
				({ storage, cpu }) =>
					new ReplicationController({
						storage: storage == null ? undefined : { max: storage },
						cpu,
					}),
			);
			const widths = devices.map(({ width }) => width ?? 0);
			const totals: number[] = [];
			for (let step = 0; step < steps; step++) {
				for (const [i, { fixed, cpu }] of devices.entries()) {
					if (fixed) continue;
					widths[i] = controllers[i]!.step({
						width: widths[i]!,
						others: widths.filter((_, j) => j !== i),
						memoryUsage: widths[i]!,
						cpuUsage: cpu?.usage,
					});
				}
				totals.push(widths.reduce((a, b) => a + b, 0));
			}
			return { widths, totals };
		};

		const expectWidths = (widths: number[], expected: number[]) => {
			for (const [i, width] of widths.entries()) {
				expect(width, widths.join(", ")).to.be.closeTo(
					expected[i]!,
					expected[i]! * 0.02,
				);
			}
		};

		for (const count of [1, 2, 3, 10, 100]) {
			it(`shares everything equally between ${count}`, () => {
				const { widths, totals } = adjust(
					Array.from({ length: count }, () => ({})),
				);
				expectWidths(
					widths,
					widths.map(() => 1 / count),
				);
				expect(Math.max(...totals)).to.be.at.most(1.001);
			});
		}

		it("makes room for another one without a gap", () => {
			for (const present of [1, 4]) {
				const { widths, totals } = adjust([
					...Array.from({ length: present }, () => ({ width: 1 / present })),
					{},
				]);
				expectWidths(
					widths,
					widths.map(() => 1 / (present + 1)),
				);
				expect(Math.min(...totals)).to.be.at.least(0.999);
			}
		});

		it("divides what does not fit on one device among the others", () => {
			const { widths } = adjust([{ width: 1, storage: 0.2 }, {}, {}]);
			expectWidths(widths, [0.19, 0.405, 0.405]);
		});

		it("covers what a fixed range leaves", () => {
			const { widths } = adjust([{ width: 0.2, fixed: true }, {}, {}]);
			expectWidths(widths, [0.2, 0.4, 0.4]);
			// Others can not tell that a wide range will not become narrower.
			const { totals } = adjust([{ width: 0.6, fixed: true }, {}, {}]);
			expect(totals.at(-1)).to.be.within(1, 1.2);
		});

		it("stops when fixed ranges cover everything twice", () => {
			const { widths } = adjust([
				{ width: 1, fixed: true },
				{ width: 1, fixed: true },
				{ width: 0.5 },
			]);
			expect(widths[2]).to.equal(0);
		});

		it("moves everything away from a busy device", () => {
			const { widths } = adjust([
				{ width: 1, cpu: { max: 0.5, usage: 0.9 } },
				{},
			]);
			expect(widths[0]).to.be.lessThan(0.01);
			expect(widths[1]).to.be.greaterThan(0.98);
		});

		it("keeps most covered when all are full or busy", () => {
			for (const device of [{ storage: 0.1 }, { cpu: { max: 0, usage: 1 } }]) {
				const { totals } = adjust([device, device, device]);
				expect(totals.at(-1)).to.be.closeTo(0.75, 0.01);
			}
		});
	});

	describe("limits", () => {
		it("keep a device that is alone replicating everything", () => {
			for (const limits of [{ cpu: { max: 0 } }, { storage: { max: 10 } }]) {
				const width = new ReplicationController(limits).step({
					width: 1,
					others: [],
					memoryUsage: 100,
					cpuUsage: 1,
				});
				expect(width).to.equal(1);
			}
		});

		it("do not matter below them", () => {
			const width = new ReplicationController({
				storage: { max: 100 },
				cpu: { max: 0.5 },
			}).step({ width: 0.5, others: [0.5], memoryUsage: 45, cpuUsage: 0.4 });
			expect(width).to.equal(0.5);
		});

		it("let a range grow only as far as its entries fit", () => {
			const width = new ReplicationController({ storage: { max: 100 } }).step({
				width: 0.1,
				others: [0.9],
				memoryUsage: 47.5,
				cpuUsage: undefined,
			});
			expect(width).to.be.closeTo(0.15, 0.001);
		});

		it("let a full device without a range start again when nobody covers anything", () => {
			const start = (others: number[]) =>
				new ReplicationController({ storage: { max: 100 } }).step({
					width: 0,
					others,
					memoryUsage: 200,
					cpuUsage: undefined,
				});
			expect(start([1])).to.equal(0);
			expect(start([0])).to.be.greaterThan(0);
		});

		it("of zero stop a device", () => {
			const width = new ReplicationController({ storage: { max: 0 } }).step({
				width: 0.5,
				others: [0],
				memoryUsage: 0,
				cpuUsage: undefined,
			});
			expect(width).to.equal(0);
		});
	});
});
