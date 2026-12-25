/** A range goes this part of the way to its target in each step. */
const GAIN = 0.5;
/** Entries differ in size, and those that are removed take a while to go. */
const STORAGE_MARGIN = 0.95;
/** How much a device without room leaves uncovered for others to take. */
const MAX_GAP = 0.25;
/** A device that is not needed gives up the last part of its range at once. */
const MIN_WIDTH = 0.01;

const sum = (numbers: number[]) => numbers.reduce((a, b) => a + b, 0);

/**
 * Decides how wide the range of an adaptive replicator should be. Together the
 * ranges should cover everything once. Each device aims for an equal share of
 * what those with narrower ranges leave, since these may be at their limits.
 */
export class ReplicationController {
	readonly maxMemoryLimit?: number;
	readonly maxCPUUsage?: number;

	constructor(
		limits: { storage?: { max: number }; cpu?: { max: number } } = {},
	) {
		this.maxMemoryLimit = limits.storage?.max;
		this.maxCPUUsage = limits.cpu?.max;
	}

	/**
	 * The next width of this device's range. Call this at an interval that gives
	 * entries time to move. Widths are shares of everything.
	 */
	step(properties: {
		width: number;
		/** The widths of the other replicators. */
		others: number[];
		memoryUsage: number;
		cpuUsage: number | undefined;
	}): number {
		const { width, others, memoryUsage, cpuUsage } = properties;
		if (this.maxMemoryLimit === 0) return 0;

		const covered = sum(others);
		const narrower = others.filter((other) => other < width);
		const share = (1 - sum(narrower)) / (others.length - narrower.length + 1);
		// Fixed ranges can cover so much that less than that is needed.
		const surplus = Math.max(0, covered + width - 1);
		let target = Math.max(0, share * (1 - surplus));

		let fits = 1;
		if (this.maxMemoryLimit != null) {
			if (width > 0 && memoryUsage > 0) {
				fits = (width * this.maxMemoryLimit * STORAGE_MARGIN) / memoryUsage;
			} else if (memoryUsage > this.maxMemoryLimit) {
				fits = 0;
			}
		}
		if (this.maxCPUUsage != null && cpuUsage && cpuUsage > this.maxCPUUsage) {
			fits = Math.min(fits, (width * this.maxCPUUsage) / cpuUsage);
		}
		if (fits < target) {
			// What nobody covers falls to the device with the closest range, so a
			// wider gap would not free anything until others have taken this one.
			const gap = others.length > 0 ? MAX_GAP : 0;
			target = Math.min(target, Math.max(fits, 1 - covered - gap));
		}

		if (target === 0 && width < MIN_WIDTH) return 0;
		return width + GAIN * (target - width);
	}
}
