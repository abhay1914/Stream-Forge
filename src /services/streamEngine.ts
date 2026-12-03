import { WorkerNode, PartitionInfo, WindowAggregation, RocksDbState, ChangelogRecord, ChaosEventLog } from '../types/stream';

export interface StreamStats {
  ingestionRate: number; // events/sec
  totalEventsProcessed: number;
  totalEventsIngested: number;
  averageLag: number;
  clusterThroughput: number;
  p99LatencyMs: number;
  activeWorkersCount: number;
  rebalanceCount: number;
  watermarkSeconds: number;
  currentWindowStart: number;
  currentWindowEnd: number;
}

export class StreamEngine {
  private workers: WorkerNode[] = [];
  private partitions: PartitionInfo[] = [];
  private aggregations: Map<string, WindowAggregation> = new Map();
  private rocksDbStates: Map<number, RocksDbState> = new Map();
  private changelog: ChangelogRecord[] = [];
  private chaosLogs: ChaosEventLog[] = [];
  private isRunning: boolean = true;
  private ingestionRate: number = 5000; // default 5,000 events/sec
  private totalEventsIngested: number = 1845200;
  private totalEventsProcessed: number = 1845180;
  private watermark: number = Math.floor(Date.now() / 1000);
  private rebalanceCount: number = 0;
  private listeners: Set<() => void> = new Set();
  private intervalTimer: number | null = null;

  constructor() {
    this.initCluster();
    this.startEngine();
  }

  public subscribe(callback: () => void) {
    this.listeners.add(callback);
    return () => {
      this.listeners.delete(callback);
    };
  }

  private notify() {
    this.listeners.forEach(cb => cb());
  }

  private initCluster() {
    const now = Math.floor(Date.now() / 1000);
    this.watermark = now;

    // Initialize 20 workers
    for (let i = 0; i < 20; i++) {
      this.workers.push({
        id: i,
        name: `Worker-${String(i).padStart(2, '0')}`,
        status: 'active',
        assignedPartitions: [i],
        processedEvents: 92250 + Math.floor(Math.random() * 200),
        throughput: 250,
        consumerLag: Math.floor(Math.random() * 12),
        memoryUsageMb: 145 + Math.floor(Math.random() * 30),
        rocksDbSizeMb: 64 + Math.floor(Math.random() * 18),
        lastHeartbeat: now
      });

      // Initialize RocksDB state for worker
      this.rocksDbStates.set(i, {
        memTableEntries: 2500,
        memTableSizeBytes: 18 * 1024 * 1024,
        immutableMemTables: 1,
        walSizeBytes: 4 * 1024 * 1024,
        sstableCount: 6,
        totalSizeBytes: 82 * 1024 * 1024,
        recentKeys: []
      });
    }

    // Initialize 20 partitions
    for (let p = 0; p < 20; p++) {
      this.partitions.push({
        partitionId: p,
        currentWorkerId: p,
        assignedWorkerId: p,
        logEndOffset: 92300,
        currentOffset: 92290 + Math.floor(Math.random() * 8),
        consumerLag: 5 + Math.floor(Math.random() * 8),
        eventsPerSec: 250
      });
    }

    // Seed sample truck window aggregations
    const sampleTrucks = [104, 4012, 4018, 5102, 12040, 24501, 38100, 49999];
    const windowStart = Math.floor(now / 300) * 300;
    const windowEnd = windowStart + 300;

    sampleTrucks.forEach(tId => {
      const avg = -18.2 + (Math.random() - 0.5) * 3;
      const count = 28 + Math.floor(Math.random() * 5);
      const sum = avg * count;
      const agg: WindowAggregation = {
        truckId: tId,
        windowStart,
        windowEnd,
        readingCount: count,
        sumTemp: Math.round(sum * 100) / 100,
        avgTemp: Math.round(avg * 100) / 100,
        minTemp: Math.round((avg - 1.5) * 100) / 100,
        maxTemp: Math.round((avg + 1.8) * 100) / 100,
        lastUpdated: now,
        isClosed: false
      };
      this.aggregations.set(`${tId}:${windowStart}`, agg);

      // Add to worker RocksDB recent keys
      const workerId = tId % 20;
      const state = this.rocksDbStates.get(workerId);
      if (state) {
        state.recentKeys.unshift({
          key: `truck:${tId}:win:${windowStart}`,
          value: JSON.stringify({ sum: agg.sumTemp, count: agg.readingCount, avg: agg.avgTemp }),
          timestamp: now,
          cf: 'aggregations'
        });
      }
    });

    this.chaosLogs.push({
      id: `evt-${Date.now()}-0`,
      timestamp: now,
      type: 'steady_state',
      message: 'Kafka cluster initialized with 20 partitions. 20 Faust Python worker nodes joined group streamforge-fleet-cg.'
    });
  }

  private startEngine() {
    if (this.intervalTimer) clearInterval(this.intervalTimer);

    this.intervalTimer = window.setInterval(() => {
      if (!this.isRunning) return;
      this.tick();
    }, 1000);
  }

  private tick() {
    const now = Math.floor(Date.now() / 1000);
    this.watermark = now;
    const windowStart = Math.floor(now / 300) * 300;

    // Events to process this second based on ingestion rate
    const eventsThisSec = this.ingestionRate;
    this.totalEventsIngested += eventsThisSec;

    // Distribute ingestion across partitions
    const eventsPerPartition = Math.floor(eventsThisSec / 20);

    this.partitions.forEach(p => {
      p.logEndOffset += eventsPerPartition;
      p.eventsPerSec = eventsPerPartition;

      const worker = this.workers.find(w => w.id === p.currentWorkerId);
      if (worker && worker.status === 'active') {
        p.currentOffset = Math.min(p.logEndOffset, p.currentOffset + eventsPerPartition);
        p.consumerLag = Math.max(0, p.logEndOffset - p.currentOffset);
      } else {
        // Lag accumulates if worker crashed or rebalancing!
        p.consumerLag = p.logEndOffset - p.currentOffset;
      }
    });

    // Update active workers
    this.workers.forEach(w => {
      if (w.status === 'active') {
        const myPartitions = this.partitions.filter(p => p.currentWorkerId === w.id);
        const myThroughput = myPartitions.reduce((acc, p) => acc + p.eventsPerSec, 0);
        w.throughput = myThroughput;
        w.processedEvents += myThroughput;
        w.consumerLag = myPartitions.reduce((acc, p) => acc + p.consumerLag, 0);
        w.lastHeartbeat = now;

        // RocksDB updates
        const rState = this.rocksDbStates.get(w.id);
        if (rState) {
          rState.memTableEntries += Math.floor(myThroughput * 0.1);
          rState.memTableSizeBytes += Math.floor(myThroughput * 48);
          if (rState.memTableSizeBytes > 64 * 1024 * 1024) {
            // MemTable flush to SSTable
            rState.sstableCount += 1;
            rState.memTableSizeBytes = 2 * 1024 * 1024;
            rState.memTableEntries = 200;
            rState.totalSizeBytes += 60 * 1024 * 1024;
          }
        }
      } else if (w.status === 'crashed') {
        w.throughput = 0;
      } else if (w.status === 'recovering') {
        // Recovery progress increment
        w.recoveryProgress = Math.min(100, (w.recoveryProgress || 0) + 25);
        if (w.recoveryProgress >= 100) {
          w.status = 'active';
          this.chaosLogs.unshift({
            id: `evt-${Date.now()}-${Math.random()}`,
            timestamp: now,
            type: 'steady_state',
            workerId: w.id,
            message: `${w.name} state restored from changelog. Transitioned to ACTIVE.`
          });
        }
      }
    });

    this.totalEventsProcessed = this.workers.reduce((acc, w) => acc + w.processedEvents, 0);

    // Update sample live aggregations
    this.aggregations.forEach((agg) => {
      if (!agg.isClosed) {
        const newReading = -18.5 + (Math.random() - 0.5) * 4;
        agg.readingCount += 1;
        agg.sumTemp = Math.round((agg.sumTemp + newReading) * 100) / 100;
        agg.avgTemp = Math.round((agg.sumTemp / agg.readingCount) * 100) / 100;
        agg.minTemp = Math.min(agg.minTemp, Math.round(newReading * 100) / 100);
        agg.maxTemp = Math.max(agg.maxTemp, Math.round(newReading * 100) / 100);
        agg.lastUpdated = now;

        // Record to changelog
        if (this.changelog.length > 200) this.changelog.pop();
        this.changelog.unshift({
          offset: this.totalEventsProcessed,
          partition: agg.truckId % 20,
          key: `truck:${agg.truckId}:win:${windowStart}`,
          value: JSON.stringify({ sum: agg.sumTemp, count: agg.readingCount, avg: agg.avgTemp }),
          timestamp: now
        });
      }
    });

    this.notify();
  }

  // Chaos testing controls
  public killWorker(workerId: number) {
    const worker = this.workers.find(w => w.id === workerId);
    if (!worker || worker.status === 'crashed') return;

    const now = Math.floor(Date.now() / 1000);
    worker.status = 'crashed';
    worker.crashTime = now;
    worker.throughput = 0;

    const orphanedPartitions = [...worker.assignedPartitions];
    worker.assignedPartitions = [];

    this.chaosLogs.unshift({
      id: `evt-${Date.now()}-kill`,
      timestamp: now,
      type: 'worker_kill',
      workerId,
      message: `CRASH INJECTED: ${worker.name} process killed (SIGKILL). Heartbeat stopped.`
    });

    // Kafka Group Coordinator detects lost heartbeat after 1.5s
    setTimeout(() => {
      this.rebalancePartition(orphanedPartitions, workerId);
    }, 1500);

    this.notify();
  }

  private rebalancePartition(partitionsToReassign: number[], deadWorkerId: number) {
    const now = Math.floor(Date.now() / 1000);
    this.rebalanceCount += 1;

    // Pick surviving worker with lowest load (e.g. Worker #5 if Worker #4 died)
    const candidates = this.workers.filter(w => w.status === 'active' && w.id !== deadWorkerId);
    if (candidates.length === 0) return;

    // Favor adjacent worker (e.g., Worker (deadWorkerId + 1) % 20)
    let targetWorker = candidates.find(w => w.id === (deadWorkerId + 1) % 20) || candidates[0];

    this.chaosLogs.unshift({
      id: `evt-${Date.now()}-reb`,
      timestamp: now,
      type: 'rebalance_start',
      message: `Kafka Group Coordinator triggered Rebalance. Partitions [${partitionsToReassign.join(', ')}] unassigned from Worker-${String(deadWorkerId).padStart(2, '0')}.`
    });

    // Assign to target worker
    partitionsToReassign.forEach(pId => {
      const part = this.partitions.find(p => p.partitionId === pId);
      if (part) {
        part.currentWorkerId = targetWorker.id;
      }
      if (!targetWorker.assignedPartitions.includes(pId)) {
        targetWorker.assignedPartitions.push(pId);
      }
    });

    targetWorker.status = 'recovering';
    targetWorker.recoveryProgress = 10;

    this.chaosLogs.unshift({
      id: `evt-${Date.now()}-assign`,
      timestamp: now,
      type: 'partition_assigned',
      workerId: targetWorker.id,
      partitionId: partitionsToReassign[0],
      message: `Assigned Partition(s) [${partitionsToReassign.join(', ')}] to ${targetWorker.name}. Initiating RocksDB state recovery.`
    });

    // RocksDB changelog replay
    setTimeout(() => {
      this.chaosLogs.unshift({
        id: `evt-${Date.now()}-rocks`,
        timestamp: Math.floor(Date.now() / 1000),
        type: 'rocksdb_replay',
        workerId: targetWorker.id,
        message: `RocksDB replayed 2,500 state records from Kafka changelog topic 'streamforge-truck-avg-changelog'. Rolling averages verified intact.`
      });
      targetWorker.status = 'active';
      this.notify();
    }, 2500);

    this.notify();
  }

  public reviveWorker(workerId: number) {
    const worker = this.workers.find(w => w.id === workerId);
    if (!worker || worker.status === 'active') return;

    const now = Math.floor(Date.now() / 1000);
    worker.status = 'active';
    worker.crashTime = undefined;
    worker.recoveryProgress = undefined;

    // Reclaim original partition
    const targetPartition = this.partitions.find(p => p.partitionId === workerId);
    if (targetPartition) {
      // Remove from temporary host
      const currentHost = this.workers.find(w => w.id === targetPartition.currentWorkerId);
      if (currentHost && currentHost.id !== workerId) {
        currentHost.assignedPartitions = currentHost.assignedPartitions.filter(p => p !== workerId);
      }
      targetPartition.currentWorkerId = workerId;
      worker.assignedPartitions = [workerId];
    }

    this.chaosLogs.unshift({
      id: `evt-${Date.now()}-revive`,
      timestamp: now,
      type: 'worker_revived',
      workerId,
      message: `${worker.name} restarted and rejoined consumer group. Partition ${workerId} reclaimed.`
    });

    this.notify();
  }

  public injectLateReading(truckId: number, temp: number, minutesAgo: number) {
    const now = Math.floor(Date.now() / 1000);
    const eventTime = now - minutesAgo * 60;
    const windowStart = Math.floor(eventTime / 300) * 300;
    const windowEnd = windowStart + 300;
    const key = `${truckId}:${windowStart}`;

    let agg = this.aggregations.get(key);
    if (!agg) {
      agg = {
        truckId,
        windowStart,
        windowEnd,
        readingCount: 0,
        sumTemp: 0,
        avgTemp: 0,
        minTemp: 999,
        maxTemp: -999,
        lastUpdated: eventTime,
        isClosed: false
      };
      this.aggregations.set(key, agg);
    }

    agg.readingCount += 1;
    agg.sumTemp = Math.round((agg.sumTemp + temp) * 100) / 100;
    agg.avgTemp = Math.round((agg.sumTemp / agg.readingCount) * 100) / 100;
    agg.minTemp = Math.min(agg.minTemp, temp);
    agg.maxTemp = Math.max(agg.maxTemp, temp);
    agg.lastUpdated = now;

    this.chaosLogs.unshift({
      id: `evt-${Date.now()}-late`,
      timestamp: now,
      type: 'steady_state',
      message: `Late-arriving sensor event ingested: Truck #${truckId}, Temp: ${temp}C, Timestamp: ${minutesAgo}m ago (Allowed lateness: 10m). RocksDB window updated.`
    });

    this.notify();
  }

  public setIngestionRate(rate: number) {
    this.ingestionRate = rate;
    this.notify();
  }

  public toggleRunning() {
    this.isRunning = !this.isRunning;
    this.notify();
  }

  // Getters
  public getWorkers(): WorkerNode[] {
    return [...this.workers];
  }

  public getPartitions(): PartitionInfo[] {
    return [...this.partitions];
  }

  public getAggregations(): WindowAggregation[] {
    return Array.from(this.aggregations.values());
  }

  public getRocksDbState(workerId: number): RocksDbState | undefined {
    return this.rocksDbStates.get(workerId);
  }

  public getChangelog(): ChangelogRecord[] {
    return [...this.changelog];
  }

  public getChaosLogs(): ChaosEventLog[] {
    return [...this.chaosLogs];
  }

  public getStats(): StreamStats {
    const activeWorkers = this.workers.filter(w => w.status === 'active');
    const totalLag = this.partitions.reduce((acc, p) => acc + p.consumerLag, 0);
    const avgLag = Math.round(totalLag / this.partitions.length);
    const clusterThroughput = this.workers.reduce((acc, w) => acc + w.throughput, 0);
    const now = Math.floor(Date.now() / 1000);
    const windowStart = Math.floor(now / 300) * 300;
    const windowEnd = windowStart + 300;

    return {
      ingestionRate: this.ingestionRate,
      totalEventsProcessed: this.totalEventsProcessed,
      totalEventsIngested: this.totalEventsIngested,
      averageLag: avgLag,
      clusterThroughput,
      p99LatencyMs: Math.round(4.2 + (totalLag > 100 ? 18.5 : 0)),
      activeWorkersCount: activeWorkers.length,
      rebalanceCount: this.rebalanceCount,
      watermarkSeconds: this.watermark,
      currentWindowStart: windowStart,
      currentWindowEnd: windowEnd
    };
  }
}

export const streamEngine = new StreamEngine();
