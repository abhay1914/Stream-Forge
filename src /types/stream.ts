export interface TruckTelemetry {
  truckId: number;
  temperature: number;
  timestamp: number; // Unix timestamp in seconds
  latitude: number;
  longitude: number;
  refrigerationStatus: 'nominal' | 'warning' | 'critical';
  partition: number;
}

export interface WorkerNode {
  id: number;
  name: string;
  status: 'active' | 'crashed' | 'rebalancing' | 'recovering';
  assignedPartitions: number[];
  processedEvents: number;
  throughput: number; // events/sec
  consumerLag: number;
  memoryUsageMb: number;
  rocksDbSizeMb: number;
  lastHeartbeat: number;
  crashTime?: number;
  recoveryProgress?: number; // 0 to 100
}

export interface PartitionInfo {
  partitionId: number;
  currentWorkerId: number;
  assignedWorkerId: number;
  logEndOffset: number;
  currentOffset: number;
  consumerLag: number;
  eventsPerSec: number;
}

export interface WindowAggregation {
  truckId: number;
  windowStart: number;
  windowEnd: number;
  readingCount: number;
  sumTemp: number;
  avgTemp: number;
  minTemp: number;
  maxTemp: number;
  lastUpdated: number;
  isClosed: boolean;
}

export interface RocksDbState {
  memTableEntries: number;
  memTableSizeBytes: number;
  immutableMemTables: number;
  walSizeBytes: number;
  sstableCount: number;
  totalSizeBytes: number;
  recentKeys: Array<{
    key: string;
    value: string;
    timestamp: number;
    cf: 'default' | 'aggregations' | 'metadata';
  }>;
}

export interface ChangelogRecord {
  offset: number;
  partition: number;
  key: string;
  value: string;
  timestamp: number;
}

export interface PrometheusMetric {
  name: string;
  type: 'gauge' | 'counter' | 'histogram';
  help: string;
  value: number;
  labels: Record<string, string>;
}

export interface ChaosEventLog {
  id: string;
  timestamp: number;
  type: 'worker_kill' | 'rebalance_start' | 'partition_assigned' | 'rocksdb_replay' | 'steady_state' | 'worker_revived';
  message: string;
  workerId?: number;
  partitionId?: number;
  details?: string;
}
