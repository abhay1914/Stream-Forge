import { useState, useEffect, useRef } from 'react';
import { Thermometer, ArrowUpRight, X } from 'lucide-react';
import {
  KafkaPartition,
  PythonWorker,
  TruckTelemetry,
  SystemMetrics,
  RebalanceEvent
} from './types';
import {
  generateInitialPartitions,
  generateInitialWorkers,
  generateSampleTrucks,
  INITIAL_REBALANCE_EVENTS
} from './data/mockStreamEngine';
import { Header } from './components/Header';
import { TopologyCanvas } from './components/TopologyCanvas';
import { WorkerGrid } from './components/WorkerGrid';
import { FleetMonitor } from './components/FleetMonitor';
import { StateStoreInspector } from './components/StateStoreInspector';
import { PartitionLagChart } from './components/PartitionLagChart';
import { EventLogStream } from './components/EventLogStream';
import { DagVisualizer } from './components/DagVisualizer';
import { ChaosLabView } from './components/ChaosLabView';
import { WindowingInspector } from './components/WindowingInspector';
import { PrometheusMetricsView } from './components/PrometheusMetricsView';
import { streamEngine, StreamStats } from './services/streamEngine';
import {
  checkBackendHealth,
  fetchBackendPrometheusMetrics,
  fetchBackendSnapshot,
  mapBackendTruckToTelemetry,
  resolveApiBaseUrl,
  submitBackendTemperatureEvent,
  triggerBackendWorkerProcess,
} from './services/backendApi';

const API_BASE_URL = resolveApiBaseUrl();
const BACKEND_POLL_INTERVAL_MS = 2500;
const BACKEND_RETRY_INTERVAL_MS = 10000;

export default function App() {
  // State from mockStreamEngine
  const [partitions, setPartitions] = useState<KafkaPartition[]>(generateInitialPartitions);
  const [workers, setWorkers] = useState<PythonWorker[]>(generateInitialWorkers);
  const [trucks, setTrucks] = useState<TruckTelemetry[]>(generateSampleTrucks);
  const [rebalanceEvents, setRebalanceEvents] = useState<RebalanceEvent[]>(INITIAL_REBALANCE_EVENTS);
  const [selectedWorkerId, setSelectedWorkerId] = useState<number | null>(4);
  const [selectedPartitionId, setSelectedPartitionId] = useState<number | null>(3);
  const [selectedTruckId, setSelectedTruckId] = useState<string | undefined>('TRK-16548');
  
  // Interactive control states
  const [isWorker4Crashed, setIsWorker4Crashed] = useState<boolean>(false);
  const [isTrafficSpiked, setIsTrafficSpiked] = useState<boolean>(false);
  const [activeTab, setActiveTab] = useState<string>('topology_flow');
  const [latestExcursionAlert, setLatestExcursionAlert] = useState<{
    truckId: string;
    cargoType: string;
    route: string;
    partition: number;
    targetTempC: number;
    currentTempC: number;
    rollingAvg5mC: number;
    timestamp: string;
  } | null>(null);
  const [livePrometheusText, setLivePrometheusText] = useState<string | null>(null);

  // Stats from streamEngine (for React Flow & Prometheus views)
  const [engineStats, setEngineStats] = useState<StreamStats>(streamEngine.getStats());
  const [engineWorkers, setEngineWorkers] = useState(streamEngine.getWorkers());
  const [enginePartitions, setEnginePartitions] = useState(streamEngine.getPartitions());
  const [engineAggregations, setEngineAggregations] = useState(streamEngine.getAggregations());
  const [engineChaosLogs, setEngineChaosLogs] = useState(streamEngine.getChaosLogs());

  // Subscribe to streamEngine
  useEffect(() => {
    const unsubscribe = streamEngine.subscribe(() => {
      setEngineStats(streamEngine.getStats());
      setEngineWorkers(streamEngine.getWorkers());
      setEnginePartitions(streamEngine.getPartitions());
      setEngineAggregations(streamEngine.getAggregations());
      setEngineChaosLogs(streamEngine.getChaosLogs());
    });
    return () => {
      unsubscribe();
    };
  }, []);

  // System metrics aggregation
  const [metrics, setMetrics] = useState<SystemMetrics>({
    totalTrucks: 50000,
    targetEventRate: 5000,
    currentEventRate: 5012,
    p50LatencyMs: 4.2,
    p99LatencyMs: 12.8,
    totalProcessedCount: 1845200,
    droppedCount: 0,
    duplicatedCount: 0,
    rebalancesTotal: 1,
    activeWorkersCount: 20,
    activePartitionsCount: 20,
    totalLag: 112,
    kafkaClusterState: 'HEALTHY'
  });

  // Backend live-sync tracking (auto-detects local FastAPI; falls back to browser simulator)
  const isBackendOnlineRef = useRef<boolean>(false);
  const lastBackendTotalsRef = useRef<{ total: number; atMs: number } | null>(null);

  // Automatic FastAPI backend polling with graceful offline fallback
  useEffect(() => {
    if (!API_BASE_URL) {
      return;
    }

    let cancelled = false;
    let timeoutId: number | null = null;

    const syncFromBackend = async () => {
      if (cancelled) return;

      const healthy = isBackendOnlineRef.current
        ? true
        : await checkBackendHealth(API_BASE_URL);

      if (!healthy) {
        isBackendOnlineRef.current = false;
        lastBackendTotalsRef.current = null;
        setLivePrometheusText(null);
        if (!cancelled) {
          timeoutId = window.setTimeout(syncFromBackend, BACKEND_RETRY_INTERVAL_MS);
        }
        return;
      }

      const [snapshot, prometheusText] = await Promise.all([
        fetchBackendSnapshot(API_BASE_URL, 50),
        fetchBackendPrometheusMetrics(API_BASE_URL),
      ]);
      if (cancelled) return;

      if (!snapshot) {
        isBackendOnlineRef.current = false;
        lastBackendTotalsRef.current = null;
        setLivePrometheusText(null);
        timeoutId = window.setTimeout(syncFromBackend, BACKEND_RETRY_INTERVAL_MS);
        return;
      }

      isBackendOnlineRef.current = true;
      setLivePrometheusText(prometheusText);
      const nowMs = Date.now();
      const { stats, trucks: backendTrucks } = snapshot;

      let observedRate: number | null = null;
      if (lastBackendTotalsRef.current) {
        const elapsedSec = Math.max(
          0.5,
          (nowMs - lastBackendTotalsRef.current.atMs) / 1000
        );
        const delta = Math.max(0, stats.total - lastBackendTotalsRef.current.total);
        if (delta > 0) {
          observedRate = Math.round(delta / elapsedSec);
        }
      }
      lastBackendTotalsRef.current = { total: stats.total, atMs: nowMs };

      if (stats.total > 0) {
        setMetrics(prev => ({
          ...prev,
          currentEventRate: observedRate ?? prev.currentEventRate,
          totalProcessedCount: stats.processed,
          totalLag: stats.pending + stats.processing,
          p99LatencyMs:
            stats.latest_batch.average_latency_ms > 0
              ? stats.latest_batch.average_latency_ms
              : prev.p99LatencyMs,
        }));
      }

      if (backendTrucks.length > 0) {
        setTrucks(prev => {
          const existingById = new Map(prev.map(t => [t.truckId, t]));
          const mappedLive = backendTrucks.map(summary =>
            mapBackendTruckToTelemetry(summary, existingById.get(summary.truck_id))
          );
          const liveIds = new Set(mappedLive.map(t => t.truckId));
          const remaining = prev.filter(t => !liveIds.has(t.truckId));
          return [...mappedLive, ...remaining];
        });
      }

      timeoutId = window.setTimeout(syncFromBackend, BACKEND_POLL_INTERVAL_MS);
    };

    syncFromBackend();

    return () => {
      cancelled = true;
      if (timeoutId !== null) {
        window.clearTimeout(timeoutId);
      }
    };
  }, []);

  // Background ticker simulating live traffic (runs smoothly offline or fills gaps when backend is idle)
  useEffect(() => {
    const timer = setInterval(() => {
      // 1. Update Ingestion Rate & Offsets
      const baseRate = isTrafficSpiked ? 15000 : 5000;
      const jitter = Math.floor((Math.random() - 0.5) * 120);
      const currentRate = baseRate + jitter;

      // 2. Update Partitions
      setPartitions(prev =>
        prev.map(p => {
          const eventsThisSec = Math.floor(currentRate / 20);
          const isAffected = isWorker4Crashed && p.id === 3;
          const newLag = isAffected ? p.consumerLag + 12 : Math.max(2, p.consumerLag + Math.floor((Math.random() - 0.5) * 4));
          return {
            ...p,
            currentOffset: p.currentOffset + eventsThisSec,
            highWaterMark: p.highWaterMark + eventsThisSec + newLag,
            consumerLag: newLag,
            msgRatePerSec: eventsThisSec,
            totalEventsProcessed: p.totalEventsProcessed + eventsThisSec
          };
        })
      );

      // 3. Update Workers
      setWorkers(prev =>
        prev.map(w => {
          if (w.status === 'CRASHED') {
            return {
              ...w,
              cpuPercent: 0,
              processedPerSec: 0,
              eventLoopLatencyMs: 0,
              asyncioTasksActive: 0
            };
          }
          const cpuJitter = Math.floor((Math.random() - 0.5) * 6);
          const isAbsorber = w.id === 5 && isWorker4Crashed;
          const assignedCount = w.assignedPartitions.length;
          return {
            ...w,
            cpuPercent: Math.min(95, Math.max(15, (isAbsorber ? 58 : 28) + cpuJitter)),
            processedPerSec: assignedCount * 250 + Math.floor(Math.random() * 20),
            totalProcessed: w.totalProcessed + assignedCount * 250,
            eventLoopLatencyMs: +( (isAbsorber ? 2.4 : 1.2) + Math.random() * 0.4 ).toFixed(2)
          };
        })
      );

      // 4. Update Trucks slightly
      setTrucks(prev =>
        prev.map(t => {
          if (t.status === 'CRITICAL_EXCURSION') return t;
          const tempDelta = ((Math.random() - 0.5) * 0.2);
          const newTemp = +(t.currentTempC + tempDelta).toFixed(1);
          return {
            ...t,
            currentTempC: newTemp,
            lastUpdated: 'Just now'
          };
        })
      );

      // 5. Update Metrics
      setMetrics(prev => ({
        ...prev,
        currentEventRate: currentRate,
        totalProcessedCount: prev.totalProcessedCount + currentRate,
        p99LatencyMs: isWorker4Crashed ? 24.6 : 12.8,
        activeWorkersCount: isWorker4Crashed ? 19 : 20,
        kafkaClusterState: isWorker4Crashed ? 'REBALANCING' : 'HEALTHY'
      }));
    }, 1000);

    return () => clearInterval(timer);
  }, [isWorker4Crashed, isTrafficSpiked]);

  // Handle Crash Worker #4
  const handleCrashWorker4 = () => {
    setIsWorker4Crashed(true);
    streamEngine.killWorker(4);

    const nowStr = new Date().toLocaleTimeString();

    // 1. Mark Worker 4 crashed & revoke partition 3
    setWorkers(prev =>
      prev.map(w => {
        if (w.id === 4) {
          return {
            ...w,
            status: 'CRASHED',
            assignedPartitions: [],
            crashedAt: nowStr
          };
        }
        return w;
      })
    );

    // 2. Add Rebalance Event
    const crashEvent: RebalanceEvent = {
      id: `evt-${Date.now()}-1`,
      timestamp: nowStr,
      type: 'WORKER_CRASH',
      sourceWorker: 'faust-worker-04',
      details: 'Worker Node #4 terminated (SIGKILL). Heartbeat missed. Kafka coordinator initiating rebalance.'
    };

    setRebalanceEvents(prev => [crashEvent, ...prev]);

    // 3. Rebalance Partition 3 to Worker 5 after 1.5 seconds
    setTimeout(() => {
      const rebalanceTimeStr = new Date().toLocaleTimeString();
      setWorkers(prev =>
        prev.map(w => {
          if (w.id === 5) {
            return {
              ...w,
              assignedPartitions: [4, 3], // Worker 5 now holds both Partition 4 and Partition 3!
              status: 'RECOVERING_STATE'
            };
          }
          return w;
        })
      );

      setPartitions(prev =>
        prev.map(p => {
          if (p.id === 3) {
            return {
              ...p,
              assignedWorkerId: 5
            };
          }
          return p;
        })
      );

      const rebalanceEvent: RebalanceEvent = {
        id: `evt-${Date.now()}-2`,
        timestamp: rebalanceTimeStr,
        type: 'REBALANCE_TRIGGER',
        sourceWorker: 'Coordinator (Broker-101)',
        targetWorker: 'faust-worker-05',
        partitionId: 3,
        details: 'Kafka cooperative sticky rebalance executed. Partition [3] reassigned to faust-worker-05.'
      };

      const rocksDbEvent: RebalanceEvent = {
        id: `evt-${Date.now()}-3`,
        timestamp: rebalanceTimeStr,
        type: 'ROCKSDB_RESTORE',
        sourceWorker: 'faust-worker-05',
        partitionId: 3,
        durationMs: 42,
        details: 'RocksDB state replayed from Kafka changelog topic. 2,500 truck keys restored with 0 data loss.'
      };

      setRebalanceEvents(prev => [rocksDbEvent, rebalanceEvent, ...prev]);

      // State recovery completes
      setTimeout(() => {
        setWorkers(prev =>
          prev.map(w => {
            if (w.id === 5) {
              return { ...w, status: 'ONLINE' };
            }
            return w;
          })
        );
      }, 1500);
    }, 1500);
  };

  // Handle Revive Worker 4
  const handleReviveAll = () => {
    setIsWorker4Crashed(false);
    streamEngine.reviveWorker(4);

    const nowStr = new Date().toLocaleTimeString();

    setWorkers(prev =>
      prev.map(w => {
        if (w.id === 4) {
          return {
            ...w,
            status: 'ONLINE',
            assignedPartitions: [3],
            recoveredAt: nowStr
          };
        }
        if (w.id === 5) {
          return {
            ...w,
            assignedPartitions: [4]
          };
        }
        return w;
      })
    );

    setPartitions(prev =>
      prev.map(p => {
        if (p.id === 3) {
          return { ...p, assignedWorkerId: 4 };
        }
        return p;
      })
    );

    const restoreEvent: RebalanceEvent = {
      id: `evt-${Date.now()}-revive`,
      timestamp: nowStr,
      type: 'PARTITION_ASSIGNED',
      sourceWorker: 'faust-worker-04',
      partitionId: 3,
      details: 'faust-worker-04 rejoined cluster. Partition [3] re-migrated back. Cluster restored to optimal 1:1 topology.'
    };

    setRebalanceEvents(prev => [restoreEvent, ...prev]);
  };

  // Traffic Spike Toggle
  const handleSpikeTraffic = () => {
    const nextState = !isTrafficSpiked;
    setIsTrafficSpiked(nextState);
    streamEngine.setIngestionRate(nextState ? 15000 : 5000);
  };

  // Trigger Cold-Chain Excursion (targets next healthy truck when clicked from header & logs live alert)
  const handleTriggerColdChainExcursion = (targetTruckId?: string) => {
    const targetTruck = targetTruckId
      ? trucks.find(t => t.truckId === targetTruckId)
      : trucks.find(t => t.status === 'NORMAL') ?? trucks[0];

    if (!targetTruck) {
      return;
    }

    const deltaBoost = targetTruck.status === 'CRITICAL_EXCURSION' ? 2.5 : 8.5;
    const baseTemp = targetTruck.status === 'CRITICAL_EXCURSION'
      ? targetTruck.currentTempC
      : targetTruck.targetTempC;
    const excursionTemp = +(baseTemp + deltaBoost).toFixed(1);
    const updatedRollingAvg = +((targetTruck.rollingAvg5mC * 0.65) + (excursionTemp * 0.35)).toFixed(1);
    const nowStr = new Date().toLocaleTimeString();

    setTrucks(prev =>
      prev.map(t => {
        if (t.truckId === targetTruck.truckId) {
          return {
            ...t,
            currentTempC: excursionTemp,
            rollingAvg5mC: updatedRollingAvg,
            maxTemp5mC: +Math.max(t.maxTemp5mC, excursionTemp).toFixed(1),
            samplesInWindow: t.samplesInWindow + 1,
            lastUpdated: nowStr,
            status: 'CRITICAL_EXCURSION'
          };
        }
        return t;
      })
    );

    setSelectedTruckId(targetTruck.truckId);
    setSelectedPartitionId(targetTruck.partition);

    setLatestExcursionAlert({
      truckId: targetTruck.truckId,
      cargoType: targetTruck.cargoType,
      route: targetTruck.route,
      partition: targetTruck.partition,
      targetTempC: targetTruck.targetTempC,
      currentTempC: excursionTemp,
      rollingAvg5mC: updatedRollingAvg,
      timestamp: nowStr,
    });

    const assignedWorker = partitions.find(p => p.id === targetTruck.partition)?.assignedWorkerId ?? (targetTruck.partition + 1);
    const excursionEvent: RebalanceEvent = {
      id: `evt-excursion-${Date.now()}`,
      timestamp: nowStr,
      type: 'TEMP_EXCURSION',
      sourceWorker: `faust-worker-${String(assignedWorker).padStart(2, '0')}`,
      partitionId: targetTruck.partition,
      details: `Cold-chain excursion on ${targetTruck.truckId} (${targetTruck.cargoType}) in P-${targetTruck.partition}: temp spiked to ${excursionTemp > 0 ? '+' : ''}${excursionTemp}°C (target ${targetTruck.targetTempC}°C, 5m avg ${updatedRollingAvg}°C).`,
    };
    setRebalanceEvents(prev => [excursionEvent, ...prev]);

    if (API_BASE_URL && isBackendOnlineRef.current) {
      void submitBackendTemperatureEvent(API_BASE_URL, {
        event_id: `excursion-${targetTruck.truckId}-${Date.now()}`,
        truck_id: targetTruck.truckId,
        temperature: excursionTemp,
        timestamp: new Date().toISOString(),
      }).then(res => {
        if (res?.accepted) {
          void triggerBackendWorkerProcess(API_BASE_URL, 100);
        }
      });
    }
  };

  const selectedWorker = workers.find(w => w.id === selectedWorkerId);

  return (
    <div className="min-h-screen bg-[#0b0f19] text-slate-100 flex flex-col font-sans selection:bg-indigo-500/30 selection:text-indigo-200">
      {/* StreamForge Header */}
      <Header
        metrics={metrics}
        onCrashWorker4={handleCrashWorker4}
        onReviveAll={handleReviveAll}
        onSpikeTraffic={handleSpikeTraffic}
        onTriggerColdChainExcursion={() => handleTriggerColdChainExcursion()}
        isWorker4Crashed={isWorker4Crashed}
        isTrafficSpiked={isTrafficSpiked}
      />

      {/* Main Viewport Container */}
      <main className="flex-1 max-w-7xl w-full mx-auto px-4 py-5 space-y-5">
        {/* Navigation Tabs Bar */}
        <div className="flex items-center justify-between border-b border-slate-800 pb-2">
          <div className="flex items-center gap-1.5 overflow-x-auto text-xs py-1">
            <button
              onClick={() => setActiveTab('topology_flow')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'topology_flow'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              Partition Topology
            </button>
            <button
              onClick={() => setActiveTab('dag_reactflow')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'dag_reactflow'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              React Flow DAG
            </button>
            <button
              onClick={() => setActiveTab('workers')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'workers'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              20 Faust Workers
            </button>
            <button
              onClick={() => setActiveTab('fleet')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'fleet'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              50k Fleet Telemetry
            </button>
            <button
              onClick={() => setActiveTab('rocksdb')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'rocksdb'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              RocksDB & Changelog
            </button>
            <button
              onClick={() => setActiveTab('lag_journal')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'lag_journal'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              Lag & Event Journal
            </button>
            <button
              onClick={() => setActiveTab('chaos')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'chaos'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              Chaos Testing Lab
            </button>
            <button
              onClick={() => setActiveTab('windowing')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'windowing'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              Windowing Math Audit
            </button>
            <button
              onClick={() => setActiveTab('metrics')}
              className={`px-3 py-1.5 rounded-lg font-medium transition-colors cursor-pointer whitespace-nowrap ${
                activeTab === 'metrics'
                  ? 'bg-indigo-950 text-indigo-300 border border-indigo-700 font-semibold'
                  : 'text-slate-400 hover:text-white'
              }`}
            >
              Prometheus Metrics
            </button>
          </div>
        </div>

        {/* Live Cold-Chain Excursion Alert Banner */}
        {latestExcursionAlert && (
          <div className="bg-rose-950/60 border border-rose-500/60 rounded-xl px-4 py-3 flex flex-wrap items-center justify-between gap-3 shadow-lg">
            <div className="flex items-start sm:items-center gap-3">
              <div className="p-2 rounded-lg bg-rose-500/20 border border-rose-500/40 text-rose-300 shrink-0">
                <Thermometer className="w-4 h-4 animate-pulse" />
              </div>
              <div className="text-xs space-y-0.5">
                <div className="flex flex-wrap items-center gap-2 font-semibold text-rose-100">
                  <span>CRITICAL TEMP EXCURSION DETECTED</span>
                  <span className="font-mono px-1.5 py-0.5 rounded bg-rose-900/80 text-rose-200 border border-rose-500/40">
                    {latestExcursionAlert.truckId}
                  </span>
                  <span className="font-mono text-amber-300">
                    P-{String(latestExcursionAlert.partition).padStart(2, '0')}
                  </span>
                  <span className="text-slate-400 font-normal">
                    &bull; {latestExcursionAlert.timestamp}
                  </span>
                </div>
                <p className="text-slate-300 font-mono text-[11px]">
                  {latestExcursionAlert.cargoType} ({latestExcursionAlert.route}) &bull; Current:{' '}
                  <span className="text-rose-300 font-bold">
                    {latestExcursionAlert.currentTempC > 0 ? '+' : ''}
                    {latestExcursionAlert.currentTempC}&deg;C
                  </span>{' '}
                  (Target: {latestExcursionAlert.targetTempC}&deg;C &bull; 5m Avg:{' '}
                  <span className="text-amber-300 font-bold">
                    {latestExcursionAlert.rollingAvg5mC > 0 ? '+' : ''}
                    {latestExcursionAlert.rollingAvg5mC}&deg;C
                  </span>
                  )
                </p>
              </div>
            </div>
            <div className="flex items-center gap-2">
              {activeTab !== 'fleet' && (
                <button
                  type="button"
                  onClick={() => setActiveTab('fleet')}
                  className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg bg-rose-500/20 hover:bg-rose-500/30 border border-rose-400/50 text-rose-100 text-xs font-medium transition-colors cursor-pointer"
                >
                  <span>Inspect in 50k Fleet</span>
                  <ArrowUpRight className="w-3.5 h-3.5" />
                </button>
              )}
              <button
                type="button"
                onClick={() => setLatestExcursionAlert(null)}
                className="p-1.5 rounded-lg bg-slate-900/70 hover:bg-slate-800 border border-rose-500/30 text-slate-300 hover:text-white transition-colors cursor-pointer"
                aria-label="Dismiss excursion alert"
              >
                <X className="w-3.5 h-3.5" />
              </button>
            </div>
          </div>
        )}

        {/* Tab 1: Topology Flow Canvas */}
        {activeTab === 'topology_flow' && (
          <div className="space-y-5">
            <TopologyCanvas
              partitions={partitions}
              workers={workers}
              onSelectWorker={setSelectedWorkerId}
              onSelectPartition={setSelectedPartitionId}
              onNavigateTab={setActiveTab}
              selectedWorkerId={selectedWorkerId}
              selectedPartitionId={selectedPartitionId}
              isWorker4Crashed={isWorker4Crashed}
              currentEventRate={metrics.currentEventRate}
              excursionCount={trucks.filter(t => t.status === 'CRITICAL_EXCURSION').length}
            />

            {/* Quick Two-Column View: Partitions Lag + Event Journal */}
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
              <PartitionLagChart
                partitions={partitions}
                onSelectPartition={setSelectedPartitionId}
                selectedPartitionId={selectedPartitionId}
                isWorker4Crashed={isWorker4Crashed}
              />
              <EventLogStream
                events={rebalanceEvents}
                onClearLogs={() => setRebalanceEvents([])}
              />
            </div>
          </div>
        )}

        {/* Tab 2: React Flow Streaming DAG */}
        {activeTab === 'dag_reactflow' && (
          <div className="space-y-4">
            <DagVisualizer stats={engineStats} />
            <div className="p-4 bg-slate-900 border border-slate-800 rounded-xl text-xs text-slate-400 leading-relaxed">
              <strong className="text-white block mb-1">Interactive DAG Visualizer:</strong>
              Renders the exact pipeline graph: Ingestion Source (50,000 trucks) &rarr; Kafka Brokers &amp; 20 Partitions &rarr; Faust Worker Pool &rarr; Telemetry Filter &rarr; 5-Minute Windowed Aggregator &rarr; RocksDB Storage &amp; Changelog Sync.
            </div>
          </div>
        )}

        {/* Tab 3: 20 Workers Grid */}
        {activeTab === 'workers' && (
          <WorkerGrid
            workers={workers}
            onCrashWorker={id => {
              if (id === 4) handleCrashWorker4();
              else streamEngine.killWorker(id);
            }}
            onReviveWorker={id => {
              if (id === 4) handleReviveAll();
              else streamEngine.reviveWorker(id);
            }}
            onInspectWorker={id => {
              setSelectedWorkerId(id);
              setActiveTab('rocksdb');
            }}
            selectedWorkerId={selectedWorkerId}
          />
        )}

        {/* Tab 4: Fleet Telemetry (50,000 Trucks) */}
        {activeTab === 'fleet' && (
          <FleetMonitor
            trucks={trucks}
            onTriggerTruckExcursion={handleTriggerColdChainExcursion}
            onSelectTruck={t => setSelectedTruckId(t.truckId)}
            selectedTruckId={selectedTruckId}
          />
        )}

        {/* Tab 5: RocksDB State Store & EOS */}
        {activeTab === 'rocksdb' && (
          <StateStoreInspector
            selectedWorker={selectedWorker}
            trucks={trucks}
          />
        )}

        {/* Tab 6: Lag & Event Journal */}
        {activeTab === 'lag_journal' && (
          <div className="space-y-5">
            <PartitionLagChart
              partitions={partitions}
              onSelectPartition={setSelectedPartitionId}
              selectedPartitionId={selectedPartitionId}
              isWorker4Crashed={isWorker4Crashed}
            />
            <EventLogStream
              events={rebalanceEvents}
              onClearLogs={() => setRebalanceEvents([])}
            />
          </div>
        )}

        {/* Tab 7: Chaos Testing Lab */}
        {activeTab === 'chaos' && (
          <ChaosLabView
            workers={engineWorkers}
            partitions={enginePartitions}
            chaosLogs={engineChaosLogs}
          />
        )}

        {/* Tab 8: Windowing & Mathematical Audit */}
        {activeTab === 'windowing' && (
          <WindowingInspector
            aggregations={engineAggregations}
            watermarkSeconds={engineStats.watermarkSeconds}
          />
        )}

        {/* Tab 9: Prometheus Metrics */}
        {activeTab === 'metrics' && (
          <PrometheusMetricsView
            workers={engineWorkers}
            partitions={enginePartitions}
            stats={engineStats}
            liveMetricsText={livePrometheusText}
          />
        )}
      </main>
    </div>
  );
}
