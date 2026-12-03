import React, { useState, useEffect, useRef } from 'react';
import {
  Database,
  Truck,
  AlertOctagon,
  Layers,
  Cpu,
  CheckCircle2,
  Activity,
  Workflow,
  X,
  ArrowUpRight
} from 'lucide-react';
import { KafkaPartition, PythonWorker } from '../types';

type InspectedTarget =
  | { kind: 'stage'; stage: 'producers' | 'kafka' | 'workers' | 'rocksdb' | 'sink' }
  | { kind: 'partition'; id: number }
  | { kind: 'worker'; id: number }
  | null;

interface TopologyCanvasProps {
  partitions: KafkaPartition[];
  workers: PythonWorker[];
  onSelectWorker: (workerId: number) => void;
  onSelectPartition: (partitionId: number) => void;
  onNavigateTab?: (tab: string) => void;
  selectedWorkerId: number | null;
  selectedPartitionId: number | null;
  isWorker4Crashed: boolean;
  currentEventRate?: number;
  excursionCount?: number;
}

export const TopologyCanvas: React.FC<TopologyCanvasProps> = ({
  partitions,
  workers,
  onSelectWorker,
  onSelectPartition,
  onNavigateTab,
  selectedWorkerId,
  selectedPartitionId,
  isWorker4Crashed,
  currentEventRate = 5000,
  excursionCount = 2,
}) => {
  const [inspected, setInspected] = useState<InspectedTarget>(null);
  const lastPartitionPropRef = useRef<number | null>(selectedPartitionId);

  // Sync inspector if user clicks a partition bar in PartitionLagChart below
  useEffect(() => {
    if (selectedPartitionId !== null && selectedPartitionId !== lastPartitionPropRef.current) {
      setInspected({ kind: 'partition', id: selectedPartitionId });
    }
    lastPartitionPropRef.current = selectedPartitionId;
  }, [selectedPartitionId]);

  const handleInspectStage = (stage: 'producers' | 'kafka' | 'workers' | 'rocksdb' | 'sink') => {
    setInspected((prev) =>
      prev?.kind === 'stage' && prev.stage === stage ? null : { kind: 'stage', stage }
    );
  };

  const handleInspectPartition = (e: React.MouseEvent, partitionId: number) => {
    e.stopPropagation();
    lastPartitionPropRef.current = partitionId;
    onSelectPartition(partitionId);
    setInspected({ kind: 'partition', id: partitionId });
  };

  const handleInspectWorker = (e: React.MouseEvent, workerId: number) => {
    e.stopPropagation();
    onSelectWorker(workerId);
    setInspected({ kind: 'worker', id: workerId });
  };

  // Focus on worker #4 and worker #5 for detailed highlight
  const worker4 = workers.find(w => w.id === 4);
  const worker5 = workers.find(w => w.id === 5);

  const inspectedPartition =
    inspected?.kind === 'partition'
      ? partitions.find(p => p.id === inspected.id) ?? null
      : null;

  const inspectedWorker =
    inspected?.kind === 'worker'
      ? workers.find(w => w.id === inspected.id) ?? null
      : null;

  const totalLag = partitions.reduce((acc, p) => acc + p.consumerLag, 0);
  const onlineWorkers = workers.filter(w => w.status === 'ONLINE');
  const avgCpu = onlineWorkers.length
    ? Math.round(onlineWorkers.reduce((acc, w) => acc + w.cpuPercent, 0) / onlineWorkers.length)
    : 0;
  const totalRocksKeys = workers.reduce((acc, w) => acc + w.rocksdb.totalKeys, 0);
  const totalSstables = workers.reduce((acc, w) => acc + w.rocksdb.sstableCount, 0);
  const avgMemtableMb = workers.length
    ? (workers.reduce((acc, w) => acc + w.rocksdb.memtableSizeMb, 0) / workers.length).toFixed(1)
    : '0.0';

  const isStageSelected = (stage: 'producers' | 'kafka' | 'workers' | 'rocksdb' | 'sink') =>
    inspected?.kind === 'stage' && inspected.stage === stage;

  return (
    <div className="bg-slate-900 border border-slate-800 rounded-xl p-4 shadow-xl overflow-hidden relative">
      {/* Topology Header */}
      <div className="flex flex-wrap items-center justify-between pb-3 mb-4 border-b border-slate-800/80 gap-2">
        <div className="flex items-center space-x-2">
          <Workflow className="w-5 h-5 text-indigo-400" />
          <h2 className="font-semibold text-slate-100 text-sm tracking-tight">
            Real-Time Distributed Topology & Partition Flow
          </h2>
          <span className="text-[11px] px-2 py-0.5 rounded bg-indigo-900/40 text-indigo-300 font-mono border border-indigo-700/50">
            Kafka &bull; Faust Async &bull; RocksDB LSM
          </span>
        </div>

        {/* Live Status Legend */}
        <div className="flex items-center space-x-4 text-xs">
          <span className="flex items-center gap-1.5 text-slate-400">
            <span className="w-2 h-2 rounded-full bg-emerald-400 animate-pulse" />
            Healthy Stream
          </span>
          {isWorker4Crashed && (
            <span className="flex items-center gap-1.5 text-rose-400 font-medium animate-pulse">
              <span className="w-2 h-2 rounded-full bg-rose-500" />
              Rebalance: P-3 Migrated to Worker #5
            </span>
          )}
          <span className="text-slate-500 hidden sm:inline">
            Click nodes to inspect
          </span>
        </div>
      </div>

      {/* Interactive Topology Pipeline Stage Columns */}
      <div className="grid grid-cols-1 lg:grid-cols-5 gap-3 items-stretch relative">

        {/* STAGE 1: IoT Fleet Producers */}
        <div
          role="button"
          tabIndex={0}
          onClick={() => handleInspectStage('producers')}
          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectStage('producers'); } }}
          className={`bg-slate-950/70 border rounded-lg p-3 flex flex-col justify-between relative transition-all cursor-pointer ${
            isStageSelected('producers')
              ? 'border-sky-400 ring-2 ring-sky-400/40 bg-sky-950/20'
              : 'border-slate-800 hover:border-sky-500/50'
          }`}
        >
          <div>
            <div className="flex items-center justify-between mb-2">
              <div className="flex items-center space-x-2 text-slate-200">
                <Truck className="w-4 h-4 text-sky-400" />
                <h3 className="font-semibold text-xs uppercase tracking-wider text-slate-300">
                  IoT Truck Fleet
                </h3>
              </div>
              <span className="text-[10px] font-mono bg-sky-950 text-sky-400 px-1.5 py-0.5 rounded border border-sky-800/60">
                50,000 Units
              </span>
            </div>

            <p className="text-[11px] text-slate-400 leading-relaxed mb-3">
              Sensors emit cold-chain telemetry every 10s. Keyed by <code className="text-sky-300 font-mono text-[10px]">truck_id</code>.
            </p>

            <div className="space-y-1.5 font-mono text-[10px]">
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Emit Rate:</span>
                <span className="text-sky-300 font-bold tabular-nums">{currentEventRate.toLocaleString()} msgs/s</span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Partition Hashing:</span>
                <span className="text-indigo-300">Murmur2 (Consistent)</span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Sensor Payload:</span>
                <span className="text-slate-300">Temp, GPS, Cargo</span>
              </div>
            </div>
          </div>

          <div className="mt-4 pt-2 border-t border-slate-800/60 flex items-center justify-between text-[11px] text-slate-400">
            <span>Compression: Snappy</span>
            <span className="text-emerald-400 font-mono flex items-center gap-1">
              <span className="w-1.5 h-1.5 rounded-full bg-emerald-400 animate-ping" />
              Broadcasting
            </span>
          </div>
        </div>

        {/* STAGE 2: Apache Kafka Message Broker */}
        <div
          role="button"
          tabIndex={0}
          onClick={() => handleInspectStage('kafka')}
          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectStage('kafka'); } }}
          className={`bg-slate-950/70 border rounded-lg p-3 flex flex-col justify-between relative transition-all cursor-pointer ${
            isStageSelected('kafka')
              ? 'border-amber-400 ring-2 ring-amber-400/40 bg-amber-950/15'
              : 'border-slate-800 hover:border-amber-500/50'
          }`}
        >
          <div>
            <div className="flex items-center justify-between mb-2">
              <div className="flex items-center space-x-2 text-slate-200">
                <Layers className="w-4 h-4 text-amber-400" />
                <h3 className="font-semibold text-xs uppercase tracking-wider text-slate-300">
                  Apache Kafka
                </h3>
              </div>
              <span className="text-[10px] font-mono bg-amber-950 text-amber-400 px-1.5 py-0.5 rounded border border-amber-800/60">
                20 Partitions
              </span>
            </div>

            <p className="text-[11px] text-slate-400 leading-relaxed mb-2">
              Topic: <code className="text-amber-300 font-mono text-[10px]">fleet-telemetry-raw</code>
            </p>

            {/* Partition Mini Strip */}
            <div className="grid grid-cols-5 gap-1 mb-2">
              {partitions.map((p) => {
                const isSelected = inspected?.kind === 'partition' ? inspected.id === p.id : selectedPartitionId === p.id;
                const isP3OrP4 = p.id === 3 || p.id === 4;
                const isAffected = isWorker4Crashed && p.id === 3;
                return (
                  <button
                    key={p.id}
                    type="button"
                    onClick={(e) => handleInspectPartition(e, p.id)}
                    className={`h-6 rounded text-[9px] font-mono flex items-center justify-center transition-all cursor-pointer ${
                      isSelected
                        ? 'ring-2 ring-indigo-400 bg-indigo-900/80 text-white font-bold'
                        : isAffected
                        ? 'bg-rose-950/90 border border-rose-500/80 text-rose-300 animate-pulse'
                        : isP3OrP4
                        ? 'bg-amber-950/70 border border-amber-600/70 text-amber-300'
                        : 'bg-slate-900 border border-slate-800 text-slate-400 hover:text-slate-200 hover:border-slate-700'
                    }`}
                    title={`Click to inspect Partition ${p.id} - Lag: ${p.consumerLag} msgs - Worker #${p.assignedWorkerId}`}
                  >
                    P{p.id}
                  </button>
                );
              })}
            </div>

            <div className="space-y-1 font-mono text-[10px]">
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Total Consumer Lag:</span>
                <span className={`font-bold tabular-nums ${isWorker4Crashed ? 'text-amber-400' : 'text-emerald-400'}`}>
                  {totalLag} msgs
                </span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Rebalance Assignor:</span>
                <span className="text-slate-300">CooperativeSticky</span>
              </div>
            </div>
          </div>

          <div className="mt-3 pt-2 border-t border-slate-800/60 flex items-center justify-between text-[10px] text-slate-400">
            <span>Brokers: 101, 102, 103</span>
            <span className="text-slate-400 font-mono">MinISR: 2</span>
          </div>
        </div>

        {/* STAGE 3: Faust Python Stream Processors (20 Workers) */}
        <div
          role="button"
          tabIndex={0}
          onClick={() => handleInspectStage('workers')}
          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectStage('workers'); } }}
          className={`bg-slate-950/70 border rounded-lg p-3 flex flex-col justify-between relative transition-all cursor-pointer ${
            isStageSelected('workers')
              ? 'border-emerald-400 ring-2 ring-emerald-400/40 bg-emerald-950/15'
              : 'border-slate-800 hover:border-emerald-500/50'
          }`}
        >
          <div>
            <div className="flex items-center justify-between mb-2">
              <div className="flex items-center space-x-2 text-slate-200">
                <Cpu className="w-4 h-4 text-emerald-400" />
                <h3 className="font-semibold text-xs uppercase tracking-wider text-slate-300">
                  Python Faust Cluster
                </h3>
              </div>
              <span className={`text-[10px] font-mono px-1.5 py-0.5 rounded border ${
                isWorker4Crashed
                  ? 'bg-rose-950 text-rose-400 border-rose-800/60'
                  : 'bg-emerald-950 text-emerald-400 border-emerald-800/60'
              }`}>
                {onlineWorkers.length}/20 Online
              </span>
            </div>

            <p className="text-[11px] text-slate-400 leading-relaxed mb-2">
              Asyncio event loop workers performing 5-min tumbling/hopping windows.
            </p>

            {/* Worker Visual Matrix (Showcase worker 4 failover to 5) */}
            <div className="space-y-1.5 mb-2">
              {/* Highlighted Worker 4 */}
              <div
                role="button"
                tabIndex={0}
                onClick={(e) => handleInspectWorker(e, 4)}
                onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectWorker(e as unknown as React.MouseEvent, 4); } }}
                className={`p-2 rounded border cursor-pointer transition-all ${
                  isWorker4Crashed
                    ? 'bg-rose-950/40 border-rose-600/80 text-rose-200'
                    : 'bg-slate-900 border-slate-800 hover:border-slate-700 text-slate-300'
                } ${(inspected?.kind === 'worker' && inspected.id === 4) || selectedWorkerId === 4 ? 'ring-2 ring-rose-400' : ''}`}
              >
                <div className="flex items-center justify-between text-xs font-mono">
                  <span className="font-bold flex items-center gap-1.5">
                    {isWorker4Crashed ? (
                      <AlertOctagon className="w-3.5 h-3.5 text-rose-400 animate-pulse" />
                    ) : (
                      <span className="w-2 h-2 rounded-full bg-emerald-400" />
                    )}
                    Worker #04
                  </span>
                  <span className={`text-[10px] font-bold px-1.5 py-0.2 rounded ${
                    isWorker4Crashed ? 'bg-rose-900/80 text-rose-200' : 'bg-emerald-900/40 text-emerald-400'
                  }`}>
                    {worker4?.status}
                  </span>
                </div>
                <div className="text-[10px] text-slate-400 mt-1 flex justify-between">
                  <span>Assigned: {worker4?.assignedPartitions.length ? worker4.assignedPartitions.map(p => `P-${p}`).join(', ') : 'None (Revoked)'}</span>
                  <span>CPU: {worker4?.cpuPercent}%</span>
                </div>
              </div>

              {/* Highlighted Worker 5 */}
              <div
                role="button"
                tabIndex={0}
                onClick={(e) => handleInspectWorker(e, 5)}
                onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectWorker(e as unknown as React.MouseEvent, 5); } }}
                className={`p-2 rounded border cursor-pointer transition-all ${
                  isWorker4Crashed
                    ? 'bg-indigo-950/50 border-indigo-500/80 text-indigo-200 shadow-md shadow-indigo-500/10'
                    : 'bg-slate-900 border-slate-800 hover:border-slate-700 text-slate-300'
                } ${(inspected?.kind === 'worker' && inspected.id === 5) || selectedWorkerId === 5 ? 'ring-2 ring-indigo-400' : ''}`}
              >
                <div className="flex items-center justify-between text-xs font-mono">
                  <span className="font-bold flex items-center gap-1.5">
                    <span className="w-2 h-2 rounded-full bg-emerald-400" />
                    Worker #05
                  </span>
                  <span className={`text-[10px] font-bold px-1.5 py-0.2 rounded ${
                    isWorker4Crashed ? 'bg-indigo-900/80 text-indigo-200 border border-indigo-400/40' : 'bg-emerald-900/40 text-emerald-400'
                  }`}>
                    {isWorker4Crashed ? 'CLAIMED P-3 & P-4' : 'ONLINE'}
                  </span>
                </div>
                <div className="text-[10px] text-slate-400 mt-1 flex justify-between">
                  <span>Partitions: <strong className="text-white">{worker5?.assignedPartitions.map(p => `P-${p}`).join(', ')}</strong></span>
                  <span>Keys: {worker5?.rocksdb.totalKeys.toLocaleString()}</span>
                </div>
              </div>
            </div>

            <p className="text-[10px] text-slate-400 font-mono">
              + 18 additional parallel workers (W-01..W-20)
            </p>
          </div>

          <div className="mt-3 pt-2 border-t border-slate-800/60 flex items-center justify-between text-[10px] text-slate-400">
            <span>Runtime: CPython 3.12</span>
            <span className="text-emerald-400 font-mono">Asyncio loop</span>
          </div>
        </div>

        {/* STAGE 4: Embedded RocksDB State Store */}
        <div
          role="button"
          tabIndex={0}
          onClick={() => handleInspectStage('rocksdb')}
          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectStage('rocksdb'); } }}
          className={`bg-slate-950/70 border rounded-lg p-3 flex flex-col justify-between relative transition-all cursor-pointer ${
            isStageSelected('rocksdb')
              ? 'border-purple-400 ring-2 ring-purple-400/40 bg-purple-950/20'
              : 'border-slate-800 hover:border-purple-500/50'
          }`}
        >
          <div>
            <div className="flex items-center justify-between mb-2">
              <div className="flex items-center space-x-2 text-slate-200">
                <Database className="w-4 h-4 text-purple-400" />
                <h3 className="font-semibold text-xs uppercase tracking-wider text-slate-300">
                  RocksDB State Store
                </h3>
              </div>
              <span className="text-[10px] font-mono bg-purple-950 text-purple-400 px-1.5 py-0.5 rounded border border-purple-800/60">
                LSM-Tree
              </span>
            </div>

            <p className="text-[11px] text-slate-400 leading-relaxed mb-3">
              Embedded KV store holding rolling sum, count, min/max for all 50,000 trucks.
            </p>

            <div className="space-y-1.5 font-mono text-[10px]">
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Changelog Topic:</span>
                <span className="text-purple-300 truncate max-w-27.5" title="__streamforge_state_changelog">
                  ..._changelog
                </span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">State Restore Speed:</span>
                <span className="text-emerald-400 font-bold">~45,000 keys/sec</span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Compaction Levels:</span>
                <span className="text-slate-300">L0 (MemTable) &rarr; L3</span>
              </div>
            </div>
          </div>

          <div className="mt-4 pt-2 border-t border-slate-800/60 flex items-center justify-between text-[11px] text-slate-400">
            <span>Bloom Filter: 99.1%</span>
            <span className="text-purple-400 font-mono">Zero-Copy Replay</span>
          </div>
        </div>

        {/* STAGE 5: Downstream Aggregates & Alerting Sink */}
        <div
          role="button"
          tabIndex={0}
          onClick={() => handleInspectStage('sink')}
          onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); handleInspectStage('sink'); } }}
          className={`bg-slate-950/70 border rounded-lg p-3 flex flex-col justify-between relative transition-all cursor-pointer ${
            isStageSelected('sink')
              ? 'border-emerald-400 ring-2 ring-emerald-400/40 bg-emerald-950/15'
              : 'border-slate-800 hover:border-emerald-500/50'
          }`}
        >
          <div>
            <div className="flex items-center justify-between mb-2">
              <div className="flex items-center space-x-2 text-slate-200">
                <Activity className="w-4 h-4 text-emerald-400" />
                <h3 className="font-semibold text-xs uppercase tracking-wider text-slate-300">
                  Aggregates & Alerting
                </h3>
              </div>
              <span className="text-[10px] font-mono bg-emerald-950 text-emerald-400 px-1.5 py-0.5 rounded border border-emerald-800/60">
                Sink
              </span>
            </div>

            <p className="text-[11px] text-slate-400 leading-relaxed mb-3">
              Emits calculated 5-minute rolling averages and cold-chain temperature alerts.
            </p>

            <div className="space-y-1.5 font-mono text-[10px]">
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Output Topic:</span>
                <span className="text-emerald-300 truncate max-w-27.5" title="fleet-temperature-aggregates">
                  fleet-temp-aggregates
                </span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Active Excursions:</span>
                <span className="text-rose-400 font-bold tabular-nums">
                  {excursionCount} Critical
                </span>
              </div>
              <div className="bg-slate-900/90 rounded p-1.5 border border-slate-800/80 flex justify-between items-center">
                <span className="text-slate-400">Excursion Threshold:</span>
                <span className="text-amber-400 font-bold">&gt; &plusmn;2.5&deg;C</span>
              </div>
            </div>
          </div>

          <div className="mt-4 pt-2 border-t border-slate-800/60 flex items-center justify-between text-[11px] text-slate-400">
            <span>FastAPI Consumer</span>
            <span className="text-emerald-400 font-mono">Live WebSocket</span>
          </div>
        </div>

      </div>

      {/* Live Interactive Node Inspector Panel */}
      {inspected && (
        <div className="mt-4 bg-slate-950 border border-indigo-500/40 rounded-lg p-4 shadow-lg">
          {/* Partition Inspector */}
          {inspected.kind === 'partition' && inspectedPartition && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Layers className="w-4 h-4 text-amber-400" />
                  <span className="text-xs font-bold text-white font-mono">
                    Partition P-{String(inspectedPartition.id).padStart(2, '0')} Inspector
                  </span>
                  <span className="text-[11px] text-slate-400 font-mono">
                    &middot; Broker-{inspectedPartition.leaderBroker} &middot; Assigned to Worker #{inspectedPartition.assignedWorkerId ?? 'Unassigned'}
                  </span>
                </div>
                <div className="flex items-center gap-2">
                  {inspectedPartition.assignedWorkerId !== null && (
                    <button
                      type="button"
                      onClick={() => {
                        onSelectWorker(inspectedPartition.assignedWorkerId!);
                        setInspected({ kind: 'worker', id: inspectedPartition.assignedWorkerId! });
                      }}
                      className="px-2.5 py-1 text-[11px] font-medium bg-indigo-950 hover:bg-indigo-900 text-indigo-300 border border-indigo-700/60 rounded transition-colors cursor-pointer"
                    >
                      Inspect Worker #{inspectedPartition.assignedWorkerId}
                    </button>
                  )}
                  {onNavigateTab && (
                    <button
                      type="button"
                      onClick={() => onNavigateTab('lag_journal')}
                      className="px-2.5 py-1 text-[11px] font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                    >
                      <span>Open Lag Journal</span>
                      <ArrowUpRight className="w-3 h-3" />
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-5 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">CURRENT OFFSET</span>
                  <span className="text-slate-100 font-bold tabular-nums">{inspectedPartition.currentOffset.toLocaleString()}</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">HIGH WATER MARK</span>
                  <span className="text-slate-100 font-bold tabular-nums">{inspectedPartition.highWaterMark.toLocaleString()}</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">CONSUMER LAG</span>
                  <span className={`font-bold tabular-nums ${inspectedPartition.consumerLag > 15 ? 'text-amber-400' : 'text-emerald-400'}`}>
                    {inspectedPartition.consumerLag} msgs
                  </span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">THROUGHPUT</span>
                  <span className="text-sky-300 font-bold tabular-nums">{inspectedPartition.msgRatePerSec.toLocaleString()} msg/s</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">TOTAL PROCESSED</span>
                  <span className="text-indigo-300 font-bold tabular-nums">{inspectedPartition.totalEventsProcessed.toLocaleString()}</span>
                </div>
              </div>
            </div>
          )}

          {/* Worker Inspector */}
          {inspected.kind === 'worker' && inspectedWorker && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Cpu className="w-4 h-4 text-emerald-400" />
                  <span className="text-xs font-bold text-white font-mono">
                    {inspectedWorker.name} (PID {inspectedWorker.pid})
                  </span>
                  <span className={`text-[10px] font-mono px-1.5 py-0.5 rounded font-semibold ${
                    inspectedWorker.status === 'CRASHED'
                      ? 'bg-rose-950 text-rose-300 border border-rose-700'
                      : 'bg-emerald-950 text-emerald-300 border border-emerald-700'
                  }`}>
                    {inspectedWorker.status}
                  </span>
                </div>
                <div className="flex items-center gap-2">
                  {onNavigateTab && (
                    <>
                      <button
                        type="button"
                        onClick={() => {
                          onSelectWorker(inspectedWorker.id);
                          onNavigateTab('rocksdb');
                        }}
                        className="px-2.5 py-1 text-[11px] font-medium bg-purple-950 hover:bg-purple-900 text-purple-200 border border-purple-700/60 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                      >
                        <span>Inspect RocksDB State</span>
                        <ArrowUpRight className="w-3 h-3" />
                      </button>
                      <button
                        type="button"
                        onClick={() => onNavigateTab('chaos')}
                        className="px-2.5 py-1 text-[11px] font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                      >
                        <span>Chaos Lab</span>
                        <ArrowUpRight className="w-3 h-3" />
                      </button>
                    </>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-6 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">PARTITIONS</span>
                  <span className="text-slate-100 font-bold">
                    {inspectedWorker.assignedPartitions.length
                      ? inspectedWorker.assignedPartitions.map(p => `P-${p}`).join(', ')
                      : 'Revoked'}
                  </span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">CPU / RAM</span>
                  <span className="text-slate-100 font-bold tabular-nums">{inspectedWorker.cpuPercent}% / {inspectedWorker.memoryMb} MB</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">LOOP LATENCY</span>
                  <span className="text-amber-300 font-bold tabular-nums">{inspectedWorker.eventLoopLatencyMs} ms</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">THROUGHPUT</span>
                  <span className="text-emerald-400 font-bold tabular-nums">{inspectedWorker.processedPerSec.toLocaleString()} /s</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">ROCKSDB KEYS</span>
                  <span className="text-purple-300 font-bold tabular-nums">{inspectedWorker.rocksdb.totalKeys.toLocaleString()}</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">MEMTABLE / SST</span>
                  <span className="text-indigo-300 font-bold tabular-nums">{inspectedWorker.rocksdb.memtableSizeMb} MB / {inspectedWorker.rocksdb.sstableCount}</span>
                </div>
              </div>
            </div>
          )}

          {/* Stage 1: IoT Fleet Producers */}
          {inspected.kind === 'stage' && inspected.stage === 'producers' && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Truck className="w-4 h-4 text-sky-400" />
                  <span className="text-xs font-bold text-white">IoT Truck Fleet Producer Stage</span>
                  <span className="text-[11px] text-slate-400">&middot; confluent-kafka batched ingestion</span>
                </div>
                <div className="flex items-center gap-2">
                  {onNavigateTab && (
                    <button
                      type="button"
                      onClick={() => onNavigateTab('fleet')}
                      className="px-2.5 py-1 text-[11px] font-medium bg-sky-950 hover:bg-sky-900 text-sky-200 border border-sky-700/60 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                    >
                      <span>Open 50k Fleet Telemetry</span>
                      <ArrowUpRight className="w-3 h-3" />
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">ACTIVE FLEET</span>
                  <span className="text-slate-100 font-bold tabular-nums">50,000 Trucks</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">LIVE INGEST RATE</span>
                  <span className="text-sky-300 font-bold tabular-nums">{currentEventRate.toLocaleString()} msgs/s</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">BATCHING / CODEC</span>
                  <span className="text-slate-200 font-bold">5,000 msgs &middot; Snappy</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">ACTIVE EXCURSIONS</span>
                  <span className="text-rose-400 font-bold tabular-nums">{excursionCount} Critical</span>
                </div>
              </div>
            </div>
          )}

          {/* Stage 2: Apache Kafka */}
          {inspected.kind === 'stage' && inspected.stage === 'kafka' && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Layers className="w-4 h-4 text-amber-400" />
                  <span className="text-xs font-bold text-white">Apache Kafka Broker Cluster</span>
                  <span className="text-[11px] text-slate-400">&middot; Tip: Click any P0–P19 tile above to inspect an individual partition</span>
                </div>
                <div className="flex items-center gap-2">
                  {onNavigateTab && (
                    <button
                      type="button"
                      onClick={() => onNavigateTab('lag_journal')}
                      className="px-2.5 py-1 text-[11px] font-medium bg-amber-950 hover:bg-amber-900 text-amber-200 border border-amber-700/60 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                    >
                      <span>Open Lag & Event Journal</span>
                      <ArrowUpRight className="w-3 h-3" />
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">TOPIC / PARTITIONS</span>
                  <span className="text-amber-300 font-bold">fleet-telemetry-raw (20)</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">TOTAL CLUSTER LAG</span>
                  <span className={`font-bold tabular-nums ${isWorker4Crashed ? 'text-amber-400' : 'text-emerald-400'}`}>{totalLag} msgs</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">BROKERS / RF</span>
                  <span className="text-slate-100 font-bold">101, 102, 103 &middot; RF=3</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">ASSIGNOR PROTOCOL</span>
                  <span className="text-indigo-300 font-bold">CooperativeSticky</span>
                </div>
              </div>
            </div>
          )}

          {/* Stage 3: Python Faust Cluster */}
          {inspected.kind === 'stage' && inspected.stage === 'workers' && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Cpu className="w-4 h-4 text-emerald-400" />
                  <span className="text-xs font-bold text-white">Python Faust Worker Pool</span>
                  <span className="text-[11px] text-slate-400">&middot; Tip: Click Worker #04 or #05 above for node-level telemetry</span>
                </div>
                <div className="flex items-center gap-2">
                  {onNavigateTab && (
                    <button
                      type="button"
                      onClick={() => onNavigateTab('workers')}
                      className="px-2.5 py-1 text-[11px] font-medium bg-emerald-950 hover:bg-emerald-900 text-emerald-200 border border-emerald-700/60 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                    >
                      <span>Open All 20 Workers</span>
                      <ArrowUpRight className="w-3 h-3" />
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">ACTIVE WORKERS</span>
                  <span className="text-emerald-400 font-bold tabular-nums">{onlineWorkers.length} / {workers.length} Online</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">AVG WORKER CPU</span>
                  <span className="text-slate-100 font-bold tabular-nums">{avgCpu}%</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">WINDOW SPEC</span>
                  <span className="text-indigo-300 font-bold">5-min Rolling Avg</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">RUNTIME</span>
                  <span className="text-slate-200 font-bold">CPython 3.12 Asyncio</span>
                </div>
              </div>
            </div>
          )}

          {/* Stage 4: RocksDB State Store */}
          {inspected.kind === 'stage' && inspected.stage === 'rocksdb' && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Database className="w-4 h-4 text-purple-400" />
                  <span className="text-xs font-bold text-white">Embedded RocksDB LSM-Tree Storage</span>
                  <span className="text-[11px] text-slate-400">&middot; Backed by compacted Kafka changelog topic</span>
                </div>
                <div className="flex items-center gap-2">
                  {onNavigateTab && (
                    <button
                      type="button"
                      onClick={() => onNavigateTab('rocksdb')}
                      className="px-2.5 py-1 text-[11px] font-medium bg-purple-950 hover:bg-purple-900 text-purple-200 border border-purple-700/60 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                    >
                      <span>Open RocksDB & Changelog</span>
                      <ArrowUpRight className="w-3 h-3" />
                    </button>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">TOTAL STATE KEYS</span>
                  <span className="text-purple-300 font-bold tabular-nums">{totalRocksKeys.toLocaleString()}</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">AVG MEMTABLE / NODE</span>
                  <span className="text-slate-100 font-bold tabular-nums">{avgMemtableMb} MB</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">TOTAL SSTABLES</span>
                  <span className="text-slate-100 font-bold tabular-nums">{totalSstables} files</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">GUARANTEE</span>
                  <span className="text-emerald-400 font-bold">2PC Exactly-Once</span>
                </div>
              </div>
            </div>
          )}

          {/* Stage 5: Aggregates & Alerting Sink */}
          {inspected.kind === 'stage' && inspected.stage === 'sink' && (
            <div className="space-y-3">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-slate-800">
                <div className="flex items-center gap-2">
                  <Activity className="w-4 h-4 text-emerald-400" />
                  <span className="text-xs font-bold text-white">Aggregates & Cold-Chain Alerting Sink</span>
                  <span className="text-[11px] text-slate-400">&middot; fleet-temperature-aggregates</span>
                </div>
                <div className="flex items-center gap-2">
                  {onNavigateTab && (
                    <>
                      <button
                        type="button"
                        onClick={() => onNavigateTab('windowing')}
                        className="px-2.5 py-1 text-[11px] font-medium bg-emerald-950 hover:bg-emerald-900 text-emerald-200 border border-emerald-700/60 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                      >
                        <span>Windowing Math Audit</span>
                        <ArrowUpRight className="w-3 h-3" />
                      </button>
                      <button
                        type="button"
                        onClick={() => onNavigateTab('metrics')}
                        className="px-2.5 py-1 text-[11px] font-medium bg-slate-800 hover:bg-slate-700 text-slate-200 rounded inline-flex items-center gap-1 transition-colors cursor-pointer"
                      >
                        <span>Prometheus Metrics</span>
                        <ArrowUpRight className="w-3 h-3" />
                      </button>
                    </>
                  )}
                  <button
                    type="button"
                    onClick={() => setInspected(null)}
                    aria-label="Close inspector"
                    className="p-1 text-slate-400 hover:text-white rounded hover:bg-slate-800 transition-colors cursor-pointer"
                  >
                    <X className="w-4 h-4" />
                  </button>
                </div>
              </div>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-2.5 text-xs font-mono">
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">OUTPUT TOPIC</span>
                  <span className="text-emerald-300 font-bold">fleet-temp-aggregates</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">EVALUATION CADENCE</span>
                  <span className="text-slate-100 font-bold">Every 10s (30 samples)</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">EXCURSION RULE</span>
                  <span className="text-rose-400 font-bold">|avg - target| &gt; 2.5&deg;C</span>
                </div>
                <div className="p-2.5 bg-slate-900 rounded border border-slate-800">
                  <span className="text-[10px] text-slate-500 block">ACTIVE ALERTS</span>
                  <span className="text-rose-400 font-bold tabular-nums">{excursionCount} Trucks</span>
                </div>
              </div>
            </div>
          )}
        </div>
      )}

      {/* Dynamic Rebalance Callout Banner when Worker #4 fails */}
      {isWorker4Crashed && (
        <div className="mt-3 bg-linear-to-r from-rose-950/80 via-indigo-950/80 to-slate-950/80 border border-rose-500/40 rounded-lg p-3 text-xs flex flex-wrap items-center justify-between gap-3 shadow-inner">
          <div className="flex items-center space-x-3">
            <div className="p-1.5 rounded-lg bg-rose-500/20 text-rose-400">
              <AlertOctagon className="w-5 h-5 animate-spin" />
            </div>
            <div>
              <p className="font-semibold text-rose-200 flex items-center gap-2">
                Failover Active: Worker #04 Crashed &bull; Automatic Partition Migration Executed
              </p>
              <p className="text-slate-300 text-[11px] mt-0.5">
                Kafka Coordinator revoked <code className="text-amber-300 font-mono">Partition-03</code> and reassigned to <strong className="text-indigo-300">Worker #05</strong>. RocksDB changelog replay restored all 2,500 truck window states with <strong>0 dropped readings</strong> and <strong>0 duplicates</strong>.
              </p>
            </div>
          </div>
          <div className="flex items-center gap-2">
            <span className="px-2.5 py-1 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 font-mono text-[11px] flex items-center gap-1.5">
              <CheckCircle2 className="w-3.5 h-3.5 text-emerald-400" />
              State Recovered in 184ms
            </span>
          </div>
        </div>
      )}
    </div>
  );
};
