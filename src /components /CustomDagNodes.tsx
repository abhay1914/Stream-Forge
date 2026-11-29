import { memo } from 'react';
import { Handle, Position } from '@xyflow/react';
import { Radio, Database, Cpu, Filter, Layers, HardDrive, RefreshCw, Bell } from 'lucide-react';

export const SourceDagNode = memo(({ data }: { data: any }) => {
  return (
    <div className="bg-slate-900 border border-cyan-500/40 rounded-xl p-4 shadow-xl shadow-cyan-950/20 w-72 text-left">
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-cyan-950 text-cyan-400 rounded-lg border border-cyan-800/60">
            <Radio className="w-4 h-4 animate-pulse" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">IoT Fleet Ingestion</h4>
            <p className="text-[11px] text-slate-400">confluent-kafka Producer</p>
          </div>
        </div>
      </div>
      <div className="grid grid-cols-2 gap-2 mt-3 pt-2 border-t border-slate-800 text-xs">
        <div>
          <span className="text-slate-500 block text-[10px]">ACTIVE TRUCKS</span>
          <span className="font-mono font-bold text-slate-200 tabular-nums">50,000</span>
        </div>
        <div>
          <span className="text-slate-500 block text-[10px]">INGESTION RATE</span>
          <span className="font-mono font-bold text-cyan-400 tabular-nums">{data.rate?.toLocaleString() ?? 5000} msg/s</span>
        </div>
      </div>
      <Handle type="source" position={Position.Right} className="!bg-cyan-400 !w-3 !h-3" />
    </div>
  );
});

export const KafkaDagNode = memo(({ data }: { data: any }) => {
  return (
    <div className="bg-slate-900 border border-blue-500/40 rounded-xl p-4 shadow-xl shadow-blue-950/20 w-72 text-left">
      <Handle type="target" position={Position.Left} className="!bg-blue-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-blue-950 text-blue-400 rounded-lg border border-blue-800/60">
            <Database className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">Apache Kafka (KRaft)</h4>
            <p className="text-[11px] text-slate-400">fleet.telemetry.raw</p>
          </div>
        </div>
      </div>
      <div className="grid grid-cols-2 gap-2 mt-3 pt-2 border-t border-slate-800 text-xs">
        <div>
          <span className="text-slate-500 block text-[10px]">PARTITIONS</span>
          <span className="font-mono font-bold text-slate-200 tabular-nums">20 (P0 - P19)</span>
        </div>
        <div>
          <span className="text-slate-500 block text-[10px]">AVG CONSUMER LAG</span>
          <span className={`font-mono font-bold tabular-nums ${data.lag > 20 ? 'text-amber-400' : 'text-emerald-400'}`}>
            {data.lag ?? 5} msgs
          </span>
        </div>
      </div>
      <Handle type="source" position={Position.Right} className="!bg-blue-400 !w-3 !h-3" />
    </div>
  );
});

export const FilterDagNode = memo(() => {
  return (
    <div className="bg-slate-900 border border-amber-500/40 rounded-xl p-4 shadow-xl shadow-amber-950/20 w-64 text-left">
      <Handle type="target" position={Position.Left} className="!bg-amber-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-amber-950 text-amber-400 rounded-lg border border-amber-800/60">
            <Filter className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">Telemetry Filter</h4>
            <p className="text-[11px] text-slate-400">temp &gt; -50°C & valid status</p>
          </div>
        </div>
      </div>
      <div className="mt-3 pt-2 border-t border-slate-800 text-xs flex justify-between">
        <span className="text-slate-500 text-[10px]">GLITCH DISCARD RATE</span>
        <span className="font-mono font-semibold text-amber-300">0.48% (anomalies)</span>
      </div>
      <Handle type="source" position={Position.Right} className="!bg-amber-400 !w-3 !h-3" />
    </div>
  );
});

export const WorkerClusterDagNode = memo(({ data }: { data: any }) => {
  return (
    <div className="bg-slate-900 border border-emerald-500/40 rounded-xl p-4 shadow-xl shadow-emerald-950/20 w-80 text-left">
      <Handle type="target" position={Position.Left} className="!bg-emerald-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-emerald-950 text-emerald-400 rounded-lg border border-emerald-800/60">
            <Cpu className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">Faust Worker Cluster</h4>
            <p className="text-[11px] text-slate-400">20 Parallel Python Processes</p>
          </div>
        </div>
      </div>
      <div className="grid grid-cols-3 gap-2 mt-3 pt-2 border-t border-slate-800 text-xs">
        <div>
          <span className="text-slate-500 block text-[10px]">HEALTH</span>
          <span className="font-mono font-bold text-emerald-400">{data.activeWorkers ?? 20} / 20</span>
        </div>
        <div>
          <span className="text-slate-500 block text-[10px]">THROUGHPUT</span>
          <span className="font-mono font-bold text-slate-100 tabular-nums">{(data.throughput ?? 5000).toLocaleString()} /s</span>
        </div>
        <div>
          <span className="text-slate-500 block text-[10px]">REBALANCES</span>
          <span className="font-mono font-bold text-slate-300 tabular-nums">{data.rebalances ?? 0}</span>
        </div>
      </div>
      <Handle type="source" position={Position.Right} className="!bg-emerald-400 !w-3 !h-3" />
    </div>
  );
});

export const WindowAggregatorDagNode = memo(() => {
  return (
    <div className="bg-slate-900 border border-purple-500/40 rounded-xl p-4 shadow-xl shadow-purple-950/20 w-80 text-left">
      <Handle type="target" position={Position.Left} className="!bg-purple-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-purple-950 text-purple-400 rounded-lg border border-purple-800/60">
            <Layers className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">Windowed Aggregator</h4>
            <p className="text-[11px] text-slate-400">5-min Rolling Avg per Truck</p>
          </div>
        </div>
      </div>
      <div className="grid grid-cols-2 gap-2 mt-3 pt-2 border-t border-slate-800 text-xs">
        <div>
          <span className="text-slate-500 block text-[10px]">WINDOW TYPE</span>
          <span className="font-mono font-semibold text-purple-300">Tumbling (300s)</span>
        </div>
        <div>
          <span className="text-slate-500 block text-[10px]">ALLOWED LATENESS</span>
          <span className="font-mono font-semibold text-purple-300">600s (10 min)</span>
        </div>
      </div>
      {/* Top Handle for RocksDB state persistence */}
      <Handle type="source" position={Position.Bottom} id="to-rocks" className="!bg-indigo-400 !w-3 !h-3" />
      <Handle type="source" position={Position.Right} id="to-sink" className="!bg-purple-400 !w-3 !h-3" />
    </div>
  );
});

export const RocksDbDagNode = memo(() => {
  return (
    <div className="bg-slate-900 border border-indigo-500/40 rounded-xl p-4 shadow-xl shadow-indigo-950/20 w-72 text-left">
      <Handle type="target" position={Position.Top} className="!bg-indigo-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-indigo-950 text-indigo-400 rounded-lg border border-indigo-800/60">
            <HardDrive className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">RocksDB State Store</h4>
            <p className="text-[11px] text-slate-400">Embedded LSM-Tree per Worker</p>
          </div>
        </div>
      </div>
      <div className="grid grid-cols-2 gap-2 mt-3 pt-2 border-t border-slate-800 text-xs">
        <div>
          <span className="text-slate-500 block text-[10px]">MEMTABLE</span>
          <span className="font-mono font-semibold text-indigo-300">64MB Write-Buffer</span>
        </div>
        <div>
          <span className="text-slate-500 block text-[10px]">RECOVERY</span>
          <span className="font-mono font-semibold text-emerald-400">Changelog Replay</span>
        </div>
      </div>
      <Handle type="source" position={Position.Right} className="!bg-indigo-400 !w-3 !h-3" />
    </div>
  );
});

export const ChangelogDagNode = memo(() => {
  return (
    <div className="bg-slate-900 border border-amber-500/40 rounded-xl p-4 shadow-xl shadow-amber-950/20 w-72 text-left">
      <Handle type="target" position={Position.Left} className="!bg-amber-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-amber-950 text-amber-400 rounded-lg border border-amber-800/60">
            <RefreshCw className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">Changelog Topic</h4>
            <p className="text-[11px] text-slate-400">streamforge-truck-avg-changelog</p>
          </div>
        </div>
      </div>
      <div className="mt-3 pt-2 border-t border-slate-800 text-xs flex justify-between">
        <span className="text-slate-500 text-[10px]">EXACTLY-ONCE INTEGRITY</span>
        <span className="font-mono text-emerald-400 font-semibold">Zero Data Loss</span>
      </div>
    </div>
  );
});

export const SinkDagNode = memo(() => {
  return (
    <div className="bg-slate-900 border border-rose-500/40 rounded-xl p-4 shadow-xl shadow-rose-950/20 w-72 text-left">
      <Handle type="target" position={Position.Left} className="!bg-rose-400 !w-3 !h-3" />
      <div className="flex items-center justify-between mb-2">
        <div className="flex items-center gap-2">
          <div className="p-1.5 bg-rose-950 text-rose-400 rounded-lg border border-rose-800/60">
            <Bell className="w-4 h-4" />
          </div>
          <div>
            <h4 className="text-sm font-semibold text-slate-100">Cold-Chain Alarms & Sink</h4>
            <p className="text-[11px] text-slate-400">fleet.telemetry.aggregated</p>
          </div>
        </div>
      </div>
      <div className="mt-3 pt-2 border-t border-slate-800 text-xs flex justify-between">
        <span className="text-slate-500 text-[10px]">CRITICAL THRESHOLD</span>
        <span className="font-mono text-rose-400 font-semibold">Avg &gt; -10.0°C</span>
      </div>
    </div>
  );
});
