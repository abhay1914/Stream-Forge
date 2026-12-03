import React, { useState } from 'react';
import { WorkerNode, PartitionInfo } from '../types/stream';
import { StreamStats, streamEngine } from '../services/streamEngine';
import { Gauge, BarChart3, Copy, Check, Sliders } from 'lucide-react';

interface PrometheusMetricsViewProps {
  workers: WorkerNode[];
  partitions: PartitionInfo[];
  stats: StreamStats;
  liveMetricsText?: string | null;
}

export const PrometheusMetricsView: React.FC<PrometheusMetricsViewProps> = ({
  workers,
  partitions,
  stats,
  liveMetricsText
}) => {
  const [copied, setCopied] = useState(false);
  const [sliderRate, setSliderRate] = useState(stats.ingestionRate);

  const handleRateChange = (rate: number) => {
    setSliderRate(rate);
    streamEngine.setIngestionRate(rate);
  };

  // Generate raw Prometheus text exposition
  const generatePrometheusRawText = () => {
    let out = `# HELP streamforge_events_processed_total Total telemetry sensor events processed\n`;
    out += `# TYPE streamforge_events_processed_total counter\n`;
    workers.forEach(w => {
      out += `streamforge_events_processed_total{worker_id="${w.id}",worker_name="${w.name}"} ${w.processedEvents}\n`;
    });

    out += `\n# HELP streamforge_consumer_lag Current offset lag behind Kafka Log End Offset\n`;
    out += `# TYPE streamforge_consumer_lag gauge\n`;
    partitions.forEach(p => {
      out += `streamforge_consumer_lag{partition_id="${p.partitionId}",assigned_worker="${p.currentWorkerId}"} ${p.consumerLag}\n`;
    });

    out += `\n# HELP streamforge_throughput_events_per_second Current processing rate\n`;
    out += `# TYPE streamforge_throughput_events_per_second gauge\n`;
    workers.forEach(w => {
      out += `streamforge_throughput_events_per_second{worker_id="${w.id}"} ${w.throughput}\n`;
    });

    out += `\n# HELP streamforge_rocksdb_memtable_bytes Active RocksDB MemTable buffer size\n`;
    out += `# TYPE streamforge_rocksdb_memtable_bytes gauge\n`;
    workers.forEach(w => {
      out += `streamforge_rocksdb_memtable_bytes{worker_id="${w.id}"} ${w.rocksDbSizeMb * 1024 * 1024}\n`;
    });

    return out;
  };

  const metricsPayload = liveMetricsText?.trim() || generatePrometheusRawText();

  const copyToClipboard = () => {
    navigator.clipboard.writeText(metricsPayload);
    setCopied(true);
    setTimeout(() => setCopied(false), 2000);
  };

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="bg-slate-900 border border-slate-800 p-5 rounded-xl">
        <div className="flex flex-col md:flex-row md:items-center justify-between gap-4">
          <div>
            
            <h2 className="text-lg font-bold text-white mt-1">
              Prometheus Metrics Exporter & Real-Time Performance Monitor
            </h2>
            <p className="text-xs text-slate-400 mt-1 max-w-3xl leading-relaxed">
              Exposes standard Prometheus time-series instrumentation for Grafana visualization. Detects partition skew, consumer lag, and pipeline bottlenecks in real-time.
            </p>
          </div>

          <button
            onClick={copyToClipboard}
            className="px-3 py-2 bg-slate-800 hover:bg-slate-700 text-slate-200 text-xs font-mono font-medium rounded-lg border border-slate-700 flex items-center gap-1.5 transition-colors cursor-pointer shrink-0"
          >
            {copied ? <Check className="w-4 h-4 text-emerald-400" /> : <Copy className="w-4 h-4" />}
            <span>{copied ? 'Copied /metrics' : 'Copy /metrics Payload'}</span>
          </button>
        </div>
      </div>

      {/* Throughput Audit Benchmark Controller (Mid-Project Review 100k events/sec) */}
      <div className="bg-slate-900 border border-slate-800 p-5 rounded-xl">
        <div className="flex flex-col md:flex-row md:items-center justify-between gap-4 mb-3">
          <div className="flex items-center gap-2">
            <Sliders className="w-4 h-4 text-cyan-400" />
            <h3 className="text-sm font-bold text-white">
              Throughput Audit Controller (Benchmark: 100,000 events/sec)
            </h3>
          </div>
          <div className="flex items-center gap-2">
            <button
              onClick={() => handleRateChange(5000)}
              className={`px-2.5 py-1 text-xs font-mono rounded cursor-pointer ${sliderRate === 5000 ? 'bg-cyan-950 text-cyan-300 border border-cyan-700' : 'bg-slate-950 text-slate-400 hover:text-white'}`}
            >
              5k msg/s (Nominal)
            </button>
            <button
              onClick={() => handleRateChange(25000)}
              className={`px-2.5 py-1 text-xs font-mono rounded cursor-pointer ${sliderRate === 25000 ? 'bg-cyan-950 text-cyan-300 border border-cyan-700' : 'bg-slate-950 text-slate-400 hover:text-white'}`}
            >
              25k msg/s (Peak)
            </button>
            <button
              onClick={() => handleRateChange(100000)}
              className={`px-2.5 py-1 text-xs font-mono rounded font-bold cursor-pointer ${sliderRate === 100000 ? 'bg-emerald-950 text-emerald-300 border border-emerald-600' : 'bg-slate-950 text-slate-400 hover:text-white'}`}
            >
              100k msg/s (Audit Target)
            </button>
          </div>
        </div>

        <input
          type="range"
          min={1000}
          max={100000}
          step={1000}
          value={sliderRate}
          onChange={e => handleRateChange(Number(e.target.value))}
          className="w-full accent-cyan-400"
        />

        <div className="flex justify-between items-center text-xs font-mono mt-2">
          <span className="text-slate-500">Min: 1,000 msg/s</span>
          <span className="text-cyan-400 font-bold text-sm tabular-nums">
            Current: {sliderRate.toLocaleString()} events/sec
          </span>
          <span className="text-emerald-400 font-bold">Max: 100,000 msg/s</span>
        </div>
      </div>

      {/* KPI Stats Strip */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <div className="bg-slate-900 border border-slate-800 p-4 rounded-xl">
          <span className="text-[10px] text-slate-500 uppercase tracking-wider block font-mono">
            TOTAL PROCESSED EVENTS
          </span>
          <span className="text-xl font-bold font-mono text-slate-100 tabular-nums mt-1 block">
            {stats.totalEventsProcessed.toLocaleString()}
          </span>
          <span className="text-[11px] text-slate-400 mt-1 block">Across 20 worker nodes</span>
        </div>

        <div className="bg-slate-900 border border-slate-800 p-4 rounded-xl">
          <span className="text-[10px] text-slate-500 uppercase tracking-wider block font-mono">
            CLUSTER THROUGHPUT
          </span>
          <span className="text-xl font-bold font-mono text-cyan-400 tabular-nums mt-1 block">
            {stats.clusterThroughput.toLocaleString()} msg/s
          </span>
          <span className="text-[11px] text-slate-400 mt-1 block">Faust event loop rate</span>
        </div>

        <div className="bg-slate-900 border border-slate-800 p-4 rounded-xl">
          <span className="text-[10px] text-slate-500 uppercase tracking-wider block font-mono">
            AVERAGE CONSUMER LAG
          </span>
          <span className={`text-xl font-bold font-mono tabular-nums mt-1 block ${stats.averageLag > 20 ? 'text-amber-400' : 'text-emerald-400'}`}>
            {stats.averageLag} msgs
          </span>
          <span className="text-[11px] text-slate-400 mt-1 block">Log End Offset delta</span>
        </div>

        <div className="bg-slate-900 border border-slate-800 p-4 rounded-xl">
          <span className="text-[10px] text-slate-500 uppercase tracking-wider block font-mono">
            P99 PROCESSING LATENCY
          </span>
          <span className="text-xl font-bold font-mono text-purple-300 tabular-nums mt-1 block">
            {stats.p99LatencyMs} ms
          </span>
          <span className="text-[11px] text-slate-400 mt-1 block">Filter + Window + RocksDB</span>
        </div>
      </div>

      {/* Partition Lag Distribution (Bar Chart representation) */}
      <div className="bg-slate-900 border border-slate-800 p-5 rounded-xl">
        <div className="flex items-center justify-between mb-4">
          <div>
            <h3 className="text-sm font-bold text-white flex items-center gap-2">
              <BarChart3 className="w-4 h-4 text-blue-400" />
              Partition Consumer Lag Distribution (P0 to P19)
            </h3>
            <p className="text-xs text-slate-400 mt-0.5">
              Identifies data skew or slow worker bottlenecks across the 20 Kafka partitions.
            </p>
          </div>
          <span className="text-xs font-mono text-slate-400">Target Lag: &lt; 50 msgs</span>
        </div>

        <div className="grid grid-cols-10 sm:grid-cols-20 gap-1.5 h-36 items-end pt-6 pb-2 px-2 bg-slate-950 rounded-lg border border-slate-800">
          {partitions.map(p => {
            const heightPercent = Math.min(100, Math.max(12, (p.consumerLag / 40) * 100));
            const isHigh = p.consumerLag > 25;

            return (
              <div key={p.partitionId} className="flex flex-col items-center h-full justify-end group relative">
                <div
                  className={`w-full rounded-t transition-all duration-300 ${isHigh ? 'bg-amber-400' : 'bg-blue-500 group-hover:bg-cyan-400'}`}
                  style={{ height: `${heightPercent}%` }}
                />
                <span className="text-[9px] font-mono text-slate-500 mt-1">P{p.partitionId}</span>

                {/* Tooltip on hover */}
                <div className="hidden group-hover:block absolute bottom-full mb-1 z-20 bg-slate-900 border border-slate-700 text-slate-100 text-[10px] font-mono p-1 rounded shadow-lg whitespace-nowrap">
                  Partition {p.partitionId}: {p.consumerLag} msgs lag (Worker #{p.currentWorkerId})
                </div>
              </div>
            );
          })}
        </div>
      </div>

      {/* Raw Prometheus Metrics Exposition (/metrics format) */}
      <div className="bg-slate-900 border border-slate-800 p-5 rounded-xl">
        <div className="flex items-center justify-between mb-3">
          <div className="flex items-center gap-2">
            <Gauge className="w-4 h-4 text-emerald-400" />
            <h3 className="text-sm font-bold text-white font-mono">
              Live Prometheus Exposition (<code className="text-emerald-400">/metrics</code>)
            </h3>
          </div>
          <span className="text-[11px] text-slate-500 font-mono">OpenMetrics 1.0.0</span>
        </div>

        <pre className="p-4 bg-slate-950 rounded-lg border border-slate-800 text-slate-300 font-mono text-xs overflow-x-auto max-h-56 leading-relaxed">
          {metricsPayload}
        </pre>
      </div>
    </div>
  );
};
