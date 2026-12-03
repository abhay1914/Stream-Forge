import React, { useMemo } from 'react';
import {
  ReactFlow,
  Controls,
  Background,
  MiniMap,
  Edge,
  Node,
  MarkerType
} from '@xyflow/react';
import {
  SourceDagNode,
  KafkaDagNode,
  FilterDagNode,
  WorkerClusterDagNode,
  WindowAggregatorDagNode,
  RocksDbDagNode,
  ChangelogDagNode,
  SinkDagNode
} from './CustomDagNodes';
import { StreamStats } from '../services/streamEngine';

interface DagVisualizerProps {
  stats: StreamStats;
}

const nodeTypes = {
  sourceNode: SourceDagNode,
  kafkaNode: KafkaDagNode,
  filterNode: FilterDagNode,
  workerClusterNode: WorkerClusterDagNode,
  windowAggregatorNode: WindowAggregatorDagNode,
  rocksDbNode: RocksDbDagNode,
  changelogNode: ChangelogDagNode,
  sinkNode: SinkDagNode,
};

export const DagVisualizer: React.FC<DagVisualizerProps> = ({ stats }) => {
  const initialNodes: Node[] = useMemo(() => [
    {
      id: 'source-node',
      type: 'sourceNode',
      position: { x: 30, y: 160 },
      data: { rate: stats.ingestionRate }
    },
    {
      id: 'kafka-node',
      type: 'kafkaNode',
      position: { x: 380, y: 160 },
      data: { lag: stats.averageLag }
    },
    {
      id: 'worker-cluster-node',
      type: 'workerClusterNode',
      position: { x: 730, y: 160 },
      data: {
        activeWorkers: stats.activeWorkersCount,
        throughput: stats.clusterThroughput,
        rebalances: stats.rebalanceCount
      }
    },
    {
      id: 'filter-node',
      type: 'filterNode',
      position: { x: 1130, y: 160 },
      data: {}
    },
    {
      id: 'window-agg-node',
      type: 'windowAggregatorNode',
      position: { x: 1460, y: 160 },
      data: {}
    },
    {
      id: 'rocksdb-node',
      type: 'rocksDbNode',
      position: { x: 1460, y: 360 },
      data: {}
    },
    {
      id: 'changelog-node',
      type: 'changelogNode',
      position: { x: 1820, y: 360 },
      data: {}
    },
    {
      id: 'sink-node',
      type: 'sinkNode',
      position: { x: 1860, y: 160 },
      data: {}
    }
  ], [stats]);

  const initialEdges: Edge[] = useMemo(() => [
    {
      id: 'e-src-kafka',
      source: 'source-node',
      target: 'kafka-node',
      animated: true,
      style: { stroke: '#38bdf8', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#38bdf8' },
      label: `${stats.ingestionRate.toLocaleString()} msg/s`
    },
    {
      id: 'e-kafka-worker',
      source: 'kafka-node',
      target: 'worker-cluster-node',
      animated: true,
      style: { stroke: '#3b82f6', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#3b82f6' },
      label: '20 Partitions (P0..P19)'
    },
    {
      id: 'e-worker-filter',
      source: 'worker-cluster-node',
      target: 'filter-node',
      animated: true,
      style: { stroke: '#10b981', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#10b981' },
      label: 'Process Stream'
    },
    {
      id: 'e-filter-agg',
      source: 'filter-node',
      target: 'window-agg-node',
      animated: true,
      style: { stroke: '#f59e0b', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#f59e0b' },
      label: 'Filtered Events (Temp > -50°C)'
    },
    {
      id: 'e-agg-rocks',
      source: 'window-agg-node',
      sourceHandle: 'to-rocks',
      target: 'rocksdb-node',
      animated: true,
      style: { stroke: '#818cf8', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#818cf8' },
      label: 'Atomic LSM State Update'
    },
    {
      id: 'e-rocks-changelog',
      source: 'rocksdb-node',
      target: 'changelog-node',
      animated: true,
      style: { stroke: '#f59e0b', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#f59e0b' },
      label: 'Changelog Sync (Fault Recovery)'
    },
    {
      id: 'e-agg-sink',
      source: 'window-agg-node',
      sourceHandle: 'to-sink',
      target: 'sink-node',
      animated: true,
      style: { stroke: '#f43f5e', strokeWidth: 2 },
      markerEnd: { type: MarkerType.ArrowClosed, color: '#f43f5e' },
      label: 'Alert Stream (Avg > -10°C)'
    }
  ], [stats]);

  return (
    <div className="w-full h-130 bg-slate-950/80 rounded-xl border border-slate-800/80 relative overflow-hidden shadow-2xl">
      <div className="absolute top-3 left-4 z-10 flex items-center gap-3 bg-slate-900/90 backdrop-blur-md px-3 py-1.5 rounded-lg border border-slate-800 text-xs">
        <span className="font-semibold text-slate-200">StreamForge Streaming DAG Topology</span>
        <span className="text-slate-500">·</span>
        <span className="text-slate-400">Directed Acyclic Graph (DAG)</span>
        <span className="text-slate-500">·</span>
        <span className="text-cyan-400 font-mono">React Flow v12 Engine</span>
      </div>

      <ReactFlow
        nodes={initialNodes}
        edges={initialEdges}
        nodeTypes={nodeTypes}
        fitView
        fitViewOptions={{ padding: 0.2 }}
        minZoom={0.4}
        maxZoom={1.5}
        className="bg-slate-950"
      >
        <Background color="#1e293b" gap={20} size={1} />
        <Controls className="bg-slate-900! border-slate-800! text-slate-300! fill-slate-300" />
        <MiniMap
          nodeColor={(node) => {
            switch (node.type) {
              case 'sourceNode': return '#06b6d4';
              case 'kafkaNode': return '#3b82f6';
              case 'workerClusterNode': return '#10b981';
              case 'filterNode': return '#f59e0b';
              case 'windowAggregatorNode': return '#a855f7';
              case 'rocksDbNode': return '#6366f1';
              case 'changelogNode': return '#f59e0b';
              case 'sinkNode': return '#f43f5e';
              default: return '#64748b';
            }
          }}
          className="bg-slate-900! border! border-slate-800! rounded-lg overflow-hidden"
          maskColor="rgba(15, 23, 42, 0.7)"
        />
      </ReactFlow>
    </div>
  );
};
