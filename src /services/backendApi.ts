import { TruckTelemetry } from '../types';

export interface BackendBatchMetrics {
  found: number;
  processed: number;
  failed: number;
  processing_time_ms: number;
  average_latency_ms: number;
}

export interface BackendWorkerStats {
  pending: number;
  processing: number;
  processed: number;
  failed: number;
  total: number;
  latest_batch: BackendBatchMetrics;
}

export interface BackendTruckSummary {
  truck_id: string;
  current_temperature: number;
  average_temperature: number;
  min_temperature: number;
  max_temperature: number;
  reading_count: number;
  latest_timestamp: string;
}

export interface BackendTruckListResponse {
  count: number;
  window_minutes: number;
  trucks: BackendTruckSummary[];
}

export interface BackendEventPayload {
  event_id: string;
  truck_id: string;
  temperature: number;
  timestamp?: string;
}

export interface BackendEventResponse {
  accepted: boolean;
  truck_id: string;
  event_id?: string;
  reason?: string;
  average_temperature?: number | null;
  reading_count?: number;
  window_minutes?: number;
}

export interface BackendSnapshot {
  stats: BackendWorkerStats;
  trucks: BackendTruckSummary[];
}

const REQUEST_TIMEOUT_MS = 1200;

const CARGO_TYPES: TruckTelemetry['cargoType'][] = [
  'Frozen Seafood',
  'Vaccines & Pharma',
  'Dairy & Fresh Milk',
  'Organic Berries',
  'Poultry',
];

const ROUTES = [
  'I-95 North (Miami -> NY)',
  'I-80 West (Chicago -> SF)',
  'I-10 East (LA -> Houston)',
  'I-5 North (Seattle -> Portland)',
  'I-40 West (Dallas -> Phoenix)',
];

/**
 * Resolves the local FastAPI base URL.
 * - Auto-targets http://127.0.0.1:8000 when running locally in the browser.
 * - Returns null on remote hosted previews so the app stays on the browser simulator
 *   without making failed localhost requests.
 */
export function resolveApiBaseUrl(): string | null {
  if (typeof window !== 'undefined') {
    const host = window.location.hostname;
    if (host === 'localhost' || host === '127.0.0.1') {
      return 'http://127.0.0.1:8000';
    }
  }

  return null;
}

async function fetchJson<T>(
  baseUrl: string,
  path: string,
  init?: RequestInit
): Promise<T | null> {
  const controller = new AbortController();
  const timeoutId = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  try {
    const response = await fetch(`${baseUrl}${path}`, {
      ...init,
      signal: controller.signal,
      headers: {
        'Content-Type': 'application/json',
        ...(init?.headers ?? {}),
      },
    });

    if (!response.ok) {
      return null;
    }

    return (await response.json()) as T;
  } catch {
    return null;
  } finally {
    window.clearTimeout(timeoutId);
  }
}

export async function checkBackendHealth(baseUrl: string): Promise<boolean> {
  const result = await fetchJson<{ status?: string }>(baseUrl, '/health');
  return result?.status === 'healthy';
}

export async function fetchBackendSnapshot(
  baseUrl: string,
  truckLimit = 50
): Promise<BackendSnapshot | null> {
  const [stats, truckResponse] = await Promise.all([
    fetchJson<BackendWorkerStats>(baseUrl, '/api/v1/worker/stats'),
    fetchJson<BackendTruckListResponse>(
      baseUrl,
      `/api/v1/trucks?limit=${encodeURIComponent(String(truckLimit))}`
    ),
  ]);

  if (!stats) {
    return null;
  }

  return {
    stats,
    trucks: truckResponse?.trucks ?? [],
  };
}

export async function submitBackendTemperatureEvent(
  baseUrl: string,
  payload: BackendEventPayload
): Promise<BackendEventResponse | null> {
  return fetchJson<BackendEventResponse>(baseUrl, '/api/v1/events', {
    method: 'POST',
    body: JSON.stringify(payload),
  });
}

export async function triggerBackendWorkerProcess(
  baseUrl: string,
  limit = 100
): Promise<BackendBatchMetrics | null> {
  return fetchJson<BackendBatchMetrics>(
    baseUrl,
    `/api/v1/worker/process?limit=${encodeURIComponent(String(limit))}`,
    { method: 'POST' }
  );
}

export async function fetchBackendPrometheusMetrics(
  baseUrl: string
): Promise<string | null> {
  const controller = new AbortController();
  const timeoutId = window.setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);

  try {
    const response = await fetch(`${baseUrl}/metrics`, {
      signal: controller.signal,
      headers: { Accept: 'text/plain' },
    });
    if (!response.ok) {
      return null;
    }
    return await response.text();
  } catch {
    return null;
  } finally {
    window.clearTimeout(timeoutId);
  }
}

function hashString(value: string): number {
  let hash = 0;
  for (let i = 0; i < value.length; i += 1) {
    hash = (hash * 31 + value.charCodeAt(i)) >>> 0;
  }
  return hash;
}

export function mapBackendTruckToTelemetry(
  summary: BackendTruckSummary,
  existing?: TruckTelemetry
): TruckTelemetry {
  const hash = hashString(summary.truck_id);
  const targetTempC = existing?.targetTempC ?? (summary.average_temperature < -5 ? -18.0 : 4.0);
  const deviation = Math.abs(summary.current_temperature - targetTempC);

  let status: TruckTelemetry['status'] = 'NORMAL';
  if (deviation >= 5.0 || summary.current_temperature > 8.0) {
    status = 'CRITICAL_EXCURSION';
  } else if (deviation >= 2.5) {
    status = 'WARNING';
  }

  const parsedDate = new Date(summary.latest_timestamp);
  const lastUpdated = Number.isNaN(parsedDate.getTime())
    ? 'Just now'
    : parsedDate.toLocaleTimeString();

  return {
    truckId: summary.truck_id,
    partition: existing?.partition ?? hash % 20,
    cargoType: existing?.cargoType ?? CARGO_TYPES[hash % CARGO_TYPES.length],
    targetTempC,
    currentTempC: summary.current_temperature,
    rollingAvg5mC: summary.average_temperature,
    minTemp5mC: summary.min_temperature,
    maxTemp5mC: summary.max_temperature,
    samplesInWindow: summary.reading_count,
    lastUpdated,
    route: existing?.route ?? ROUTES[hash % ROUTES.length],
    status,
  };
}
