import { useCallback, useEffect, useRef, useState } from "react";
import { api, POLL_MS } from "./api";
import usePolling from "./usePolling";

/**
 * Données temps réel partagées par toutes les pages.
 * - polling rapide (3 s) : compteurs, série, alertes, simulateur ;
 * - polling lent (15 s) : répartition par type et latences.
 */
export default function useLiveData(windowRange) {
  const [stats, setStats] = useState(null);
  const [points, setPoints] = useState([]);
  const [alerts, setAlerts] = useState([]);
  const [stream, setStream] = useState(null);
  const [breakdown, setBreakdown] = useState([]);
  const [latency, setLatency] = useState(null);
  const [error, setError] = useState(null);
  const [insightsError, setInsightsError] = useState(null);
  const [streamError, setStreamError] = useState(null);
  const [lastUpdated, setLastUpdated] = useState(null);
  const [loading, setLoading] = useState(true);
  const [newIds, setNewIds] = useState(() => new Set());
  const knownIds = useRef(null);
  const fastAbortRef = useRef(null);
  const insightsAbortRef = useRef(null);

  useEffect(() => {
    return () => {
      fastAbortRef.current?.abort();
      insightsAbortRef.current?.abort();
    };
  }, [windowRange]);

  const updateAlert = useCallback((updated) => {
    if (!updated?.transaction_id) return;
    setAlerts((current) =>
      current.map((item) =>
        item.transaction_id === updated.transaction_id ? { ...item, ...updated } : item
      )
    );
  }, []);

  async function fetchFast() {
    fastAbortRef.current?.abort();
    const controller = new AbortController();
    fastAbortRef.current = controller;
    const { signal } = controller;

    const [statsRes, seriesRes, alertsRes, streamRes] = await Promise.allSettled([
      api("/stats", { signal }),
      api(`/stats/timeseries?window=${windowRange}&bucket=10s`, { signal }),
      api("/alerts/latest?limit=100", { signal }),
      api("/stream/status", { signal }),
    ]);

    if (signal.aborted) return;

    let firstError = null;
    if (statsRes.status === "fulfilled") setStats(statsRes.value);
    else if (statsRes.reason?.name !== "AbortError") firstError = firstError || statsRes.reason;

    if (seriesRes.status === "fulfilled") setPoints(seriesRes.value.points || []);
    else if (seriesRes.reason?.name !== "AbortError") firstError = firstError || seriesRes.reason;

    if (alertsRes.status === "fulfilled") {
      const nextAlerts = alertsRes.value || [];
      const ids = new Set(nextAlerts.map((item) => item.transaction_id));
      if (knownIds.current === null) {
        setNewIds(new Set());
      } else {
        setNewIds(new Set([...ids].filter((id) => !knownIds.current.has(id))));
      }
      knownIds.current = ids;
      setAlerts(nextAlerts);
    } else if (alertsRes.reason?.name !== "AbortError") {
      firstError = firstError || alertsRes.reason;
    }

    if (streamRes.status === "fulfilled") {
      setStream(streamRes.value);
      setStreamError(null);
    } else if (streamRes.reason?.name !== "AbortError") {
      setStreamError(streamRes.reason?.message || "Simulateur indisponible");
    }

    setError(firstError ? firstError.message : null);
    setLoading(false);
    setLastUpdated(new Date());
  }

  async function fetchInsights() {
    insightsAbortRef.current?.abort();
    const controller = new AbortController();
    insightsAbortRef.current = controller;
    const { signal } = controller;

    const [breakdownRes, latencyRes] = await Promise.allSettled([
      api(`/stats/breakdown?window=${windowRange}`, { signal }),
      api(`/stats/latency?window=${windowRange}`, { signal }),
    ]);

    if (signal.aborted) return;

    let firstError = null;
    if (breakdownRes.status === "fulfilled") setBreakdown(breakdownRes.value.by_type || []);
    else if (breakdownRes.reason?.name !== "AbortError") {
      firstError = firstError || breakdownRes.reason;
    }

    if (latencyRes.status === "fulfilled") setLatency(latencyRes.value);
    else if (latencyRes.reason?.name !== "AbortError") {
      firstError = firstError || latencyRes.reason;
    }

    setInsightsError(firstError ? firstError.message : null);
  }

  usePolling(fetchFast, POLL_MS, [windowRange]);
  usePolling(fetchInsights, 15000, [windowRange]);

  return {
    stats,
    points,
    alerts,
    stream,
    breakdown,
    latency,
    error,
    insightsError,
    streamError,
    lastUpdated,
    loading,
    newIds,
    setStream,
    updateAlert,
    refresh: fetchFast,
  };
}
