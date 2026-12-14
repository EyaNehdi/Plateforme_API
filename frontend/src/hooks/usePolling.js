import { useCallback, useEffect, useRef, useState } from "react";

// Calls load() now and every `intervalMs`, keeps the last good data when a call fails.
// A new `load` (filters changed) reloads at once; answers of an older `load` are dropped.
export default function usePolling(load, intervalMs = 5000) {
  const [data, setData] = useState(null);
  const [error, setError] = useState(null);
  const [updatedAt, setUpdatedAt] = useState(null);
  const loadRef = useRef(load);
  const generation = useRef(0);
  const running = useRef(false);

  const refresh = useCallback(async () => {
    // a slow call is not stacked with the next ones
    if (running.current) return;
    running.current = true;
    const mine = generation.current;
    try {
      const result = await loadRef.current();
      if (mine !== generation.current) return;
      setData(result);
      setError(null);
      setUpdatedAt(new Date());
    } catch (err) {
      if (mine === generation.current) setError(err);
    } finally {
      if (mine === generation.current) running.current = false;
    }
  }, []);

  useEffect(() => {
    loadRef.current = load;
    generation.current += 1;
    running.current = false;
    refresh();
    if (!intervalMs) return undefined;
    const id = setInterval(() => {
      if (!document.hidden) refresh();
    }, intervalMs);
    const onVisible = () => !document.hidden && refresh();
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      clearInterval(id);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [load, intervalMs, refresh]);

  return { data, error, updatedAt, refresh, loading: updatedAt === null && error === null };
}
