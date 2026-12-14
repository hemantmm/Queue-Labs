"use client";

import { useEffect, useRef } from "react";

export function useEventStream(url: string | null, onEvent: () => void) {
  const callback = useRef(onEvent);
  callback.current = onEvent;

  useEffect(() => {
    if (!url) return;
    const source = new EventSource(url);
    const fire = () => callback.current();
    source.addEventListener("change", fire);
    return () => source.close();
  }, [url]);
}
