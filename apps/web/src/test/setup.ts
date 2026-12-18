import "@testing-library/jest-dom/vitest"

// jsdom has no layout engine. Geometry tests replace this observer with one
// that delivers explicit size notifications.
globalThis.ResizeObserver = class implements ResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}

// Some suites (e.g. the hosted lane's hooks tests) write through zustand's
// persist middleware; when the environment's localStorage is missing or
// non-functional, back it with an in-memory Storage so those writes are
// deterministic. No-op when jsdom provides a working localStorage.
if (typeof window !== "undefined") {
  const hasFunctionalStorage = (() => {
    try {
      return typeof window.localStorage?.setItem === "function"
    } catch {
      return false
    }
  })()
  if (!hasFunctionalStorage) {
    const store = new Map<string, string>()
    Object.defineProperty(window, "localStorage", {
      writable: true,
      value: {
        getItem: (key: string) => store.get(key) ?? null,
        setItem: (key: string, value: string) => void store.set(key, String(value)),
        removeItem: (key: string) => void store.delete(key),
        clear: () => store.clear(),
        key: (index: number) => [...store.keys()][index] ?? null,
        get length() {
          return store.size
        },
      },
    })
  }
}

if (typeof window !== "undefined" && !window.matchMedia) {
  Object.defineProperty(window, "matchMedia", {
    writable: true,
    value: (query: string) => ({
      matches: false,
      media: query,
      onchange: null,
      addEventListener: () => {},
      removeEventListener: () => {},
      addListener: () => {},
      removeListener: () => {},
      dispatchEvent: () => false,
    }),
  })
}
