import { act, renderHook } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import {
  THEME_STORAGE_KEY,
  applyThemeToDocument,
  getSystemTheme,
  isValidThemeMode,
  nextThemeMode,
  readStoredThemeMode,
  resolveTheme,
  useTheme,
  writeStoredThemeMode,
} from "./theme";

describe("theme utilities", () => {
  it("validates theme modes and cycles predictably", () => {
    expect(isValidThemeMode("auto")).toBe(true);
    expect(isValidThemeMode("light")).toBe(true);
    expect(isValidThemeMode("dark")).toBe(true);
    expect(isValidThemeMode("sepia")).toBe(false);
    expect(isValidThemeMode(null)).toBe(false);

    expect(nextThemeMode("auto")).toBe("light");
    expect(nextThemeMode("light")).toBe("dark");
    expect(nextThemeMode("dark")).toBe("auto");

    expect(resolveTheme("auto", "dark")).toBe("dark");
    expect(resolveTheme("auto", "light")).toBe("light");
    expect(resolveTheme("light", "dark")).toBe("light");
    expect(resolveTheme("dark", "light")).toBe("dark");
  });

  it("reads and persists theme mode gracefully even when storage fails", () => {
    expect(readStoredThemeMode()).toBe("auto");
    writeStoredThemeMode("light");
    expect(readStoredThemeMode()).toBe("light");

    window.localStorage.setItem(THEME_STORAGE_KEY, "invalid");
    expect(readStoredThemeMode()).toBe("auto");

    const getSpy = vi
      .spyOn(window.localStorage, "getItem")
      .mockImplementation(() => {
        throw new Error("blocked");
      });
    const setSpy = vi
      .spyOn(window.localStorage, "setItem")
      .mockImplementation(() => {
        throw new Error("quota");
      });

    expect(readStoredThemeMode()).toBe("auto");
    expect(() => writeStoredThemeMode("dark")).not.toThrow();

    getSpy.mockRestore();
    setSpy.mockRestore();
  });

  it("applies resolved theme classes and attributes to documentElement", () => {
    applyThemeToDocument("auto", "dark");
    expect(document.documentElement.getAttribute("data-theme")).toBe("dark");
    expect(document.documentElement.getAttribute("data-theme-mode")).toBe("auto");
    expect(document.documentElement.classList.contains("dark")).toBe(true);

    applyThemeToDocument("light", "light");
    expect(document.documentElement.getAttribute("data-theme")).toBe("light");
    expect(document.documentElement.getAttribute("data-theme-mode")).toBe("light");
    expect(document.documentElement.classList.contains("dark")).toBe(false);
  });

  it("detects system theme and reacts to prefers-color-scheme changes", () => {
    let listener: ((e: MediaQueryListEvent) => void) | null = null;
    const removeSpy = vi.fn();

    Object.defineProperty(window, "matchMedia", {
      writable: true,
      configurable: true,
      value: vi.fn().mockImplementation(() => ({
        matches: false,
        media: "(prefers-color-scheme: dark)",
        addEventListener: (_event: string, cb: (e: MediaQueryListEvent) => void) => {
          listener = cb;
        },
        removeEventListener: removeSpy,
      })),
    });

    expect(getSystemTheme()).toBe("light");

    const { result, unmount } = renderHook(() => useTheme());
    expect(result.current.mode).toBe("auto");
    expect(result.current.resolved).toBe("light");

    act(() => {
      listener?.({ matches: true } as MediaQueryListEvent);
    });
    expect(result.current.resolved).toBe("dark");
    expect(document.documentElement.classList.contains("dark")).toBe(true);

    act(() => {
      result.current.cycleMode();
    });
    expect(result.current.mode).toBe("light");
    expect(result.current.resolved).toBe("light");

    act(() => {
      result.current.setMode("dark");
    });
    expect(result.current.mode).toBe("dark");
    expect(result.current.resolved).toBe("dark");

    unmount();
    expect(removeSpy).toHaveBeenCalledTimes(1);
  });

  it("supports legacy matchMedia addListener/removeListener fallback", () => {
    let legacyCb: ((e: MediaQueryListEvent) => void) | null = null;
    const removeLegacy = vi.fn();

    Object.defineProperty(window, "matchMedia", {
      writable: true,
      configurable: true,
      value: vi.fn().mockImplementation(() => ({
        matches: true,
        media: "(prefers-color-scheme: dark)",
        addListener: (cb: (e: MediaQueryListEvent) => void) => {
          legacyCb = cb;
        },
        removeListener: removeLegacy,
      })),
    });

    const { result, unmount } = renderHook(() => useTheme());
    expect(result.current.resolved).toBe("dark");

    act(() => {
      legacyCb?.({ matches: false } as MediaQueryListEvent);
    });
    expect(result.current.resolved).toBe("light");

    unmount();
    expect(removeLegacy).toHaveBeenCalledTimes(1);
  });
});
