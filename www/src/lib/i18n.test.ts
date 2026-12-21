import { act, renderHook } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import { SITE_CONTENT } from "../data/content";
import {
  LANG_STORAGE_KEY,
  applyLocaleToDocument,
  detectInitialLocale,
  isValidLocale,
  persistLocale,
  useLocale,
} from "./i18n";

describe("i18n utilities and content parity", () => {
  it("validates locales and resolves priority: query > localStorage > navigator", () => {
    expect(isValidLocale("zh")).toBe(true);
    expect(isValidLocale("en")).toBe(true);
    expect(isValidLocale("jp")).toBe(false);

    window.history.replaceState({}, "", "/?lang=en");
    window.localStorage.setItem(LANG_STORAGE_KEY, "zh");
    expect(detectInitialLocale()).toBe("en");

    window.history.replaceState({}, "", "/");
    expect(detectInitialLocale()).toBe("zh");

    window.localStorage.clear();
    const langGetter = vi
      .spyOn(window.navigator, "language", "get")
      .mockReturnValue("en-US");
    expect(detectInitialLocale()).toBe("en");

    langGetter.mockReturnValue("zh-CN");
    expect(detectInitialLocale()).toBe("zh");
    langGetter.mockRestore();
  });

  it("handles storage errors gracefully and syncs document lang/title", () => {
    const getSpy = vi
      .spyOn(window.localStorage, "getItem")
      .mockImplementation(() => {
        throw new Error("denied");
      });
    const setSpy = vi
      .spyOn(window.localStorage, "setItem")
      .mockImplementation(() => {
        throw new Error("denied");
      });

    expect(() => detectInitialLocale()).not.toThrow();
    expect(() => persistLocale("en")).not.toThrow();

    getSpy.mockRestore();
    setSpy.mockRestore();

    applyLocaleToDocument("zh", "测试标题");
    expect(document.documentElement.getAttribute("lang")).toBe("zh-CN");
    expect(document.title).toBe("测试标题");

    applyLocaleToDocument("en", "English Title");
    expect(document.documentElement.getAttribute("lang")).toBe("en");
    expect(document.title).toBe("English Title");
  });

  it("toggles locale cleanly through useLocale hook", () => {
    window.history.replaceState({}, "", "/");
    window.localStorage.setItem(LANG_STORAGE_KEY, "zh");

    const { result } = renderHook(() => useLocale());
    expect(result.current.locale).toBe("zh");

    act(() => {
      result.current.toggleLocale();
    });
    expect(result.current.locale).toBe("en");
    expect(document.documentElement.getAttribute("lang")).toBe("en");

    act(() => {
      result.current.setLocale("zh");
    });
    expect(result.current.locale).toBe("zh");
    expect(document.documentElement.getAttribute("lang")).toBe("zh-CN");
  });

  it("maintains full structural parity between zh and en with no hardcoded release tags", () => {
    const { zh, en } = SITE_CONTENT;
    expect(zh.nav.length).toBe(en.nav.length);
    expect(zh.hero.metrics.length).toBe(en.hero.metrics.length);
    expect(zh.pipeline.sources.length).toBe(en.pipeline.sources.length);
    expect(zh.pipeline.sinks.length).toBe(en.pipeline.sinks.length);
    expect(zh.compare.rows.length).toBe(en.compare.rows.length);
    expect(zh.architecture.layers.length).toBe(en.architecture.layers.length);
    expect(zh.features.cards.length).toBe(en.features.cards.length);
    expect(zh.quickstart.tabs.length).toBe(en.quickstart.tabs.length);
    expect(zh.footer.columns.length).toBe(en.footer.columns.length);

    // Ensure no static hardcoded release tag leaks into copy
    const serialized = JSON.stringify(SITE_CONTENT);
    expect(serialized).not.toMatch(/v0\.1\.0/);
  });
});
