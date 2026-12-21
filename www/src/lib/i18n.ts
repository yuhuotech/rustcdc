import { useCallback, useEffect, useState } from "react";

export type Locale = "zh" | "en";

export const LANG_STORAGE_KEY = "rustcdc-www-lang";

export function isValidLocale(value: unknown): value is Locale {
  return value === "zh" || value === "en";
}

export function detectInitialLocale(): Locale {
  if (typeof window === "undefined") return "zh";

  const queryLang = new URLSearchParams(window.location.search).get("lang");
  if (isValidLocale(queryLang)) {
    return queryLang;
  }

  try {
    const saved = window.localStorage.getItem(LANG_STORAGE_KEY);
    if (isValidLocale(saved)) {
      return saved;
    }
  } catch {
    // Ignore storage access errors.
  }

  const navLang = (window.navigator?.language || "").toLowerCase();
  return navLang.startsWith("zh") ? "zh" : "en";
}

export function persistLocale(locale: Locale): void {
  try {
    window.localStorage.setItem(LANG_STORAGE_KEY, locale);
  } catch {
    // Ignore storage access errors.
  }
}

export function applyLocaleToDocument(locale: Locale, title: string): void {
  if (typeof document === "undefined") return;
  document.documentElement.setAttribute("lang", locale === "zh" ? "zh-CN" : "en");
  document.title = title;
}

export interface UseLocaleResult {
  locale: Locale;
  setLocale: (locale: Locale) => void;
  toggleLocale: () => void;
}

export function useLocale(): UseLocaleResult {
  const [locale, setLocaleState] = useState<Locale>(() => detectInitialLocale());

  const setLocale = useCallback((next: Locale) => {
    setLocaleState(next);
    persistLocale(next);
  }, []);

  const toggleLocale = useCallback(() => {
    setLocaleState((prev) => {
      const next: Locale = prev === "zh" ? "en" : "zh";
      persistLocale(next);
      return next;
    });
  }, []);

  useEffect(() => {
    const title =
      locale === "zh"
        ? "RustCDC — 纯 Rust 异构数据集成与实时同步（CDC）平台"
        : "RustCDC — Pure-Rust Real-Time Data Integration & CDC Platform";
    applyLocaleToDocument(locale, title);
  }, [locale]);

  return { locale, setLocale, toggleLocale };
}
