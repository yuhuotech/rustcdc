import React, { createContext, useCallback, useContext, useEffect, useMemo, useState } from "react";
import dayjs from "dayjs";
import {
  formatMessage,
  getLocaleDefinition,
  LOCALE_REGISTRY,
  LOCALE_STORAGE_KEY,
  resolveInitialLocale,
  setActiveLocale,
} from "./registry";
import type { LocaleCode, LocaleDefinition, MessageKey, TranslationVars } from "./types";

export interface I18nContextValue {
  locale: LocaleCode;
  localeMeta: LocaleDefinition;
  supportedLocales: readonly LocaleDefinition[];
  setLocale: (code: LocaleCode) => void;
  t: (key: MessageKey, vars?: TranslationVars) => string;
}

const I18nContext = createContext<I18nContextValue | null>(null);

export const I18nProvider: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [locale, setLocaleState] = useState<LocaleCode>(resolveInitialLocale);

  const localeMeta = useMemo(() => getLocaleDefinition(locale), [locale]);

  useEffect(() => {
    setActiveLocale(localeMeta.code);
    dayjs.locale(localeMeta.dayjsLocale);
    document.documentElement.lang = localeMeta.code;
    document.documentElement.dir = localeMeta.dir ?? "ltr";
    document.title = formatMessage(localeMeta.code, "app.title");
  }, [localeMeta]);

  const setLocale = useCallback((next: LocaleCode) => {
    const resolved = getLocaleDefinition(next).code;
    setActiveLocale(resolved);
    setLocaleState(resolved);
    try {
      window.localStorage.setItem(LOCALE_STORAGE_KEY, resolved);
    } catch {
      // ignore storage errors
    }
  }, []);

  const t = useCallback(
    (key: MessageKey, vars?: TranslationVars) => formatMessage(locale, key, vars),
    [locale],
  );

  const value = useMemo<I18nContextValue>(
    () => ({
      locale,
      localeMeta,
      supportedLocales: LOCALE_REGISTRY,
      setLocale,
      t,
    }),
    [locale, localeMeta, setLocale, t],
  );

  return <I18nContext.Provider value={value}>{children}</I18nContext.Provider>;
};

export function useI18n(): I18nContextValue {
  const ctx = useContext(I18nContext);
  if (!ctx) {
    throw new Error("useI18n must be used within I18nProvider");
  }
  return ctx;
}
