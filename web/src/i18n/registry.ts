import antdEnUS from "antd/locale/en_US";
import antdZhCN from "antd/locale/zh_CN";
import "dayjs/locale/en";
import "dayjs/locale/zh-cn";
import { enUSMessages } from "./locales/en-US";
import { zhCNMessages } from "./locales/zh-CN";
import type { LocaleCode, LocaleDefinition, MessageKey, TranslationVars } from "./types";

export const LOCALE_STORAGE_KEY = "rustcdc_locale";
export const DEFAULT_LOCALE: LocaleCode = "zh-CN";

/**
 * Single declarative registry of all available UI languages.
 * Adding a new language here automatically enables it in the header selector,
 * browser-language detection, Ant Design ConfigProvider, dayjs, and Accept-Language.
 */
export const LOCALE_REGISTRY: readonly LocaleDefinition[] = [
  {
    code: "zh-CN",
    label: "简体中文",
    shortLabel: "中文",
    browserPrefixes: ["zh-cn", "zh-sg", "zh-hans", "zh"],
    antdLocale: antdZhCN,
    dayjsLocale: "zh-cn",
    dir: "ltr",
    messages: zhCNMessages,
  },
  {
    code: "en-US",
    label: "English",
    shortLabel: "EN",
    browserPrefixes: ["en"],
    antdLocale: antdEnUS,
    dayjsLocale: "en",
    dir: "ltr",
    messages: enUSMessages,
  },
];

export function findLocaleDefinition(code: string | null | undefined): LocaleDefinition | undefined {
  if (!code) return undefined;
  return LOCALE_REGISTRY.find((item) => item.code === code);
}

export function getLocaleDefinition(code: LocaleCode): LocaleDefinition {
  return findLocaleDefinition(code) ?? LOCALE_REGISTRY[0];
}

export function resolveInitialLocale(): LocaleCode {
  try {
    const saved = window.localStorage.getItem(LOCALE_STORAGE_KEY);
    const matchedSaved = findLocaleDefinition(saved);
    if (matchedSaved) return matchedSaved.code;
  } catch {
    // ignore storage errors
  }

  if (typeof navigator !== "undefined") {
    const candidates =
      Array.isArray(navigator.languages) && navigator.languages.length > 0
        ? navigator.languages
        : navigator.language
        ? [navigator.language]
        : [];
    for (const rawLang of candidates) {
      const lower = rawLang.toLowerCase();
      for (const def of LOCALE_REGISTRY) {
        if (def.code.toLowerCase() === lower) return def.code;
        if (def.browserPrefixes.some((prefix) => lower === prefix || lower.startsWith(`${prefix}-`))) {
          return def.code;
        }
      }
    }
  }

  return DEFAULT_LOCALE;
}

export function formatMessage(
  code: LocaleCode,
  key: MessageKey,
  vars?: TranslationVars,
): string {
  const def = getLocaleDefinition(code);
  const template = def.messages[key] ?? getLocaleDefinition(DEFAULT_LOCALE).messages[key] ?? key;
  if (!vars) return template;
  return template.replace(/\{(\w+)\}/g, (match, name: string) => {
    const val = vars[name];
    return val === undefined ? match : String(val);
  });
}

// Module-level snapshot so non-React utilities (e.g. API client) stay in sync.
let activeLocale: LocaleCode = resolveInitialLocale();

export function getActiveLocale(): LocaleCode {
  return activeLocale;
}

export function setActiveLocale(code: LocaleCode): void {
  activeLocale = code;
}

export function translate(key: MessageKey, vars?: TranslationVars): string {
  return formatMessage(activeLocale, key, vars);
}
