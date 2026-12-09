import type { Locale as AntdLocale } from "antd/es/locale";
import type { MessageKey, Messages } from "./locales/zh-CN";

export type { MessageKey, Messages };

/**
 * Supported language codes.
 * To add a new language (e.g. "ja-JP", "zh-TW", "ko-KR"):
 *   1. Add the code to `LocaleCode` below.
 *   2. Create `src/i18n/locales/<code >.ts` implementing `Messages`.
 *   3. Register it in `LOCALE_REGISTRY` inside `src/i18n/registry.ts`.
 */
export type LocaleCode = "zh-CN" | "en-US";

export interface LocaleDefinition {
  /** BCP-47 language tag (persisted in localStorage & sent via Accept-Language). */
  code: LocaleCode;
  /** Native display name shown in the language dropdown (e.g. "简体中文", "English"). */
  label: string;
  /** Compact short label shown on the top-bar trigger button (e.g. "中文", "EN"). */
  shortLabel: string;
  /** Prefix list used to auto-match `navigator.languages` on first visit. */
  browserPrefixes: string[];
  /** Matching Ant Design locale pack. */
  antdLocale: AntdLocale;
  /** Matching dayjs locale key. */
  dayjsLocale: string;
  /** Text direction for future RTL locale support. */
  dir?: "ltr" | "rtl";
  /** Full translated message dictionary. */
  messages: Messages;
}

export type TranslationVars = Record<string, string | number | undefined>;
