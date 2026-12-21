import { useState } from "react";
import {
  ArrowUpRight,
  Github,
  Menu,
  Monitor,
  Moon,
  Sun,
  X,
} from "lucide-react";
import type { SiteContent } from "../data/content";
import type { Locale } from "../lib/i18n";
import type { ReleaseInfo } from "../lib/release";
import type { ThemeMode } from "../lib/theme";
import { BrandMark } from "./BrandMark";

interface NavbarProps {
  content: SiteContent;
  locale: Locale;
  onLocaleChange: (locale: Locale) => void;
  themeMode: ThemeMode;
  onThemeModeChange: (mode: ThemeMode) => void;
  release: ReleaseInfo;
}

const THEME_OPTIONS: Array<{
  mode: ThemeMode;
  icon: typeof Monitor;
}> = [
  { mode: "auto", icon: Monitor },
  { mode: "light", icon: Sun },
  { mode: "dark", icon: Moon },
];

export function Navbar({
  content,
  locale,
  onLocaleChange,
  themeMode,
  onThemeModeChange,
  release,
}: NavbarProps) {
  const [mobileOpen, setMobileOpen] = useState(false);

  return (
    <header className="surface-glass sticky top-0 z-50">
      <div className="mx-auto flex h-16 max-w-7xl items-center justify-between gap-4 px-4 sm:px-6 lg:px-8">
        <BrandMark
          size={32}
          homeHref="#top"
          version={release.version}
          versionUrl={release.url}
        />

        {/* Desktop Nav */}
        <nav
          aria-label="Primary Navigation"
          className="hidden items-center gap-1 lg:flex"
        >
          {content.nav.map((item) => (
            <a
              key={item.href}
              href={item.href}
              className="rounded-lg px-3 py-1.5 text-sm font-medium text-[var(--ink-secondary)] transition hover:bg-[var(--bg-subtle)] hover:text-[var(--ink-primary)]"
            >
              {item.label}
            </a>
          ))}
        </nav>

        {/* Controls */}
        <div className="flex items-center gap-2">
          {/* Language Switch */}
          <div
            role="group"
            aria-label={content.langAriaLabel}
            className="inline-flex items-center rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-subtle)] p-0.5 text-xs font-semibold"
          >
            <button
              type="button"
              onClick={() => onLocaleChange("zh")}
              aria-pressed={locale === "zh"}
              className={`rounded-md px-2 py-1 transition ${
                locale === "zh"
                  ? "bg-[var(--bg-elevated)] text-[var(--ink-primary)] shadow-xs"
                  : "text-[var(--ink-muted)] hover:text-[var(--ink-primary)]"
              }`}
            >
              中
            </button>
            <button
              type="button"
              onClick={() => onLocaleChange("en")}
              aria-pressed={locale === "en"}
              className={`rounded-md px-2 py-1 transition ${
                locale === "en"
                  ? "bg-[var(--bg-elevated)] text-[var(--ink-primary)] shadow-xs"
                  : "text-[var(--ink-muted)] hover:text-[var(--ink-primary)]"
              }`}
            >
              EN
            </button>
          </div>

          {/* 3-State Theme Switch (Auto / Light / Dark) */}
          <div
            role="group"
            aria-label={content.themeLabels.ariaLabel}
            className="hidden items-center rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-subtle)] p-0.5 sm:inline-flex"
          >
            {THEME_OPTIONS.map(({ mode, icon: Icon }) => {
              const active = themeMode === mode;
              const label = content.themeLabels[mode];
              return (
                <button
                  key={mode}
                  type="button"
                  onClick={() => onThemeModeChange(mode)}
                  aria-pressed={active}
                  title={label}
                  aria-label={label}
                  className={`inline-flex items-center gap-1 rounded-md px-2 py-1 text-xs font-medium transition ${
                    active
                      ? "bg-[var(--bg-elevated)] text-[var(--ink-primary)] shadow-xs"
                      : "text-[var(--ink-muted)] hover:text-[var(--ink-primary)]"
                  }`}
                >
                  <Icon className="h-3.5 w-3.5" />
                  <span className="hidden xl:inline">{label}</span>
                </button>
              );
            })}
          </div>

          {/* GitHub */}
          <a
            href="https://github.com/yuhuotech/rustcdc"
            target="_blank"
            rel="noreferrer"
            className="hidden items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-3 py-1.5 text-xs font-semibold text-[var(--ink-primary)] transition hover:border-[var(--border-strong)] sm:inline-flex"
          >
            <Github className="h-3.5 w-3.5" />
            <span>{content.githubLabel}</span>
          </a>

          {/* Primary CTA */}
          <a
            href="#quickstart"
            className="btn-forged hidden items-center gap-1 rounded-lg px-3.5 py-1.5 text-xs font-semibold md:inline-flex"
          >
            <span>{content.navCta}</span>
            <ArrowUpRight className="h-3.5 w-3.5" />
          </a>

          {/* Mobile Drawer Trigger */}
          <button
            type="button"
            aria-label={mobileOpen ? "Close menu" : "Open menu"}
            aria-expanded={mobileOpen}
            onClick={() => setMobileOpen((prev) => !prev)}
            className="inline-flex h-9 w-9 items-center justify-center rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] text-[var(--ink-primary)] lg:hidden"
          >
            {mobileOpen ? <X className="h-4 w-4" /> : <Menu className="h-4 w-4" />}
          </button>
        </div>
      </div>

      {/* Mobile Dropdown */}
      {mobileOpen && (
        <div className="border-t border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-4 pb-5 pt-3 lg:hidden">
          <nav className="flex flex-col gap-1">
            {content.nav.map((item) => (
              <a
                key={item.href}
                href={item.href}
                onClick={() => setMobileOpen(false)}
                className="rounded-lg px-3 py-2 text-sm font-medium text-[var(--ink-secondary)] hover:bg-[var(--bg-subtle)] hover:text-[var(--ink-primary)]"
              >
                {item.label}
              </a>
            ))}
          </nav>

          <div className="mt-4 flex flex-wrap items-center justify-between gap-3 border-t border-[var(--border-hairline)] pt-4">
            <div
              role="group"
              aria-label={content.themeLabels.ariaLabel}
              className="inline-flex items-center rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-subtle)] p-0.5"
            >
              {THEME_OPTIONS.map(({ mode, icon: Icon }) => {
                const active = themeMode === mode;
                const label = content.themeLabels[mode];
                return (
                  <button
                    key={mode}
                    type="button"
                    onClick={() => onThemeModeChange(mode)}
                    aria-pressed={active}
                    className={`inline-flex items-center gap-1 rounded-md px-2.5 py-1 text-xs font-medium transition ${
                      active
                        ? "bg-[var(--bg-elevated)] text-[var(--ink-primary)] shadow-xs"
                        : "text-[var(--ink-muted)]"
                    }`}
                  >
                    <Icon className="h-3.5 w-3.5" />
                    <span>{label}</span>
                  </button>
                );
              })}
            </div>

            <a
              href="https://github.com/yuhuotech/rustcdc"
              target="_blank"
              rel="noreferrer"
              className="inline-flex items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] px-3 py-1.5 text-xs font-semibold text-[var(--ink-primary)]"
            >
              <Github className="h-3.5 w-3.5" />
              <span>{content.githubLabel}</span>
            </a>
          </div>
        </div>
      )}
    </header>
  );
}
