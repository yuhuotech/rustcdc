import { useState } from "react";
import {
  ArrowUpRight,
  Github,
  Languages,
  Menu,
  Monitor,
  Moon,
  Sun,
  X,
} from "lucide-react";
import type { SiteContent } from "../data/content";
import type { Locale } from "../lib/i18n";
import type { ReleaseInfo } from "../lib/release";
import { nextThemeMode, type ThemeMode } from "../lib/theme";
import { BrandMark } from "./BrandMark";

interface NavbarProps {
  content: SiteContent;
  locale: Locale;
  onToggleLocale: () => void;
  themeMode: ThemeMode;
  onCycleThemeMode: () => void;
  release: ReleaseInfo;
}

const THEME_ICONS: Record<ThemeMode, typeof Monitor> = {
  auto: Monitor,
  light: Sun,
  dark: Moon,
};

export function Navbar({
  content,
  locale,
  onToggleLocale,
  themeMode,
  onCycleThemeMode,
  release,
}: NavbarProps) {
  const [mobileOpen, setMobileOpen] = useState(false);

  const ThemeIcon = THEME_ICONS[themeMode];
  const currentThemeLabel = content.themeLabels[themeMode];
  const nextThemeLabel = content.themeLabels[nextThemeMode(themeMode)];
  const themeButtonTitle =
    locale === "zh"
      ? `外观：${currentThemeLabel}（点击切换为${nextThemeLabel}）`
      : `Theme: ${currentThemeLabel} (click for ${nextThemeLabel})`;
  const langButtonTitle =
    locale === "zh" ? "Switch to English" : "切换为中文";

  return (
    <header className="surface-glass sticky top-0 z-50">
      <div className="mx-auto flex h-16 max-w-7xl items-center justify-between gap-4 px-4 sm:px-6 lg:px-8">
        <BrandMark
          size={34}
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

        {/* Compact Single-Button Controls */}
        <div className="flex items-center gap-2">
          {/* Single Language Toggle Button */}
          <button
            type="button"
            onClick={onToggleLocale}
            title={langButtonTitle}
            aria-label={content.langAriaLabel}
            data-testid="locale-toggle"
            className="inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-2.5 text-xs font-semibold text-[var(--ink-primary)] transition hover:border-[var(--border-strong)] hover:bg-[var(--bg-subtle)]"
          >
            <Languages className="h-3.5 w-3.5 text-[var(--accent-cyan)]" />
            <span>{locale === "zh" ? "中文" : "EN"}</span>
          </button>

          {/* Single Theme Mode Cycle Button (Auto -> Light -> Dark) */}
          <button
            type="button"
            onClick={onCycleThemeMode}
            title={themeButtonTitle}
            aria-label={`${content.themeLabels.ariaLabel}: ${currentThemeLabel}`}
            data-testid="theme-toggle"
            className="inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-2.5 text-xs font-semibold text-[var(--ink-primary)] transition hover:border-[var(--border-strong)] hover:bg-[var(--bg-subtle)]"
          >
            <ThemeIcon className="h-3.5 w-3.5 text-[var(--accent-rust)]" />
            <span className="hidden sm:inline">{currentThemeLabel}</span>
          </button>

          {/* GitHub */}
          <a
            href="https://github.com/yuhuotech/rustcdc"
            target="_blank"
            rel="noreferrer"
            className="hidden h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-3 text-xs font-semibold text-[var(--ink-primary)] transition hover:border-[var(--border-strong)] hover:bg-[var(--bg-subtle)] sm:inline-flex"
          >
            <Github className="h-3.5 w-3.5" />
            <span>{content.githubLabel}</span>
          </a>

          {/* Primary CTA */}
          <a
            href="#quickstart"
            className="btn-forged hidden h-8 items-center gap-1 rounded-lg px-3.5 text-xs font-semibold md:inline-flex"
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
            className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-[var(--border-hairline)] bg-[var(--bg-elevated)] text-[var(--ink-primary)] lg:hidden"
          >
            {mobileOpen ? (
              <X className="h-4 w-4" />
            ) : (
              <Menu className="h-4 w-4" />
            )}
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

          <div className="mt-4 flex items-center gap-2 border-t border-[var(--border-hairline)] pt-4">
            <a
              href="https://github.com/yuhuotech/rustcdc"
              target="_blank"
              rel="noreferrer"
              className="inline-flex h-8 items-center gap-1.5 rounded-lg border border-[var(--border-hairline)] px-3 text-xs font-semibold text-[var(--ink-primary)]"
            >
              <Github className="h-3.5 w-3.5" />
              <span>{content.githubLabel}</span>
            </a>
            <a
              href="#quickstart"
              onClick={() => setMobileOpen(false)}
              className="btn-forged inline-flex h-8 items-center gap-1 rounded-lg px-3.5 text-xs font-semibold"
            >
              <span>{content.navCta}</span>
              <ArrowUpRight className="h-3.5 w-3.5" />
            </a>
          </div>
        </div>
      )}
    </header>
  );
}
