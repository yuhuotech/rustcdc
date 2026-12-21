import { useState } from "react";
import {
  ArrowUpRight,
  Check,
  Copy,
  Download,
  Terminal,
} from "lucide-react";
import { RELEASE_TARGETS, type SiteContent } from "../data/content";
import {
  buildDownloadUrl,
  formatReleaseArchiveName,
  type ReleaseInfo,
} from "../lib/release";

interface QuickStartSectionProps {
  content: SiteContent;
  release: ReleaseInfo;
}

export function QuickStartSection({
  content,
  release,
}: QuickStartSectionProps) {
  const [activeTabId, setActiveTabId] = useState(content.quickstart.tabs[0].id);
  const [copied, setCopied] = useState(false);

  const { quickstart } = content;
  const activeTab =
    quickstart.tabs.find((tab) => tab.id === activeTabId) ?? quickstart.tabs[0];

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(activeTab.code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 2000);
    } catch {
      setCopied(false);
    }
  };

  return (
    <section
      id="quickstart"
      className="border-t border-[var(--border-hairline)] py-20 sm:py-24"
    >
      <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
        <div className="max-w-3xl">
          <div className="font-mono-code inline-flex items-center gap-2 text-xs font-semibold uppercase tracking-widest text-[var(--accent-rust)]">
            <Terminal className="h-3.5 w-3.5" />
            <span>{quickstart.eyebrow}</span>
          </div>
          <h2 className="font-display mt-3 text-3xl font-bold tracking-tight text-[var(--ink-primary)] sm:text-4xl">
            {quickstart.title}
          </h2>
          <p className="mt-3 text-base leading-relaxed text-[var(--ink-secondary)]">
            {quickstart.subtitle}
          </p>
        </div>

        {/* Tabbed Terminal Block */}
        <div className="mt-10 overflow-hidden rounded-2xl border border-[var(--border-hairline)] bg-[var(--bg-code)] shadow-xl">
          {/* Terminal Top Bar */}
          <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 bg-[var(--bg-code-bar)] px-4 py-3">
            <div className="flex flex-wrap items-center gap-1.5" role="tablist">
              {quickstart.tabs.map((tab) => {
                const selected = tab.id === activeTab.id;
                return (
                  <button
                    key={tab.id}
                    type="button"
                    role="tab"
                    aria-selected={selected}
                    onClick={() => {
                      setActiveTabId(tab.id);
                      setCopied(false);
                    }}
                    className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 text-xs font-semibold transition ${
                      selected
                        ? "bg-slate-800 text-white shadow-xs ring-1 ring-sky-500/40"
                        : "text-slate-400 hover:bg-slate-800/50 hover:text-slate-200"
                    }`}
                  >
                    <span>{tab.label}</span>
                    <span
                      className={`hidden rounded px-1.5 py-0.5 text-[10px] sm:inline ${
                        selected
                          ? "bg-orange-500/20 text-orange-300"
                          : "bg-slate-800 text-slate-400"
                      }`}
                    >
                      {tab.badge}
                    </span>
                  </button>
                );
              })}
            </div>

            <button
              type="button"
              onClick={handleCopy}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800/90 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:border-sky-400/60 hover:text-white"
            >
              {copied ? (
                <>
                  <Check className="h-3.5 w-3.5 text-emerald-400" />
                  <span className="text-emerald-300">
                    {quickstart.copiedButton}
                  </span>
                </>
              ) : (
                <>
                  <Copy className="h-3.5 w-3.5" />
                  <span>{quickstart.copyButton}</span>
                </>
              )}
            </button>
          </div>

          {/* Contextual Hint */}
          <div className="border-b border-slate-800/80 px-5 py-3 text-xs leading-relaxed text-slate-400">
            {activeTab.description}
          </div>

          {/* Code Body */}
          <pre className="code-scroll overflow-x-auto p-5 text-[12.5px] leading-6 text-slate-200">
            <code className="font-mono-code">{activeTab.code}</code>
          </pre>
        </div>

        {/* Dynamic Prebuilt Release Binaries Panel */}
        <div className="surface-card mt-8 rounded-2xl p-6">
          <div className="flex flex-col justify-between gap-4 sm:flex-row sm:items-center">
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <h3 className="font-display text-lg font-bold text-[var(--ink-primary)]">
                  {quickstart.releasesTitle}
                </h3>
                <span
                  data-testid="releases-version-tag"
                  className="font-mono-code rounded-full bg-[var(--accent-rust-soft)] px-2.5 py-0.5 text-xs font-semibold text-[var(--accent-rust)]"
                >
                  {release.version ?? content.releaseBadgeFallback}
                </span>
              </div>
              <p className="mt-1 text-xs leading-relaxed text-[var(--ink-secondary)]">
                {quickstart.releasesSubtitle}
              </p>
            </div>

            <a
              href={release.url}
              target="_blank"
              rel="noreferrer"
              className="inline-flex shrink-0 items-center gap-1.5 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-subtle)] px-3.5 py-2 text-xs font-semibold text-[var(--ink-primary)] transition hover:border-sky-500/50 hover:text-[var(--accent-cyan)]"
            >
              <span>{quickstart.viewAllReleases}</span>
              <ArrowUpRight className="h-3.5 w-3.5" />
            </a>
          </div>

          <div className="mt-5 grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
            {RELEASE_TARGETS.map((item) => {
              const fileName = formatReleaseArchiveName(
                release.version,
                item.target,
                item.archive,
              );
              const downloadHref = buildDownloadUrl(
                release.version,
                item.target,
                item.archive,
              );
              return (
                <a
                  key={item.target}
                  href={downloadHref}
                  target="_blank"
                  rel="noreferrer"
                  className="group flex flex-col justify-between rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-subtle)]/70 p-3.5 transition hover:border-sky-500/50 hover:bg-[var(--bg-elevated)]"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-xs font-bold text-[var(--ink-primary)]">
                      {item.os}
                    </span>
                    <Download className="h-3.5 w-3.5 text-[var(--ink-muted)] transition group-hover:text-[var(--accent-cyan)]" />
                  </div>
                  <div className="mt-0.5 text-[11px] text-[var(--ink-secondary)]">
                    {item.arch}
                  </div>
                  <div className="font-mono-code mt-2.5 truncate text-[10px] text-[var(--ink-muted)] group-hover:text-[var(--ink-primary)]">
                    {fileName}
                  </div>
                </a>
              );
            })}
          </div>

          <div className="font-mono-code mt-4 text-[11px] text-[var(--ink-muted)]">
            {quickstart.verifyChecksumHint}
          </div>
        </div>
      </div>
    </section>
  );
}
