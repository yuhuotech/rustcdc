import { useMemo, useState } from "react";
import {
  Check,
  Database,
  Minus,
  RotateCcw,
  Search,
} from "lucide-react";
import type { SiteContent } from "../data/content";
import {
  CONNECTORS,
  filterConnectors,
  type ConnectorCapability,
  type ConnectorCategory,
  type ConnectorEngine,
} from "../lib/connectors";
import type { Locale } from "../lib/i18n";

interface ConnectorsMatrixProps {
  content: SiteContent;
  locale: Locale;
}

const CATEGORIES: ConnectorCategory[] = [
  "all",
  "rdbms",
  "olap",
  "search-nosql",
  "mq-storage",
];

const CAPABILITIES: ConnectorCapability[] = [
  "all",
  "realtime",
  "autoCreate",
  "atomicSwap",
  "reconcile",
];

const ACCENT_RING: Record<ConnectorEngine["accent"], string> = {
  rust: "from-orange-500/80 to-amber-400/60",
  cyan: "from-sky-500/80 to-cyan-400/60",
  emerald: "from-emerald-500/80 to-teal-400/60",
  amber: "from-amber-500/80 to-orange-400/60",
};

function SupportBadge({
  active,
  label,
}: {
  active: boolean;
  label: string;
}) {
  return (
    <span
      className={`inline-flex items-center gap-1 rounded-md px-1.5 py-0.5 text-[10.5px] font-medium ${
        active
          ? "bg-[var(--accent-cyan-soft)] text-[var(--accent-cyan)]"
          : "bg-[var(--bg-subtle)] text-[var(--ink-muted)] opacity-65"
      }`}
    >
      {active ? (
        <Check className="h-3 w-3 shrink-0" />
      ) : (
        <Minus className="h-3 w-3 shrink-0" />
      )}
      <span>{label}</span>
    </span>
  );
}

export function ConnectorsMatrix({ content, locale }: ConnectorsMatrixProps) {
  const [category, setCategory] = useState<ConnectorCategory>("all");
  const [capability, setCapability] = useState<ConnectorCapability>("all");
  const [query, setQuery] = useState("");

  const filtered = useMemo(
    () => filterConnectors(CONNECTORS, { category, capability, query }, locale),
    [category, capability, query, locale],
  );

  const hasActiveFilter =
    category !== "all" || capability !== "all" || query.trim().length > 0;

  const resetFilters = () => {
    setCategory("all");
    setCapability("all");
    setQuery("");
  };

  const { engines } = content;

  return (
    <section
      id="engines"
      className="border-t border-[var(--border-hairline)] py-20 sm:py-24"
    >
      <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
        {/* Heading */}
        <div className="flex flex-col justify-between gap-6 lg:flex-row lg:items-end">
          <div className="max-w-3xl">
            <div className="font-mono-code inline-flex items-center gap-2 text-xs font-semibold uppercase tracking-widest text-[var(--accent-cyan)]">
              <Database className="h-3.5 w-3.5" />
              <span>{engines.eyebrow}</span>
            </div>
            <h2 className="font-display mt-3 text-3xl font-bold tracking-tight text-[var(--ink-primary)] sm:text-4xl">
              {engines.title}
            </h2>
            <p className="mt-3 text-base leading-relaxed text-[var(--ink-secondary)]">
              {engines.subtitle}
            </p>
          </div>

          <div
            data-testid="engines-count"
            className="font-mono-code shrink-0 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-3.5 py-2 text-xs font-medium text-[var(--ink-secondary)]"
          >
            {engines.showingCount(filtered.length, CONNECTORS.length)}
          </div>
        </div>

        {/* Filter Toolbar */}
        <div className="surface-card mt-8 rounded-2xl p-4 sm:p-5">
          <div className="flex flex-col gap-4 lg:flex-row lg:items-center lg:justify-between">
            {/* Category Tabs */}
            <div
              role="tablist"
              aria-label="Engine Categories"
              className="flex flex-wrap gap-1.5"
            >
              {CATEGORIES.map((cat) => {
                const active = category === cat;
                return (
                  <button
                    key={cat}
                    type="button"
                    role="tab"
                    aria-selected={active}
                    onClick={() => setCategory(cat)}
                    className={`rounded-lg px-3 py-1.5 text-xs font-semibold transition ${
                      active
                        ? "bg-[var(--ink-primary)] text-[var(--bg-canvas)] shadow-xs"
                        : "bg-[var(--bg-subtle)] text-[var(--ink-secondary)] hover:text-[var(--ink-primary)]"
                    }`}
                  >
                    {engines.categories[cat]}
                  </button>
                );
              })}
            </div>

            {/* Search Input */}
            <div className="relative w-full lg:max-w-xs">
              <Search className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-[var(--ink-muted)]" />
              <input
                type="search"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder={engines.searchPlaceholder}
                aria-label={engines.searchPlaceholder}
                className="w-full rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-subtle)] py-2 pl-9 pr-3 text-xs text-[var(--ink-primary)] placeholder:text-[var(--ink-muted)] focus:border-sky-500/60 focus:outline-none focus:ring-2 focus:ring-sky-500/20"
              />
            </div>
          </div>

          {/* Capability Chips */}
          <div className="mt-3 flex flex-wrap items-center justify-between gap-2 border-t border-[var(--border-hairline)] pt-3">
            <div className="flex flex-wrap items-center gap-1.5">
              {CAPABILITIES.map((cap) => {
                const active = capability === cap;
                return (
                  <button
                    key={cap}
                    type="button"
                    aria-pressed={active}
                    onClick={() => setCapability(cap)}
                    className={`rounded-full border px-3 py-1 text-[11px] font-semibold transition ${
                      active
                        ? "border-orange-500/60 bg-[var(--accent-rust-soft)] text-[var(--accent-rust)]"
                        : "border-[var(--border-hairline)] bg-transparent text-[var(--ink-secondary)] hover:border-[var(--border-strong)] hover:text-[var(--ink-primary)]"
                    }`}
                  >
                    {engines.capabilities[cap]}
                  </button>
                );
              })}
            </div>

            {hasActiveFilter && (
              <button
                type="button"
                onClick={resetFilters}
                className="inline-flex items-center gap-1 rounded-lg px-2.5 py-1 text-xs font-medium text-[var(--ink-secondary)] transition hover:bg-[var(--bg-subtle)] hover:text-[var(--ink-primary)]"
              >
                <RotateCcw className="h-3.5 w-3.5" />
                <span>{engines.resetFilters}</span>
              </button>
            )}
          </div>
        </div>

        {/* Engine Grid */}
        {filtered.length === 0 ? (
          <div className="surface-card mt-6 rounded-2xl p-10 text-center">
            <p className="text-sm text-[var(--ink-secondary)]">
              {engines.emptyState}
            </p>
            <button
              type="button"
              onClick={resetFilters}
              className="btn-forged mt-4 inline-flex items-center gap-1.5 rounded-lg px-4 py-2 text-xs font-semibold"
            >
              <RotateCcw className="h-3.5 w-3.5" />
              <span>{engines.resetFilters}</span>
            </button>
          </div>
        ) : (
          <div className="mt-6 grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
            {filtered.map((item) => (
              <article
                key={item.id}
                className="surface-card surface-card-interactive relative flex flex-col overflow-hidden rounded-2xl p-5"
              >
                <div
                  aria-hidden="true"
                  className={`absolute inset-x-0 top-0 h-[2px] bg-gradient-to-r ${ACCENT_RING[item.accent]}`}
                />

                {/* Header */}
                <div className="flex items-start justify-between gap-2">
                  <div>
                    <h3 className="font-display text-base font-bold text-[var(--ink-primary)]">
                      {item.name}
                    </h3>
                    <div className="font-mono-code mt-0.5 text-[11px] text-[var(--ink-muted)]">
                      {item.crateName}
                    </div>
                  </div>
                  <span className="shrink-0 rounded-md border border-[var(--border-hairline)] bg-[var(--bg-subtle)] px-2 py-0.5 font-mono-code text-[10px] font-semibold uppercase tracking-wide text-[var(--ink-secondary)]">
                    {item.typeBadge}
                  </span>
                </div>

                {/* Sync Protocol */}
                <div className="mt-3 inline-flex w-fit items-center rounded-lg bg-[var(--accent-rust-soft)] px-2.5 py-1 font-mono-code text-[11px] font-medium text-[var(--accent-rust)]">
                  {item.protocol[locale]}
                </div>

                {/* Highlights */}
                <p className="mt-3 flex-1 text-xs leading-relaxed text-[var(--ink-secondary)]">
                  {item.highlights[locale]}
                </p>

                {/* Capability Matrix */}
                <div className="mt-4 flex flex-wrap gap-1.5 border-t border-[var(--border-hairline)] pt-3">
                  <SupportBadge
                    active={item.offlineSource || item.offlineSink}
                    label={`${engines.legend.offline} ${item.offlineSource ? engines.legend.src : ""}${item.offlineSource && item.offlineSink ? "/" : ""}${item.offlineSink ? engines.legend.dst : ""}`}
                  />
                  <SupportBadge
                    active={item.realtimeSource || item.realtimeSink}
                    label={
                      item.realtimeSource || item.realtimeSink
                        ? `${engines.legend.realtime} ${item.realtimeSource ? engines.legend.src : ""}${item.realtimeSource && item.realtimeSink ? "/" : ""}${item.realtimeSink ? engines.legend.dst : ""}`
                        : engines.legend.realtime
                    }
                  />
                  <SupportBadge
                    active={item.autoCreateTable}
                    label={engines.legend.autoCreate}
                  />
                  <SupportBadge
                    active={item.atomicSwap}
                    label={engines.legend.atomicSwap}
                  />
                  <SupportBadge
                    active={item.reconcile}
                    label={
                      item.reconcileDetail
                        ? `${engines.legend.reconcile} (${item.reconcileDetail[locale]})`
                        : engines.legend.reconcile
                    }
                  />
                </div>
              </article>
            ))}
          </div>
        )}
      </div>
    </section>
  );
}
