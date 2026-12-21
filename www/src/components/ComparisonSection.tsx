import { CheckCircle2, Cpu, ShieldAlert, Sparkles } from "lucide-react";
import type { SiteContent } from "../data/content";

interface ComparisonSectionProps {
  content: SiteContent;
}

export function ComparisonSection({ content }: ComparisonSectionProps) {
  const { compare } = content;

  return (
    <section
      id="compare"
      className="border-t border-[var(--border-hairline)] py-20 sm:py-24"
    >
      <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
        {/* Section Heading */}
        <div className="max-w-3xl">
          <div className="font-mono-code inline-flex items-center gap-2 text-xs font-semibold uppercase tracking-widest text-[var(--accent-rust)]">
            <Sparkles className="h-3.5 w-3.5" />
            <span>{compare.eyebrow}</span>
          </div>
          <h2 className="font-display mt-3 text-3xl font-bold tracking-tight text-[var(--ink-primary)] sm:text-4xl">
            {compare.title}
          </h2>
          <p className="mt-3 text-base leading-relaxed text-[var(--ink-secondary)]">
            {compare.subtitle}
          </p>
        </div>

        {/* Visual Memory & Isolation Highlight Cards */}
        <div className="mt-10 grid gap-5 lg:grid-cols-2">
          {/* RAM Footprint Visual Bar */}
          <div className="surface-card rounded-2xl p-6">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2 text-sm font-semibold text-[var(--ink-primary)]">
                <Cpu className="h-4 w-4 text-[var(--accent-rust)]" />
                <span>{compare.ramBarTitle}</span>
              </div>
              <span className="font-mono-code rounded-full bg-[var(--accent-emerald-soft)] px-2.5 py-0.5 text-xs font-semibold text-[var(--accent-emerald)]">
                {compare.ramSavingTag}
              </span>
            </div>

            <div className="mt-6 space-y-5">
              <div>
                <div className="mb-1.5 flex items-center justify-between text-xs text-[var(--ink-secondary)]">
                  <span>{compare.ramLegacyLabel}</span>
                  <span className="font-mono-code tabular-nums text-[var(--ink-muted)]">
                    ~2,400+ MB
                  </span>
                </div>
                <div className="h-3 w-full overflow-hidden rounded-full bg-[var(--bg-subtle)]">
                  <div className="h-full w-full rounded-full bg-gradient-to-r from-slate-400 to-slate-500 dark:from-slate-600 dark:to-slate-500" />
                </div>
              </div>

              <div>
                <div className="mb-1.5 flex items-center justify-between text-xs font-semibold text-[var(--ink-primary)]">
                  <span>{compare.ramRustcdcLabel}</span>
                  <span className="font-mono-code tabular-nums text-[var(--accent-rust)]">
                    &lt; 60 MB
                  </span>
                </div>
                <div className="h-3 w-full overflow-hidden rounded-full bg-[var(--bg-subtle)]">
                  <div className="h-full w-[4.5%] min-w-[20px] rounded-full bg-gradient-to-r from-orange-500 to-sky-400 shadow-[0_0_12px_rgba(249,115,22,0.55)]" />
                </div>
              </div>
            </div>
          </div>

          {/* Process Isolation Visual */}
          <div className="surface-card rounded-2xl p-6">
            <div className="flex items-center gap-2 text-sm font-semibold text-[var(--ink-primary)]">
              <ShieldAlert className="h-4 w-4 text-[var(--accent-cyan)]" />
              <span>{compare.workerBarTitle}</span>
            </div>

            <div className="mt-5 grid gap-3 sm:grid-cols-2">
              <div className="rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-subtle)] p-4">
                <div className="text-[11px] font-semibold uppercase tracking-wider text-[var(--ink-muted)]">
                  {compare.legacyTitle}
                </div>
                <p className="mt-2 text-xs leading-relaxed text-[var(--ink-secondary)]">
                  {compare.workerLegacyLabel}
                </p>
                <div className="mt-3 flex gap-1.5">
                  <span className="rounded bg-rose-500/15 px-2 py-0.5 font-mono-code text-[10px] font-semibold text-rose-500">
                    Shared JVM
                  </span>
                  <span className="rounded bg-amber-500/15 px-2 py-0.5 font-mono-code text-[10px] font-semibold text-amber-600 dark:text-amber-400">
                    STW GC
                  </span>
                </div>
              </div>

              <div className="rounded-xl border border-sky-500/35 bg-[var(--accent-cyan-soft)] p-4">
                <div className="text-[11px] font-semibold uppercase tracking-wider text-[var(--accent-cyan)]">
                  {compare.rustcdcTitle}
                </div>
                <p className="mt-2 text-xs leading-relaxed text-[var(--ink-primary)]">
                  {compare.workerRustcdcLabel}
                </p>
                <div className="mt-3 flex gap-1.5">
                  <span className="rounded bg-[var(--bg-elevated)] px-2 py-0.5 font-mono-code text-[10px] font-semibold text-[var(--accent-rust)]">
                    PID Isolated
                  </span>
                  <span className="rounded bg-[var(--bg-elevated)] px-2 py-0.5 font-mono-code text-[10px] font-semibold text-[var(--accent-emerald)]">
                    Zero GC
                  </span>
                </div>
              </div>
            </div>
          </div>
        </div>

        {/* Detailed Comparison Table */}
        <div className="surface-card mt-8 overflow-hidden rounded-2xl">
          <div className="overflow-x-auto">
            <table className="w-full min-w-[680px] border-collapse text-left text-sm">
              <thead>
                <tr className="border-b border-[var(--border-hairline)] bg-[var(--bg-subtle)]/80">
                  <th className="px-6 py-4 text-xs font-semibold uppercase tracking-wider text-[var(--ink-muted)]">
                    {compare.headers.dimension}
                  </th>
                  <th className="px-6 py-4 text-xs font-semibold uppercase tracking-wider text-[var(--ink-muted)]">
                    {compare.headers.legacy}
                  </th>
                  <th className="px-6 py-4 text-xs font-semibold uppercase tracking-wider text-[var(--accent-rust)]">
                    {compare.headers.rustcdc}
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[var(--border-hairline)]">
                {compare.rows.map((row) => (
                  <tr
                    key={row.dimension}
                    className="transition hover:bg-[var(--bg-subtle)]/40"
                  >
                    <td className="px-6 py-4 font-semibold text-[var(--ink-primary)]">
                      {row.dimension}
                    </td>
                    <td className="px-6 py-4 text-[var(--ink-secondary)]">
                      {row.legacy}
                    </td>
                    <td className="px-6 py-4 font-medium text-[var(--ink-primary)]">
                      <div className="flex items-start gap-2">
                        <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-[var(--accent-cyan)]" />
                        <span>{row.rustcdc}</span>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </section>
  );
}
