import {
  Activity,
  Check,
  CloudDownload,
  GitBranch,
  Layers,
  RefreshCw,
  Shield,
  Sliders,
} from "lucide-react";
import type { FeatureBentoCard, SiteContent } from "../data/content";

interface FeaturesBentoProps {
  content: SiteContent;
}

const CARD_ICONS: Record<string, typeof Activity> = {
  cdc: Activity,
  offline: RefreshCw,
  reconcile: Sliders,
  security: Shield,
  migration: CloudDownload,
  observability: GitBranch,
};

const ACCENT_STYLES: Record<
  FeatureBentoCard["accent"],
  { border: string; iconBg: string; eyebrow: string }
> = {
  rust: {
    border: "from-orange-500/80 via-amber-400/50 to-transparent",
    iconBg: "bg-[var(--accent-rust-soft)] text-[var(--accent-rust)]",
    eyebrow: "text-[var(--accent-rust)]",
  },
  cyan: {
    border: "from-sky-500/80 via-cyan-400/50 to-transparent",
    iconBg: "bg-[var(--accent-cyan-soft)] text-[var(--accent-cyan)]",
    eyebrow: "text-[var(--accent-cyan)]",
  },
  emerald: {
    border: "from-emerald-500/80 via-teal-400/50 to-transparent",
    iconBg: "bg-[var(--accent-emerald-soft)] text-[var(--accent-emerald)]",
    eyebrow: "text-[var(--accent-emerald)]",
  },
  amber: {
    border: "from-amber-500/80 via-orange-400/50 to-transparent",
    iconBg: "bg-[var(--accent-rust-soft)] text-[var(--accent-rust)]",
    eyebrow: "text-[var(--accent-rust)]",
  },
};

export function FeaturesBento({ content }: FeaturesBentoProps) {
  const { features } = content;

  return (
    <section
      id="features"
      className="border-t border-[var(--border-hairline)] py-20 sm:py-24"
    >
      <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
        <div className="max-w-3xl">
          <div className="font-mono-code inline-flex items-center gap-2 text-xs font-semibold uppercase tracking-widest text-[var(--accent-cyan)]">
            <Layers className="h-3.5 w-3.5" />
            <span>{features.eyebrow}</span>
          </div>
          <h2 className="font-display mt-3 text-3xl font-bold tracking-tight text-[var(--ink-primary)] sm:text-4xl">
            {features.title}
          </h2>
          <p className="mt-3 text-base leading-relaxed text-[var(--ink-secondary)]">
            {features.subtitle}
          </p>
        </div>

        {/* Asymmetric 6-Card Bento Grid */}
        <div className="mt-10 grid gap-5 md:grid-cols-6">
          {features.cards.map((card) => {
            const Icon = CARD_ICONS[card.id] ?? Activity;
            const style = ACCENT_STYLES[card.accent];
            const colSpan =
              card.span === "wide" ? "md:col-span-4" : "md:col-span-2";

            return (
              <article
                key={card.id}
                className={`surface-card surface-card-interactive relative flex flex-col overflow-hidden rounded-2xl p-6 ${colSpan}`}
              >
                <div
                  aria-hidden="true"
                  className={`absolute inset-x-0 top-0 h-[2px] bg-gradient-to-r ${style.border}`}
                />

                <div className="flex items-center justify-between gap-3">
                  <span
                    className={`font-mono-code text-[11px] font-semibold uppercase tracking-wider ${style.eyebrow}`}
                  >
                    {card.eyebrow}
                  </span>
                  <div
                    className={`flex h-9 w-9 shrink-0 items-center justify-center rounded-xl ${style.iconBg}`}
                  >
                    <Icon className="h-4 w-4" />
                  </div>
                </div>

                <h3 className="font-display mt-4 text-xl font-bold tracking-tight text-[var(--ink-primary)]">
                  {card.title}
                </h3>

                <p className="mt-2.5 flex-1 text-sm leading-relaxed text-[var(--ink-secondary)]">
                  {card.description}
                </p>

                <ul className="mt-5 space-y-2 border-t border-[var(--border-hairline)] pt-4">
                  {card.highlights.map((item) => (
                    <li
                      key={item}
                      className="flex items-center gap-2 text-xs font-medium text-[var(--ink-primary)]"
                    >
                      <Check className="h-3.5 w-3.5 shrink-0 text-[var(--accent-cyan)]" />
                      <span>{item}</span>
                    </li>
                  ))}
                </ul>
              </article>
            );
          })}
        </div>
      </div>
    </section>
  );
}
