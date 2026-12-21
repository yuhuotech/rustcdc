import { useState } from "react";
import {
  ArrowRight,
  Check,
  Copy,
  Cpu,
  Database,
  Github,
  Layers,
  ShieldCheck,
  Terminal,
  Zap,
} from "lucide-react";
import type { SiteContent } from "../data/content";
import type { ReleaseInfo } from "../lib/release";
import { BrandMark } from "./BrandMark";

interface HeroPipelineProps {
  content: SiteContent;
  release: ReleaseInfo;
}

const LAUNCH_CMD = "./rustcdc server --listen 0.0.0.0:6081";

export function HeroPipeline({ content, release }: HeroPipelineProps) {
  const [sourceIndex, setSourceIndex] = useState(0);
  const [sinkIndex, setSinkIndex] = useState(0);
  const [copiedCmd, setCopiedCmd] = useState(false);

  const activeSource = content.pipeline.sources[sourceIndex];
  const activeSink = content.pipeline.sinks[sinkIndex];

  const handleCopyLaunch = async () => {
    try {
      await navigator.clipboard.writeText(LAUNCH_CMD);
      setCopiedCmd(true);
      window.setTimeout(() => setCopiedCmd(false), 2000);
    } catch {
      setCopiedCmd(false);
    }
  };

  return (
    <section
      id="top"
      className="relative overflow-hidden pb-20 pt-12 sm:pb-24 sm:pt-16 lg:pb-28 lg:pt-20"
    >
      {/* Atmospheric Dual-Pole Glow + Blueprint Grid */}
      <div
        aria-hidden="true"
        className="pointer-events-none absolute inset-0 overflow-hidden"
      >
        <div className="blueprint-grid absolute inset-0 opacity-90" />
        <div
          className="absolute -left-24 -top-24 h-[440px] w-[440px] rounded-full blur-[120px] opacity-25 dark:opacity-20"
          style={{
            background:
              "radial-gradient(circle, #f97316 0%, rgba(249,115,22,0) 70%)",
          }}
        />
        <div
          className="absolute -right-24 top-12 h-[480px] w-[480px] rounded-full blur-[130px] opacity-25 dark:opacity-22"
          style={{
            background:
              "radial-gradient(circle, #0ea5e9 0%, rgba(14,165,233,0) 70%)",
          }}
        />
      </div>

      <div className="relative mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
        <div className="grid items-center gap-12 lg:grid-cols-12 lg:gap-10">
          {/* Editorial Left Column */}
          <div className="lg:col-span-6">
            {/* Dynamic Release Eyebrow Pill */}
            <a
              href={release.url}
              target="_blank"
              rel="noreferrer"
              data-testid="hero-release-pill"
              className="group mb-6 inline-flex items-center gap-2 rounded-full border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-3 py-1.5 text-xs font-medium text-[var(--ink-secondary)] shadow-xs transition hover:border-orange-500/40"
            >
              <span className="relative flex h-2 w-2">
                <span className="animate-beacon absolute inline-flex h-full w-full rounded-full bg-orange-500 opacity-75" />
                <span className="relative inline-flex h-2 w-2 rounded-full bg-orange-500" />
              </span>
              <span className="font-mono-code font-semibold text-[var(--accent-rust)]">
                {release.version ?? content.releaseBadgeFallback}
              </span>
              <span className="h-3 w-px bg-[var(--border-strong)]" />
              <span className="font-semibold text-[var(--ink-primary)]">
                {content.hero.eyebrowTag}
              </span>
              <span className="hidden text-[var(--ink-muted)] sm:inline">
                · {content.hero.eyebrowSuffix}
              </span>
              <ArrowRight className="h-3 w-3 text-[var(--ink-muted)] transition-transform group-hover:translate-x-0.5" />
            </a>

            <h1 className="font-display text-4xl font-bold leading-[1.08] tracking-tight text-[var(--ink-primary)] sm:text-5xl lg:text-[3.4rem]">
              <span className="block">{content.hero.headlineLine1}</span>
              <span className="text-brand-gradient mt-1 block">
                {content.hero.headlineLine2}
              </span>
            </h1>

            <p className="mt-5 max-w-xl text-base leading-relaxed text-[var(--ink-secondary)] sm:text-lg">
              {content.hero.description}
            </p>

            {/* Primary & Secondary Actions */}
            <div className="mt-7 flex flex-wrap items-center gap-3">
              <a
                href="#quickstart"
                className="btn-forged inline-flex items-center gap-2 rounded-xl px-5 py-3 text-sm font-semibold"
              >
                <Zap className="h-4 w-4" />
                <span>{content.hero.primaryCta}</span>
                <ArrowRight className="h-4 w-4" />
              </a>

              <a
                href="https://github.com/yuhuotech/rustcdc"
                target="_blank"
                rel="noreferrer"
                className="surface-card inline-flex items-center gap-2 rounded-xl px-5 py-3 text-sm font-semibold text-[var(--ink-primary)] hover:border-[var(--border-strong)]"
              >
                <Github className="h-4 w-4" />
                <span>{content.hero.secondaryCta}</span>
              </a>
            </div>

            {/* Copyable Zero-Flag Launch Bar */}
            <div className="mt-5 max-w-lg">
              <div className="flex items-center justify-between gap-2 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-code)] px-3.5 py-2.5 text-slate-200 shadow-sm">
                <div className="flex min-w-0 items-center gap-2.5 overflow-hidden">
                  <Terminal className="h-4 w-4 shrink-0 text-orange-400" />
                  <code className="font-mono-code truncate text-xs sm:text-[13px]">
                    <span className="text-slate-500">$ </span>
                    {LAUNCH_CMD}
                  </code>
                </div>
                <button
                  type="button"
                  onClick={handleCopyLaunch}
                  aria-label={content.hero.copyPrompt}
                  className="inline-flex shrink-0 items-center gap-1 rounded-md border border-slate-700/80 bg-slate-800/80 px-2.5 py-1 text-[11px] font-medium text-slate-200 transition hover:border-sky-400/60 hover:text-white"
                >
                  {copiedCmd ? (
                    <>
                      <Check className="h-3.5 w-3.5 text-emerald-400" />
                      <span className="text-emerald-300">
                        {content.hero.copiedLabel}
                      </span>
                    </>
                  ) : (
                    <>
                      <Copy className="h-3.5 w-3.5" />
                      <span>Copy</span>
                    </>
                  )}
                </button>
              </div>
            </div>
          </div>

          {/* Interactive Live CDC Pipeline Console (Right Column) */}
          <div className="lg:col-span-6">
            <div className="surface-card relative overflow-hidden rounded-2xl p-5 sm:p-6">
              {/* Top Specular Accent Bar */}
              <div
                aria-hidden="true"
                className="absolute inset-x-0 top-0 h-[2px] bg-gradient-to-r from-orange-500 via-sky-400 to-cyan-400"
              />

              {/* Console Header */}
              <div className="flex items-center justify-between gap-3 border-b border-[var(--border-hairline)] pb-4">
                <div className="flex items-center gap-2">
                  <Layers className="h-4 w-4 text-[var(--accent-cyan)]" />
                  <span className="text-xs font-semibold uppercase tracking-wider text-[var(--ink-primary)]">
                    {content.pipeline.title}
                  </span>
                </div>
                <div className="inline-flex items-center gap-1.5 rounded-full bg-[var(--accent-emerald-soft)] px-2.5 py-0.5 text-[11px] font-semibold text-[var(--accent-emerald)]">
                  <span className="animate-beacon h-1.5 w-1.5 rounded-full bg-current" />
                  <span>{content.pipeline.statusLive}</span>
                </div>
              </div>

              {/* Interactive Source Switcher */}
              <div className="mt-4">
                <div className="mb-2 flex items-center justify-between text-[11px] font-semibold uppercase tracking-wider text-[var(--ink-muted)]">
                  <span>{content.pipeline.sourceLabel}</span>
                  <span className="font-mono-code text-[var(--accent-rust)]">
                    {activeSource.protocol}
                  </span>
                </div>
                <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
                  {content.pipeline.sources.map((src, idx) => {
                    const selected = idx === sourceIndex;
                    return (
                      <button
                        key={src.id}
                        type="button"
                        onClick={() => setSourceIndex(idx)}
                        aria-pressed={selected}
                        className={`rounded-xl border px-2.5 py-2 text-left text-xs font-semibold transition ${
                          selected
                            ? "border-orange-500/70 bg-[var(--accent-rust-soft)] text-[var(--ink-primary)] shadow-xs"
                            : "border-[var(--border-hairline)] bg-[var(--bg-subtle)] text-[var(--ink-secondary)] hover:border-[var(--border-strong)] hover:text-[var(--ink-primary)]"
                        }`}
                      >
                        <div className="truncate">{src.label}</div>
                      </button>
                    );
                  })}
                </div>
              </div>

              {/* Animated Kinetic SVG Data Fabric */}
              <div className="relative my-4 rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-subtle)]/70 px-4 py-4">
                <svg
                  viewBox="0 0 520 118"
                  className="h-auto w-full"
                  role="img"
                  aria-label={`${activeSource.label} to ${activeSink.label} via RustCDC`}
                >
                  <defs>
                    <linearGradient
                      id="pipe-rust"
                      x1="0"
                      y1="0"
                      x2="260"
                      y2="0"
                      gradientUnits="userSpaceOnUse"
                    >
                      <stop offset="0%" stopColor="#f97316" />
                      <stop offset="100%" stopColor="#fb923c" />
                    </linearGradient>
                    <linearGradient
                      id="pipe-cyan"
                      x1="260"
                      y1="0"
                      x2="520"
                      y2="0"
                      gradientUnits="userSpaceOnUse"
                    >
                      <stop offset="0%" stopColor="#38bdf8" />
                      <stop offset="100%" stopColor="#0284c7" />
                    </linearGradient>
                  </defs>

                  {/* Left stream paths */}
                  <path
                    d="M 102 36 C 150 36, 156 59, 206 59"
                    fill="none"
                    stroke="url(#pipe-rust)"
                    strokeWidth="2.5"
                    strokeOpacity="0.28"
                  />
                  <path
                    d="M 102 36 C 150 36, 156 59, 206 59"
                    fill="none"
                    stroke="url(#pipe-rust)"
                    strokeWidth="2.5"
                    strokeLinecap="round"
                    className="animate-flow-dash"
                  />
                  <path
                    d="M 102 82 C 150 82, 156 59, 206 59"
                    fill="none"
                    stroke="url(#pipe-rust)"
                    strokeWidth="2"
                    strokeOpacity="0.24"
                  />
                  <path
                    d="M 102 82 C 150 82, 156 59, 206 59"
                    fill="none"
                    stroke="url(#pipe-rust)"
                    strokeWidth="2"
                    strokeLinecap="round"
                    className="animate-flow-dash"
                  />

                  {/* Right stream paths */}
                  <path
                    d="M 314 59 C 364 59, 370 36, 418 36"
                    fill="none"
                    stroke="url(#pipe-cyan)"
                    strokeWidth="2.5"
                    strokeOpacity="0.28"
                  />
                  <path
                    d="M 314 59 C 364 59, 370 36, 418 36"
                    fill="none"
                    stroke="url(#pipe-cyan)"
                    strokeWidth="2.5"
                    strokeLinecap="round"
                    className="animate-flow-dash-cyan"
                  />
                  <path
                    d="M 314 59 C 364 59, 370 82, 418 82"
                    fill="none"
                    stroke="url(#pipe-cyan)"
                    strokeWidth="2"
                    strokeOpacity="0.24"
                  />
                  <path
                    d="M 314 59 C 364 59, 370 82, 418 82"
                    fill="none"
                    stroke="url(#pipe-cyan)"
                    strokeWidth="2"
                    strokeLinecap="round"
                    className="animate-flow-dash-cyan"
                  />

                  {/* Source Node Box */}
                  <rect
                    x="8"
                    y="18"
                    width="96"
                    height="82"
                    rx="14"
                    fill="var(--bg-elevated)"
                    stroke="#f97316"
                    strokeOpacity="0.55"
                    strokeWidth="1.5"
                  />
                  <text
                    x="56"
                    y="50"
                    textAnchor="middle"
                    fontSize="10"
                    fontWeight="700"
                    fill="var(--accent-rust)"
                  >
                    SOURCE
                  </text>
                  <text
                    x="56"
                    y="70"
                    textAnchor="middle"
                    fontSize="11"
                    fontWeight="700"
                    fill="var(--ink-primary)"
                  >
                    {activeSource.shortLabel}
                  </text>
                  <text
                    x="56"
                    y="87"
                    textAnchor="middle"
                    fontSize="9"
                    fill="var(--ink-muted)"
                  >
                    {activeSource.opsPerSec.split(" ")[0]} /s
                  </text>

                  {/* Center RustCDC Engine Node */}
                  <rect
                    x="206"
                    y="14"
                    width="108"
                    height="90"
                    rx="18"
                    fill="#0b1120"
                    stroke="url(#pipe-cyan)"
                    strokeWidth="1.8"
                  />
                  <text
                    x="260"
                    y="49"
                    textAnchor="middle"
                    fontSize="12"
                    fontWeight="800"
                    fill="#f8fafc"
                  >
                    RustCDC
                  </text>
                  <text
                    x="260"
                    y="68"
                    textAnchor="middle"
                    fontSize="9.5"
                    fontWeight="600"
                    fill="#38bdf8"
                  >
                    PURE-RUST CORE
                  </text>
                  <text
                    x="260"
                    y="86"
                    textAnchor="middle"
                    fontSize="8.5"
                    fill="#94a3b8"
                  >
                    TOKIO WORKER
                  </text>

                  {/* Target Node Box */}
                  <rect
                    x="416"
                    y="18"
                    width="96"
                    height="82"
                    rx="14"
                    fill="var(--bg-elevated)"
                    stroke="#0ea5e9"
                    strokeOpacity="0.55"
                    strokeWidth="1.5"
                  />
                  <text
                    x="464"
                    y="50"
                    textAnchor="middle"
                    fontSize="10"
                    fontWeight="700"
                    fill="var(--accent-cyan)"
                  >
                    TARGET
                  </text>
                  <text
                    x="464"
                    y="70"
                    textAnchor="middle"
                    fontSize="11"
                    fontWeight="700"
                    fill="var(--ink-primary)"
                  >
                    {activeSink.shortLabel}
                  </text>
                  <text
                    x="464"
                    y="87"
                    textAnchor="middle"
                    fontSize="9"
                    fill="var(--ink-muted)"
                  >
                    {activeSink.latencyMs}
                  </text>
                </svg>

                {/* Core Guarantees Badges */}
                <div className="mt-3 flex flex-wrap items-center justify-center gap-1.5">
                  {content.pipeline.coreGuards.map((guard) => (
                    <span
                      key={guard}
                      className="inline-flex items-center gap-1 rounded-md border border-[var(--border-hairline)] bg-[var(--bg-elevated)] px-2 py-0.5 text-[11px] font-medium text-[var(--ink-secondary)]"
                    >
                      <ShieldCheck className="h-3 w-3 text-[var(--accent-cyan)]" />
                      {guard}
                    </span>
                  ))}
                </div>
              </div>

              {/* Interactive Sink Switcher */}
              <div>
                <div className="mb-2 flex items-center justify-between text-[11px] font-semibold uppercase tracking-wider text-[var(--ink-muted)]">
                  <span>{content.pipeline.sinkLabel}</span>
                  <span className="font-mono-code text-[var(--accent-cyan)]">
                    {activeSink.mode}
                  </span>
                </div>
                <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
                  {content.pipeline.sinks.map((sink, idx) => {
                    const selected = idx === sinkIndex;
                    return (
                      <button
                        key={sink.id}
                        type="button"
                        onClick={() => setSinkIndex(idx)}
                        aria-pressed={selected}
                        className={`rounded-xl border px-2.5 py-2 text-left text-xs font-semibold transition ${
                          selected
                            ? "border-sky-500/70 bg-[var(--accent-cyan-soft)] text-[var(--ink-primary)] shadow-xs"
                            : "border-[var(--border-hairline)] bg-[var(--bg-subtle)] text-[var(--ink-secondary)] hover:border-[var(--border-strong)] hover:text-[var(--ink-primary)]"
                        }`}
                      >
                        <div className="truncate">{sink.label}</div>
                      </button>
                    );
                  })}
                </div>
              </div>

              {/* Live Event Telemetry Output */}
              <div className="mt-4 rounded-xl border border-slate-800/80 bg-[var(--bg-code)] p-3.5 text-xs text-slate-200">
                <div className="flex flex-wrap items-center justify-between gap-2 border-b border-slate-800 pb-2 text-[11px]">
                  <span className="font-mono-code text-sky-400">
                    {activeSource.positionTag}
                  </span>
                  <span className="font-mono-code text-emerald-400">
                    {activeSink.guarantee}
                  </span>
                </div>
                <div className="font-mono-code mt-2 truncate text-[11.5px] text-orange-300">
                  &gt;&gt; {activeSource.sampleEvent}
                </div>
                <div className="mt-2.5 flex flex-wrap items-center justify-between gap-3 text-[11px] text-slate-400">
                  <span className="inline-flex items-center gap-1.5">
                    <Database className="h-3.5 w-3.5 text-orange-400" />
                    <strong className="tabular-nums text-slate-200">
                      {activeSource.opsPerSec}
                    </strong>
                  </span>
                  <span className="inline-flex items-center gap-1.5">
                    <Cpu className="h-3.5 w-3.5 text-sky-400" />
                    {content.pipeline.workerRamLabel}:{" "}
                    <strong className="tabular-nums text-slate-200">
                      14.8 MB
                    </strong>
                  </span>
                  <span className="inline-flex items-center gap-1.5">
                    <BrandMark size={14} showWordmark={false} />
                    {content.pipeline.latencyLabel}:{" "}
                    <strong className="tabular-nums text-emerald-300">
                      {activeSink.latencyMs}
                    </strong>
                  </span>
                </div>
              </div>
            </div>
          </div>
        </div>

        {/* 4 Precision KPI Stat Cards */}
        <div className="mt-14 grid grid-cols-2 gap-4 lg:grid-cols-4">
          {content.hero.metrics.map((metric) => (
            <div
              key={metric.label}
              className="surface-card surface-card-interactive rounded-2xl p-5"
            >
              <div className="font-display tabular-nums text-2xl font-bold tracking-tight text-[var(--ink-primary)] sm:text-3xl">
                {metric.value}
              </div>
              <div className="mt-1 text-sm font-semibold text-[var(--ink-primary)]">
                {metric.label}
              </div>
              <div className="mt-0.5 text-xs text-[var(--ink-muted)]">
                {metric.sub}
              </div>
            </div>
          ))}
        </div>
      </div>
    </section>
  );
}
