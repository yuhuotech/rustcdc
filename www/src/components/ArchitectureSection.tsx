import { useState } from "react";
import {
  CheckCircle2,
  Cpu,
  Lock,
  Network,
  Server,
} from "lucide-react";
import type { ArchitectureLayer, SiteContent } from "../data/content";

interface ArchitectureSectionProps {
  content: SiteContent;
}

const LAYER_ICONS: Record<ArchitectureLayer["id"], typeof Server> = {
  control: Server,
  tunnel: Lock,
  execution: Cpu,
};

export function ArchitectureSection({ content }: ArchitectureSectionProps) {
  const [selectedId, setSelectedId] =
    useState<ArchitectureLayer["id"]>("control");
  const { architecture } = content;

  const activeLayer =
    architecture.layers.find((layer) => layer.id === selectedId) ??
    architecture.layers[0];

  return (
    <section
      id="architecture"
      className="border-t border-[var(--border-hairline)] py-20 sm:py-24"
    >
      <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
        <div className="max-w-3xl">
          <div className="font-mono-code inline-flex items-center gap-2 text-xs font-semibold uppercase tracking-widest text-[var(--accent-rust)]">
            <Network className="h-3.5 w-3.5" />
            <span>{architecture.eyebrow}</span>
          </div>
          <h2 className="font-display mt-3 text-3xl font-bold tracking-tight text-[var(--ink-primary)] sm:text-4xl">
            {architecture.title}
          </h2>
          <p className="mt-3 text-base leading-relaxed text-[var(--ink-secondary)]">
            {architecture.subtitle}
          </p>
        </div>

        <div className="mt-10 grid items-start gap-6 lg:grid-cols-12">
          {/* Interactive 3-Plane Stack */}
          <div className="space-y-3 lg:col-span-6">
            <p className="font-mono-code text-xs text-[var(--ink-muted)]">
              {architecture.inspectorLabel}
            </p>

            {architecture.layers.map((layer, index) => {
              const Icon = LAYER_ICONS[layer.id];
              const isSelected = layer.id === activeLayer.id;
              return (
                <div key={layer.id}>
                  <button
                    type="button"
                    onClick={() => setSelectedId(layer.id)}
                    aria-pressed={isSelected}
                    className={`surface-card w-full rounded-2xl p-5 text-left transition ${
                      isSelected
                        ? "border-sky-500/70 ring-1 ring-sky-500/30"
                        : "hover:border-[var(--border-strong)]"
                    }`}
                  >
                    <div className="flex items-start gap-4">
                      <div
                        className={`flex h-11 w-11 shrink-0 items-center justify-center rounded-xl border ${
                          isSelected
                            ? "border-sky-500/40 bg-[var(--accent-cyan-soft)] text-[var(--accent-cyan)]"
                            : "border-[var(--border-hairline)] bg-[var(--bg-subtle)] text-[var(--ink-secondary)]"
                        }`}
                      >
                        <Icon className="h-5 w-5" />
                      </div>

                      <div className="min-w-0 flex-1">
                        <div className="font-mono-code text-[11px] font-semibold tracking-wider text-[var(--accent-rust)]">
                          {layer.badge}
                        </div>
                        <h3 className="font-display mt-1 text-base font-bold text-[var(--ink-primary)]">
                          {layer.title}
                        </h3>
                        <p className="mt-1 text-xs text-[var(--ink-secondary)]">
                          {layer.subtitle}
                        </p>
                      </div>
                    </div>
                  </button>

                  {index < architecture.layers.length - 1 && (
                    <div
                      aria-hidden="true"
                      className="flex justify-center py-1"
                    >
                      <div className="flex flex-col items-center">
                        <div className="h-4 w-px bg-gradient-to-b from-orange-500/70 to-sky-400/70" />
                        <div className="h-1.5 w-1.5 rounded-full bg-sky-400" />
                      </div>
                    </div>
                  )}
                </div>
              );
            })}
          </div>

          {/* Synchronized Engineering Inspector Panel */}
          <div className="surface-card relative overflow-hidden rounded-2xl p-6 sm:p-8 lg:col-span-6">
            <div
              aria-hidden="true"
              className="absolute inset-x-0 top-0 h-[2px] bg-gradient-to-r from-orange-500 via-sky-400 to-emerald-400"
            />

            <div className="flex items-center justify-between gap-2">
              <span className="font-mono-code rounded-full bg-[var(--accent-cyan-soft)] px-3 py-1 text-[11px] font-semibold text-[var(--accent-cyan)]">
                {activeLayer.badge}
              </span>
              <span className="text-xs text-[var(--ink-muted)]">
                {architecture.selectHint}
              </span>
            </div>

            <h3 className="font-display mt-4 text-2xl font-bold text-[var(--ink-primary)]">
              {activeLayer.title}
            </h3>
            <p className="mt-3 text-sm leading-relaxed text-[var(--ink-secondary)]">
              {activeLayer.summary}
            </p>

            {/* Layer Key Metrics */}
            <div className="mt-6 grid grid-cols-3 gap-3">
              {activeLayer.metrics.map((m) => (
                <div
                  key={m.label}
                  className="rounded-xl border border-[var(--border-hairline)] bg-[var(--bg-subtle)] p-3"
                >
                  <div className="text-[11px] text-[var(--ink-muted)]">
                    {m.label}
                  </div>
                  <div className="font-mono-code mt-1 text-xs font-bold text-[var(--ink-primary)] sm:text-sm">
                    {m.value}
                  </div>
                </div>
              ))}
            </div>

            {/* Engineering Bullet Guarantees */}
            <ul className="mt-6 space-y-3 border-t border-[var(--border-hairline)] pt-5">
              {activeLayer.bullets.map((bullet) => (
                <li
                  key={bullet}
                  className="flex items-start gap-2.5 text-sm text-[var(--ink-primary)]"
                >
                  <CheckCircle2 className="mt-0.5 h-4 w-4 shrink-0 text-[var(--accent-rust)]" />
                  <span className="leading-relaxed">{bullet}</span>
                </li>
              ))}
            </ul>
          </div>
        </div>
      </div>
    </section>
  );
}
