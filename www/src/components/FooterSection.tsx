import { ArrowRight, Github } from "lucide-react";
import type { SiteContent } from "../data/content";
import type { ReleaseInfo } from "../lib/release";
import { BrandMark } from "./BrandMark";

interface FooterSectionProps {
  content: SiteContent;
  release: ReleaseInfo;
}

export function FooterSection({ content, release }: FooterSectionProps) {
  const { cta, footer } = content;

  return (
    <>
      {/* Final Atmospheric CTA Banner */}
      <section className="py-16 sm:py-20">
        <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
          <div className="relative overflow-hidden rounded-3xl border border-[var(--border-hairline)] bg-[#080e1c] px-6 py-12 text-center text-slate-100 shadow-2xl sm:px-12 sm:py-16">
            <div
              aria-hidden="true"
              className="pointer-events-none absolute -left-20 -top-20 h-72 w-72 rounded-full bg-orange-500/20 blur-[90px]"
            />
            <div
              aria-hidden="true"
              className="pointer-events-none absolute -bottom-24 -right-20 h-80 w-80 rounded-full bg-sky-500/20 blur-[95px]"
            />

            <div className="relative mx-auto max-w-2xl">
              <div className="font-mono-code text-xs font-semibold uppercase tracking-widest text-orange-400">
                {cta.eyebrow}
              </div>
              <h2 className="font-display mt-3 text-3xl font-bold tracking-tight text-white sm:text-4xl">
                {cta.title}
              </h2>
              <p className="mt-4 text-sm leading-relaxed text-slate-300 sm:text-base">
                {cta.subtitle}
              </p>
              <div className="mt-8 flex flex-wrap items-center justify-center gap-3">
                <a
                  href="https://github.com/yuhuotech/rustcdc"
                  target="_blank"
                  rel="noreferrer"
                  className="btn-forged inline-flex items-center gap-2 rounded-xl px-6 py-3 text-sm font-semibold"
                >
                  <Github className="h-4 w-4" />
                  <span>{cta.primary}</span>
                  <ArrowRight className="h-4 w-4" />
                </a>
                <a
                  href="#quickstart"
                  className="inline-flex items-center gap-2 rounded-xl border border-slate-700 bg-slate-900/80 px-6 py-3 text-sm font-semibold text-slate-100 transition hover:border-sky-400/60 hover:bg-slate-800"
                >
                  <span>{cta.secondary}</span>
                </a>
              </div>
            </div>
          </div>
        </div>
      </section>

      {/* Structured Footer */}
      <footer className="border-t border-[var(--border-hairline)] bg-[var(--bg-elevated)]/60 py-12">
        <div className="mx-auto max-w-7xl px-4 sm:px-6 lg:px-8">
          <div className="grid gap-10 lg:grid-cols-12">
            <div className="lg:col-span-5">
              <BrandMark
                size={30}
                homeHref="#top"
                version={release.version}
                versionUrl={release.url}
              />
              <p className="mt-3 max-w-sm text-sm leading-relaxed text-[var(--ink-secondary)]">
                {footer.description}
              </p>
            </div>

            <div className="grid grid-cols-2 gap-8 sm:grid-cols-3 lg:col-span-7">
              {footer.columns.map((col) => (
                <div key={col.title}>
                  <h3 className="text-xs font-bold uppercase tracking-wider text-[var(--ink-primary)]">
                    {col.title}
                  </h3>
                  <ul className="mt-3 space-y-2.5 text-sm text-[var(--ink-secondary)]">
                    {col.links.map((link) => (
                      <li key={link.label}>
                        <a
                          href={link.href}
                          target={link.external ? "_blank" : undefined}
                          rel={link.external ? "noreferrer" : undefined}
                          className="transition hover:text-[var(--accent-cyan)]"
                        >
                          {link.label}
                        </a>
                      </li>
                    ))}
                  </ul>
                </div>
              ))}
            </div>
          </div>

          <div className="mt-10 flex flex-col items-center justify-between gap-3 border-t border-[var(--border-hairline)] pt-6 text-xs text-[var(--ink-muted)] sm:flex-row">
            <span>{footer.licenseNote}</span>
            <span>{footer.copyright}</span>
          </div>
        </div>
      </footer>
    </>
  );
}
