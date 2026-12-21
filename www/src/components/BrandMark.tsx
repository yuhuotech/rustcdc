import { useId } from "react";

interface BrandMarkProps {
  size?: number;
  showWordmark?: boolean;
  homeHref?: string;
  version?: string | null;
  versionUrl?: string;
}

export function BrandMark({
  size = 34,
  showWordmark = true,
  homeHref,
  version,
  versionUrl,
}: BrandMarkProps) {
  const uid = useId().replace(/:/g, "");

  const logoVisual = (
    <>
      <svg
        width={size}
        height={size}
        viewBox="0 0 512 512"
        fill="none"
        xmlns="http://www.w3.org/2000/svg"
        aria-hidden="true"
        className="shrink-0 drop-shadow-sm"
      >
        <defs>
          <linearGradient
            id={`${uid}-bg`}
            x1="32"
            y1="20"
            x2="480"
            y2="492"
            gradientUnits="userSpaceOnUse"
          >
            <stop offset="0%" stopColor="#0F172A" />
            <stop offset="52%" stopColor="#0B1120" />
            <stop offset="100%" stopColor="#111E36" />
          </linearGradient>
          <radialGradient
            id={`${uid}-glowO`}
            cx="0"
            cy="0"
            r="1"
            gradientUnits="userSpaceOnUse"
            gradientTransform="translate(136 132) rotate(45) scale(275)"
          >
            <stop offset="0%" stopColor="#F97316" stopOpacity="0.28" />
            <stop offset="100%" stopColor="#F97316" stopOpacity="0" />
          </radialGradient>
          <radialGradient
            id={`${uid}-glowC`}
            cx="0"
            cy="0"
            r="1"
            gradientUnits="userSpaceOnUse"
            gradientTransform="translate(382 382) rotate(-135) scale(275)"
          >
            <stop offset="0%" stopColor="#38BDF8" stopOpacity="0.3" />
            <stop offset="100%" stopColor="#38BDF8" stopOpacity="0" />
          </radialGradient>
          <linearGradient
            id={`${uid}-rim`}
            x1="24"
            y1="24"
            x2="488"
            y2="488"
            gradientUnits="userSpaceOnUse"
          >
            <stop offset="0%" stopColor="#FDBA74" stopOpacity="0.48" />
            <stop offset="50%" stopColor="#64748B" stopOpacity="0.36" />
            <stop offset="100%" stopColor="#38BDF8" stopOpacity="0.56" />
          </linearGradient>
          <linearGradient
            id={`${uid}-rust`}
            x1="112"
            y1="270"
            x2="394"
            y2="152"
            gradientUnits="userSpaceOnUse"
          >
            <stop offset="0%" stopColor="#DC4A0A" />
            <stop offset="48%" stopColor="#F97316" />
            <stop offset="100%" stopColor="#FDBA74" />
          </linearGradient>
          <linearGradient
            id={`${uid}-cyan`}
            x1="118"
            y1="360"
            x2="400"
            y2="242"
            gradientUnits="userSpaceOnUse"
          >
            <stop offset="0%" stopColor="#0284C7" />
            <stop offset="50%" stopColor="#0EA5E9" />
            <stop offset="100%" stopColor="#7DD3FC" />
          </linearGradient>
          <linearGradient
            id={`${uid}-chevL`}
            x1="184"
            y1="204"
            x2="256"
            y2="308"
            gradientUnits="userSpaceOnUse"
          >
            <stop offset="0%" stopColor="#FED7AA" />
            <stop offset="52%" stopColor="#FFF7ED" />
            <stop offset="100%" stopColor="#FDBA74" />
          </linearGradient>
          <linearGradient
            id={`${uid}-chevR`}
            x1="252"
            y1="204"
            x2="330"
            y2="308"
            gradientUnits="userSpaceOnUse"
          >
            <stop offset="0%" stopColor="#FFFFFF" />
            <stop offset="50%" stopColor="#BAE6FD" />
            <stop offset="100%" stopColor="#38BDF8" />
          </linearGradient>
        </defs>
        <rect x="16" y="16" width="480" height="480" rx="112" fill={`url(#${uid}-bg)`} />
        <rect x="16" y="16" width="480" height="480" rx="112" fill={`url(#${uid}-glowO)`} />
        <rect x="16" y="16" width="480" height="480" rx="112" fill={`url(#${uid}-glowC)`} />
        <rect
          x="19"
          y="19"
          width="474"
          height="474"
          rx="109"
          stroke={`url(#${uid}-rim)`}
          strokeWidth="6"
        />
        <path
          d="M256 62L424 159V353L256 450L88 353V159L256 62Z"
          stroke="#94A3B8"
          strokeOpacity="0.16"
          strokeWidth="3"
          strokeLinejoin="round"
        />
        <path
          d="M112 246V181Q112 173 119 169L249 94Q256 90 263 94L393 169Q400 173 400 181V224Q400 231 393 227L261 151Q256 148 251 151L167 199Q162 202 162 208V275Q162 282 155 278L119 257Q112 253 112 246Z"
          fill={`url(#${uid}-rust)`}
        />
        <path
          d="M400 266V331Q400 339 393 343L263 418Q256 422 249 418L119 343Q112 339 112 331V288Q112 281 119 285L251 361Q256 364 261 361L345 313Q350 310 350 304V237Q350 230 357 234L393 255Q400 259 400 266Z"
          fill={`url(#${uid}-cyan)`}
        />
        <path
          d="M192 206L222 206Q228 206 232 211L264 251Q268 256 264 261L232 301Q228 306 222 306H192Q185 306 189 300L224 256L189 212Q185 206 192 206Z"
          fill={`url(#${uid}-chevL)`}
        />
        <path
          d="M254 206L284 206Q290 206 294 211L326 251Q330 256 326 261L294 301Q290 306 284 306H254Q247 306 251 300L286 256L251 212Q247 206 254 206Z"
          fill={`url(#${uid}-chevR)`}
        />
      </svg>

      {showWordmark && (
        <span
          style={{ fontSize: Math.max(19, Math.round(size * 0.62)) }}
          className="font-black leading-none tracking-[-0.035em] text-[var(--ink-primary)]"
        >
          Rust
          <span className="bg-gradient-to-r from-[#0ea5e9] via-[#0284c7] to-[#0369a1] bg-clip-text text-transparent dark:from-[#7dd3fc] dark:via-[#38bdf8] dark:to-[#0ea5e9]">
            CDC
          </span>
        </span>
      )}
    </>
  );

  return (
    <div className="inline-flex items-center gap-2 select-none">
      {homeHref ? (
        <a
          href={homeHref}
          aria-label="RustCDC Home"
          className="inline-flex items-center gap-2.5 rounded-lg focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-sky-500"
        >
          {logoVisual}
        </a>
      ) : (
        <div className="inline-flex items-center gap-2.5">{logoVisual}</div>
      )}

      {showWordmark && version && (
        <a
          href={versionUrl || "https://github.com/yuhuotech/rustcdc/releases"}
          target="_blank"
          rel="noreferrer"
          data-testid="brand-version-badge"
          className="font-mono-code rounded-full border border-[var(--border-hairline)] bg-[var(--bg-subtle)] px-2 py-0.5 text-[11px] font-medium text-[var(--ink-secondary)] transition hover:border-sky-500/40 hover:text-[var(--accent-cyan)]"
        >
          {version}
        </a>
      )}
    </div>
  );
}
