import React, { useId } from "react";

interface RustCdcLogoProps {
  size?: number;
  showWordmark?: boolean;
  subtitle?: string;
  theme?: "dark" | "light";
}

export const RustCdcLogo: React.FC<RustCdcLogoProps> = ({
  size = 36,
  showWordmark = false,
  subtitle,
  theme = "dark",
}) => {
  const uid = useId().replace(/:/g, "");
  const bgId = `rcdc-bg-${uid}`;
  const glowOId = `rcdc-glow-o-${uid}`;
  const glowCId = `rcdc-glow-c-${uid}`;
  const rimId = `rcdc-rim-${uid}`;
  const rustId = `rcdc-rust-${uid}`;
  const cdcId = `rcdc-cdc-${uid}`;
  const chevLId = `rcdc-chevl-${uid}`;
  const chevRId = `rcdc-chevr-${uid}`;

  const mark = (
    <svg
      width={size}
      height={size}
      viewBox="0 0 512 512"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      style={{ display: "block", flexShrink: 0 }}
      aria-label="RustCDC Logo"
    >
      <defs>
        <linearGradient id={bgId} x1="32" y1="20" x2="480" y2="492" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#0F172A" />
          <stop offset="52%" stopColor="#0B1120" />
          <stop offset="100%" stopColor="#111E36" />
        </linearGradient>
        <radialGradient
          id={glowOId}
          cx="0"
          cy="0"
          r="1"
          gradientUnits="userSpaceOnUse"
          gradientTransform="translate(136 132) rotate(45) scale(275)"
        >
          <stop offset="0%" stopColor="#F97316" stopOpacity="0.24" />
          <stop offset="100%" stopColor="#F97316" stopOpacity="0" />
        </radialGradient>
        <radialGradient
          id={glowCId}
          cx="0"
          cy="0"
          r="1"
          gradientUnits="userSpaceOnUse"
          gradientTransform="translate(382 382) rotate(-135) scale(275)"
        >
          <stop offset="0%" stopColor="#38BDF8" stopOpacity="0.26" />
          <stop offset="100%" stopColor="#38BDF8" stopOpacity="0" />
        </radialGradient>
        <linearGradient id={rimId} x1="24" y1="24" x2="488" y2="488" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#FDBA74" stopOpacity="0.34" />
          <stop offset="50%" stopColor="#475569" stopOpacity="0.32" />
          <stop offset="100%" stopColor="#38BDF8" stopOpacity="0.46" />
        </linearGradient>
        <linearGradient id={rustId} x1="112" y1="270" x2="394" y2="152" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#DC4A0A" />
          <stop offset="45%" stopColor="#F97316" />
          <stop offset="100%" stopColor="#FDBA74" />
        </linearGradient>
        <linearGradient id={cdcId} x1="118" y1="360" x2="400" y2="242" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#0284C7" />
          <stop offset="50%" stopColor="#0EA5E9" />
          <stop offset="100%" stopColor="#7DD3FC" />
        </linearGradient>
        <linearGradient id={chevLId} x1="184" y1="204" x2="256" y2="308" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#FED7AA" />
          <stop offset="52%" stopColor="#FFF7ED" />
          <stop offset="100%" stopColor="#FDBA74" />
        </linearGradient>
        <linearGradient id={chevRId} x1="252" y1="204" x2="330" y2="308" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#FFFFFF" />
          <stop offset="50%" stopColor="#BAE6FD" />
          <stop offset="100%" stopColor="#38BDF8" />
        </linearGradient>
      </defs>

      <rect x="16" y="16" width="480" height="480" rx="112" fill={`url(#${bgId})`} />
      <rect x="16" y="16" width="480" height="480" rx="112" fill={`url(#${glowOId})`} />
      <rect x="16" y="16" width="480" height="480" rx="112" fill={`url(#${glowCId})`} />
      <rect
        x="19"
        y="19"
        width="474"
        height="474"
        rx="109"
        stroke={`url(#${rimId})`}
        strokeWidth="6"
      />
      <path
        d="M256 62L424 159V353L256 450L88 353V159L256 62Z"
        stroke="#94A3B8"
        strokeOpacity="0.12"
        strokeWidth="3"
        strokeLinejoin="round"
      />

      {/* Forged Rust-orange upper hex capture shell */}
      <path
        d="M112 246V181Q112 173 119 169L249 94Q256 90 263 94L393 169Q400 173 400 181V224Q400 231 393 227L261 151Q256 148 251 151L167 199Q162 202 162 208V275Q162 282 155 278L119 257Q112 253 112 246Z"
        fill={`url(#${rustId})`}
      />

      {/* Electric cyan-blue lower hex CDC delivery shell */}
      <path
        d="M400 266V331Q400 339 393 343L263 418Q256 422 249 418L119 343Q112 339 112 331V288Q112 281 119 285L251 361Q256 364 261 361L345 313Q350 310 350 304V237Q350 230 357 234L393 255Q400 259 400 266Z"
        fill={`url(#${cdcId})`}
      />

      {/* Twin kinetic CDC stream chevrons */}
      <path
        d="M192 206L222 206Q228 206 232 211L264 251Q268 256 264 261L232 301Q228 306 222 306H192Q185 306 189 300L224 256L189 212Q185 206 192 206Z"
        fill={`url(#${chevLId})`}
      />
      <path
        d="M254 206L284 206Q290 206 294 211L326 251Q330 256 326 261L294 301Q290 306 284 306H254Q247 306 251 300L286 256L251 212Q247 206 254 206Z"
        fill={`url(#${chevRId})`}
      />
    </svg>
  );

  if (!showWordmark) {
    return mark;
  }

  const primaryColor = theme === "dark" ? "#F8FAFC" : "#0F172A";
  const subColor = theme === "dark" ? "rgba(226, 232, 240, 0.68)" : "#64748B";
  const titleFontSize = Math.max(16, Math.round(size * 0.52));

  return (
    <div style={{ display: "inline-flex", alignItems: "center", gap: Math.max(10, Math.round(size * 0.28)) }}>
      {mark}
      <div style={{ display: "flex", flexDirection: "column", lineHeight: 1.2 }}>
        <span
          style={{
            fontSize: titleFontSize,
            fontWeight: 750,
            letterSpacing: "0.2px",
            color: primaryColor,
          }}
        >
          Rust<span style={{ color: "#38BDF8" }}>CDC</span>
        </span>
        {subtitle && (
          <span style={{ fontSize: 12, color: subColor, fontWeight: 400, marginTop: 2 }}>
            {subtitle}
          </span>
        )}
      </div>
    </div>
  );
};
