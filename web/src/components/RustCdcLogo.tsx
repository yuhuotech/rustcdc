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
  const rustId = `rcdc-rust-${uid}`;
  const cdcId = `rcdc-cdc-${uid}`;

  const mark = (
    <svg
      width={size}
      height={size}
      viewBox="0 0 64 64"
      fill="none"
      xmlns="http://www.w3.org/2000/svg"
      style={{ display: "block", flexShrink: 0 }}
      aria-label="RustCDC Logo"
    >
      <defs>
        <linearGradient id={bgId} x1="6" y1="4" x2="58" y2="60" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#0F172A" />
          <stop offset="100%" stopColor="#1E293B" />
        </linearGradient>
        <linearGradient id={rustId} x1="12" y1="16" x2="52" y2="34" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#FDBA74" />
          <stop offset="50%" stopColor="#F97316" />
          <stop offset="100%" stopColor="#EA580C" />
        </linearGradient>
        <linearGradient id={cdcId} x1="52" y1="48" x2="12" y2="30" gradientUnits="userSpaceOnUse">
          <stop offset="0%" stopColor="#38BDF8" />
          <stop offset="55%" stopColor="#0EA5E9" />
          <stop offset="100%" stopColor="#2563EB" />
        </linearGradient>
      </defs>

      <rect x="2" y="2" width="60" height="60" rx="15" fill={`url(#${bgId})`} />
      <rect
        x="2.75"
        y="2.75"
        width="58.5"
        height="58.5"
        rx="14.25"
        stroke="#475569"
        strokeOpacity="0.6"
        strokeWidth="1.5"
      />
      <path
        d="M32 9.5L51 20.5V43.5L32 54.5L13 43.5V20.5L32 9.5Z"
        stroke="#38BDF8"
        strokeOpacity="0.18"
        strokeWidth="1.2"
      />

      {/* Rust-orange upper stream */}
      <path
        d="M15 27.5C16.8 19.6 23.8 14.5 32.2 14.5C39.2 14.5 45.2 18.2 48.2 24"
        stroke={`url(#${rustId})`}
        strokeWidth="4.5"
        strokeLinecap="round"
      />
      <path
        d="M42.5 23.8L49.2 25.2L48.4 18.3"
        stroke={`url(#${rustId})`}
        strokeWidth="4.2"
        strokeLinecap="round"
        strokeLinejoin="round"
      />

      {/* Cyan-blue lower CDC stream */}
      <path
        d="M49 36.5C47.2 44.4 40.2 49.5 31.8 49.5C24.8 49.5 18.8 45.8 15.8 40"
        stroke={`url(#${cdcId})`}
        strokeWidth="4.5"
        strokeLinecap="round"
      />
      <path
        d="M21.5 40.2L14.8 38.8L15.6 45.7"
        stroke={`url(#${cdcId})`}
        strokeWidth="4.2"
        strokeLinecap="round"
        strokeLinejoin="round"
      />

      {/* Central sync pipeline & nodes */}
      <path
        d="M23 32H41"
        stroke="#E2E8F0"
        strokeWidth="3.2"
        strokeLinecap="round"
        strokeOpacity="0.92"
      />
      <circle cx="22.5" cy="32" r="4" fill="#F97316" stroke="#0F172A" strokeWidth="1.5" />
      <circle cx="32" cy="32" r="3" fill="#F8FAFC" />
      <circle cx="41.5" cy="32" r="4" fill="#38BDF8" stroke="#0F172A" strokeWidth="1.5" />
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
