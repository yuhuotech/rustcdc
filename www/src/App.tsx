import { ArchitectureSection } from "./components/ArchitectureSection";
import { ComparisonSection } from "./components/ComparisonSection";
import { ConnectorsMatrix } from "./components/ConnectorsMatrix";
import { FeaturesBento } from "./components/FeaturesBento";
import { FooterSection } from "./components/FooterSection";
import { HeroPipeline } from "./components/HeroPipeline";
import { Navbar } from "./components/Navbar";
import { QuickStartSection } from "./components/QuickStartSection";
import { SITE_CONTENT } from "./data/content";
import { useLocale } from "./lib/i18n";
import { useLatestRelease } from "./lib/release";
import { useTheme } from "./lib/theme";

export function App() {
  const { locale, toggleLocale } = useLocale();
  const { mode, cycleMode } = useTheme();
  const release = useLatestRelease();
  const content = SITE_CONTENT[locale];

  return (
    <div className="min-h-screen bg-[var(--bg-canvas)] text-[var(--ink-primary)]">
      <Navbar
        content={content}
        locale={locale}
        onToggleLocale={toggleLocale}
        themeMode={mode}
        onCycleThemeMode={cycleMode}
        release={release}
      />
      <main>
        <HeroPipeline content={content} release={release} />
        <ComparisonSection content={content} />
        <ConnectorsMatrix content={content} locale={locale} />
        <ArchitectureSection content={content} />
        <FeaturesBento content={content} />
        <QuickStartSection content={content} release={release} />
      </main>
      <FooterSection content={content} release={release} />
    </div>
  );
}

export default App;
