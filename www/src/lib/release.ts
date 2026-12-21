import { useEffect, useState } from "react";

export const DEFAULT_GITHUB_REPO = "yuhuotech/rustcdc";
export const RELEASE_CACHE_KEY = "rustcdc-www-latest-release";
export const RELEASE_CACHE_TTL_MS = 15 * 60 * 1000;

export type ReleaseSource =
  | "github-release"
  | "github-tag"
  | "build-fallback"
  | "none";

export interface ReleaseInfo {
  version: string | null;
  url: string;
  source: ReleaseSource;
  publishedAt: string | null;
  isLoading: boolean;
}

interface CachedRelease {
  version: string;
  url: string;
  source: "github-release" | "github-tag";
  publishedAt: string | null;
  fetchedAt: number;
}

export function getGithubRepo(): string {
  const envRepo = import.meta.env.VITE_GITHUB_REPO?.trim();
  return envRepo || DEFAULT_GITHUB_REPO;
}

export function getReleasesUrl(repo = getGithubRepo()): string {
  return `https://github.com/${repo}/releases`;
}

export function getBuildFallbackVersion(): string | null {
  const raw =
    typeof __RUSTCDC_BUILD_VERSION__ === "string"
      ? __RUSTCDC_BUILD_VERSION__.trim()
      : "";
  return raw.length > 0 ? raw : null;
}

export function readCachedRelease(
  now = Date.now(),
): Omit<ReleaseInfo, "isLoading"> | null {
  try {
    const raw = window.sessionStorage.getItem(RELEASE_CACHE_KEY);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as Partial<CachedRelease>;
    if (
      typeof parsed.version === "string" &&
      parsed.version.length > 0 &&
      typeof parsed.url === "string" &&
      typeof parsed.fetchedAt === "number" &&
      (parsed.source === "github-release" || parsed.source === "github-tag") &&
      now - parsed.fetchedAt < RELEASE_CACHE_TTL_MS
    ) {
      return {
        version: parsed.version,
        url: parsed.url,
        source: parsed.source,
        publishedAt:
          typeof parsed.publishedAt === "string" ? parsed.publishedAt : null,
      };
    }
    return null;
  } catch {
    return null;
  }
}

export function writeCachedRelease(
  data: Pick<CachedRelease, "version" | "url" | "source" | "publishedAt">,
  now = Date.now(),
): void {
  try {
    const payload: CachedRelease = { ...data, fetchedAt: now };
    window.sessionStorage.setItem(RELEASE_CACHE_KEY, JSON.stringify(payload));
  } catch {
    // Ignore storage failures.
  }
}

export function formatReleaseArchiveName(
  version: string | null,
  target: string,
  archive: "tar.gz" | "zip",
): string {
  const tag = version && version.trim().length > 0 ? version.trim() : "<latest>";
  return `rustcdc-${tag}-${target}.${archive}`;
}

export function buildDownloadUrl(
  version: string | null,
  target: string,
  archive: "tar.gz" | "zip",
  repo = getGithubRepo(),
): string {
  if (!version || version.trim().length === 0) {
    return `${getReleasesUrl(repo)}/latest`;
  }
  const tag = version.trim();
  const fileName = formatReleaseArchiveName(tag, target, archive);
  return `https://github.com/${repo}/releases/download/${encodeURIComponent(tag)}/${fileName}`;
}

export async function fetchLatestRelease(
  repo = getGithubRepo(),
  fetcher: typeof fetch = fetch,
  signal?: AbortSignal,
): Promise<Omit<ReleaseInfo, "isLoading"> | null> {
  const headers = { Accept: "application/vnd.github+json" };

  try {
    const res = await fetcher(
      `https://api.github.com/repos/${repo}/releases/latest`,
      { headers, signal },
    );

    if (res.ok) {
      const json = (await res.json()) as {
        tag_name?: string;
        html_url?: string;
        published_at?: string;
      };
      const tag = json.tag_name?.trim();
      if (tag) {
        return {
          version: tag,
          url: json.html_url?.trim() || `${getReleasesUrl(repo)}/tag/${tag}`,
          source: "github-release",
          publishedAt: json.published_at ?? null,
        };
      }
    }

    if (res.status === 404) {
      const tagsRes = await fetcher(
        `https://api.github.com/repos/${repo}/tags?per_page=1`,
        { headers, signal },
      );
      if (tagsRes.ok) {
        const tags = (await tagsRes.json()) as Array<{ name?: string }>;
        const latestTag = tags[0]?.name?.trim();
        if (latestTag) {
          return {
            version: latestTag,
            url: `${getReleasesUrl(repo)}/tag/${latestTag}`,
            source: "github-tag",
            publishedAt: null,
          };
        }
      }
    }
  } catch {
    return null;
  }

  return null;
}

export function useLatestRelease(repo = getGithubRepo()): ReleaseInfo {
  const [state, setState] = useState<ReleaseInfo>(() => {
    const cached = readCachedRelease();
    if (cached) {
      return { ...cached, isLoading: false };
    }
    const fallback = getBuildFallbackVersion();
    return {
      version: fallback,
      url: getReleasesUrl(repo),
      source: fallback ? "build-fallback" : "none",
      publishedAt: null,
      isLoading: true,
    };
  });

  useEffect(() => {
    const cached = readCachedRelease();
    if (cached) {
      setState({ ...cached, isLoading: false });
      return;
    }

    const controller = new AbortController();
    let active = true;

    fetchLatestRelease(repo, fetch, controller.signal).then((live) => {
      if (!active) return;
      if (
        live &&
        live.version &&
        (live.source === "github-release" || live.source === "github-tag")
      ) {
        writeCachedRelease({
          version: live.version,
          url: live.url,
          source: live.source,
          publishedAt: live.publishedAt,
        });
        setState({ ...live, isLoading: false });
      } else {
        setState((prev) => ({ ...prev, isLoading: false }));
      }
    });

    return () => {
      active = false;
      controller.abort();
    };
  }, [repo]);

  return state;
}
