import { renderHook, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import {
  RELEASE_CACHE_KEY,
  RELEASE_CACHE_TTL_MS,
  buildDownloadUrl,
  fetchLatestRelease,
  formatReleaseArchiveName,
  getBuildFallbackVersion,
  readCachedRelease,
  useLatestRelease,
  writeCachedRelease,
} from "./release";

describe("dynamic release version utilities", () => {
  it("formats dynamic archive names and download URLs", () => {
    expect(getBuildFallbackVersion()).toBe("v0.1.0");

    expect(
      formatReleaseArchiveName("v1.4.2", "x86_64-unknown-linux-gnu", "tar.gz"),
    ).toBe("rustcdc-v1.4.2-x86_64-unknown-linux-gnu.tar.gz");
    expect(
      formatReleaseArchiveName(null, "x86_64-pc-windows-msvc", "zip"),
    ).toBe("rustcdc-<latest>-x86_64-pc-windows-msvc.zip");

    expect(
      buildDownloadUrl(
        "v1.4.2",
        "aarch64-apple-darwin",
        "tar.gz",
        "yuhuotech/rustcdc",
      ),
    ).toBe(
      "https://github.com/yuhuotech/rustcdc/releases/download/v1.4.2/rustcdc-v1.4.2-aarch64-apple-darwin.tar.gz",
    );
    expect(
      buildDownloadUrl(null, "aarch64-apple-darwin", "tar.gz", "yuhuotech/rustcdc"),
    ).toBe("https://github.com/yuhuotech/rustcdc/releases/latest");
  });

  it("caches and expires release metadata in sessionStorage safely", () => {
    const now = 1_700_000_000_000;
    expect(readCachedRelease(now)).toBeNull();

    writeCachedRelease(
      {
        version: "v2.0.0",
        url: "https://github.com/yuhuotech/rustcdc/releases/tag/v2.0.0",
        source: "github-release",
        publishedAt: "2026-12-01T00:00:00Z",
      },
      now,
    );

    expect(readCachedRelease(now + 1000)).toEqual({
      version: "v2.0.0",
      url: "https://github.com/yuhuotech/rustcdc/releases/tag/v2.0.0",
      source: "github-release",
      publishedAt: "2026-12-01T00:00:00Z",
    });

    expect(readCachedRelease(now + RELEASE_CACHE_TTL_MS + 1)).toBeNull();

    window.sessionStorage.setItem(RELEASE_CACHE_KEY, "{bad-json");
    expect(readCachedRelease(now)).toBeNull();
  });

  it("fetches latest GitHub Release and falls back to latest tag on 404", async () => {
    const releaseFetch = vi.fn().mockResolvedValueOnce({
      ok: true,
      status: 200,
      json: async () => ({
        tag_name: "v1.9.0",
        html_url: "https://github.com/yuhuotech/rustcdc/releases/tag/v1.9.0",
        published_at: "2026-12-10T10:00:00Z",
      }),
    });

    const latest = await fetchLatestRelease("yuhuotech/rustcdc", releaseFetch);
    expect(latest).toEqual({
      version: "v1.9.0",
      url: "https://github.com/yuhuotech/rustcdc/releases/tag/v1.9.0",
      source: "github-release",
      publishedAt: "2026-12-10T10:00:00Z",
    });

    const tagFallbackFetch = vi
      .fn()
      .mockResolvedValueOnce({ ok: false, status: 404 })
      .mockResolvedValueOnce({
        ok: true,
        status: 200,
        json: async () => [{ name: "v0.9.5" }],
      });

    const fromTag = await fetchLatestRelease(
      "yuhuotech/rustcdc",
      tagFallbackFetch,
    );
    expect(fromTag).toEqual({
      version: "v0.9.5",
      url: "https://github.com/yuhuotech/rustcdc/releases/tag/v0.9.5",
      source: "github-tag",
      publishedAt: null,
    });

    const failingFetch = vi.fn().mockRejectedValueOnce(new Error("offline"));
    expect(await fetchLatestRelease("yuhuotech/rustcdc", failingFetch)).toBeNull();
  });

  it("loads live version through useLatestRelease hook and uses session cache on remount", async () => {
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue({
      ok: true,
      status: 200,
      json: async () => ({
        tag_name: "v2.3.1",
        html_url: "https://github.com/yuhuotech/rustcdc/releases/tag/v2.3.1",
        published_at: "2026-12-20T00:00:00Z",
      }),
    } as Response);

    const { result } = renderHook(() => useLatestRelease("yuhuotech/rustcdc"));

    await waitFor(() => {
      expect(result.current.version).toBe("v2.3.1");
      expect(result.current.source).toBe("github-release");
      expect(result.current.isLoading).toBe(false);
    });

    fetchSpy.mockClear();

    const { result: second } = renderHook(() =>
      useLatestRelease("yuhuotech/rustcdc"),
    );
    expect(second.current.version).toBe("v2.3.1");
    expect(fetchSpy).not.toHaveBeenCalled();
  });
});
