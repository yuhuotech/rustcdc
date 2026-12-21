import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";
import App from "./App";
import { LANG_STORAGE_KEY } from "./lib/i18n";

function mockReleaseFetch(version = "v1.8.0") {
  return vi.spyOn(globalThis, "fetch").mockResolvedValue({
    ok: true,
    status: 200,
    json: async () => ({
      tag_name: version,
      html_url: `https://github.com/yuhuotech/rustcdc/releases/tag/${version}`,
      published_at: "2026-12-18T00:00:00Z",
    }),
  } as Response);
}

describe("RustCDC Website App end-to-end interactions", () => {
  it("renders dynamic version across logo, hero pill, and release archives", async () => {
    window.localStorage.setItem(LANG_STORAGE_KEY, "zh");
    mockReleaseFetch("v2.5.0");

    render(<App />);

    await waitFor(() => {
      const badges = screen.getAllByTestId("brand-version-badge");
      expect(badges.length).toBeGreaterThanOrEqual(1);
      expect(badges[0]).toHaveTextContent("v2.5.0");
      expect(screen.getByTestId("hero-release-pill")).toHaveTextContent("v2.5.0");
      expect(screen.getByTestId("releases-version-tag")).toHaveTextContent(
        "v2.5.0",
      );
    });

    expect(
      screen.getByText("rustcdc-v2.5.0-x86_64-unknown-linux-gnu.tar.gz"),
    ).toBeInTheDocument();
  });

  it("switches languages between Chinese and English live", async () => {
    window.localStorage.setItem(LANG_STORAGE_KEY, "zh");
    mockReleaseFetch("v1.2.0");

    render(<App />);

    expect(screen.getByText("单二进制驱动的")).toBeInTheDocument();
    expect(document.documentElement.getAttribute("lang")).toBe("zh-CN");

    fireEvent.click(screen.getByRole("button", { name: "EN" }));
    expect(screen.getByText("Pure-Rust Real-Time")).toBeInTheDocument();
    expect(document.documentElement.getAttribute("lang")).toBe("en");

    fireEvent.click(screen.getByRole("button", { name: "中" }));
    expect(screen.getByText("单二进制驱动的")).toBeInTheDocument();
    await waitFor(() => {
      expect(screen.getByTestId("hero-release-pill")).toHaveTextContent("v1.2.0");
    });
  });

  it("switches theme between auto, light, and dark modes including mobile menu", async () => {
    window.localStorage.setItem(LANG_STORAGE_KEY, "en");
    mockReleaseFetch("v1.2.0");

    render(<App />);

    await waitFor(() => {
      expect(screen.getByTestId("hero-release-pill")).toHaveTextContent("v1.2.0");
    });

    fireEvent.click(screen.getByRole("button", { name: "Light" }));
    expect(document.documentElement.getAttribute("data-theme")).toBe("light");
    expect(document.documentElement.classList.contains("dark")).toBe(false);

    fireEvent.click(screen.getByRole("button", { name: "Dark" }));
    expect(document.documentElement.getAttribute("data-theme")).toBe("dark");
    expect(document.documentElement.classList.contains("dark")).toBe(true);

    // Toggle mobile menu open and click theme control inside it
    const menuBtn = screen.getByRole("button", { name: "Open menu" });
    fireEvent.click(menuBtn);
    const autoButtons = screen.getAllByRole("button", { name: "Auto" });
    fireEvent.click(autoButtons[autoButtons.length - 1]);
    expect(document.documentElement.getAttribute("data-theme-mode")).toBe("auto");

    fireEvent.click(screen.getByRole("button", { name: "Close menu" }));
  });

  it("updates Hero interactive CDC pipeline, copies commands, filters engines, inspects architecture, and switches CLI tabs", async () => {
    window.localStorage.setItem(LANG_STORAGE_KEY, "en");
    mockReleaseFetch("v1.5.0");

    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, "clipboard", {
      writable: true,
      configurable: true,
      value: { writeText },
    });

    render(<App />);

    // 1. Hero interactive CDC pipeline source/sink selection
    fireEvent.click(screen.getByRole("button", { name: "PostgreSQL" }));
    expect(screen.getByText("LSN 0/3A94F810")).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "ClickHouse" }));
    expect(screen.getByText("JSONEachRow + GZIP")).toBeInTheDocument();

    // 2. Hero launch command copy
    fireEvent.click(screen.getByRole("button", { name: "Copy launch command" }));
    await waitFor(() => {
      expect(writeText).toHaveBeenCalledWith(
        "./rustcdc server --listen 0.0.0.0:6081",
      );
      expect(screen.getByText("Copied")).toBeInTheDocument();
    });

    // 3. Engines Matrix category, capability, search, empty state & reset
    expect(screen.getByTestId("engines-count")).toHaveTextContent(
      "Showing 17 of 17 pure-Rust engines",
    );

    fireEvent.click(screen.getByRole("tab", { name: "OLAP & Lakehouse" }));
    expect(screen.getByTestId("engines-count")).toHaveTextContent(
      "Showing 4 of 17 pure-Rust engines",
    );

    fireEvent.click(screen.getByRole("button", { name: "Atomic Table Swap" }));
    expect(screen.getByTestId("engines-count")).toHaveTextContent(
      "Showing 2 of 17 pure-Rust engines",
    );

    const searchInput = screen.getByRole("searchbox");
    fireEvent.change(searchInput, { target: { value: "not-an-engine-999" } });
    expect(
      screen.getByText(/No engines match your current filters/i),
    ).toBeInTheDocument();

    const resetBtns = screen.getAllByRole("button", { name: "Reset filters" });
    fireEvent.click(resetBtns[0]);
    expect(screen.getByTestId("engines-count")).toHaveTextContent(
      "Showing 17 of 17 pure-Rust engines",
    );

    // 4. Architecture plane selection
    fireEvent.click(
      screen.getByRole("button", {
        name: /Cross-VPC Outbound Signed Tunnel/i,
      }),
    );
    expect(screen.getByText("Outbound Only")).toBeInTheDocument();

    fireEvent.click(
      screen.getByRole("button", {
        name: /Distributed Agent & Isolated OS Worker Subprocesses/i,
      }),
    );
    expect(screen.getByText("OS Subprocess")).toBeInTheDocument();

    // 5. Quick Start tabs & copy
    fireEvent.click(screen.getByRole("tab", { name: /Docker Compose/i }));
    expect(screen.getByText(/docker compose up -d --build/)).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Copy" }));
    await waitFor(() => {
      expect(screen.getByText("Copied to clipboard")).toBeInTheDocument();
    });

    // Clipboard failure graceful handling
    writeText.mockRejectedValueOnce(new Error("denied"));
    fireEvent.click(screen.getByRole("tab", { name: /Ops & CI CLI/i }));
    fireEvent.click(screen.getByRole("button", { name: "Copy" }));
    await waitFor(() => {
      expect(screen.getByText(/rustcdc rotate-master-key/)).toBeInTheDocument();
    });
  });
});
