import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import {
  ApiUnavailableState,
  ComingSoonState,
  EmptyState,
  ErrorState,
  PageLoadingSkeleton,
} from "@/components/layout/StateViews";
import { PageHeader } from "@/components/layout/PageHeader";
import { Button } from "@/components/ui/button";
import enMessages from "@/messages/en/common.json";
import ruMessages from "@/messages/ru/common.json";

function flattenKeys(obj: Record<string, unknown>, prefix = ""): string[] {
  const keys: string[] = [];
  for (const [k, v] of Object.entries(obj)) {
    const next = prefix ? `${prefix}.${k}` : k;
    if (v !== null && typeof v === "object" && !Array.isArray(v)) {
      keys.push(...flattenKeys(v as Record<string, unknown>, next));
    } else {
      keys.push(next);
    }
  }
  return keys.sort();
}

describe("Foundation UI components and i18n dictionary parity", () => {
  it("renders PageHeader with title, description, and action", () => {
    render(
      <PageHeader
        title="Datasets"
        description="Dataset management boundary."
        actions={<Button>Open</Button>}
      />,
    );
    expect(screen.getByRole("heading", { level: 1, name: "Datasets" })).toBeInTheDocument();
    expect(screen.getByText("Dataset management boundary.")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Open" })).toBeInTheDocument();
  });

  it("renders empty, error, unavailable, coming-soon, and loading views", () => {
    const { rerender } = render(
      <EmptyState icon={<span />} title="No data" description="Upload later." badge="M1" />,
    );
    expect(screen.getByText("No data")).toBeInTheDocument();
    expect(screen.getByText("M1")).toBeInTheDocument();

    rerender(<ErrorState title="Error occurred" description="Try again." />);
    expect(screen.getByText("Error occurred")).toBeInTheDocument();

    rerender(<ApiUnavailableState title="API offline" description="Start backend." />);
    expect(screen.getByText("API offline")).toBeInTheDocument();

    rerender(<ComingSoonState title="Later" description="Planned." />);
    expect(screen.getByText("Later")).toBeInTheDocument();

    rerender(<PageLoadingSkeleton label="Loading view" />);
    expect(screen.getByRole("status", { name: "Loading view" })).toBeInTheDocument();
  });

  it("keeps EN and RU translation dictionaries structurally identical", () => {
    const enKeys = flattenKeys(enMessages as Record<string, unknown>);
    const ruKeys = flattenKeys(ruMessages as Record<string, unknown>);
    expect(ruKeys).toEqual(enKeys);
  });
});
