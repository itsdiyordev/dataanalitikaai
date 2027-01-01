import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { ApiClientError, apiRequest, getApiBaseUrl } from "@/lib/api";

describe("apiRequest foundation client", () => {
  const originalFetch = globalThis.fetch;

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  afterEach(() => {
    globalThis.fetch = originalFetch;
    delete process.env.NEXT_PUBLIC_API_BASE_URL;
  });

  it("uses configured base URL without trailing slash", () => {
    process.env.NEXT_PUBLIC_API_BASE_URL = "https://api.example.com/api/v1///";
    expect(getApiBaseUrl()).toBe("https://api.example.com/api/v1");
  });

  it("sends X-Request-Id and parses JSON responses", async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ data: { status: "ok" }, meta: { trace_id: "req_1" } }), {
        status: 200,
        headers: { "content-type": "application/json", "X-Request-Id": "req_1" },
      }),
    );
    globalThis.fetch = fetchMock;

    const result = await apiRequest<{ data: { status: string } }>("/health/live", {
      traceId: "req_custom_01",
    });

    expect(result.data.status).toBe("ok");
    const [, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(new Headers(init.headers).get("X-Request-Id")).toBe("req_custom_01");
  });

  it("parses standardized FastAPI ErrorEnvelope into ApiClientError", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue(
      new Response(
        JSON.stringify({
          error: {
            code: "VALIDATION_ERROR",
            message: "Request validation failed.",
            details: [{ loc: ["body", "name"], type: "missing", message: "Field required" }],
            retryable: false,
          },
          meta: { trace_id: "req_err_42" },
        }),
        { status: 422, headers: { "content-type": "application/json" } },
      ),
    );

    await expect(apiRequest("/test")).rejects.toMatchObject({
      name: "ApiClientError",
      status: 422,
      code: "VALIDATION_ERROR",
      message: "Request validation failed.",
      traceId: "req_err_42",
      retryable: false,
    });
  });

  it("maps network failures to retryable NETWORK_ERROR", async () => {
    globalThis.fetch = vi.fn().mockRejectedValue(new TypeError("Failed to fetch"));

    await expect(apiRequest("/test")).rejects.toBeInstanceOf(ApiClientError);
    await expect(apiRequest("/test")).rejects.toMatchObject({
      code: "NETWORK_ERROR",
      status: 0,
      retryable: true,
    });
  });

  it("rejects non-JSON successful responses safely", async () => {
    globalThis.fetch = vi.fn().mockResolvedValue(
      new Response("<html>Oops</html>", {
        status: 200,
        headers: { "content-type": "text/html" },
      }),
    );

    await expect(apiRequest("/test")).rejects.toMatchObject({
      code: "INVALID_RESPONSE",
      status: 200,
      retryable: false,
    });
  });

  it("handles aborted requests via AbortSignal", async () => {
    const controller = new AbortController();
    controller.abort();

    await expect(apiRequest("/test", { signal: controller.signal })).rejects.toMatchObject({
      code: "REQUEST_ABORTED",
      retryable: false,
    });
  });
});
