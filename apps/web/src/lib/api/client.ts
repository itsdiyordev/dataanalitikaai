import { ApiClientError, type ApiErrorEnvelope } from "./types";

const DEFAULT_API_BASE_URL = "http://localhost:8000/api/v1";
const DEFAULT_TIMEOUT_MS = 15_000;
const TRACE_ID_HEADER = "X-Request-Id";

export interface ApiRequestOptions extends Omit<RequestInit, "body"> {
  body?: unknown;
  timeoutMs?: number;
  traceId?: string;
}

export function getApiBaseUrl(): string {
  const configured = process.env.NEXT_PUBLIC_API_BASE_URL?.trim();
  const base = configured && configured.length > 0 ? configured : DEFAULT_API_BASE_URL;
  return base.replace(/\/+$/, "");
}

function generateTraceId(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return `web_${crypto.randomUUID().replace(/-/g, "")}`;
  }
  return `web_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
}

function isErrorEnvelope(value: unknown): value is ApiErrorEnvelope {
  if (typeof value !== "object" || value === null) return false;
  const candidate = value as Partial<ApiErrorEnvelope>;
  return (
    typeof candidate.error === "object" &&
    candidate.error !== null &&
    typeof candidate.error.code === "string" &&
    typeof candidate.error.message === "string"
  );
}

async function safeParseJson(response: Response): Promise<unknown> {
  const contentType = response.headers.get("content-type") ?? "";
  if (!contentType.toLowerCase().includes("application/json")) {
    return null;
  }
  try {
    return await response.json();
  } catch {
    return null;
  }
}

/**
 * Typed HTTP request helper for FastAPI communication.
 * Authentication headers, refresh tokens, and cookies are intentionally omitted
 * until the Auth task is implemented.
 */
export async function apiRequest<T>(path: string, options: ApiRequestOptions = {}): Promise<T> {
  const { body, timeoutMs = DEFAULT_TIMEOUT_MS, traceId, headers, signal, ...rest } = options;

  const normalizedPath = path.startsWith("/") ? path : `/${path}`;
  const url = `${getApiBaseUrl()}${normalizedPath}`;
  const requestTraceId = traceId ?? generateTraceId();

  const requestHeaders = new Headers(headers);
  requestHeaders.set(TRACE_ID_HEADER, requestTraceId);
  if (body !== undefined && !requestHeaders.has("Content-Type")) {
    requestHeaders.set("Content-Type", "application/json");
  }

  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(new Error("timeout")), timeoutMs);

  const onExternalAbort = () => controller.abort(signal?.reason);
  if (signal) {
    if (signal.aborted) {
      clearTimeout(timeoutId);
      throw new ApiClientError({
        status: 0,
        code: "REQUEST_ABORTED",
        message: "Request was cancelled.",
        traceId: requestTraceId,
        retryable: false,
      });
    }
    signal.addEventListener("abort", onExternalAbort, { once: true });
  }

  try {
    const response = await fetch(url, {
      ...rest,
      headers: requestHeaders,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal: controller.signal,
    });

    const responseTraceId = response.headers.get(TRACE_ID_HEADER) ?? requestTraceId;
    const parsed = await safeParseJson(response);

    if (!response.ok) {
      if (isErrorEnvelope(parsed)) {
        throw new ApiClientError({
          status: response.status,
          code: parsed.error.code,
          message: parsed.error.message,
          details: parsed.error.details,
          retryable: parsed.error.retryable,
          traceId: parsed.meta?.trace_id ?? responseTraceId,
        });
      }
      throw new ApiClientError({
        status: response.status,
        code: response.status >= 500 ? "INTERNAL_SERVER_ERROR" : "HTTP_ERROR",
        message: `Request failed with status ${response.status}.`,
        traceId: responseTraceId,
        retryable: response.status >= 500 || response.status === 429,
      });
    }

    if (response.status === 204) {
      return undefined as T;
    }

    if (parsed === null) {
      throw new ApiClientError({
        status: response.status,
        code: "INVALID_RESPONSE",
        message: "Server returned an unexpected non-JSON response.",
        traceId: responseTraceId,
        retryable: false,
      });
    }

    return parsed as T;
  } catch (err) {
    if (err instanceof ApiClientError) {
      throw err;
    }
    if (controller.signal.aborted) {
      const isTimeout =
        controller.signal.reason instanceof Error && controller.signal.reason.message === "timeout";
      throw new ApiClientError({
        status: 0,
        code: isTimeout ? "REQUEST_TIMEOUT" : "REQUEST_ABORTED",
        message: isTimeout ? "Request timed out." : "Request was cancelled.",
        traceId: requestTraceId,
        retryable: isTimeout,
      });
    }
    throw new ApiClientError({
      status: 0,
      code: "NETWORK_ERROR",
      message: "Unable to reach the server.",
      traceId: requestTraceId,
      retryable: true,
    });
  } finally {
    clearTimeout(timeoutId);
    signal?.removeEventListener("abort", onExternalAbort);
  }
}
