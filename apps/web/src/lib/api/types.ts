/**
 * Standard API types matching docs/22_API_AND_INTERNAL_CONTRACTS.md
 * and the FastAPI foundation error envelope (TASK 1.3).
 */

export interface ApiMeta {
  trace_id: string | null;
  api_version?: string;
  pagination?: {
    limit: number;
    has_more: boolean;
    next_cursor: string | null;
  };
}

export interface ApiResponse<T> {
  data: T;
  meta: ApiMeta;
}

export interface ApiErrorDetail {
  code: string;
  message: string;
  details?: Record<string, unknown> | Array<Record<string, unknown>> | null;
  retryable: boolean;
}

export interface ApiErrorEnvelope {
  error: ApiErrorDetail;
  meta: ApiMeta;
}

export class ApiClientError extends Error {
  public readonly status: number;
  public readonly code: string;
  public readonly traceId: string | null;
  public readonly retryable: boolean;
  public readonly details: ApiErrorDetail["details"];

  constructor(params: {
    status: number;
    code: string;
    message: string;
    traceId?: string | null;
    retryable?: boolean;
    details?: ApiErrorDetail["details"];
  }) {
    super(params.message);
    this.name = "ApiClientError";
    this.status = params.status;
    this.code = params.code;
    this.traceId = params.traceId ?? null;
    this.retryable = params.retryable ?? false;
    this.details = params.details ?? null;
  }
}

export interface HealthCheckResponse {
  status: "ok" | "unavailable";
  check: "live" | "ready";
  version: string;
  checks: Record<string, "ok" | "not_configured">;
}
