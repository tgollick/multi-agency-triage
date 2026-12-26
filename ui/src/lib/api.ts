import type {
  Actor,
  PersonDetail,
  ReviewQueueItem,
  StewardDecisionRequest,
  StewardDecisionResponse,
  TriagePerson,
} from "../types/api";

const API_BASE_URL: string = import.meta.env.VITE_API_BASE_URL || "http://127.0.0.1:8000";

export interface TriageFilters {
  riskTier?: string;
  riskFactor?: string;
  limit?: number;
  offset?: number;
}

export class ApiError extends Error {
  readonly status: number;
  readonly detail: string;

  constructor(status: number, detail: string) {
    super(`API ${status}: ${detail}`);
    this.name = "ApiError";
    this.status = status;
    this.detail = detail;
  }
}

async function extractErrorDetails(res: Response): Promise<string> {
  try {
    const data: unknown = await res.json();

    if (typeof data === "object" && data != null && "detail" in data) {
      const { detail } = data as { detail: unknown };

      if (typeof detail === "string") return detail;

      if (Array.isArray(detail)) {
        return detail
          .map((item) =>
            typeof item === "object" && item !== null && "msg" in item
              ? String((item as { msg: unknown }).msg)
              : JSON.stringify(item),
          )
          .join("; ");
      }
    }
  } catch {}
  return res.statusText || "Request failed";
}

export async function apiFetch<T>(path: string, actor: Actor, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers);
  headers.set("X-Actor-Id", actor.actorId);
  headers.set("X-Actor-Role", actor.role);

  if (init.body !== undefined && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }

  const normalizedPath = path.startsWith("/") ? path.slice(1) : path;
  const res = await fetch(`${API_BASE_URL}/${normalizedPath}`, {
    ...init,
    headers,
  });

  if (!res.ok) {
    throw new ApiError(res.status, await extractErrorDetails(res));
  }

  if (res.status === 204) {
    return undefined as T;
  }

  const text = await res.text();
  try {
    return (text ? JSON.parse(text) : null) as T;
  } catch {
    throw new ApiError(res.status, `Invalid JSON response: ${text.slice(0, 200)}`);
  }
}

export function getTriage(
  actor: Actor,
  filters: TriageFilters = {},
  signal?: AbortSignal,
): Promise<TriagePerson[]> {
  const params = new URLSearchParams();

  if (filters.riskTier) params.set("risk_tier", filters.riskTier);
  if (filters.riskFactor) params.set("risk_factor", filters.riskFactor);
  if (filters.offset !== undefined) params.set("offset", String(filters.offset));
  if (filters.limit !== undefined) params.set("limit", String(filters.limit));

  const qs = params.toString();

  return apiFetch(qs ? `triage?${qs}` : "triage", actor, { signal });
}

export function getPerson(
  actor: Actor,
  personId: string,
  signal?: AbortSignal,
): Promise<PersonDetail> {
  return apiFetch(`people/${encodeURIComponent(personId)}`, actor, { signal });
}

export function getReviewQueue(
  actor: Actor,
  { limit = 50, offset = 0 } = {},
  signal?: AbortSignal,
): Promise<ReviewQueueItem[]> {
  const params = new URLSearchParams({
    limit: String(limit),
    offset: String(offset),
  });

  return apiFetch<ReviewQueueItem[]>(`review-queue?${params.toString()}`, actor, { signal });
}

export function submitReviewDecision(
  actor: Actor,
  payload: StewardDecisionRequest,
): Promise<StewardDecisionResponse> {
  return apiFetch("review-queue/decisions", actor, {
    method: "POST",
    body: JSON.stringify(payload),
  });
}
