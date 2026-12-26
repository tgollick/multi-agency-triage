import { useEffect, useState } from "react";
import { ApiError, getReviewQueue, submitReviewDecision } from "../lib/api";
import type {
  Actor,
  DecisionType,
  MentionSummary,
  ReviewQueueItem,
  StewardDecisionResponse,
} from "../types/api";

const AGENCY_LABELS: Record<string, { label: string; style: string }> = {
  police_cad: { label: "Police CAD", style: "bg-blue-100 text-blue-800" },
  nhs_111: { label: "NHS 111", style: "bg-emerald-100 text-emerald-800" },
  la_safeguarding: {
    label: "LA Safeguarding",
    style: "bg-purple-100 text-purple-800",
  },
};

const COMPARE_FIELDS: Array<{ key: keyof MentionSummary; label: string }> = [
  { key: "full_name_norm", label: "Full Name" },
  { key: "given_name", label: "Given Name" },
  { key: "family_name", label: "Family Name" },
  { key: "dob", label: "Date of Birth" },
  { key: "nhs_number", label: "NHS Number" },
  { key: "postcode", label: "Postcode" },
  { key: "phone", label: "Phone" },
  { key: "source_record_id", label: "Source Record ID" },
];

const pairKey = (item: Pick<ReviewQueueItem, "mention_id_a" | "mention_id_b">) =>
  `${item.mention_id_a}::${item.mention_id_b}`;

const AgencyBadge = ({ source }: { source: string }) => {
  const meta = AGENCY_LABELS[source] ?? {
    label: source,
    style: "bg-gray-200 text-gray-800",
  };
  return (
    <span className={`rounded px-2 py-0.5 text-xs font-medium ${meta.style}`}>{meta.label}</span>
  );
};

type Props = {
  actor: Actor;
  focusMentionIds: string[];
  onBackToTriage: () => void;
};

const ReviewQueue = ({ actor, focusMentionIds, onBackToTriage }: Props) => {
  const [items, setItems] = useState<ReviewQueueItem[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);

  // Decision form state
  const [rationale, setRationale] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [submitError, setSubmitError] = useState<string | null>(null);
  const [lastDecision, setLastDecision] = useState<StewardDecisionResponse | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError(null);
    setSubmitError(null);

    getReviewQueue(actor, { limit: 100, offset: 0 }, controller.signal)
      .then((data) => {
        setItems(data);

        // If navigated from a specific person's dossier, jump straight to their pair
        const focusSet = new Set(focusMentionIds);
        const focusedMatch =
          focusSet.size > 0
            ? data.find(
                (item) => focusSet.has(item.mention_id_a) || focusSet.has(item.mention_id_b),
              )
            : undefined;

        setSelectedKey((prev) => {
          if (focusedMatch) return pairKey(focusedMatch);
          if (prev && data.some((i) => pairKey(i) === prev)) return prev;
          return data[0] ? pairKey(data[0]) : null;
        });
      })
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") return;
        setItems([]);
        setSelectedKey(null);
        setError(err instanceof ApiError ? err : new ApiError(0, String(err)));
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });

    return () => controller.abort();
  }, [actor, focusMentionIds]);

  const selectedItem = items.find((item) => pairKey(item) === selectedKey) ?? null;

  const handleDecision = async (decision: DecisionType) => {
    if (!selectedItem) return;

    const cleanRationale = rationale.trim();
    if (!cleanRationale) {
      setSubmitError("A rationale is required for the audit log before submitting.");
      return;
    }

    setSubmitting(true);
    setSubmitError(null);

    try {
      const saved = await submitReviewDecision(actor, {
        mention_id_a: selectedItem.mention_id_a,
        mention_id_b: selectedItem.mention_id_b,
        decision,
        rationale: cleanRationale,
      });

      setLastDecision(saved);
      setRationale("");

      const removedKey = pairKey(selectedItem);
      const remaining = items.filter((item) => pairKey(item) !== removedKey);
      setItems(remaining);
      setSelectedKey(remaining[0] ? pairKey(remaining[0]) : null);
    } catch (err: unknown) {
      setSubmitError(err instanceof Error ? err.message : String(err));
    } finally {
      setSubmitting(false);
    }
  };

  // Explicit RBAC locked panel when FastAPI returns 403
  if (error?.status === 403) {
    return (
      <div className="mx-auto max-w-2xl rounded-md border border-amber-300 bg-white p-8 text-center shadow-xs">
        <span className="inline-block rounded bg-amber-100 px-2.5 py-1 font-mono text-xs font-semibold text-amber-900 border border-amber-300">
          HTTP 403 · ACCESS RESTRICTED
        </span>
        <h2 className="mt-4 text-lg font-semibold text-gray-900">MASH Coordinator Role Required</h2>
        <p className="mt-2 text-sm text-gray-600">{error.detail}</p>
        <p className="mt-1 text-xs text-gray-500">
          Switch the active actor to <strong>MASH Coordinator</strong> in the top bar to review
          entity-resolution pairs, or return to your triage view.
        </p>
        <button
          type="button"
          onClick={onBackToTriage}
          className="mt-5 rounded bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 cursor-pointer"
        >
          ← Back to Triage Queue
        </button>
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-5">
      {/* Top Action Bar */}
      <div className="flex flex-wrap items-center justify-between gap-4 rounded-md border border-gray-300 bg-white px-4 py-3">
        <div>
          <h2 className="text-base font-semibold text-gray-900">
            Entity Resolution Stewardship Queue
          </h2>
          <p className="text-xs text-gray-600">
            {loading
              ? "Loading pending match candidates..."
              : `${items.length} pending Tier 4 ${
                  items.length === 1 ? "pair" : "pairs"
                } awaiting human verification`}
          </p>
        </div>

        <button
          type="button"
          onClick={onBackToTriage}
          className="rounded bg-gray-200 px-3 py-1.5 text-sm font-medium text-gray-800 hover:bg-gray-300 cursor-pointer"
        >
          ← Back to Triage Queue
        </button>
      </div>

      {/* Confirmation Banner After Submitting a Decision */}
      {lastDecision && (
        <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-emerald-300 bg-emerald-50 px-4 py-3 text-sm text-emerald-900">
          <div>
            <span className="font-semibold">Recorded {lastDecision.decision}</span> for{" "}
            <span className="font-mono text-xs">{lastDecision.mention_id_a}</span> ↔{" "}
            <span className="font-mono text-xs">{lastDecision.mention_id_b}</span> by{" "}
            <span className="font-mono text-xs">{lastDecision.decided_by}</span>. Run{" "}
            <code className="rounded bg-emerald-100 px-1.5 py-0.5 text-xs">
              make resolve gold serve
            </code>{" "}
            to apply this override to Gold profiles and risk scores.
          </div>
          <button
            type="button"
            onClick={() => setLastDecision(null)}
            className="text-xs font-medium text-emerald-800 underline cursor-pointer"
          >
            Dismiss
          </button>
        </div>
      )}

      {error && (
        <div className="rounded-md border border-red-300 bg-red-50 p-4 text-sm text-red-800">
          {error.message}
        </div>
      )}

      {loading ? (
        <div className="rounded-md border border-gray-300 bg-white p-8 text-center text-sm text-gray-600">
          Loading review queue...
        </div>
      ) : items.length === 0 ? (
        <div className="rounded-md border border-gray-300 bg-white p-10 text-center">
          <p className="text-base font-semibold text-gray-900">All pending review pairs resolved</p>
          <p className="mt-1 text-sm text-gray-600">
            There are no unreviewed Tier 4 candidate edges remaining.
          </p>
          <button
            type="button"
            onClick={onBackToTriage}
            className="mt-4 rounded bg-blue-600 px-4 py-2 text-sm font-medium text-white hover:bg-blue-700 cursor-pointer"
          >
            ← Back to Triage Queue
          </button>
        </div>
      ) : (
        <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
          {/* Left Column: Pending Candidate List */}
          <div className="lg:col-span-5 overflow-hidden rounded-md border border-gray-300 bg-white">
            <div className="bg-gray-200 px-4 py-2.5 text-xs font-semibold uppercase text-gray-700">
              Pending Pairs ({items.length})
            </div>
            <ul className="divide-y divide-gray-200 max-h-[75vh] overflow-y-auto">
              {items.map((item) => {
                const key = pairKey(item);
                const isSelected = key === selectedKey;
                return (
                  <li key={key}>
                    <button
                      type="button"
                      onClick={() => {
                        setSelectedKey(key);
                        setSubmitError(null);
                      }}
                      className={`w-full text-left px-4 py-3 transition-colors cursor-pointer ${
                        isSelected
                          ? "bg-blue-50 ring-1 ring-inset ring-blue-400"
                          : "hover:bg-gray-50"
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-semibold text-sm text-gray-900 truncate">
                          {item.mention_a.full_name_norm ?? "Unknown"}
                        </span>
                        <span className="rounded bg-amber-100 px-2 py-0.5 font-mono text-xs font-semibold text-amber-900">
                          {Math.round(item.confidence_score * 100)}%
                        </span>
                      </div>

                      <div className="mt-1.5 flex flex-wrap items-center gap-1.5">
                        <AgencyBadge source={item.mention_a.source_system} />
                        <span className="text-xs text-gray-400">↔</span>
                        <AgencyBadge source={item.mention_b.source_system} />
                      </div>

                      <div className="mt-1.5 font-mono text-[11px] text-gray-500 truncate">
                        {item.mention_id_a} ↔ {item.mention_id_b}
                      </div>
                    </button>
                  </li>
                );
              })}
            </ul>
          </div>

          {/* Right Column: Side-by-Side Diff + Decision Controls */}
          <div className="lg:col-span-7 lg:sticky lg:top-6">
            {selectedItem && (
              <div className="flex flex-col gap-4">
                <section className="rounded-md border border-gray-300 bg-white overflow-hidden">
                  <div className="border-b border-gray-200 bg-gray-50 px-5 py-4 flex flex-wrap items-center justify-between gap-3">
                    <div>
                      <h3 className="text-sm font-semibold text-gray-900">
                        Candidate Match Comparison
                      </h3>
                      <div className="mt-1 flex flex-wrap items-center gap-1.5">
                        {selectedItem.matched_rules.map((rule) => (
                          <span
                            key={rule}
                            className="rounded bg-gray-200 px-2 py-0.5 font-mono text-xs text-gray-800"
                          >
                            {rule}
                          </span>
                        ))}
                      </div>
                    </div>

                    <div className="text-right">
                      <div className="text-xs uppercase text-gray-500">Confidence</div>
                      <div className="font-mono text-lg font-bold text-amber-800">
                        {Math.round(selectedItem.confidence_score * 100)}%
                      </div>
                    </div>
                  </div>

                  {/* Side-by-Side Attribute Diff Table */}
                  <table className="w-full text-left text-sm">
                    <thead className="bg-gray-100 text-xs uppercase text-gray-600 border-b border-gray-200">
                      <tr>
                        <th className="px-4 py-2.5 w-1/4">Field</th>
                        <th className="px-4 py-2.5 w-1/3">
                          <div className="flex flex-col gap-1">
                            <AgencyBadge source={selectedItem.mention_a.source_system} />
                            <span className="font-mono text-[11px] normal-case text-gray-500">
                              {selectedItem.mention_id_a}
                            </span>
                          </div>
                        </th>
                        <th className="px-4 py-2.5 w-1/3">
                          <div className="flex flex-col gap-1">
                            <AgencyBadge source={selectedItem.mention_b.source_system} />
                            <span className="font-mono text-[11px] normal-case text-gray-500">
                              {selectedItem.mention_id_b}
                            </span>
                          </div>
                        </th>
                        <th className="px-4 py-2.5 text-right">Status</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-gray-200">
                      {COMPARE_FIELDS.map(({ key, label }) => {
                        const valA = selectedItem.mention_a[key];
                        const valB = selectedItem.mention_b[key];
                        const bothPresent = valA !== null && valB !== null;
                        const isMatch = bothPresent && valA === valB;
                        const isDiff = bothPresent && valA !== valB;

                        return (
                          <tr
                            key={key}
                            className={
                              isMatch ? "bg-emerald-50/60" : isDiff ? "bg-amber-50/70" : ""
                            }
                          >
                            <td className="px-4 py-2.5 text-xs font-medium uppercase text-gray-500">
                              {label}
                            </td>
                            <td className="px-4 py-2.5 font-mono text-xs text-gray-900">
                              {valA ?? <span className="text-gray-400">—</span>}
                            </td>
                            <td className="px-4 py-2.5 font-mono text-xs text-gray-900">
                              {valB ?? <span className="text-gray-400">—</span>}
                            </td>
                            <td className="px-4 py-2.5 text-right whitespace-nowrap">
                              {isMatch && (
                                <span className="rounded bg-emerald-100 px-2 py-0.5 text-[11px] font-semibold text-emerald-800">
                                  Match
                                </span>
                              )}
                              {isDiff && (
                                <span className="rounded bg-amber-100 px-2 py-0.5 text-[11px] font-semibold text-amber-900">
                                  Diff
                                </span>
                              )}
                              {!bothPresent && (
                                <span className="text-[11px] text-gray-400">Partial</span>
                              )}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </section>

                {/* Steward Decision Form */}
                <section className="rounded-md border border-gray-300 bg-white p-5">
                  <label
                    htmlFor="steward-rationale"
                    className="block text-xs font-semibold uppercase tracking-wide text-gray-700"
                  >
                    Stewardship Rationale (Logged to Audit Trail)
                  </label>
                  <textarea
                    id="steward-rationale"
                    rows={3}
                    value={rationale}
                    onChange={(e) => {
                      setRationale(e.target.value);
                      if (submitError) setSubmitError(null);
                    }}
                    placeholder="e.g. Same DOB and exact full name across Police CAD and LA Safeguarding; address differs due to temporary placement."
                    className="mt-2 w-full rounded border border-gray-300 p-2.5 text-sm text-gray-900 focus:border-blue-500 focus:outline-none"
                  />

                  {submitError && (
                    <p className="mt-2 text-xs font-medium text-red-700">{submitError}</p>
                  )}

                  <div className="mt-4 flex flex-wrap items-center justify-end gap-3">
                    <button
                      type="button"
                      disabled={submitting}
                      onClick={() => handleDecision("REJECT")}
                      className="rounded border border-red-300 bg-red-50 px-4 py-2 text-sm font-semibold text-red-800 hover:bg-red-100 disabled:opacity-50 cursor-pointer disabled:cursor-not-allowed"
                    >
                      {submitting ? "Saving..." : "Reject Match"}
                    </button>
                    <button
                      type="button"
                      disabled={submitting}
                      onClick={() => handleDecision("APPROVE")}
                      className="rounded bg-emerald-600 px-4 py-2 text-sm font-semibold text-white hover:bg-emerald-700 disabled:opacity-50 cursor-pointer disabled:cursor-not-allowed"
                    >
                      {submitting ? "Saving..." : "Approve Merge"}
                    </button>
                  </div>
                </section>
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
};

export default ReviewQueue;
