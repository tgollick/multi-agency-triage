import { useEffect, useState } from "react";
import Header, { type ActiveTab } from "./Header.tsx";
import PersonDossier from "./components/PersonDossier.tsx";
import ReviewQueue from "./components/ReviewQueue.tsx";
import TriageQueue from "./components/TriageQueue.tsx";
import { ApiError, getPerson, getTriage } from "./lib/api.ts";
import type { Actor, PersonDetail, RiskTier, TriagePerson } from "./types/api.ts";

const TIERS: Array<RiskTier | "ALL"> = ["ALL", "CRITICAL", "HIGH", "MEDIUM", "LOW"];

const App = () => {
  const [actor, setActor] = useState<Actor>({
    actorId: "nhs94vx2",
    role: "NHS_CLINICIAN",
  });
  const [activeTab, setActiveTab] = useState<ActiveTab>("triage");
  const [focusMentionIds, setFocusMentionIds] = useState<string[]>([]);

  // Triage queue state
  const [rows, setRows] = useState<TriagePerson[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);
  const [riskTier, setRiskTier] = useState<RiskTier | "ALL">("ALL");
  const [riskFactor, setRiskFactor] = useState<string>("");
  const [knownFactors, setKnownFactors] = useState<string[]>([]);
  const [offset, setOffset] = useState(0);
  const [limit, setLimit] = useState(15);

  // Selected dossier state
  const [selectedPersonId, setSelectedPersonId] = useState<string | null>(null);
  const [personDetail, setPersonDetail] = useState<PersonDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState<string | null>(null);

  useEffect(() => {
    if (activeTab !== "triage") return;

    const controller = new AbortController();
    setLoading(true);
    setError(null);

    getTriage(
      actor,
      {
        limit,
        offset,
        riskTier: riskTier === "ALL" ? undefined : riskTier,
        riskFactor: riskFactor || undefined,
      },
      controller.signal,
    )
      .then((data) => {
        setRows(data);
        setKnownFactors((prev) => {
          const merged = new Set(prev);
          for (const person of data) {
            for (const factor of person.risk_factors) merged.add(factor);
          }
          return Array.from(merged).sort();
        });
        setSelectedPersonId((prev) =>
          prev && data.some((p) => p.person_id === prev) ? prev : (data[0]?.person_id ?? null),
        );
      })
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") return;
        setError(err instanceof ApiError ? err : new ApiError(0, String(err)));
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });

    return () => controller.abort();
  }, [actor, activeTab, riskTier, riskFactor, offset, limit]);

  useEffect(() => {
    if (activeTab !== "triage" || !selectedPersonId) {
      if (!selectedPersonId) setPersonDetail(null);
      return;
    }

    const controller = new AbortController();
    setDetailLoading(true);
    setDetailError(null);

    getPerson(actor, selectedPersonId, controller.signal)
      .then(setPersonDetail)
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === "AbortError") return;
        setDetailError(err instanceof Error ? err.message : String(err));
      })
      .finally(() => {
        if (!controller.signal.aborted) setDetailLoading(false);
      });

    return () => controller.abort();
  }, [actor, activeTab, selectedPersonId]);

  const handleTabChange = (tab: ActiveTab) => {
    if (tab === "triage") setFocusMentionIds([]);
    setActiveTab(tab);
  };

  const handleReviewPerson = (mentionIds: string[]) => {
    setFocusMentionIds(mentionIds);
    setActiveTab("review");
  };

  const currentPage = Math.floor(offset / limit) + 1;
  const hasNextPage = rows.length === limit;

  return (
    <div className="min-h-screen bg-gray-100">
      <Header
        actor={actor}
        setActor={setActor}
        activeTab={activeTab}
        onTabChange={handleTabChange}
      />

      <main className="mx-auto max-w-[1600px] p-6 flex flex-col gap-5">
        {activeTab === "review" ? (
          <ReviewQueue
            actor={actor}
            focusMentionIds={focusMentionIds}
            onBackToTriage={() => handleTabChange("triage")}
          />
        ) : (
          <>
            {/* Filter & Page-Size Bar */}
            <div className="flex flex-wrap items-center justify-between gap-4 rounded-md border border-gray-300 bg-white px-4 py-3">
              <div className="flex flex-wrap items-center gap-4">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="text-xs font-semibold uppercase text-gray-500 mr-1">
                    Risk Tier:
                  </span>
                  {TIERS.map((tier) => (
                    <button
                      key={tier}
                      type="button"
                      onClick={() => {
                        setRiskTier(tier);
                        setOffset(0);
                      }}
                      className={`px-3 py-1 rounded text-xs font-semibold cursor-pointer ${
                        riskTier === tier
                          ? "bg-blue-600 text-white"
                          : "bg-gray-200 text-gray-800 hover:bg-gray-300"
                      }`}
                    >
                      {tier}
                    </button>
                  ))}
                </div>

                <div className="flex flex-wrap items-center gap-2">
                  <label
                    htmlFor="riskFactor"
                    className="text-xs font-semibold uppercase text-gray-500"
                  >
                    Factor:
                  </label>
                  <select
                    id="riskFactor"
                    value={riskFactor}
                    onChange={(e) => {
                      setRiskFactor(e.target.value);
                      setOffset(0);
                    }}
                    className="rounded border border-gray-300 bg-gray-50 px-2 py-1 text-xs text-gray-800"
                  >
                    <option value="">All risk factors</option>
                    {knownFactors.map((factor) => (
                      <option key={factor} value={factor}>
                        {factor.replaceAll("_", " ")}
                      </option>
                    ))}
                  </select>

                  {(riskTier !== "ALL" || riskFactor !== "") && (
                    <button
                      type="button"
                      onClick={() => {
                        setRiskTier("ALL");
                        setRiskFactor("");
                        setOffset(0);
                      }}
                      className="text-xs font-medium text-blue-600 hover:underline cursor-pointer"
                    >
                      Reset
                    </button>
                  )}
                </div>
              </div>

              <div className="flex items-center gap-2 text-sm">
                <label htmlFor="pageSize" className="text-gray-600">
                  Rows:
                </label>
                <select
                  id="pageSize"
                  value={limit}
                  onChange={(e) => {
                    setLimit(Number(e.target.value));
                    setOffset(0);
                  }}
                  className="rounded border border-gray-300 bg-gray-50 px-2 py-1 text-sm"
                >
                  {[10, 15, 25, 50].map((size) => (
                    <option key={size} value={size}>
                      {size}
                    </option>
                  ))}
                </select>
              </div>
            </div>

            {error && (
              <div className="rounded-md border border-red-300 bg-red-50 p-4 text-sm text-red-800">
                {error.message}
              </div>
            )}

            {/* Master–Detail Split */}
            <div className="grid grid-cols-1 lg:grid-cols-12 gap-6 items-start">
              <div className="lg:col-span-7 flex flex-col gap-4">
                {loading ? (
                  <div className="rounded-md border border-gray-300 bg-white p-8 text-center text-sm text-gray-600">
                    Loading triage queue...
                  </div>
                ) : (
                  <TriageQueue
                    rows={rows}
                    selectedPersonId={selectedPersonId}
                    onSelect={setSelectedPersonId}
                    activeRiskFactor={riskFactor}
                    onSelectRiskFactor={(factor) => {
                      setRiskFactor((prev) => (prev === factor ? "" : factor));
                      setOffset(0);
                    }}
                  />
                )}

                <div className="flex items-center justify-between rounded-md border border-gray-300 bg-white px-4 py-2 text-sm">
                  <button
                    type="button"
                    disabled={offset === 0}
                    onClick={() => setOffset(Math.max(0, offset - limit))}
                    className="rounded bg-gray-200 px-3 py-1.5 font-medium hover:bg-gray-300 disabled:opacity-40 cursor-pointer disabled:cursor-not-allowed"
                  >
                    Previous
                  </button>
                  <span className="text-gray-600">
                    Page {currentPage} · Showing {rows.length} people
                  </span>
                  <button
                    type="button"
                    disabled={!hasNextPage}
                    onClick={() => setOffset(offset + limit)}
                    className="rounded bg-blue-600 px-3 py-1.5 font-medium text-white hover:bg-blue-700 disabled:opacity-40 cursor-pointer disabled:cursor-not-allowed"
                  >
                    Next
                  </button>
                </div>
              </div>

              <div className="lg:col-span-5 lg:sticky lg:top-6">
                <PersonDossier
                  person={personDetail}
                  loading={detailLoading}
                  error={detailError}
                  onReviewPerson={handleReviewPerson}
                />
              </div>
            </div>
          </>
        )}
      </main>
    </div>
  );
};

export default App;
