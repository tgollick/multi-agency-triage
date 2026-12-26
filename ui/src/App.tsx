import { useEffect, useState } from "react";
import Header from "./Header.tsx";
import PersonDossier from "./components/PersonDossier.tsx";
import TriageQueue from "./components/TriageQueue.tsx";
import { ApiError, getPerson, getTriage } from "./lib/api.ts";
import type { Actor, PersonDetail, RiskTier, TriagePerson } from "./types/api.ts";

const TIERS: Array<RiskTier | "ALL"> = ["ALL", "CRITICAL", "HIGH", "MEDIUM", "LOW"];

const App = () => {
  const [actor, setActor] = useState<Actor>({
    actorId: "nhs94vx2",
    role: "NHS_CLINICIAN",
  });

  // Queue state
  const [rows, setRows] = useState<TriagePerson[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<ApiError | null>(null);
  const [riskTier, setRiskTier] = useState<RiskTier | "ALL">("ALL");
  const [offset, setOffset] = useState(0);
  const [limit, setLimit] = useState(15);

  // Selected dossier state
  const [selectedPersonId, setSelectedPersonId] = useState<string | null>(null);
  const [personDetail, setPersonDetail] = useState<PersonDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState<string | null>(null);

  // Fetch triage queue whenever actor, filter, or page changes
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError(null);

    getTriage(
      actor,
      {
        limit,
        offset,
        riskTier: riskTier === "ALL" ? undefined : riskTier,
      },
      controller.signal,
    )
      .then((data) => {
        setRows(data);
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
  }, [actor, riskTier, offset, limit]);

  // Refetch selected person dossier whenever selection OR actor changes (live CBAC redaction)
  useEffect(() => {
    if (!selectedPersonId) {
      setPersonDetail(null);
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
  }, [actor, selectedPersonId]);

  const currentPage = Math.floor(offset / limit) + 1;
  const hasNextPage = rows.length === limit;

  return (
    <div className="min-h-screen bg-gray-100">
      <Header actor={actor} setActor={setActor} />

      <main className="mx-auto max-w-[1600px] p-6 flex flex-col gap-5">
        {/* Filter & Page-Size Bar */}
        <div className="flex flex-wrap items-center justify-between gap-4 rounded-md border border-gray-300 bg-white px-4 py-3">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs font-semibold uppercase text-gray-500 mr-1">Risk Tier:</span>
            {TIERS.map((tier) => (
              <button
                key={tier}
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
              />
            )}

            {/* Simple Prev / Next Pagination */}
            <div className="flex items-center justify-between rounded-md border border-gray-300 bg-white px-4 py-2 text-sm">
              <button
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
                disabled={!hasNextPage}
                onClick={() => setOffset(offset + limit)}
                className="rounded bg-blue-600 px-3 py-1.5 font-medium text-white hover:bg-blue-700 disabled:opacity-40 cursor-pointer disabled:cursor-not-allowed"
              >
                Next
              </button>
            </div>
          </div>

          <div className="lg:col-span-5 lg:sticky lg:top-6">
            <PersonDossier person={personDetail} loading={detailLoading} error={detailError} />
          </div>
        </div>
      </main>
    </div>
  );
};

export default App;
