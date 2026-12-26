import type { RiskTier, TriagePerson } from "../types/api";

const TIER_STYLES: Record<RiskTier, string> = {
  CRITICAL: "bg-red-600 text-white",
  HIGH: "bg-orange-500 text-white",
  MEDIUM: "bg-amber-400 text-gray-900",
  LOW: "bg-gray-300 text-gray-800",
};

const AGENCY_LABELS: Record<string, { label: string; style: string }> = {
  police_cad: { label: "Police CAD", style: "bg-blue-100 text-blue-800" },
  nhs_111: { label: "NHS 111", style: "bg-emerald-100 text-emerald-800" },
  la_safeguarding: { label: "LA Safeguarding", style: "bg-purple-100 text-purple-800" },
};

type Props = {
  rows: TriagePerson[];
  selectedPersonId: string | null;
  onSelect: (personId: string) => void;
  activeRiskFactor?: string;
  onSelectRiskFactor?: (factor: string) => void;
};

const TriageQueue = ({
  rows,
  selectedPersonId,
  onSelect,
  activeRiskFactor,
  onSelectRiskFactor,
}: Props) => {
  if (rows.length === 0) {
    return (
      <div className="rounded-md bg-gray-100 p-8 text-center text-gray-600">
        No people match the current filter.
      </div>
    );
  }

  return (
    <div className="overflow-hidden rounded-md border border-gray-300 bg-white">
      <table className="w-full text-left text-sm">
        <thead className="bg-gray-200 text-xs uppercase text-gray-700">
          <tr>
            <th className="px-4 py-3">Risk</th>
            <th className="px-4 py-3">Person</th>
            <th className="px-4 py-3">Agencies</th>
            <th className="px-4 py-3">Signals</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-gray-200">
          {rows.map((person) => {
            const isSelected = person.person_id === selectedPersonId;
            return (
              <tr
                key={person.person_id}
                onClick={() => onSelect(person.person_id)}
                className={`cursor-pointer transition-colors ${
                  isSelected ? "bg-blue-50 ring-1 ring-inset ring-blue-400" : "hover:bg-gray-50"
                }`}
              >
                <td className="px-4 py-3 align-top whitespace-nowrap">
                  <div className="flex items-center gap-2">
                    <span
                      className={`rounded px-2 py-0.5 text-xs font-semibold ${
                        TIER_STYLES[person.risk_tier] ?? "bg-gray-200 text-gray-800"
                      }`}
                    >
                      {person.risk_tier}
                    </span>
                    <span className="font-mono font-semibold text-gray-900">
                      {person.risk_score}
                    </span>
                  </div>
                </td>

                <td className="px-4 py-3 align-top">
                  <div className="font-semibold text-gray-900">
                    {person.full_name_norm ?? "Unknown Name"}
                  </div>
                  <div className="font-mono text-xs text-gray-500">{person.person_id}</div>
                  <div className="mt-0.5 text-xs text-gray-600">
                    DOB: {person.dob ?? "—"} · {person.postcode ?? "No postcode"}
                  </div>
                </td>

                <td className="px-4 py-3 align-top">
                  <div className="flex flex-wrap gap-1">
                    {person.agencies_involved.map((agency) => {
                      const meta = AGENCY_LABELS[agency] ?? {
                        label: agency,
                        style: "bg-gray-200 text-gray-800",
                      };
                      return (
                        <span
                          key={agency}
                          className={`rounded px-2 py-0.5 text-xs font-medium ${meta.style}`}
                        >
                          {meta.label}
                        </span>
                      );
                    })}
                  </div>
                  <div className="mt-1 text-xs text-gray-500">
                    {person.mention_count} linked{" "}
                    {person.mention_count === 1 ? "record" : "records"}
                  </div>
                </td>

                <td className="px-4 py-3 align-top">
                  <div className="flex flex-wrap gap-1">
                    {person.has_officer_safety_warning && (
                      <span className="rounded bg-red-100 px-2 py-0.5 text-xs font-semibold text-red-800">
                        Officer Safety
                      </span>
                    )}
                    {person.has_pending_review && (
                      <span className="rounded bg-amber-100 px-2 py-0.5 text-xs font-semibold text-amber-900">
                        Pending ER Review
                      </span>
                    )}
                    {person.risk_factors.slice(0, 2).map((factor) => {
                      const isActive = activeRiskFactor === factor;
                      return (
                        <button
                          key={factor}
                          type="button"
                          onClick={(e) => {
                            e.stopPropagation();
                            onSelectRiskFactor?.(factor);
                          }}
                          className={`rounded px-2 py-0.5 text-xs border cursor-pointer transition-colors ${
                            isActive
                              ? "bg-blue-600 text-white border-blue-600"
                              : "bg-gray-100 text-gray-700 border-gray-300 hover:bg-gray-200"
                          }`}
                        >
                          {factor.replaceAll("_", " ")}
                        </button>
                      );
                    })}
                    {person.risk_factors.length > 2 && (
                      <span className="text-xs text-gray-500 self-center">
                        +{person.risk_factors.length - 2} more
                      </span>
                    )}
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
};

export default TriageQueue;
