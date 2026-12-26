import type { PersonDetail } from "../types/api";
import FieldValue from "./FieldValue";

type Props = {
  person: PersonDetail | null;
  loading: boolean;
  error: string | null;
  onReviewPerson?: (mentionIds: string[]) => void;
};

const PersonDossier = ({ person, loading, error, onReviewPerson }: Props) => {
  if (loading) {
    return (
      <div className="rounded-md border border-gray-300 bg-gray-100 p-6 text-sm text-gray-600">
        Loading person dossier...
      </div>
    );
  }

  if (error) {
    return (
      <div className="rounded-md border border-red-300 bg-red-50 p-6 text-sm text-red-800">
        {error}
      </div>
    );
  }

  if (!person) {
    return (
      <div className="rounded-md border border-dashed border-gray-300 bg-gray-50 p-10 text-center text-sm text-gray-500">
        Select a person from the triage queue to inspect multi-agency details, governance markings,
        and linked source records.
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      {person.has_pending_review && onReviewPerson && (
        <div className="flex items-center justify-between gap-3 rounded-md border border-amber-300 bg-amber-50 px-4 py-3">
          <div className="text-xs text-amber-900">
            <span className="font-semibold">Pending ER Review:</span> This profile has an unverified
            Tier 4 candidate match.
          </div>
          <button
            type="button"
            onClick={() => onReviewPerson(person.mentions.map((m) => m.mention_id))}
            className="shrink-0 rounded bg-amber-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-amber-700 cursor-pointer"
          >
            Review Match →
          </button>
        </div>
      )}
      {/* Golden Profile Header */}
      <section className="rounded-md border border-gray-300 bg-white p-5">
        <div className="flex items-start justify-between gap-4">
          <div>
            <h2 className="text-lg font-semibold text-gray-900">
              {person.full_name_norm ?? "Unknown Name"}
            </h2>
            <p className="font-mono text-xs text-gray-500">{person.person_id}</p>
          </div>
          <div className="text-right">
            <span className="text-xs uppercase text-gray-500">Risk Score</span>
            <div className="text-xl font-bold text-gray-900">
              {person.risk_score}{" "}
              <span className="text-sm font-semibold text-gray-600">({person.risk_tier})</span>
            </div>
          </div>
        </div>

        <dl className="mt-4 grid grid-cols-2 gap-3 border-t border-gray-200 pt-4">
          <FieldValue label="DOB" value={person.dob} />
          <FieldValue label="NHS Number" value={person.nhs_number} />
          <FieldValue label="Postcode" value={person.postcode} />
          <FieldValue label="Phone" value={person.phone} />
          <FieldValue label="Risk Factors" value={person.risk_factors} fullWidth />
          <FieldValue label="CBAC Markings" value={person.required_markings} fullWidth />
        </dl>
      </section>

      {/* Police CAD Card */}
      <section className="rounded-md border border-gray-300 border-l-4 border-l-blue-500 bg-white p-5">
        <h3 className="text-sm font-semibold text-blue-900">
          Police CAD ({person.cad_incident_count} total · {person.open_cad_count} open ·{" "}
          {person.immediate_cad_count} immediate)
        </h3>
        <dl className="mt-3 grid grid-cols-2 gap-3">
          <FieldValue label="Officer Safety Warning" value={person.has_officer_safety_warning} />
          <FieldValue label="Latest Priority" value={person.latest_cad_priority} />
          <FieldValue label="Latest Status" value={person.latest_cad_status} />
          <FieldValue label="Latest Category" value={person.latest_cad_category} />
          <FieldValue label="Latest CAD Notes" value={person.latest_cad_notes} fullWidth />
        </dl>
      </section>

      {/* NHS 111 Card */}
      <section className="rounded-md border border-gray-300 border-l-4 border-l-emerald-500 bg-white p-5">
        <h3 className="text-sm font-semibold text-emerald-900">
          NHS 111 ({person.nhs_encounter_count} encounters)
        </h3>
        <dl className="mt-3 grid grid-cols-2 gap-3">
          <FieldValue label="Highest Acuity Band" value={person.highest_acuity_band} />
          <FieldValue label="Active Care Plan" value={person.has_active_care_plan} />
          <FieldValue label="Crisis Team Phone" value={person.crisis_team_phone} />
          <FieldValue label="NHS Markings" value={person.nhs_markings} />
          <FieldValue label="Response Guidance" value={person.latest_response_guidance} fullWidth />
          <FieldValue label="Diagnosis Summary" value={person.latest_diagnosis_summary} fullWidth />
          <FieldValue label="Current Medications" value={person.current_medications} fullWidth />
        </dl>
      </section>

      {/* LA Safeguarding Card */}
      <section className="rounded-md border border-gray-300 border-l-4 border-l-purple-500 bg-white p-5">
        <h3 className="text-sm font-semibold text-purple-900">
          LA Safeguarding ({person.la_case_count} cases)
        </h3>
        <dl className="mt-3 grid grid-cols-2 gap-3">
          <FieldValue label="Active Safeguarding" value={person.has_active_safeguarding} />
          <FieldValue label="Highest Alert Level" value={person.highest_alert_level} />
          <FieldValue label="Restricted Case" value={person.is_la_restricted} />
          <FieldValue label="Lead Social Worker" value={person.lead_social_worker} />
          <FieldValue label="Risk Categories" value={person.risk_categories} fullWidth />
          <FieldValue label="Latest Case Notes" value={person.latest_la_case_notes} fullWidth />
        </dl>
      </section>

      {/* Linked Mentions */}
      <section className="rounded-md border border-gray-300 bg-white p-5">
        <h3 className="text-sm font-semibold text-gray-900">
          Linked Source Records ({person.mentions.length})
        </h3>
        <div className="mt-3 divide-y divide-gray-200 text-xs">
          {person.mentions.map((m) => (
            <div key={m.mention_id} className="py-2 flex justify-between gap-3">
              <div>
                <div className="font-mono font-medium text-gray-900">{m.mention_id}</div>
                <div className="text-gray-600">
                  {m.full_name_norm ?? "—"} · DOB {m.dob ?? "—"} · {m.postcode ?? "—"}
                </div>
              </div>
              <div className="text-right text-gray-500 font-mono">
                <div>{m.nhs_number ?? "No NHS #"}</div>
                <div>{m.phone ?? "No phone"}</div>
              </div>
            </div>
          ))}
        </div>
      </section>
    </div>
  );
};

export default PersonDossier;
