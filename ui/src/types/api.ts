export type DecisionType = "APPROVE" | "REJECT";

export type RowData = ReviewQueueItem | TriagePerson;

export type ActorRole =
  | "MASH_COORDINATOR"
  | "POLICE_DISPATCHER"
  | "NHS_CLINICIAN"
  | "LA_SOCIAL_WORKER";

export interface Actor {
  actorId: string;
  role: ActorRole;
}

export type RiskTier = "CRITICAL" | "HIGH" | "MEDIUM" | "LOW";

export interface HealthResponse {
  status: string;
}

export interface MentionSummary {
  mention_id: string;
  source_system: string;
  source_record_id: string;
  nhs_number: string | null;
  given_name: string | null;
  family_name: string | null;
  full_name_norm: string | null;
  dob: string | null; // ISO date (YYYY-MM-DD)
  postcode: string | null;
  phone: string | null;
}

export interface TriagePerson {
  // Canonical profile fields
  person_id: string;
  nhs_number: string | null;
  dob: string | null; // ISO date (YYYY-MM-DD)
  given_name: string | null;
  family_name: string | null;
  full_name_norm: string | null;
  postcode: string | null;
  phone: string | null;
  mention_count: number;
  agencies_involved: string[];
  agency_count: number;
  last_seen_at: string | null; // ISO datetime
  max_match_confidence: number | null;
  has_pending_review: boolean;

  // Police CAD rollup
  cad_incident_count: number;
  open_cad_count: number;
  immediate_cad_count: number;
  has_officer_safety_warning: boolean;
  latest_cad_priority: string | null;
  latest_cad_status: string | null;
  latest_cad_category: string | null;
  latest_cad_notes: string | null;

  // NHS 111 rollup
  nhs_encounter_count: number;
  highest_acuity_band: string | null;
  has_active_care_plan: boolean;
  latest_response_guidance: string | null;
  crisis_team_phone: string | null;
  latest_diagnosis_summary: string | null;
  current_medications: string | null;
  nhs_markings: string[];

  // LA Safeguarding rollup
  la_case_count: number;
  has_active_safeguarding: boolean;
  highest_alert_level: string | null;
  risk_categories: string[];
  is_la_restricted: boolean;
  lead_social_worker: string | null;
  latest_la_case_notes: string | null;

  // Explainable risk scoring & CBAC governance
  risk_score: number;
  risk_factors: string[];
  required_markings: string[];
  risk_tier: RiskTier;
}

export interface PersonDetail extends TriagePerson {
  mentions: MentionSummary[];
}

export interface ReviewQueueItem {
  mention_id_a: string;
  mention_id_b: string;
  match_rule: string;
  confidence_score: number;
  matched_rules: string[];
  merge_status: string;
  mention_a: MentionSummary;
  mention_b: MentionSummary;
}

export interface StewardDecisionResponse {
  mention_id_a: string;
  mention_id_b: string;
  decision: DecisionType;
  rationale: string;
  decided_by: string;
  decided_role: string;
  decided_at: string; // ISO datetime
}

export interface StewardDecisionRequest {
  mention_id_a: string;
  mention_id_b: string;
  rationale: string;
  decision: DecisionType;
}
