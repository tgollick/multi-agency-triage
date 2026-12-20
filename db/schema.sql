
CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS serving.person_mentions (
    mention_id        TEXT PRIMARY KEY,
    source_system     TEXT NOT NULL,
    source_record_id  TEXT NOT NULL,
    nhs_number        TEXT,
    given_name        TEXT,
    family_name       TEXT,
    full_name_norm    TEXT,
    dob               DATE,
    postcode          TEXT,
    phone             TEXT,
    given_name_norm   TEXT,
    family_name_norm  TEXT,
    given_initial     TEXT,
    family_soundex    TEXT,
    _er_batch_id      TEXT NOT NULL,
    _er_processed_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS serving.entity_match_edges (
    mention_id_a      TEXT NOT NULL,
    mention_id_b      TEXT NOT NULL,
    match_rule        TEXT NOT NULL,
    confidence_score  DOUBLE PRECISION NOT NULL,
    matched_rules     TEXT[] NOT NULL,
    merge_status      TEXT NOT NULL,
    _er_batch_id      TEXT NOT NULL,
    _er_processed_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (mention_id_a, mention_id_b),
    CHECK (mention_id_a < mention_id_b)
);

CREATE TABLE IF NOT EXISTS serving.person_link_map (
    mention_id           TEXT PRIMARY KEY,
    source_system        TEXT NOT NULL,
    source_record_id     TEXT NOT NULL,
    person_id            TEXT NOT NULL,
    cluster_size         INTEGER NOT NULL,
    max_edge_confidence  DOUBLE PRECISION,
    _er_batch_id         TEXT NOT NULL,
    _er_processed_at     TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS serving.person_profiles (
    person_id             TEXT PRIMARY KEY,
    nhs_number            TEXT,
    dob                   DATE,
    given_name            TEXT,
    family_name           TEXT,
    full_name_norm        TEXT,
    postcode              TEXT,
    phone                 TEXT,
    mention_count         INTEGER NOT NULL,
    agencies_involved     TEXT[] NOT NULL,
    agency_count          INTEGER NOT NULL,
    last_seen_at          TIMESTAMPTZ,
    max_match_confidence  DOUBLE PRECISION,
    has_pending_review    BOOLEAN NOT NULL,
    _gold_processed_at    TIMESTAMPTZ NOT NULL,
    _gold_batch_id        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS serving.triage_queue (
    -- Canonical profile fields (denormalised onto triage_queue for zero-join reads)
    person_id                   TEXT PRIMARY KEY,
    nhs_number                  TEXT,
    dob                         DATE,
    given_name                  TEXT,
    family_name                 TEXT,
    full_name_norm              TEXT,
    postcode                    TEXT,
    phone                       TEXT,
    mention_count               INTEGER NOT NULL,
    agencies_involved           TEXT[] NOT NULL,
    agency_count                INTEGER NOT NULL,
    last_seen_at                TIMESTAMPTZ,
    max_match_confidence        DOUBLE PRECISION,
    has_pending_review          BOOLEAN NOT NULL,

    -- Police CAD rollup
    cad_incident_count          INTEGER NOT NULL,
    open_cad_count              INTEGER NOT NULL,
    immediate_cad_count         INTEGER NOT NULL,
    has_officer_safety_warning  BOOLEAN NOT NULL,
    latest_cad_priority         TEXT,
    latest_cad_status           TEXT,
    latest_cad_category         TEXT,
    latest_cad_notes            TEXT,

    -- NHS 111 rollup
    nhs_encounter_count         INTEGER NOT NULL,
    highest_acuity_band         TEXT,
    has_active_care_plan        BOOLEAN NOT NULL,
    latest_response_guidance    TEXT,
    crisis_team_phone           TEXT,
    latest_diagnosis_summary    TEXT,
    current_medications         TEXT,
    nhs_markings                TEXT[] NOT NULL,

    -- LA Safeguarding rollup
    la_case_count               INTEGER NOT NULL,
    has_active_safeguarding     BOOLEAN NOT NULL,
    highest_alert_level         TEXT,
    risk_categories             TEXT[] NOT NULL,
    is_la_restricted            BOOLEAN NOT NULL,
    lead_social_worker          TEXT,
    latest_la_case_notes        TEXT,

    -- Explainable risk scoring & CBAC governance
    risk_score                  INTEGER NOT NULL,
    risk_factors                TEXT[] NOT NULL,
    required_markings           TEXT[] NOT NULL,
    risk_tier                   TEXT NOT NULL,

    -- Batch lineage
    _gold_processed_at          TIMESTAMPTZ NOT NULL,
    _gold_batch_id              TEXT NOT NULL
);

-- Indexes matched to API query patterns
CREATE INDEX IF NOT EXISTS idx_triage_queue_rank
    ON serving.triage_queue (risk_score DESC, last_seen_at DESC);

CREATE INDEX IF NOT EXISTS idx_triage_queue_tier
    ON serving.triage_queue (risk_tier);

CREATE INDEX IF NOT EXISTS idx_triage_queue_risk_factors_gin
    ON serving.triage_queue USING GIN (risk_factors);

CREATE INDEX IF NOT EXISTS idx_triage_queue_markings_gin
    ON serving.triage_queue USING GIN (required_markings);

CREATE INDEX IF NOT EXISTS idx_person_link_map_person_id
    ON serving.person_link_map (person_id);

CREATE INDEX IF NOT EXISTS idx_edges_needs_review
    ON serving.entity_match_edges (confidence_score DESC)
    WHERE merge_status = 'NEEDS_REVIEW';


CREATE TABLE IF NOT EXISTS ops.steward_edge_decisions (
    mention_id_a  TEXT NOT NULL,
    mention_id_b  TEXT NOT NULL,
    decision      TEXT NOT NULL CHECK (decision IN ('APPROVE', 'REJECT')),
    rationale     TEXT NOT NULL,
    decided_by    TEXT NOT NULL,
    decided_role  TEXT NOT NULL,
    decided_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (mention_id_a, mention_id_b),
    CHECK (mention_id_a < mention_id_b)
);

CREATE TABLE IF NOT EXISTS ops.access_audit_log (
    audit_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    actor_id          TEXT NOT NULL,
    actor_role        TEXT NOT NULL,
    action            TEXT NOT NULL,
    target_person_id  TEXT,
    markings_granted  TEXT[] NOT NULL,
    request_metadata  JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_log_actor_time
    ON ops.access_audit_log (actor_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_audit_log_person_time
    ON ops.access_audit_log (target_person_id, occurred_at DESC)
    WHERE target_person_id IS NOT NULL;
