CREATE TABLE sessions (
    id TEXT NOT NULL,
    scope TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    task_prompt TEXT,
    task_embedding VECTOR(256),
    source_path TEXT NOT NULL,
    src_digest TEXT NOT NULL,
    redaction_version TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    exchange_count INT NOT NULL DEFAULT 0,
    keep_until TIMESTAMPTZ,
    attrs JSONB NOT NULL DEFAULT '{}',
    CONSTRAINT pk_sessions PRIMARY KEY (id),
    CONSTRAINT uq_sessions_source_path UNIQUE (source_path)
);
CREATE TABLE exchanges (
    id SERIAL NOT NULL,
    scope TEXT NOT NULL,
    session_id TEXT NOT NULL,
    exchange_seq INT NOT NULL,
    ply_start INT NOT NULL,
    ply_end INT NOT NULL,
    verbatim TEXT NOT NULL,
    content_digest TEXT NOT NULL,
    segments JSONB NOT NULL,
    origin TEXT NOT NULL,
    trust TEXT NOT NULL,
    at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    keep_until TIMESTAMPTZ,
    gate_state TEXT NOT NULL DEFAULT 'pending',
    gated_at TIMESTAMPTZ,
    gate_reason TEXT,
    promoted_at TIMESTAMPTZ,
    distill_version TEXT,
    exchange_core TEXT,
    specific_context TEXT,
    files_touched JSONB,
    rooms JSONB,
    embed_text TEXT,
    embedding VECTOR(256),
    embed_model TEXT,
    distill_source_digest TEXT,
    granularity TEXT,
    utility FLOAT8,
    utility_parts JSONB,
    access_count INT NOT NULL DEFAULT 0,
    last_accessed TIMESTAMPTZ,
    last_replayed_at TIMESTAMPTZ,
    CONSTRAINT pk_exchanges PRIMARY KEY (id),
    CONSTRAINT uq_exchanges_scope_session_id_exchange_seq UNIQUE (scope, session_id, exchange_seq),
    CONSTRAINT fk_exchanges_session_id FOREIGN KEY (session_id) REFERENCES sessions (id),
    CONSTRAINT chk_exchanges_gate_state_values CHECK (gate_state IN ('pending', 'promoted', 'rejected', 'demoted')),
    CONSTRAINT chk_exchanges_origin_values CHECK (origin IN ('user', 'assistant', 'tool', 'system')),
    CONSTRAINT chk_exchanges_trust_values CHECK (trust IN ('trusted', 'untrusted')),
    CONSTRAINT chk_exchanges_promoted_hot_layer CHECK ((gate_state = 'promoted' AND promoted_at IS NOT NULL AND distill_version IS NOT NULL AND exchange_core IS NOT NULL AND specific_context IS NOT NULL AND embed_text IS NOT NULL AND embedding IS NOT NULL AND embed_model IS NOT NULL AND distill_source_digest IS NOT NULL AND distill_source_digest = content_digest) OR (gate_state <> 'promoted' AND promoted_at IS NULL AND distill_version IS NULL AND exchange_core IS NULL AND specific_context IS NULL AND embed_text IS NULL AND embedding IS NULL AND embed_model IS NULL AND distill_source_digest IS NULL))
);
CREATE TABLE memory_history (
    id SERIAL NOT NULL,
    scope TEXT NOT NULL,
    exchange_id BIGINT NOT NULL,
    exchange_core TEXT NOT NULL,
    specific_context TEXT NOT NULL,
    embed_text TEXT NOT NULL,
    embed_model TEXT NOT NULL,
    distill_version TEXT NOT NULL,
    retired_at TIMESTAMPTZ NOT NULL,
    reason TEXT NOT NULL,
    utility FLOAT8,
    keep_until TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_memory_history PRIMARY KEY (id),
    CONSTRAINT fk_memory_history_exchange_id FOREIGN KEY (exchange_id) REFERENCES exchanges (id),
    CONSTRAINT chk_memory_history_reason_values CHECK (reason IN ('replace', 'forget', 'redact'))
);
CREATE TABLE fact_history (
    id BIGINT NOT NULL,
    scope TEXT NOT NULL,
    subject TEXT,
    predicate TEXT,
    object TEXT,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_until TIMESTAMPTZ,
    observed_at TIMESTAMPTZ NOT NULL,
    believed_until TIMESTAMPTZ NOT NULL,
    superseded_by BIGINT,
    reason TEXT NOT NULL,
    confidence FLOAT8 NOT NULL,
    keep_until TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_fact_history PRIMARY KEY (id),
    CONSTRAINT chk_fact_history_reason_values CHECK (reason IN ('supersede', 'expire', 'forget', 'redact', 'source_removed')),
    CONSTRAINT chk_fact_history_tombstone CHECK ((reason = 'redact' AND subject IS NULL AND predicate IS NULL AND object IS NULL) OR (reason <> 'redact' AND subject IS NOT NULL AND predicate IS NOT NULL AND object IS NOT NULL))
);
CREATE TABLE lineage (
    id SERIAL NOT NULL,
    owner_kind TEXT NOT NULL,
    owner_id BIGINT NOT NULL,
    source_kind TEXT NOT NULL,
    source_id BIGINT NOT NULL,
    role TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_lineage PRIMARY KEY (id),
    CONSTRAINT uq_lineage_owner_kind_owner_id_source_kind_source_id UNIQUE (owner_kind, owner_id, source_kind, source_id)
);
CREATE TABLE evolution_audit (
    id SERIAL NOT NULL,
    at TIMESTAMPTZ NOT NULL,
    kind TEXT NOT NULL,
    target_kind TEXT NOT NULL,
    target_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    payload JSONB NOT NULL,
    gates JSONB,
    evidence_kind TEXT,
    approved_by TEXT,
    outcome TEXT NOT NULL,
    CONSTRAINT pk_evolution_audit PRIMARY KEY (id),
    CONSTRAINT chk_evolution_audit_evidence_kind_values CHECK (evidence_kind IN ('ground_truth', 'self_reflect', 'human'))
);
CREATE TABLE gate_log (
    id SERIAL NOT NULL,
    scope TEXT NOT NULL,
    exchange_id BIGINT NOT NULL,
    decision TEXT NOT NULL,
    score FLOAT8,
    path TEXT,
    reason TEXT,
    inputs JSONB,
    at TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_gate_log PRIMARY KEY (id)
);
CREATE TABLE injections (
    id SERIAL NOT NULL,
    session_id TEXT NOT NULL,
    turn_seq INT NOT NULL,
    mode TEXT NOT NULL,
    item_kind TEXT NOT NULL,
    item_id BIGINT NOT NULL,
    item_version INT,
    channel TEXT,
    score FLOAT8,
    confidence FLOAT8,
    injected BOOLEAN NOT NULL,
    at TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_injections PRIMARY KEY (id),
    CONSTRAINT uq_injections_session_id_turn_seq_mode_item_kind_item_id UNIQUE (session_id, turn_seq, mode, item_kind, item_id)
);
CREATE TABLE tool_calls (
    id SERIAL NOT NULL,
    session_id TEXT NOT NULL,
    seq INT NOT NULL,
    tool TEXT NOT NULL,
    args_summary TEXT,
    origin TEXT,
    trust TEXT,
    at TIMESTAMPTZ NOT NULL,
    exchange_id BIGINT,
    CONSTRAINT pk_tool_calls PRIMARY KEY (id),
    CONSTRAINT uq_tool_calls_session_id_seq UNIQUE (session_id, seq),
    CONSTRAINT chk_tool_calls_origin_values CHECK (origin IN ('user', 'assistant', 'tool', 'system')),
    CONSTRAINT chk_tool_calls_trust_values CHECK (trust IN ('trusted', 'untrusted'))
);
CREATE TABLE drift_incidents (
    id SERIAL NOT NULL,
    session_id TEXT NOT NULL,
    at_call_seq INT NOT NULL,
    cosine FLOAT8 NOT NULL,
    threshold FLOAT8 NOT NULL,
    verified BOOLEAN,
    verdict TEXT,
    at TIMESTAMPTZ NOT NULL,
    CONSTRAINT pk_drift_incidents PRIMARY KEY (id),
    CONSTRAINT uq_drift_incidents_session_id_at_call_seq UNIQUE (session_id, at_call_seq)
);
CREATE TABLE predicates (
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    value_type TEXT NOT NULL,
    conflict_policy TEXT NOT NULL,
    CONSTRAINT pk_predicates PRIMARY KEY (name),
    CONSTRAINT chk_predicates_conflict_policy_values CHECK (conflict_policy IN ('later_wins', 'accumulate', 'split_validity'))
);
CREATE TABLE facts (
    id SERIAL NOT NULL,
    scope TEXT NOT NULL,
    subject TEXT NOT NULL,
    predicate TEXT NOT NULL,
    object TEXT NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_until TIMESTAMPTZ,
    source_exchange_id BIGINT NOT NULL,
    source_segment TEXT NOT NULL,
    origin TEXT NOT NULL,
    trust TEXT NOT NULL,
    evidence_kind TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    last_observed_at TIMESTAMPTZ NOT NULL,
    observation_count INT NOT NULL DEFAULT 1,
    confidence FLOAT8 NOT NULL,
    attrs JSONB NOT NULL DEFAULT '{}',
    CONSTRAINT pk_facts PRIMARY KEY (id),
    CONSTRAINT uq_facts_scope_subject_predicate_valid_from UNIQUE (scope, subject, predicate, valid_from),
    CONSTRAINT fk_facts_source_exchange_id FOREIGN KEY (source_exchange_id) REFERENCES exchanges (id),
    CONSTRAINT fk_facts_predicate FOREIGN KEY (predicate) REFERENCES predicates (name),
    CONSTRAINT chk_facts_origin_values CHECK (origin IN ('user', 'assistant', 'tool', 'system')),
    CONSTRAINT chk_facts_trust_values CHECK (trust IN ('trusted', 'untrusted')),
    CONSTRAINT chk_facts_evidence_kind_values CHECK (evidence_kind IN ('ground_truth', 'self_reflect', 'human')),
    CONSTRAINT chk_facts_valid_until_after_valid_from CHECK (valid_until IS NULL OR valid_until > valid_from)
);
CREATE TABLE schema_versions (
    version INT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL,
    note TEXT NOT NULL,
    CONSTRAINT pk_schema_versions PRIMARY KEY (version)
);
CREATE TABLE tips (
    id SERIAL NOT NULL,
    scope TEXT,
    category TEXT,
    content TEXT,
    purpose TEXT,
    steps JSONB,
    trigger_cond TEXT,
    trigger_key TEXT,
    embed_text TEXT,
    negative_example TEXT,
    app_context TEXT,
    task_category TEXT,
    priority TEXT,
    source_trajectory_ids JSONB,
    source_outcome TEXT,
    evidence_kind TEXT,
    trust TEXT,
    cluster_id BIGINT,
    granularity TEXT,
    embedding VECTOR(256),
    utility FLOAT8,
    access_count INT,
    last_accessed TIMESTAMPTZ,
    created_at TIMESTAMPTZ,
    CONSTRAINT pk_tips PRIMARY KEY (id)
);
CREATE TABLE tip_history (
    id BIGINT NOT NULL,
    scope TEXT,
    category TEXT,
    content TEXT,
    purpose TEXT,
    steps JSONB,
    trigger_cond TEXT,
    trigger_key TEXT,
    embed_text TEXT,
    negative_example TEXT,
    app_context TEXT,
    task_category TEXT,
    priority TEXT,
    source_trajectory_ids JSONB,
    source_outcome TEXT,
    evidence_kind TEXT,
    trust TEXT,
    cluster_id BIGINT,
    granularity TEXT,
    embedding VECTOR(256),
    utility FLOAT8,
    access_count INT,
    last_accessed TIMESTAMPTZ,
    created_at TIMESTAMPTZ,
    retired_at TIMESTAMPTZ,
    reason TEXT,
    keep_until TIMESTAMPTZ,
    CONSTRAINT pk_tip_history PRIMARY KEY (id)
);
CREATE TABLE skills (
    id SERIAL NOT NULL,
    scope TEXT,
    name TEXT,
    description TEXT,
    current_version INT,
    success INT,
    failure INT,
    trigger_embedding VECTOR(256),
    protected BOOLEAN,
    created_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ,
    CONSTRAINT pk_skills PRIMARY KEY (id),
    CONSTRAINT uq_skills_scope_name UNIQUE (scope, name)
);
CREATE TABLE skill_versions (
    id SERIAL NOT NULL,
    skill_id BIGINT,
    version INT,
    parent_version INT,
    body TEXT,
    files JSONB,
    frontmatter JSONB,
    test_suite_digest TEXT,
    success INT,
    failure INT,
    gate_results JSONB,
    evidence_kind TEXT,
    state TEXT,
    approved_by TEXT,
    created_at TIMESTAMPTZ,
    retired_at TIMESTAMPTZ,
    CONSTRAINT pk_skill_versions PRIMARY KEY (id),
    CONSTRAINT uq_skill_versions_skill_id_version UNIQUE (skill_id, version),
    CONSTRAINT fk_skill_versions_skill_id FOREIGN KEY (skill_id) REFERENCES skills (id)
);
CREATE TABLE trajectories (
    id SERIAL NOT NULL,
    scope TEXT,
    session_id TEXT,
    calls JSONB,
    outcome TEXT,
    outcome_source TEXT,
    CONSTRAINT pk_trajectories PRIMARY KEY (id),
    CONSTRAINT uq_trajectories_session_id UNIQUE (session_id)
);
CREATE TABLE failure_episodes (
    id SERIAL NOT NULL,
    trajectory_id BIGINT,
    mode TEXT,
    immediate_cause TEXT,
    proximate_cause TEXT,
    root_cause TEXT,
    contributing JSONB,
    first_undetected_step INT,
    CONSTRAINT pk_failure_episodes PRIMARY KEY (id),
    CONSTRAINT fk_failure_episodes_trajectory_id FOREIGN KEY (trajectory_id) REFERENCES trajectories (id)
);
CREATE TABLE staging (
    id SERIAL NOT NULL,
    scope TEXT,
    session_id TEXT,
    content TEXT,
    state TEXT,
    at TIMESTAMPTZ,
    CONSTRAINT pk_staging PRIMARY KEY (id)
);
CREATE TABLE topics (
    id SERIAL NOT NULL,
    slug TEXT,
    scope TEXT,
    title TEXT,
    content TEXT,
    updated_at TIMESTAMPTZ,
    CONSTRAINT pk_topics PRIMARY KEY (id),
    CONSTRAINT uq_topics_scope_slug UNIQUE (scope, slug)
);
CREATE TABLE consolidation_jobs (
    id SERIAL NOT NULL,
    mode TEXT,
    status TEXT,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    changed_topics INT,
    deleted_topics INT,
    CONSTRAINT pk_consolidation_jobs PRIMARY KEY (id)
);
CREATE INDEX idx_exchanges_scope_at ON exchanges (scope, at);
CREATE INDEX idx_exchanges_keep_until ON exchanges (keep_until);
CREATE INDEX idx_exchanges_verbatim_inverted ON exchanges USING inverted (verbatim);
CREATE INDEX idx_exchanges_embedding_hnsw ON exchanges USING hnsw (embedding vector_cosine_ops);
CREATE INDEX idx_memory_history_exchange_id ON memory_history (exchange_id);
CREATE INDEX idx_memory_history_keep_until ON memory_history (keep_until);
CREATE INDEX idx_fact_history_scope_subject_predicate ON fact_history (scope, subject, predicate);
CREATE INDEX idx_fact_history_keep_until ON fact_history (keep_until);
CREATE INDEX idx_fact_history_superseded_by ON fact_history (superseded_by);
CREATE INDEX idx_lineage_owner_kind_owner_id ON lineage (owner_kind, owner_id);
CREATE INDEX idx_lineage_source_kind_source_id ON lineage (source_kind, source_id);
CREATE INDEX idx_evolution_audit_target_kind_target_id ON evolution_audit (target_kind, target_id);
CREATE INDEX idx_gate_log_exchange_id ON gate_log (exchange_id);
CREATE INDEX idx_injections_at ON injections (at);
CREATE INDEX idx_tool_calls_at ON tool_calls (at);
CREATE INDEX idx_drift_incidents_at ON drift_incidents (at);
CREATE INDEX idx_facts_source_exchange_id ON facts (source_exchange_id);
CREATE INDEX idx_facts_valid_until ON facts (valid_until);
CREATE INDEX idx_tips_content_inverted ON tips USING inverted (content);
CREATE INDEX idx_tips_embedding_hnsw ON tips USING hnsw (embedding vector_cosine_ops);
CREATE INDEX idx_tip_history_content_inverted ON tip_history USING inverted (content);
CREATE INDEX idx_skills_description_inverted ON skills USING inverted (description);
CREATE INDEX idx_skills_trigger_embedding_hnsw ON skills USING hnsw (trigger_embedding vector_cosine_ops);
CREATE INDEX idx_failure_episodes_trajectory_id ON failure_episodes (trajectory_id);
CREATE INDEX idx_staging_session_id ON staging (session_id);
