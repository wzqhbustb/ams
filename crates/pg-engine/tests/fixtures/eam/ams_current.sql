CREATE TABLE sessions (
    id TEXT,
    scope TEXT,
    started_at BIGINT,
    ended_at BIGINT,
    task_prompt TEXT,
    task_embedding VECTOR(256),
    source_path TEXT,
    src_digest TEXT,
    redaction_version TEXT,
    ingested_at BIGINT,
    exchange_count INT,
    keep_until BIGINT,
    attrs JSONB
);
CREATE TABLE exchanges (
    id SERIAL,
    scope TEXT,
    session_id TEXT,
    exchange_seq INT,
    ply_start INT,
    ply_end INT,
    verbatim TEXT,
    content_digest TEXT,
    segments JSONB,
    origin TEXT,
    trust TEXT,
    at BIGINT,
    ingested_at BIGINT,
    keep_until BIGINT,
    gate_state TEXT,
    gated_at BIGINT,
    gate_reason TEXT,
    promoted_at BIGINT,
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
    access_count INT,
    last_accessed BIGINT,
    last_replayed_at BIGINT
);
CREATE TABLE memory_history (
    id SERIAL,
    scope TEXT,
    exchange_id BIGINT,
    exchange_core TEXT,
    specific_context TEXT,
    embed_text TEXT,
    embed_model TEXT,
    distill_version TEXT,
    retired_at BIGINT,
    reason TEXT,
    utility FLOAT8,
    keep_until BIGINT
);
CREATE TABLE fact_history (
    id BIGINT,
    scope TEXT,
    subject TEXT,
    predicate TEXT,
    object TEXT,
    valid_from BIGINT,
    valid_until BIGINT,
    observed_at BIGINT,
    believed_until BIGINT,
    superseded_by BIGINT,
    reason TEXT,
    confidence FLOAT8,
    keep_until BIGINT
);
CREATE TABLE lineage (
    id SERIAL,
    owner_kind TEXT,
    owner_id BIGINT,
    source_kind TEXT,
    source_id BIGINT,
    role TEXT,
    created_at BIGINT
);
CREATE TABLE evolution_audit (
    id SERIAL,
    at BIGINT,
    kind TEXT,
    target_kind TEXT,
    target_id TEXT,
    scope TEXT,
    payload JSONB,
    gates JSONB,
    evidence_kind TEXT,
    approved_by TEXT,
    outcome TEXT
);
CREATE TABLE gate_log (
    id SERIAL,
    scope TEXT,
    exchange_id BIGINT,
    decision TEXT,
    score FLOAT8,
    path TEXT,
    reason TEXT,
    inputs JSONB,
    at BIGINT
);
CREATE TABLE injections (
    id SERIAL,
    session_id TEXT,
    turn_seq INT,
    mode TEXT,
    item_kind TEXT,
    item_id BIGINT,
    item_version INT,
    channel TEXT,
    score FLOAT8,
    confidence FLOAT8,
    injected INT,
    at BIGINT
);
CREATE TABLE tool_calls (
    id SERIAL,
    session_id TEXT,
    seq INT,
    tool TEXT,
    args_summary TEXT,
    origin TEXT,
    trust TEXT,
    at BIGINT,
    exchange_id BIGINT
);
CREATE TABLE drift_incidents (
    id SERIAL,
    session_id TEXT,
    at_call_seq INT,
    cosine FLOAT8,
    threshold FLOAT8,
    verified INT,
    verdict TEXT,
    at BIGINT
);
CREATE TABLE predicates (
    name TEXT,
    description TEXT,
    value_type TEXT,
    conflict_policy TEXT
);
CREATE TABLE facts (
    id SERIAL,
    scope TEXT,
    subject TEXT,
    predicate TEXT,
    object TEXT,
    valid_from BIGINT,
    valid_until BIGINT,
    source_exchange_id BIGINT,
    source_segment TEXT,
    origin TEXT,
    trust TEXT,
    evidence_kind TEXT,
    observed_at BIGINT,
    last_observed_at BIGINT,
    observation_count INT,
    confidence FLOAT8,
    attrs JSONB
);
CREATE TABLE schema_versions (
    version INT,
    applied_at BIGINT,
    note TEXT
);
CREATE TABLE tips (
    id SERIAL,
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
    last_accessed BIGINT,
    created_at BIGINT
);
CREATE TABLE tip_history (
    id BIGINT,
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
    last_accessed BIGINT,
    created_at BIGINT,
    retired_at BIGINT,
    reason TEXT,
    keep_until BIGINT
);
CREATE TABLE skills (
    id SERIAL,
    scope TEXT,
    name TEXT,
    description TEXT,
    current_version INT,
    success INT,
    failure INT,
    trigger_embedding VECTOR(256),
    protected INT,
    created_at BIGINT,
    updated_at BIGINT
);
CREATE TABLE skill_versions (
    id SERIAL,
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
    created_at BIGINT,
    retired_at BIGINT
);
CREATE TABLE trajectories (
    id SERIAL,
    scope TEXT,
    session_id TEXT,
    calls JSONB,
    outcome TEXT,
    outcome_source TEXT
);
CREATE TABLE failure_episodes (
    id SERIAL,
    trajectory_id BIGINT,
    mode TEXT,
    immediate_cause TEXT,
    proximate_cause TEXT,
    root_cause TEXT,
    contributing JSONB,
    first_undetected_step INT
);
CREATE TABLE staging (
    id SERIAL,
    scope TEXT,
    session_id TEXT,
    content TEXT,
    state TEXT,
    at BIGINT
);
CREATE TABLE topics (
    id SERIAL,
    slug TEXT,
    scope TEXT,
    title TEXT,
    content TEXT,
    updated_at BIGINT
);
CREATE TABLE consolidation_jobs (
    id SERIAL,
    mode TEXT,
    status TEXT,
    started_at BIGINT,
    finished_at BIGINT,
    changed_topics INT,
    deleted_topics INT
);
CREATE INDEX ON sessions (id);
CREATE INDEX ON sessions (source_path);
CREATE INDEX ON exchanges (id);
CREATE INDEX ON exchanges (scope);
CREATE INDEX ON exchanges (keep_until);
CREATE INDEX ON exchanges USING inverted (verbatim);
CREATE INDEX ON exchanges USING hnsw (embedding vector_cosine_ops);
CREATE INDEX ON memory_history (id);
CREATE INDEX ON memory_history (exchange_id);
CREATE INDEX ON memory_history (keep_until);
CREATE INDEX ON fact_history (id);
CREATE INDEX ON fact_history (scope);
CREATE INDEX ON fact_history (keep_until);
CREATE INDEX ON fact_history (superseded_by);
CREATE INDEX ON lineage (id);
CREATE INDEX ON lineage (owner_kind);
CREATE INDEX ON lineage (source_kind);
CREATE INDEX ON evolution_audit (id);
CREATE INDEX ON evolution_audit (target_kind);
CREATE INDEX ON gate_log (id);
CREATE INDEX ON gate_log (exchange_id);
CREATE INDEX ON injections (id);
CREATE INDEX ON injections (session_id);
CREATE INDEX ON injections (at);
CREATE INDEX ON tool_calls (id);
CREATE INDEX ON tool_calls (session_id);
CREATE INDEX ON tool_calls (at);
CREATE INDEX ON drift_incidents (id);
CREATE INDEX ON drift_incidents (session_id);
CREATE INDEX ON drift_incidents (at);
CREATE INDEX ON predicates (name);
CREATE INDEX ON facts (id);
CREATE INDEX ON facts (scope);
CREATE INDEX ON facts (source_exchange_id);
CREATE INDEX ON facts (valid_until);
CREATE INDEX ON schema_versions (version);
CREATE INDEX ON tips (id);
CREATE INDEX ON tips USING inverted (content);
CREATE INDEX ON tips USING hnsw (embedding vector_cosine_ops);
CREATE INDEX ON tip_history (id);
CREATE INDEX ON tip_history USING inverted (content);
CREATE INDEX ON skills (id);
CREATE INDEX ON skills (scope);
CREATE INDEX ON skills USING inverted (description);
CREATE INDEX ON skills USING hnsw (trigger_embedding vector_cosine_ops);
CREATE INDEX ON skill_versions (id);
CREATE INDEX ON skill_versions (skill_id);
CREATE INDEX ON trajectories (id);
CREATE INDEX ON trajectories (session_id);
CREATE INDEX ON failure_episodes (id);
CREATE INDEX ON failure_episodes (trajectory_id);
CREATE INDEX ON staging (id);
CREATE INDEX ON staging (session_id);
CREATE INDEX ON topics (id);
CREATE INDEX ON topics (scope);
CREATE INDEX ON consolidation_jobs (id);
