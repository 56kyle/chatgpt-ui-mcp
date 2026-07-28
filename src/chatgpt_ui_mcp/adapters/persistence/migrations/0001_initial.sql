CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY CHECK (version > 0),
    name TEXT NOT NULL,
    checksum TEXT NOT NULL,
    applied_at TEXT NOT NULL
) STRICT;

CREATE TABLE conversations (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    owner_execution_id TEXT,
    owner_lease_id TEXT,
    PRIMARY KEY (namespace, id),
    CHECK (
        (owner_execution_id IS NULL AND owner_lease_id IS NULL)
        OR (owner_execution_id IS NOT NULL AND owner_lease_id IS NOT NULL)
    )
) STRICT;

CREATE TABLE jobs (
    queue_sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    prompt TEXT NOT NULL CHECK (length(trim(prompt)) > 0),
    idempotency_key TEXT NOT NULL CHECK (length(trim(idempotency_key)) > 0),
    command_fingerprint TEXT NOT NULL CHECK (length(command_fingerprint) = 64),
    state TEXT NOT NULL CHECK (state IN (
        'QUEUED', 'LEASED', 'SUBMITTING', 'SUBMISSION_UNCERTAIN',
        'GENERATING', 'STABILIZING', 'INPUT_REQUIRED', 'LOGIN_REQUIRED',
        'CANCEL_REQUESTED', 'COMPLETED', 'FAILED', 'CANCELLED', 'EXPIRED'
    )),
    resume_state TEXT CHECK (
        resume_state IS NULL OR resume_state IN (
            'LEASED', 'SUBMITTING', 'SUBMISSION_UNCERTAIN',
            'GENERATING', 'STABILIZING'
        )
    ),
    submission_confirmed INTEGER NOT NULL DEFAULT 0 CHECK (submission_confirmed IN (0, 1)),
    generation_started_at TEXT,
    cancellation_requested_at TEXT,
    failure_code TEXT CHECK (
        failure_code IS NULL OR failure_code IN (
            'GENERATION_TIMEOUT', 'FAILURE_CONFIRMED'
        )
    ),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 0 CHECK (version >= 0),
    UNIQUE (namespace, id),
    UNIQUE (namespace, idempotency_key),
    CHECK (submission_confirmed = (generation_started_at IS NOT NULL)),
    CHECK ((state = 'FAILED') = (failure_code IS NOT NULL)),
    CHECK ((state = 'CANCEL_REQUESTED') = (cancellation_requested_at IS NOT NULL)),
    FOREIGN KEY (namespace, conversation_id)
        REFERENCES conversations (namespace, id)
) STRICT;

CREATE INDEX jobs_eligible_queue
    ON jobs (namespace, state, queue_sequence);
CREATE INDEX jobs_conversation_queue
    ON jobs (namespace, conversation_id, queue_sequence);

CREATE TABLE leases (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    acquired_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (namespace, id),
    UNIQUE (namespace, job_id),
    FOREIGN KEY (namespace, job_id)
        REFERENCES jobs (namespace, id)
        ON DELETE CASCADE
) STRICT;

CREATE INDEX leases_expiry
    ON leases (namespace, expires_at);

CREATE TABLE executions (
    namespace TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    lease_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    started_at TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    finished_at TEXT,
    outcome TEXT NOT NULL CHECK (outcome IN (
        'ACTIVE', 'RELEASED', 'COMPLETED', 'LEASE_EXPIRED'
    )),
    PRIMARY KEY (namespace, execution_id),
    UNIQUE (namespace, lease_id),
    UNIQUE (namespace, job_id, attempt),
    CHECK (
        (outcome = 'ACTIVE' AND finished_at IS NULL)
        OR (outcome != 'ACTIVE' AND finished_at IS NOT NULL)
    ),
    CHECK (heartbeat_at >= started_at),
    CHECK (finished_at IS NULL OR finished_at >= heartbeat_at),
    FOREIGN KEY (namespace, job_id)
        REFERENCES jobs (namespace, id)
) STRICT;

CREATE INDEX executions_job_history
    ON executions (namespace, job_id, attempt);

CREATE TABLE results (
    namespace TEXT NOT NULL,
    job_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    response TEXT NOT NULL CHECK (length(trim(response)) > 0),
    response_fingerprint TEXT NOT NULL CHECK (length(trim(response_fingerprint)) > 0),
    completed_at TEXT NOT NULL,
    PRIMARY KEY (namespace, job_id),
    FOREIGN KEY (namespace, job_id)
        REFERENCES jobs (namespace, id)
        ON DELETE CASCADE,
    FOREIGN KEY (namespace, conversation_id)
        REFERENCES conversations (namespace, id)
) STRICT;
