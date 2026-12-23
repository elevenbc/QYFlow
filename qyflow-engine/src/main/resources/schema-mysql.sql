CREATE TABLE IF NOT EXISTS wf_workflow (
    id VARCHAR(128) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    description TEXT,
    draft_json LONGTEXT NOT NULL,
    published_revision INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP(3) NOT NULL,
    updated_at TIMESTAMP(3) NOT NULL
);
CREATE TABLE IF NOT EXISTS wf_revision (
    workflow_id VARCHAR(128) NOT NULL,
    revision INT NOT NULL,
    spec_json LONGTEXT NOT NULL,
    sha256 CHAR(64) NOT NULL,
    created_at TIMESTAMP(3) NOT NULL,
    PRIMARY KEY (workflow_id, revision),
    FOREIGN KEY (workflow_id) REFERENCES wf_workflow(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS wf_run_history (
    run_id VARCHAR(64) PRIMARY KEY,
    workflow_id VARCHAR(128) NOT NULL,
    revision INT NOT NULL,
    tenant_id VARCHAR(128) NOT NULL,
    execution_mode VARCHAR(16) NOT NULL,
    max_concurrency INT NOT NULL,
    status VARCHAR(16) NOT NULL,
    ttft_ms BIGINT,
    duration_ms BIGINT NOT NULL,
    total_prompt_tokens BIGINT NOT NULL,
    total_completion_tokens BIGINT NOT NULL,
    timeline_json LONGTEXT NOT NULL,
    output_text LONGTEXT,
    error_message TEXT,
    created_at TIMESTAMP(3) NOT NULL,
    finished_at TIMESTAMP(3) NOT NULL
);

CREATE TABLE IF NOT EXISTS wf_run_checkpoint (
    checkpoint_id VARCHAR(64) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    step INT NOT NULL,
    parent_checkpoint_id VARCHAR(64),
    workflow_id VARCHAR(128) NOT NULL,
    revision INT NOT NULL,
    cursor_node_id VARCHAR(128),
    status VARCHAR(32) NOT NULL,
    inputs_json LONGTEXT NOT NULL,
    nodes_json LONGTEXT NOT NULL,
    edges_json LONGTEXT NOT NULL,
    pending_resume_json LONGTEXT,
    created_at TIMESTAMP(3) NOT NULL,
    UNIQUE (run_id, step)
);

CREATE TABLE IF NOT EXISTS wf_usage_ledger (
    call_id VARCHAR(191) PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    workflow_id VARCHAR(128) NOT NULL,
    node_id VARCHAR(128) NOT NULL,
    tenant_id VARCHAR(128) NOT NULL,
    model_pool VARCHAR(128) NOT NULL,
    model_name VARCHAR(128) NOT NULL,
    billing_period CHAR(10) NOT NULL,
    status VARCHAR(32) NOT NULL,
    prompt_tokens BIGINT NOT NULL DEFAULT 0,
    completion_tokens BIGINT NOT NULL DEFAULT 0,
    total_tokens BIGINT NOT NULL DEFAULT 0,
    latency_ms BIGINT NOT NULL DEFAULT 0,
    error_code VARCHAR(64),
    created_at TIMESTAMP(3) NOT NULL,
    updated_at TIMESTAMP(3) NOT NULL
) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
