package store

const schemaV1 = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	version    INTEGER PRIMARY KEY,
	applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS egress_nodes (
	id                     TEXT PRIMARY KEY,
	name                   TEXT NOT NULL,
	shard_id               TEXT NOT NULL DEFAULT 'shard-0',
	local_port             INTEGER NOT NULL DEFAULT 0,
	protocol               TEXT NOT NULL,
	encrypted_config       TEXT NOT NULL,
	last_ip                TEXT NOT NULL DEFAULT '',
	country                TEXT NOT NULL DEFAULT '',
	timezone               TEXT NOT NULL DEFAULT '',
	lang                   TEXT NOT NULL DEFAULT '',
	latency_ms             INTEGER NOT NULL DEFAULT 0,
	status                 TEXT NOT NULL DEFAULT 'UNPROBED',
	tainted_providers_json TEXT NOT NULL DEFAULT '[]',
	last_probe_at          TEXT NOT NULL DEFAULT '',
	created_at             TEXT NOT NULL,
	updated_at             TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hive_accounts (
	id                     TEXT PRIMARY KEY,
	provider               TEXT NOT NULL,
	group_id               TEXT NOT NULL DEFAULT '',
	label                  TEXT NOT NULL DEFAULT '',
	email                  TEXT NOT NULL DEFAULT '',
	status                 TEXT NOT NULL,
	egress_node_id         TEXT NOT NULL DEFAULT '',
	runtime_version        TEXT NOT NULL DEFAULT '',
	max_active_concurrency INTEGER NOT NULL DEFAULT 2,
	max_parked_slots       INTEGER NOT NULL DEFAULT 8,
	quota_5h_used_pct      REAL NOT NULL DEFAULT 0,
	quota_7d_used_pct      REAL NOT NULL DEFAULT 0,
	reset_5h_at            TEXT NOT NULL DEFAULT '',
	reset_7d_at            TEXT NOT NULL DEFAULT '',
	family_limits_json     TEXT NOT NULL DEFAULT '{}',
	allowed_models_json    TEXT NOT NULL DEFAULT '[]',
	cooldown_until         TEXT NOT NULL DEFAULT '',
	warmup_enabled         INTEGER NOT NULL DEFAULT 0,
	last_warmed_at         TEXT NOT NULL DEFAULT '',
	volume_path            TEXT NOT NULL DEFAULT '',
	created_at             TEXT NOT NULL,
	updated_at             TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_hive_accounts_provider_status ON hive_accounts(provider, status);

CREATE TABLE IF NOT EXISTS hive_identities (
	account_id     TEXT NOT NULL,
	generation     INTEGER NOT NULL,
	hostname       TEXT NOT NULL,
	container_uuid TEXT NOT NULL,
	guest_mac      TEXT NOT NULL,
	gateway_mac    TEXT NOT NULL,
	linux_user     TEXT NOT NULL,
	linux_uid      INTEGER NOT NULL,
	tz             TEXT NOT NULL,
	lang           TEXT NOT NULL,
	created_at     TEXT NOT NULL,
	PRIMARY KEY (account_id, generation),
	FOREIGN KEY (account_id) REFERENCES hive_accounts(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS runtime_versions (
	id          TEXT PRIMARY KEY,
	provider    TEXT NOT NULL,
	version     TEXT NOT NULL,
	abi         TEXT NOT NULL,
	sha256      TEXT NOT NULL,
	binary_path TEXT NOT NULL,
	status      TEXT NOT NULL DEFAULT 'STAGED',
	created_at  TEXT NOT NULL,
	UNIQUE(provider, version, abi)
);

CREATE TABLE IF NOT EXISTS auth_sessions (
	id           TEXT PRIMARY KEY,
	account_id   TEXT NOT NULL,
	container_id TEXT NOT NULL DEFAULT '',
	status       TEXT NOT NULL,
	expires_at   TEXT NOT NULL,
	created_at   TEXT NOT NULL,
	FOREIGN KEY (account_id) REFERENCES hive_accounts(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_auth_sessions_status ON auth_sessions(status);

CREATE TABLE IF NOT EXISTS gateway_keys (
	id                TEXT PRIMARY KEY,
	name              TEXT NOT NULL,
	key_hash          TEXT NOT NULL UNIQUE,
	key_prefix        TEXT NOT NULL,
	bound_group_id    TEXT NOT NULL DEFAULT '',
	allowed_providers TEXT NOT NULL DEFAULT '[]',
	rpm_limit         INTEGER NOT NULL DEFAULT 60,
	concurrency_limit INTEGER NOT NULL DEFAULT 10,
	risk_score        INTEGER NOT NULL DEFAULT 0,
	status            TEXT NOT NULL DEFAULT 'ACTIVE',
	created_at        TEXT NOT NULL,
	updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS guard_events (
	id             INTEGER PRIMARY KEY AUTOINCREMENT,
	request_id     TEXT NOT NULL DEFAULT '',
	gateway_key_id TEXT NOT NULL DEFAULT '',
	account_id     TEXT NOT NULL DEFAULT '',
	model          TEXT NOT NULL DEFAULT '',
	layer          TEXT NOT NULL,
	action         TEXT NOT NULL,
	shadow         INTEGER NOT NULL DEFAULT 0,
	rule           TEXT NOT NULL DEFAULT '',
	latency_ms     INTEGER NOT NULL DEFAULT 0,
	created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_guard_events_request_id ON guard_events(request_id);
CREATE INDEX IF NOT EXISTS idx_guard_events_created_at ON guard_events(created_at);

CREATE TABLE IF NOT EXISTS audit_logs (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,
	actor        TEXT NOT NULL,
	target_type  TEXT NOT NULL,
	target_id    TEXT NOT NULL,
	action       TEXT NOT NULL,
	before_state TEXT NOT NULL DEFAULT '',
	after_state  TEXT NOT NULL DEFAULT '',
	detail_json  TEXT NOT NULL DEFAULT '{}',
	created_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_logs_created_at ON audit_logs(created_at);
CREATE INDEX IF NOT EXISTS idx_audit_logs_target ON audit_logs(target_type, target_id);

CREATE TABLE IF NOT EXISTS usage_rollups (
	bucket_hour           TEXT NOT NULL,
	account_id            TEXT NOT NULL,
	gateway_key_id        TEXT NOT NULL,
	provider              TEXT NOT NULL,
	model                 TEXT NOT NULL,
	requests              INTEGER NOT NULL DEFAULT 0,
	input_tokens          INTEGER NOT NULL DEFAULT 0,
	output_tokens         INTEGER NOT NULL DEFAULT 0,
	cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
	error_400_safety      INTEGER NOT NULL DEFAULT 0,
	error_401             INTEGER NOT NULL DEFAULT 0,
	error_429             INTEGER NOT NULL DEFAULT 0,
	error_529             INTEGER NOT NULL DEFAULT 0,
	error_other           INTEGER NOT NULL DEFAULT 0,
	avg_ttft_ms           REAL NOT NULL DEFAULT 0,
	ttft_sum_ms           REAL NOT NULL DEFAULT 0,
	ttft_count            INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (bucket_hour, account_id, gateway_key_id, provider, model)
);

CREATE TABLE IF NOT EXISTS request_logs (
	id                    INTEGER PRIMARY KEY AUTOINCREMENT,
	request_id            TEXT NOT NULL,
	account_id            TEXT NOT NULL DEFAULT '',
	gateway_key_id        TEXT NOT NULL DEFAULT '',
	provider              TEXT NOT NULL DEFAULT '',
	model                 TEXT NOT NULL DEFAULT '',
	status_code           INTEGER NOT NULL DEFAULT 0,
	input_tokens          INTEGER NOT NULL DEFAULT 0,
	output_tokens         INTEGER NOT NULL DEFAULT 0,
	cache_creation_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens     INTEGER NOT NULL DEFAULT 0,
	latency_ms            INTEGER NOT NULL DEFAULT 0,
	ttft_ms               INTEGER NOT NULL DEFAULT 0,
	error_code            TEXT NOT NULL DEFAULT '',
	error_message         TEXT NOT NULL DEFAULT '',
	created_at            TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_request_logs_created_at ON request_logs(created_at);
CREATE INDEX IF NOT EXISTS idx_request_logs_provider_id ON request_logs(provider, id DESC);
CREATE INDEX IF NOT EXISTS idx_request_logs_account_id ON request_logs(account_id, id DESC);

CREATE TABLE IF NOT EXISTS response_checkpoints (
	digest     TEXT PRIMARY KEY,
	account_id TEXT NOT NULL,
	provider   TEXT NOT NULL,
	group_id TEXT,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS system_settings (
	key        TEXT PRIMARY KEY,
	value      TEXT NOT NULL,
	updated_at TEXT NOT NULL
);
`

const schemaQuality = `
CREATE TABLE IF NOT EXISTS codex_model_catalog (
 account_id TEXT PRIMARY KEY REFERENCES hive_accounts(id) ON DELETE CASCADE,
 models TEXT NOT NULL DEFAULT '[]',
 attempted INTEGER NOT NULL,
 refreshed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS codex_quality_budget(day TEXT PRIMARY KEY, used INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS codex_quality (
 account_id TEXT PRIMARY KEY REFERENCES hive_accounts(id) ON DELETE CASCADE,
 state TEXT NOT NULL DEFAULT '{"status":"unknown"}',
 observed INTEGER NOT NULL DEFAULT 0,
 mismatches INTEGER NOT NULL DEFAULT 0,
 last TEXT NOT NULL DEFAULT 'null',
 mismatch TEXT NOT NULL DEFAULT 'null'
);
CREATE TABLE IF NOT EXISTS codex_quality_runs (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 account_id TEXT NOT NULL REFERENCES hive_accounts(id) ON DELETE CASCADE,
 group_id TEXT NOT NULL,
 profile TEXT NOT NULL,
 finished INTEGER NOT NULL,
 score REAL,
 result TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_quality_history ON codex_quality_runs(account_id,id);
CREATE INDEX IF NOT EXISTS idx_quality_peers ON codex_quality_runs(group_id,profile,finished);
CREATE TABLE IF NOT EXISTS codex_quality_baselines (
 group_id TEXT NOT NULL,
 profile TEXT NOT NULL,
 run_id INTEGER NOT NULL REFERENCES codex_quality_runs(id) ON DELETE CASCADE,
 PRIMARY KEY(group_id,profile)
);
`
