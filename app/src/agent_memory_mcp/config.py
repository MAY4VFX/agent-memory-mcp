"""Application settings — loaded from environment variables."""

from __future__ import annotations

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    model_config = {"env_file": ".env", "env_file_encoding": "utf-8", "extra": "ignore"}

    # --- Telegram Bot ---
    telegram_bot_token: str
    admin_telegram_id: int
    allowed_usernames: str = ""  # comma-separated: "user1,user2,user3"
    bot_username: str = "agent_memory_mcp_bot"  # this deployment's bot (no @)

    # --- Telegram Collector (Telethon) ---
    telegram_api_id: int
    telegram_api_hash: str
    telegram_session: str = ""

    # --- PostgreSQL ---
    # No defaults — credentials MUST come from the environment (Dokploy).
    database_url: str
    database_url_sync: str

    # --- Milvus ---
    milvus_host: str = "amm-milvus-whraed-milvus-1"
    milvus_port: int = 19530
    milvus_db: str = "db_amm"  # per-project DB on the shared Milvus; "" = default db

    # --- FalkorDB ---
    falkordb_host: str = "amm-falkordb-pwpx2g-falkordb-1"
    falkordb_port: int = 6379
    falkordb_password: str  # required — no default, comes from environment
    falkordb_graph: str = "agent_memory_mcp"
    falkordb_socket_timeout: int = 60

    # --- Embedding (TEI) ---
    embedding_url: str = "http://tgkb-embedding-exnntq-embedding-1:8001"
    embedding_dim: int = 1024

    # --- LiteLLM proxy ---
    litellm_url: str = "http://tgkb-litellm-dokpcm-litellm-1:4000"
    litellm_api_key: str = "REDACTED-LITELLM-KEY"

    # --- LLM model names (LiteLLM proxy aliases for fallback routing) ---
    llm_tier1_model: str = "tier1/extraction"
    llm_tier2_model: str = "tier2/reasoning"
    llm_tier3_model: str = "tier3/answer"

    # --- Langfuse ---
    langfuse_public_key: str = ""
    langfuse_secret_key: str = ""
    langfuse_host: str = "http://tgkb-langfuse-qo8tul-langfuse-1:3000"

    # --- Proxy (SOCKS5 for Telegram only, NOT for internal services) ---
    telegram_proxy: str = ""  # socks5://192.168.2.140:1080
    http_proxy: str = ""
    https_proxy: str = ""

    # --- Pipeline ---
    extraction_batch_size: int = 5
    extraction_concurrency: int = 20
    schema_discovery_sample_size: int = 75

    # --- Scheduler ---
    scheduler_check_interval: int = 30
    scheduler_max_concurrent: int = 3
    scheduler_collector_timeout: int = 120
    scheduler_fetch_timeout: int = 1800

    # --- Media speech-to-text via Visper (issue #30, step 2) ---
    # Empty endpoint = off. Audio of voice notes, round videos, audio and
    # video from sources with media_ingest (default: private chats and groups,
    # not channels) is transcribed and merged into the message text.
    visper_endpoint: str = ""  # http://192.168.2.140:8585
    visper_api_key: str = ""
    visper_user_id: str = "agent-memory"  # own lane in Visper's fair queue
    media_stt_lookback_days: int = 30
    # Sanity caps only: Telegram's file limit and 4 h. Audio is extracted with
    # ffmpeg, so big call recordings are fine (the old 50 MB / 20 min caps
    # skipped exactly the valuable ones).
    media_stt_max_mb: int = 4000
    media_stt_max_duration_sec: int = 14400
    media_stt_batch: int = 10
    media_stt_interval: int = 60

    # Big histories: the pipeline (vectors + graph, paid LLM) indexes only the
    # last N days; older messages stay in Postgres for keyword search and
    # fetch_messages. A source added with sync_depth "all" pulled 255k
    # messages back to 2016 — indexing all of it costs real money.
    pipeline_index_days: int = 30
    # Agent-side media (get_media signed links, issue #30 step 3)
    public_base_url: str = "https://agent.ai-vfx.com"
    # Same links via the local network, for agents next to the server: the
    # public edge stalls after ~16 KB from Russia. Empty = no LAN link.
    lan_base_url: str = ""
    media_download_max_mb: int = 4000

    # --- Reranker (TEI) ---
    reranker_url: str = "http://compose-parse-haptic-microchip-b4gwl9-reranker-1:8001"

    # --- GPU lifecycle (on-demand wake/sleep) ---
    gpu_manager_enabled: bool = True
    gpu_idle_timeout: int = 300  # seconds before stopping idle GPU container
    gpu_startup_timeout: int = 120  # max seconds to wait for container healthy
    gpu_docker_host: str = "tcp://192.168.2.140:2375"  # Docker API via TCP
    gpu_coord_redis_url: str = "redis://gpu-coord-redis:6379/0"  # cross-project coordination
    gpu_embedding_container: str = "tgkb-embedding-exnntq-embedding-1"
    gpu_reranker_container: str = "compose-parse-haptic-microchip-b4gwl9-reranker-1"
    gpu_project_id: str = "amm"

    # --- Hybrid Search ---
    hybrid_search_enabled: bool = True

    # --- Query Pipeline ---
    use_agent_pipeline: bool = True
    query_vector_top_k: int = 60
    query_rerank_top_k: int = 25
    query_context_max_tokens: int = 32000
    query_history_max_messages: int = 10
    query_history_max_tokens: int = 4000
    query_crag_max_iterations: int = 3
    query_keyword_max_results: int = 200

    # --- Digest ---
    digest_max_messages: int = 200
    digest_batch_size: int = 15

    # --- API Server ---
    api_port: int = 8002
    # Comma-separated CORS origins. Bearer-auth API (no cookies), so this is
    # defense-in-depth. Native MCP clients (Claude Code/Cursor desktop) are
    # server-side and need no CORS; only browser MCP clients do. Set "*" to
    # allow all, or add origins via the CORS_ALLOW_ORIGINS env var.
    cors_allow_origins: str = "https://claude.ai,https://claude.com,https://cursor.com,https://www.cursor.com"

    # --- MCP ---
    run_mcp: bool = True

    # --- Read listener (cross-source workload) ---
    # Off by default: keeps long-lived per-user Telethon connections to capture
    # message read-time (UpdateReadHistoryInbox). Enable once load-tested.
    run_read_listener: bool = False
    read_listener_refresh_seconds: int = 300

    # --- TON ---
    ton_wallet_address: str = ""
    ton_api_url: str = "https://toncenter.com/api/v3"
    ton_api_key: str = ""
    ton_manifest_url: str = ""
    credits_per_ton: int = 330  # 1 TON ≈ $3.30, 1 point ≈ $0.01
    welcome_bonus_credits: int = 100  # ~$1 worth, ~33 searches

    # --- Session encryption ---
    session_encryption_key: str = ""

    # --- Forum bot ---
    forum_chat_id: int = 0

    @property
    def bot_url(self) -> str:
        """Public deep-link to this deployment's bot."""
        return f"https://t.me/{self.bot_username}"


settings = Settings()


def _parse_allowed() -> set[str]:
    raw = settings.allowed_usernames.strip()
    if not raw:
        return set()
    return {u.strip().lower().lstrip("@") for u in raw.split(",") if u.strip()}


_ALLOWED_USERNAMES: set[str] = _parse_allowed()


def is_allowed_user(telegram_id: int, username: str | None = None) -> bool:
    """Check if user is allowed to use the bot."""
    if telegram_id == settings.admin_telegram_id:
        return True
    if username and username.lower() in _ALLOWED_USERNAMES:
        return True
    return False
