"""
================================================================================
Module:       vault_config.py
Role:         Zero-Dependency HashiCorp Vault KV v2 Secret & Config Loader
Spec / ADRs:  NFL/SPEC.md (v4.1 | ADR-009, ADR-012, ADR-018)
Model:        None (Deterministic Infrastructure Helper)
Integrations: HashiCorp Vault KV v2 HTTP API (/v1/<mount>/data/<path>), NFL/.env
Description:  Reads Vault bootstrap connection settings (VAULT_ADDR, VAULT_TOKEN,
              and optional VAULT_MOUNT / VAULT_SECRET_PATH / TLS flags) from
              git-ignored NFL/.env or shell env, and fetches ANTHROPIC_API_KEY
              directly into memory at startup with masked console logging.
              Includes a `--setup` CLI flag to validate token policies, check
              mounts, store ANTHROPIC_API_KEY via hidden input, and verify read.
Usage:        python3 NFL/vault_config.py --setup   # Store ANTHROPIC_API_KEY
              python3 NFL/vault_config.py           # Read-back connectivity check
================================================================================
"""

import argparse
import getpass
import json
import os
import ssl
import urllib.error
import urllib.request
from pathlib import Path


class VaultConfigError(RuntimeError):
    """Raised when HashiCorp Vault configuration or secret retrieval fails."""


# -----------------------------------------------------------------------------
# Local .env Bootstrap Loader
# Loads homelab service coordinates (VAULT_ADDR, VAULT_TOKEN, REDIS_URL, Kafka
# brokers) from the git-ignored NFL/.env file so private LAN IPs stay out of Git.
# -----------------------------------------------------------------------------
def load_dotenv_file(dotenv_path: Path | None = None) -> None:
    """Load key=value pairs from NFL/.env (and optional workspace .env) into os.environ."""
    candidates = (
        [dotenv_path]
        if dotenv_path is not None
        else [Path(__file__).resolve().parent / ".env", Path.cwd() / ".env"]
    )
    for path in candidates:
        if not path.is_file():
            continue
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            if line.startswith("export "):
                line = line[len("export ") :].strip()
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip("'\"")
            if key:
                # Prefer explicit NFL/.env values so stale shell exports don't shadow updates
                os.environ[key] = val


# -----------------------------------------------------------------------------
# Optional Homelab TLS / Self-Signed Certificate Builder
# Builds a custom SSL context when Vault uses a homelab CA or self-signed cert.
# -----------------------------------------------------------------------------
def _build_ssl_context() -> ssl.SSLContext | None:
    """Create an optional SSLContext from VAULT_SKIP_VERIFY or VAULT_CACERT."""
    skip_verify = os.environ.get("VAULT_SKIP_VERIFY", "").strip().lower() in {"1", "true", "yes"}
    ca_cert = os.environ.get("VAULT_CACERT", "").strip()

    if skip_verify:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx

    if ca_cert:
        return ssl.create_default_context(cafile=ca_cert)

    return None


# -----------------------------------------------------------------------------
# Console Secret Redactor
# Masks API keys before printing so terminal logs and screenshots stay leak-free.
# -----------------------------------------------------------------------------
def mask_secret(secret: str) -> str:
    """Return a safe masked preview (e.g., 'sk-ant-...**** (len=106)') for logs."""
    if not secret:
        return "<empty>"
    if len(secret) <= 10:
        return f"**** (len={len(secret)})"
    return f"{secret[:7]}...**** (len={len(secret)})"


# -----------------------------------------------------------------------------
# Vault Endpoint & Mount Coordinate Resolver
# Validates required Vault connection settings (VAULT_ADDR, VAULT_TOKEN, mount,
# and secret path) before making any HTTP calls to the Vault server.
# -----------------------------------------------------------------------------
def _get_vault_coordinates() -> tuple[str, str, str, str, str]:
    """Read and validate Vault address, token, mount, path, and namespace from env."""
    load_dotenv_file()
    vault_addr = os.environ.get("VAULT_ADDR", "").strip().rstrip("/")
    vault_token = os.environ.get("VAULT_TOKEN", "").strip()
    mount = os.environ.get("VAULT_MOUNT", "secret").strip().strip("/")
    secret_path = os.environ.get("VAULT_SECRET_PATH", "nfl-agent").strip().strip("/")
    namespace = os.environ.get("VAULT_NAMESPACE", "").strip()

    if not vault_addr:
        raise VaultConfigError(
            "VAULT_ADDR is not set (e.g., VAULT_ADDR='http://kumaster:8200' in NFL/.env)."
        )
    if not vault_token:
        raise VaultConfigError(
            "VAULT_TOKEN is not set (set VAULT_TOKEN='<your-vault-token>' in NFL/.env)."
        )
    return vault_addr, vault_token, mount, secret_path, namespace


# -----------------------------------------------------------------------------
# Zero-Dependency Vault HTTP Client
# Executes authenticated REST calls against HashiCorp Vault using Python's
# built-in urllib library (avoiding external third-party Vault SDK dependencies).
# -----------------------------------------------------------------------------
def _vault_request(
    method: str,
    url: str,
    token: str,
    body: dict | None = None,
    namespace: str = "",
    ssl_ctx: ssl.SSLContext | None = None,
) -> dict:
    """Send an HTTP request with X-Vault-Token and parse the JSON response."""
    headers = {
        "X-Vault-Token": token,
        "Accept": "application/json",
    }
    if namespace:
        headers["X-Vault-Namespace"] = namespace

    data_bytes = None
    if body is not None:
        data_bytes = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10, context=ssl_ctx) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw.strip() else {}


# -----------------------------------------------------------------------------
# Vault KV v2 Secret Dictionary Reader
# Fetches the secret payload from /v1/<mount>/data/<path> directly into RAM and
# translates HTTP 403/404 responses into actionable Vault policy diagnostics.
# -----------------------------------------------------------------------------
def fetch_vault_secrets(quiet: bool = False) -> dict[str, str]:
    """Fetch the full KV v2 secret dictionary at secret/nfl-agent into memory."""
    vault_addr, vault_token, mount, secret_path, namespace = _get_vault_coordinates()
    url = f"{vault_addr}/v1/{mount}/data/{secret_path}"
    ssl_ctx = _build_ssl_context()

    try:
        payload = _vault_request("GET", url, vault_token, namespace=namespace, ssl_ctx=ssl_ctx)
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace").strip()
        if exc.code == 404:
            raise VaultConfigError(
                f"Vault returned 404 Not Found at {url}. Verify VAULT_MOUNT='{mount}' "
                f"(KV v2) and VAULT_SECRET_PATH='{secret_path}' exist. Details: {err_body}"
            ) from exc
        if exc.code == 403:
            raise VaultConfigError(
                f"Vault returned 403 Forbidden at {url}. Vault response: {err_body}\n"
                "Check: (1) VAULT_MOUNT & VAULT_SECRET_PATH match where you saved the key in Vault, "
                f"(2) KV v2 policy grants 'read' on '{mount}/data/{secret_path}' (note '/data/'), "
                "or (3) VAULT_TOKEN has not expired."
            ) from exc
        raise VaultConfigError(
            f"Vault HTTP {exc.code} error reading {url}: {exc.reason} ({err_body})"
        ) from exc
    except urllib.error.URLError as exc:
        raise VaultConfigError(
            f"Could not reach Vault at {url}: {exc.reason}. "
            "(If using a self-signed homelab HTTPS cert, set VAULT_SKIP_VERIFY=1 or VAULT_CACERT.)"
        ) from exc

    outer_data = payload.get("data", {})
    kv_dict = outer_data.get("data") if isinstance(outer_data.get("data"), dict) else outer_data
    if not isinstance(kv_dict, dict):
        raise VaultConfigError(f"Unexpected KV payload structure at '{mount}/{secret_path}'.")

    clean_dict = {str(k): str(v).strip() for k, v in kv_dict.items() if v is not None}
    if not quiet:
        loaded_keys = list(clean_dict.keys())
        print(f"  [VAULT] Loaded secret keys {loaded_keys} from {mount}/{secret_path}")
    return clean_dict


# -----------------------------------------------------------------------------
# Startup Anthropic API Key Loader
# Primary entry point called by the agents at startup to pull ANTHROPIC_API_KEY
# from Vault into memory and log only a masked confirmation line.
# -----------------------------------------------------------------------------
def fetch_anthropic_api_key() -> str:
    """Fetch ANTHROPIC_API_KEY from Vault KV v2 with masked console confirmation."""
    secret_key = os.environ.get("VAULT_SECRET_KEY", "ANTHROPIC_API_KEY").strip()
    kv_dict = fetch_vault_secrets(quiet=True)
    api_key = kv_dict.get(secret_key, "")
    if not api_key:
        raise VaultConfigError(
            f"Secret key '{secret_key}' is missing in Vault (available keys: {list(kv_dict.keys())})."
        )
    mount = os.environ.get("VAULT_MOUNT", "secret").strip().strip("/")
    secret_path = os.environ.get("VAULT_SECRET_PATH", "nfl-agent").strip().strip("/")
    print(f"  [VAULT] Loaded '{secret_key}' ({mask_secret(api_key)}) from {mount}/{secret_path}")
    return api_key


# -----------------------------------------------------------------------------
# Non-Destructive Vault KV v2 Secret Writer
# Merges new key/value pairs with any existing keys at secret/nfl-agent and
# writes a new KV v2 secret version without overwriting sibling keys.
# -----------------------------------------------------------------------------
def _merge_and_write_vault_keys(updates: dict[str, str]) -> dict[str, str]:
    """Read existing KV v2 keys (if any), merge `updates`, and write a new KV v2 version."""
    vault_addr, vault_token, mount, secret_path, namespace = _get_vault_coordinates()
    ssl_ctx = _build_ssl_context()

    existing: dict[str, str] = {}
    try:
        existing = fetch_vault_secrets(quiet=True)
    except VaultConfigError:
        existing = {}

    merged = {**existing, **updates}
    write_url = f"{vault_addr}/v1/{mount}/data/{secret_path}"
    try:
        _vault_request(
            "POST",
            write_url,
            vault_token,
            body={"data": merged},
            namespace=namespace,
            ssl_ctx=ssl_ctx,
        )
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace").strip()
        raise VaultConfigError(
            f"Failed writing secret to {write_url} (HTTP {exc.code}: {err_body}). "
            f"Ensure your VAULT_TOKEN policy allows 'create'/'update' on '{mount}/data/{secret_path}'."
        ) from exc
    return merged


# -----------------------------------------------------------------------------
# Interactive One-Time Vault Secret Provisioner (--setup)
# Verifies the Vault token policy, checks the KV v2 mount, prompts for
# ANTHROPIC_API_KEY with hidden terminal input, and verifies a read round-trip.
# -----------------------------------------------------------------------------
def setup_vault_secret() -> None:
    """Interactive setup: verify token, check/enable KV v2 mount, and store ANTHROPIC_API_KEY."""
    vault_addr, vault_token, mount, secret_path, namespace = _get_vault_coordinates()
    secret_key = os.environ.get("VAULT_SECRET_KEY", "ANTHROPIC_API_KEY").strip()
    ssl_ctx = _build_ssl_context()

    print(f"1. Checking VAULT_TOKEN against {vault_addr}...")
    try:
        token_info = _vault_request(
            "GET",
            f"{vault_addr}/v1/auth/token/lookup-self",
            vault_token,
            namespace=namespace,
            ssl_ctx=ssl_ctx,
        )
        policies = token_info.get("data", {}).get("policies", [])
        ttl = token_info.get("data", {}).get("ttl", "unknown")
        print(f"   Token is valid! Policies={policies}, remaining_ttl={ttl}s")
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace").strip()
        raise VaultConfigError(
            f"VAULT_TOKEN failed lookup-self (HTTP {exc.code}: {err_body})."
        ) from exc

    print(f"2. Checking KV v2 mount '{mount}/'...")
    try:
        mounts_resp = _vault_request(
            "GET",
            f"{vault_addr}/v1/sys/mounts",
            vault_token,
            namespace=namespace,
            ssl_ctx=ssl_ctx,
        )
        mounts = mounts_resp.get("data", mounts_resp)
        if f"{mount}/" not in mounts:
            _vault_request(
                "POST",
                f"{vault_addr}/v1/sys/mounts/{mount}",
                vault_token,
                body={"type": "kv", "options": {"version": "2"}},
                namespace=namespace,
                ssl_ctx=ssl_ctx,
            )
            print(f"   Enabled KV v2 mount '{mount}/'!")
        else:
            print(f"   Mount '{mount}/' is active.")
    except urllib.error.HTTPError:
        try:
            ui_mounts = _vault_request(
                "GET",
                f"{vault_addr}/v1/sys/internal/ui/mounts",
                vault_token,
                namespace=namespace,
                ssl_ctx=ssl_ctx,
            )
            secret_mounts = list(ui_mounts.get("data", {}).get("secret", {}).keys())
            print(f"   Visible secret mounts for this token: {secret_mounts}")
        except urllib.error.HTTPError:
            pass
        print(f"   Proceeding with '{mount}/{secret_path}'...")

    api_key = os.environ.get("ANTHROPIC_API_KEY", "").strip()
    if not api_key:
        api_key = getpass.getpass(f"3. Paste {secret_key} to store in Vault (input hidden): ").strip()
    else:
        print(f"3. Using {secret_key} from current shell environment ({mask_secret(api_key)})...")

    if not api_key:
        raise VaultConfigError("No API key entered; aborting.")

    _merge_and_write_vault_keys({secret_key: api_key})
    print(f"   Stored '{secret_key}' at Vault KV v2 path '{mount}/{secret_path}'!")
    verified = fetch_anthropic_api_key()
    print(f"Success! Round-trip verified: {mask_secret(verified)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="HashiCorp Vault KV v2 helper for NFL Newsroom")
    parser.add_argument(
        "--setup",
        action="store_true",
        help="Store/update ANTHROPIC_API_KEY in Vault KV v2",
    )
    args = parser.parse_args()

    if args.setup:
        setup_vault_secret()
    else:
        print("Testing HashiCorp Vault KV v2 read connectivity...")
        key = fetch_anthropic_api_key()
        print(f"Success! Ready to initialize AsyncAnthropic with {mask_secret(key)}.")
