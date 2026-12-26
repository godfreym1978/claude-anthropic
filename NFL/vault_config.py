"""
================================================================================
Module:       vault_config.py
Role:         Zero-Dependency HashiCorp Vault KV v2 Secret Loader
Spec / ADRs:  NFL/SPEC.md (v3.0 | ADR-009)
Model:        None (Deterministic Infrastructure Helper)
Integrations: HashiCorp Vault KV v2 HTTP API (/v1/<mount>/data/<path>), NFL/.env
Description:  Reads Vault bootstrap connection settings (VAULT_ADDR, VAULT_TOKEN,
              and optional VAULT_MOUNT / VAULT_SECRET_PATH / TLS flags) from
              git-ignored NFL/.env or shell env, and fetches ANTHROPIC_API_KEY
              directly into memory at startup with masked console logging.
              Includes a `--setup` CLI flag to validate token policies, check
              mounts, store ANTHROPIC_API_KEY via hidden input, and verify read.
Usage:        python3 NFL/vault_config.py --setup   # One-time secret bootstrap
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


def _build_ssl_context() -> ssl.SSLContext | None:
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


def mask_secret(secret: str) -> str:
    """Return a safe masked preview (e.g., 'sk-ant-...**** (len=108)') for logs."""
    if len(secret) <= 10:
        return "****"
    return f"{secret[:7]}...**** (len={len(secret)})"


def fetch_anthropic_api_key() -> str:
    """Fetch ANTHROPIC_API_KEY from a HashiCorp Vault KV v2 secret engine."""
    load_dotenv_file()

    vault_addr = os.environ.get("VAULT_ADDR", "").strip().rstrip("/")
    vault_token = os.environ.get("VAULT_TOKEN", "").strip()
    mount = os.environ.get("VAULT_MOUNT", "secret").strip().strip("/")
    secret_path = os.environ.get("VAULT_SECRET_PATH", "nfl-agent").strip().strip("/")
    secret_key = os.environ.get("VAULT_SECRET_KEY", "ANTHROPIC_API_KEY").strip()
    namespace = os.environ.get("VAULT_NAMESPACE", "").strip()

    if not vault_addr:
        raise VaultConfigError(
            "VAULT_ADDR is not set (e.g., export VAULT_ADDR='http://<vault-host>:8200')."
        )
    if not vault_token:
        raise VaultConfigError(
            "VAULT_TOKEN is not set (e.g., export VAULT_TOKEN='<your-vault-token>')."
        )

    # KV v2 read endpoint puts '/data/' between the mount point and the secret path
    url = f"{vault_addr}/v1/{mount}/data/{secret_path}"
    headers = {
        "X-Vault-Token": vault_token,
        "Accept": "application/json",
    }
    if namespace:
        headers["X-Vault-Namespace"] = namespace

    req = urllib.request.Request(url, headers=headers, method="GET")
    ssl_ctx = _build_ssl_context()

    try:
        with urllib.request.urlopen(req, timeout=10, context=ssl_ctx) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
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

    # KV v2 nests user key-values at payload["data"]["data"]; fall back gracefully if KV v1
    outer_data = payload.get("data", {})
    kv_dict = outer_data.get("data") if isinstance(outer_data.get("data"), dict) else outer_data

    api_key = kv_dict.get(secret_key) if isinstance(kv_dict, dict) else None
    if not api_key or not isinstance(api_key, str):
        available_keys = list(kv_dict.keys()) if isinstance(kv_dict, dict) else []
        raise VaultConfigError(
            f"Secret at '{mount}/{secret_path}' was found, but key '{secret_key}' is missing "
            f"(available keys: {available_keys})."
        )

    print(f"  [VAULT] Loaded '{secret_key}' ({mask_secret(api_key)}) from {mount}/{secret_path}")
    return api_key.strip()


def _vault_request(
    method: str,
    url: str,
    token: str,
    body: dict | None = None,
    namespace: str = "",
    ssl_ctx: ssl.SSLContext | None = None,
) -> dict:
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


def setup_vault_secret() -> None:
    """Interactive setup: verify token, check/enable KV v2 mount, and store ANTHROPIC_API_KEY."""
    load_dotenv_file()

    vault_addr = os.environ.get("VAULT_ADDR", "").strip().rstrip("/")
    vault_token = os.environ.get("VAULT_TOKEN", "").strip()
    mount = os.environ.get("VAULT_MOUNT", "secret").strip().strip("/")
    secret_path = os.environ.get("VAULT_SECRET_PATH", "nfl-agent").strip().strip("/")
    secret_key = os.environ.get("VAULT_SECRET_KEY", "ANTHROPIC_API_KEY").strip()
    namespace = os.environ.get("VAULT_NAMESPACE", "").strip()

    if not vault_addr or not vault_token:
        raise VaultConfigError("VAULT_ADDR and VAULT_TOKEN must be set in NFL/.env first.")

    ssl_ctx = _build_ssl_context()

    # 1. Verify VAULT_TOKEN itself via /v1/auth/token/lookup-self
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
            f"VAULT_TOKEN failed lookup-self (HTTP {exc.code}: {err_body}). "
            "Your VAULT_TOKEN in NFL/.env is likely expired or revoked — generate a fresh token in Vault."
        ) from exc

    # 2. Check existing KV mounts (if token has sys/mounts read access) and auto-enable mount if needed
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
            kv_mounts = [
                k.rstrip("/")
                for k, v in mounts.items()
                if isinstance(v, dict) and v.get("type") in {"kv", "generic"}
            ]
            print(f"   Mount '{mount}/' does not exist yet (existing KV mounts: {kv_mounts}).")
            print(f"   Enabling KV v2 secrets engine at '{mount}/'...")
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
        # Non-root tokens cannot read /v1/sys/mounts, but Vault's default policy allows /v1/sys/internal/ui/mounts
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

    # 3. Prompt securely (hidden input) for ANTHROPIC_API_KEY and write to KV v2
    api_key = os.environ.get("ANTHROPIC_API_KEY", "").strip()
    if not api_key:
        api_key = getpass.getpass(f"3. Paste {secret_key} to store in Vault (input hidden): ").strip()
    else:
        print(f"3. Using {secret_key} from current shell environment ({mask_secret(api_key)})...")

    if not api_key:
        raise VaultConfigError("No API key entered; aborting.")

    write_url = f"{vault_addr}/v1/{mount}/data/{secret_path}"
    try:
        _vault_request(
            "POST",
            write_url,
            vault_token,
            body={"data": {secret_key: api_key}},
            namespace=namespace,
            ssl_ctx=ssl_ctx,
        )
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace").strip()
        raise VaultConfigError(
            f"Failed writing secret to {write_url} (HTTP {exc.code}: {err_body}). "
            f"Ensure your VAULT_TOKEN policy allows 'create'/'update' on '{mount}/data/{secret_path}'."
        ) from exc

    print(f"   Stored '{secret_key}' at Vault KV v2 path '{mount}/{secret_path}'!")
    print("4. Verifying read-back from Vault...")
    verified = fetch_anthropic_api_key()
    print(f"Success! Round-trip verified: {mask_secret(verified)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="HashiCorp Vault KV v2 helper for NFL Agent")
    parser.add_argument(
        "--setup",
        action="store_true",
        help="Verify VAULT_TOKEN, enable KV v2 mount if needed, and store ANTHROPIC_API_KEY in Vault",
    )
    args = parser.parse_args()

    if args.setup:
        setup_vault_secret()
    else:
        print("Testing HashiCorp Vault KV v2 read connectivity...")
        key = fetch_anthropic_api_key()
        print(f"Success! Ready to initialize AsyncAnthropic with {mask_secret(key)}.")
