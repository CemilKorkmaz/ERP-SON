"""Server-only Supabase API key selection. Secret keys supersede legacy service_role JWTs."""
from __future__ import annotations

import os


def supabase_admin_key() -> str:
    """Return the new server Secret Key when set, otherwise legacy service_role key.

    Never expose the result to Vite or log it. Supabase Secret Keys are API credentials,
    not PostgreSQL passwords; database role credentials remain separate.
    """
    return os.getenv("SUPABASE_SECRET_KEY", "").strip() or os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip()
