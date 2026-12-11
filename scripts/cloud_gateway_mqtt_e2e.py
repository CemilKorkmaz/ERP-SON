#!/usr/bin/env python3
"""Protected Phase 2.5.2 real-MQTT/Supabase acceptance entrypoint.

The acceptance implementation owns its runner-local API, OPC UA simulator, MQTT
Gateway processes, fault controls, and credential-free reports.
"""
from __future__ import annotations

from phase252_gateway_mqtt_acceptance import main


if __name__ == "__main__":
    raise SystemExit(main())
