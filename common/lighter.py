"""Lighter deployment facts: hosts, chain IDs and request allowances."""
import json
from pathlib import Path

LIGHTER_DEPLOYMENTS = json.loads(
    Path(__file__).with_name("lighter_deployments.json").read_text()
)
