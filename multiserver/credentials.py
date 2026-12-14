"""Resolve private SSH credentials for configured worker nodes."""

import os
import re


ENVIRONMENT_VARIABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def password_for_node(config, node_id, default=None):
    node = config.get("nodes", {}).get(node_id, {})
    environment_name = node.get("ssh_password_env")
    if environment_name is None:
        return default
    if not isinstance(environment_name, str) or not ENVIRONMENT_VARIABLE.fullmatch(environment_name):
        raise ValueError("ssh_password_env must be a valid environment variable name")
    password = os.environ.get(environment_name)
    if not password:
        raise RuntimeError(
            "SSH password environment variable is not set for node " + str(node_id)
            + ": " + environment_name
        )
    return password
