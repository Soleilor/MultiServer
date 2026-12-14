import os
import unittest
from unittest.mock import patch

from multiserver.credentials import password_for_node


class NodeCredentialTests(unittest.TestCase):
    def test_uses_default_password_when_node_has_no_reference(self):
        self.assertEqual(password_for_node({"nodes": {"37": {}}}, "37", "default"), "default")

    def test_reads_password_from_referenced_environment_variable(self):
        config = {"nodes": {"bed0": {"ssh_password_env": "BED0_PASSWORD"}}}
        with patch.dict(os.environ, {"BED0_PASSWORD": "secret"}):
            self.assertEqual(password_for_node(config, "bed0", "default"), "secret")

    def test_missing_referenced_password_fails_closed(self):
        config = {"nodes": {"bed0": {"ssh_password_env": "MISSING_BED0_PASSWORD"}}}
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "MISSING_BED0_PASSWORD"):
                password_for_node(config, "bed0", "default")

    def test_invalid_environment_name_fails_closed(self):
        config = {"nodes": {"bed0": {"ssh_password_env": "BAD NAME"}}}
        with self.assertRaisesRegex(ValueError, "environment variable name"):
            password_for_node(config, "bed0", "default")
