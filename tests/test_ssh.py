import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from multiserver.cli import run_ssh


class SshFailureTests(unittest.TestCase):
    def test_key_auth_timeout_does_not_include_remote_command(self):
        remote_command = 'python3 -c "exec(base64_payload)"'
        with patch(
            "multiserver.cli.subprocess.run",
            side_effect=subprocess.TimeoutExpired(["ssh", "node36", remote_command], 12),
        ):
            with self.assertRaisesRegex(TimeoutError, "SSH to node36 timed out after 12 seconds") as error:
                run_ssh("node36", remote_command, timeout=12)
        self.assertNotIn(remote_command, str(error.exception))
        self.assertNotIn("base64_payload", str(error.exception))

    def test_password_auth_timeout_does_not_include_remote_command_or_password(self):
        remote_command = 'python3 -c "exec(base64_payload)"'
        with tempfile.TemporaryDirectory() as directory:
            sshpass = Path(directory) / "sshpass"
            sshpass.touch()
            with patch("multiserver.cli.shutil.which", return_value=str(sshpass)):
                with patch(
                    "multiserver.cli.subprocess.run",
                    side_effect=subprocess.TimeoutExpired(["sshpass", remote_command], 9),
                ):
                    with self.assertRaisesRegex(TimeoutError, "SSH to node36 timed out after 9 seconds") as error:
                        run_ssh("node36", remote_command, password="test-password", timeout=9)
        self.assertNotIn(remote_command, str(error.exception))
        self.assertNotIn("test-password", str(error.exception))

    def test_key_auth_failure_keeps_short_diagnostic_without_command(self):
        remote_command = 'python3 -c "exec(base64_payload)"'
        failure = subprocess.CompletedProcess(["ssh", "node36"], 255, "", "Permission denied")
        with patch("multiserver.cli.subprocess.run", return_value=failure):
            with self.assertRaisesRegex(RuntimeError, "SSH to node36 failed with exit status 255") as error:
                run_ssh("node36", remote_command)
        self.assertIn("Permission denied", str(error.exception))
        self.assertNotIn(remote_command, str(error.exception))


if __name__ == "__main__":
    unittest.main()
