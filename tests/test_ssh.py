import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from multiserver.cli import run_ssh


class SshFailureTests(unittest.TestCase):
    def test_key_auth_timeout_does_not_include_remote_command(self):
        remote_command = 'python3 -c "exec(base64_payload)"'
        process = Mock(pid=123, returncode=-9)
        process.communicate.side_effect = [
            subprocess.TimeoutExpired(["ssh", "node36", remote_command], 12),
            ("", ""),
        ]
        with patch("multiserver.cli.subprocess.Popen", return_value=process):
            with patch("multiserver.cli.os.killpg") as kill_group:
                with self.assertRaisesRegex(TimeoutError, "SSH to node36 timed out after 12 seconds") as error:
                    run_ssh("node36", remote_command, timeout=12)
        kill_group.assert_called_once_with(123, unittest.mock.ANY)
        self.assertNotIn(remote_command, str(error.exception))
        self.assertNotIn("base64_payload", str(error.exception))

    def test_password_auth_timeout_does_not_include_remote_command_or_password(self):
        remote_command = 'python3 -c "exec(base64_payload)"'
        with tempfile.TemporaryDirectory() as directory:
            sshpass = Path(directory) / "sshpass"
            sshpass.touch()
            process = Mock(pid=321, returncode=-9)
            process.communicate.side_effect = [
                subprocess.TimeoutExpired(["sshpass", remote_command], 9),
                ("", ""),
            ]
            with patch("multiserver.cli.shutil.which", return_value=str(sshpass)):
                with patch("multiserver.cli.subprocess.Popen", return_value=process) as start:
                    with patch("multiserver.cli.os.killpg"):
                        with self.assertRaisesRegex(TimeoutError, "SSH to node36 timed out after 9 seconds") as error:
                            run_ssh("node36", remote_command, password="test-password", timeout=9)
            self.assertEqual(start.call_args.kwargs["env"]["SSHPASS"], "test-password")
        self.assertNotIn(remote_command, str(error.exception))
        self.assertNotIn("test-password", str(error.exception))

    def test_key_auth_failure_keeps_short_diagnostic_without_command(self):
        remote_command = 'python3 -c "exec(base64_payload)"'
        process = Mock(returncode=255)
        process.communicate.return_value = ("", "Permission denied")
        with patch("multiserver.cli.subprocess.Popen", return_value=process):
            with self.assertRaisesRegex(RuntimeError, "SSH to node36 failed with exit status 255") as error:
                run_ssh("node36", remote_command)
        self.assertIn("Permission denied", str(error.exception))
        self.assertNotIn(remote_command, str(error.exception))

    def test_timeout_kills_child_process_holding_ssh_pipes(self):
        with tempfile.TemporaryDirectory() as directory:
            fake_sshpass = Path(directory) / "sshpass"
            fake_sshpass.write_text(
                "#!{}\nimport subprocess, sys, time\n"
                "subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(5)'])\n"
                "time.sleep(5)\n".format(sys.executable)
            )
            fake_sshpass.chmod(0o700)
            started_at = time.monotonic()
            with patch("multiserver.cli.shutil.which", return_value=str(fake_sshpass)):
                with self.assertRaisesRegex(TimeoutError, "SSH to node36 timed out"):
                    run_ssh("node36", "ignored", password="secret", timeout=0.1)
            self.assertLess(time.monotonic() - started_at, 2)


if __name__ == "__main__":
    unittest.main()
