import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
WRAPPER = ROOT / "deploy" / "weft-ssh-wrapper.py"


class WeftSSHWrapperTests(unittest.TestCase):
    def test_password_auth_options_precede_target_and_keep_remote_command_intact(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            wrapper_dir = root / "wrappers"
            binary_dir = root / "bin"
            wrapper_dir.mkdir()
            binary_dir.mkdir()
            (wrapper_dir / "weft-ssh-wrapper.py").write_bytes(WRAPPER.read_bytes())
            (wrapper_dir / "weft-ssh-wrapper.py").chmod(0o755)
            (wrapper_dir / "ssh").symlink_to("weft-ssh-wrapper.py")

            arguments_log = root / "ssh-arguments"
            sshpass_log = root / "sshpass-arguments"
            ssh = binary_dir / "ssh"
            ssh.write_text(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$SSH_ARGUMENTS_LOG\"\n"
                "exit 0\n"
            )
            ssh.chmod(0o755)
            sshpass = root / "sshpass"
            sshpass.write_text(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$SSHPASS_ARGUMENTS_LOG\"\n"
                "[ \"$1\" = -e ] || exit 9\nshift\nexec \"$@\"\n"
            )
            sshpass.chmod(0o755)

            environment = os.environ.copy()
            environment.update({
                "PATH": f"{wrapper_dir}:{binary_dir}:/usr/bin:/bin",
                "MULTISERVER_SSH_PASSWORD": "private-password",
                "MULTISERVER_SSHPASS_BIN": str(sshpass),
                "SSH_ARGUMENTS_LOG": str(arguments_log),
                "SSHPASS_ARGUMENTS_LOG": str(sshpass_log),
            })
            subprocess.run([
                str(wrapper_dir / "ssh"), "-o", "BatchMode=yes",
                "-o", "ConnectTimeout=8", "ms37", "printf 'ok\\n'",
            ], check=True, env=environment)

            arguments = arguments_log.read_text().splitlines()
            target_index = arguments.index("ms37")
            self.assertLess(arguments.index("BatchMode=no"), target_index)
            self.assertLess(arguments.index("PreferredAuthentications=password,keyboard-interactive"), target_index)
            self.assertNotIn("BatchMode=yes", arguments)
            self.assertEqual(arguments[-1], "printf 'ok\\n'")
            sshpass_arguments = sshpass_log.read_text().splitlines()
            self.assertEqual(sshpass_arguments[:2], ["-e", str(ssh)])
            self.assertNotIn("private-password", sshpass_log.read_text())


if __name__ == "__main__":
    unittest.main()
