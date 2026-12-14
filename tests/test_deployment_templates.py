import unittest
from pathlib import Path


class DeploymentTemplateTests(unittest.TestCase):
    def test_mlflow_server_is_optional_and_user_scoped(self):
        root = Path(__file__).parents[1]
        starter = (root / "deploy" / "multiserver-start-tmux.sh").read_text()
        runner = (root / "deploy" / "multiserver-run-mlflow.sh").read_text()
        installer = (root / "deploy" / "install-mlflow-user.sh").read_text()
        unit = (root / "deploy" / "multiserver-mlflow.service").read_text()
        self.assertIn("-x \"${mlflow_bin}\"", starter)
        self.assertIn("--allowed-hosts", runner)
        self.assertIn("--backend-store-uri", runner)
        self.assertIn("Python 3.10 or newer", installer)
        self.assertIn("ExecStart=%h/.local/share/multiserver/source/deploy/multiserver-run-mlflow.sh", unit)

    def test_systemd_scheduler_uses_runtime_environment_and_installed_venv(self):
        unit = Path(__file__).parents[1] / "deploy" / "multiserver-scheduler.service"
        content = unit.read_text()
        self.assertIn("EnvironmentFile=%h/.config/multiserver/credentials.env", content)
        self.assertIn("Environment=MULTISERVER_CONFIG=%h/.config/multiserver/cluster.json", content)
        self.assertIn("Environment=MULTISERVER_SSHPASS_BIN=", content)
        self.assertIn("%h/.local/share/multiserver/venv/bin/multiserver", content)
        self.assertNotIn("/.venv/", content)

    def test_api_bind_address_comes_from_private_runtime_environment(self):
        root = Path(__file__).parents[1]
        runner = (root / "deploy" / "multiserver-run-api.sh").read_text()
        unit = (root / "deploy" / "multiserver-api.service").read_text()
        example = (root / "deploy" / "multiserver-runtime.env.example").read_text()
        self.assertIn('source "${HOME}/.config/multiserver/runtime.env"', runner)
        self.assertIn('${MULTISERVER_API_HOST:', runner)
        self.assertIn('EnvironmentFile=%h/.config/multiserver/runtime.env', unit)
        self.assertIn('MULTISERVER_API_HOST=', example)
        self.assertNotIn('10.10.0.45', runner + unit)


if __name__ == "__main__":
    unittest.main()
