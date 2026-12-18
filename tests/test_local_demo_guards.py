import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, Mock
import importlib.util
spec = importlib.util.spec_from_file_location("local_demo", Path(__file__).resolve().parents[1] / "scripts" / "local_demo.py")
d = importlib.util.module_from_spec(spec)
spec.loader.exec_module(d)


class DemoTests(unittest.TestCase):
    def test_ignore_cloud(self):
        with patch.dict(os.environ, {k:"foreign" for k in ["DATABASE_URL", "SUPABASE_URL",
                "GATEWAY_TOKEN", "OPCUA_ENDPOINT", "VITE_APP_ENV", "AUTHORIZED_GATEWAYS"]}):
            env = d.environment()
            self.assertEqual(env["DATABASE_URL"], "sqlite:///.demo-data/erp.db")
            self.assertEqual(env["VITE_APP_ENV"], "local")
            self.assertNotIn("foreign", env.values())
            self.assertEqual(os.environ["GATEWAY_TOKEN"], "foreign")

    def test_local_only(self):
        for name, cmd in d.commands().items():
            if name != "gateway":
                self.assertEqual(cmd[cmd.index("--host")+1], "127.0.0.1")
        self.assertIn("--strictPort", d.commands()["frontend"])

    def test_skip_reused_pid_and_wrong_command(self):
        with tempfile.TemporaryDirectory() as root, patch.object(d,"STATE",Path(root)/"marker"), \
                patch.object(d.psutil,"Process") as factory:
            proc = factory.return_value
            proc.create_time.return_value = 200
            proc.cmdline.return_value = ["another", "process"]
            d.stop({"backend":[12,100], "frontend":[13,200]})
            proc.terminate.assert_not_called()
            proc.kill.assert_not_called()

    def test_failed_process_not_ready(self):
        check = Mock(return_value=True)
        with self.assertRaises(RuntimeError):
            d.wait_for({"gateway":Mock(poll=lambda:1)}, check)
        check.assert_not_called()
