"""Standard-library packaging tests, also run by the full CI pytest suite."""
from __future__ import annotations
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import zipfile

# backend/scripts is also a Python package named "scripts" on the CI import
# path. Load the root build script explicitly, independent of collection order.
SPEC=importlib.util.spec_from_file_location(
    "forgeos_package_release_candidate",Path(__file__).resolve().parents[1]/"scripts"/"package_release_candidate.py")
assert SPEC is not None and SPEC.loader is not None
pack=importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pack)


def yes(*keys):
    return {k:True for k in keys}


def reports(root):
    demo=dict(**yes("passed","frozen_self_test","settings_validation_and_port_roundtrip",
                     "running_settings_change_refused","nonempty_queue_endpoint_change_refused","graceful_shutdown"),
        gui=yes("passed","graceful_stop","settings_invalid_rejected","settings_persisted",
                "settings_disabled_while_running","worker_poll_interval_verified"),
        offline_ids=5,offline_ids_persisted=5,receipt_ids=5,sqlite_integrity="ok",final_pending=0,error_queue=0,machine_snapshots=3)
    commission=dict(**yes("passed","no_ingestion_or_queue"),positive=yes("opcua_sign_and_encrypt",
        "server_certificate_pinned","https_readiness"))
    auth=yes("passed","http_contract_verified","no_ingestion_heartbeat_or_queue")
    runtime=dict(**yes("passed","wrong_token_no_queue","initial_delivery","graceful_shutdown","changed_profile_refused",
        "no_token_in_log","dpapi_cross_process_verified","supervisor_stored_token_delivery","supervisor_worker_restart",
        "supervisor_graceful_stop","invalid_replacement_preserved","copied_profile_refused","corrupt_blob_refused",
        "deleted_credential_refused"), offline_ids=7,offline_receipts=7,queue_integrity="ok",final_pending=0,
        credentialed_scm={**yes("service_sid_acl_configured","service_account_dpapi_stored",
            "interactive_account_decryption_refused","wrong_service_token_preserved","credentialed_scm_delivery",
            "credentialed_scm_graceful_stop","service_credential_reused"),"credentialed_scm_start_count":2},
        installer={**yes("passed","clean_install","uncommissioned_service_not_started",
            "admin_profile_and_protected_material_saved","admin_token_provisioned","admin_invalid_token_preserved",
            "installed_admin_gui_imported_draft_without_save","installed_admin_gui_loaded_profile","installed_service_delivery",
            "admin_service_start","admin_service_stop","admin_service_restart_delivery","reinstall_preserved_profile_and_dpapi",
            "reinstall_preserved_auto_start","uninstaller_child_completed","uninstalled_service_and_binaries",
            "uninstall_retained_profile_and_queue"),"reinstall_preserved_offline_ids":4,"reinstall_recovered_receipts":4})
    scm=yes("passed","scm_auto_start_configured","scm_running","failed_worker_retried","invalid_profile_no_queue","scm_stopped")
    # A report may contain diagnostics, but the output is a strict allowlist.
    runtime["unexpected_private_log"]="do-not-export"
    for name,data in zip(pack.REPORTS,(demo,commission,auth,runtime,scm)):
        (root/name).write_text(json.dumps(data),encoding="utf-8")


class PackageTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)/"repo"
        self.root.mkdir()
        self.git("init","-q")
        self.git("config","user.name","Synthetic CI")
        self.git("config","user.email","synthetic@example.invalid")
        for name in ("README.md",pack.GUIDE,"backend/requirements.txt","frontend/package-lock.json",
                     "windows/installer/ForgeOS-Gateway.iss",".env.example"):
            p=self.root/name
            p.parent.mkdir(parents=True,exist_ok=True)
            p.write_text("tracked "+name,encoding="utf-8")
        self.git("add",".")
        self.git("commit","-qm","synthetic release tree")
        self.env={"GITHUB_SHA":self.git("rev-parse","HEAD").strip(),"GITHUB_RUN_ID":"123",
                  "GITHUB_RUN_ATTEMPT":"1","GITHUB_EVENT_NAME":"push","GITHUB_REF":"refs/heads/main"}
        exe=self.root/"dist"/"installer"/pack.INSTALLER
        exe.parent.mkdir(parents=True)
        exe.write_bytes(b"MZ-synthetic-not-executable")
        reports(self.root)
        (self.root/".env.local").write_text("PRIVATE_NOT_TRACKED")
        (self.root/"README.md").write_text("uncommitted modification")
        self.output=self.root/"dist"/"pilot-release"

    def git(self,*args):
        return subprocess.check_output(["git","-C",str(self.root),*args],text=True)

    def test_package_exact_commit_inventory_and_sanitized_evidence(self):
        result=pack.package(self.root,self.output,self.env)
        self.assertEqual(result["source_commit"],self.env["GITHUB_SHA"])
        self.assertEqual(result["status"],"pilot_candidate")
        self.assertFalse(result["production_accepted"])
        self.assertTrue(result["backend_ci_must_be_verified_for_same_commit"])
        self.assertNotIn("do-not-export",(self.output/"RELEASE_MANIFEST.json").read_text())
        with zipfile.ZipFile(self.output/pack.SOURCE) as archive:
            self.assertEqual(archive.read("ERP-SON/README.md").decode(),"tracked README.md")
            self.assertFalse(any(".env.local" in n or "dist/" in n for n in archive.namelist()))
        pack.verify_bundle(self.output,result)
        (self.output/pack.INSTALLER).write_bytes(b"MZ-tampered")
        with self.assertRaisesRegex(pack.PackageError,"delivery_file_digest_mismatch"):
            pack.verify_bundle(self.output,result)

    def test_preview_not_eligible_and_no_overwrite(self):
        result=pack.package(self.root,self.output,{**self.env,"GITHUB_EVENT_NAME":"pull_request","GITHUB_REF":"refs/pull/1/merge"})
        self.assertEqual(result["status"],"pr_preview_not_for_site")
        with self.assertRaisesRegex(pack.PackageError,"unused_output_directory_required"):
            pack.package(self.root,self.output,self.env)

    def test_incomplete_evidence_and_wrong_commit_blocked(self):
        with self.assertRaisesRegex(pack.PackageError,"checkout_does_not_match_workflow_sha"):
            pack.package(self.root,self.output,{**self.env,"GITHUB_SHA":"0"*40})
        file=self.root/pack.REPORTS[3]
        data=json.loads(file.read_text())
        data["installer"]["installed_admin_gui_imported_draft_without_save"]=False
        file.write_text(json.dumps(data))
        with self.assertRaisesRegex(pack.PackageError,"required_smoke_evidence_missing"):
            pack.package(self.root,self.output,self.env)
        self.assertFalse(self.output.exists())

    def test_tracked_secret_path_blocks_archive(self):
        # This value is synthetic; real secrets must never enter Git.
        self.git("add","-f",".env.local")
        self.git("commit","-qm","unsafe tracked path")
        env={**self.env,"GITHUB_SHA":self.git("rev-parse","HEAD").strip()}
        with self.assertRaisesRegex(pack.PackageError,"non_source_or_credential_path_in_git_tree"):
            pack.package(self.root,self.output,env)
        self.assertFalse(self.output.exists())


if __name__=="__main__":
    unittest.main()
