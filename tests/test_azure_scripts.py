"""Static checks of deploy/azure and deploy/vm: syntax, safety guards, no secrets.

Nothing here calls Azure or touches a VM. The scripts have never been run against a real
subscription; these tests only keep them from regressing in the ways that cost money or data.
"""

import re
import shutil
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
AZURE = ROOT / "deploy" / "azure"
VM = ROOT / "deploy" / "vm"
SCRIPTS = sorted([*AZURE.glob("*.sh"), *VM.glob("*.sh")])
AZURE_SCRIPTS = sorted(AZURE.glob("*.sh"))
BASH = shutil.which("bash")
SHELLCHECK = shutil.which("shellcheck")

# az verbs that create, change, start, stop or delete something. Only these scripts may use them.
MUTATING = re.compile(
    r"\baz\s+(group (create|delete)|network [\w-]+( [\w-]+)? (create|update|delete)|vm (create|start|deallocate|stop|delete|disk attach|auto-shutdown)|disk (create|delete)|rest\b.*--method\s+put)"
)
MAY_MUTATE = {"create.sh", "start.sh", "stop.sh", "destroy.sh"}
UUID = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")


def code_of(path):
    """The script without comment-only lines (usage text may mention commands)."""
    return "\n".join(line for line in path.read_text().splitlines() if not line.lstrip().startswith("#"))


@unittest.skipUnless(BASH, "needs bash")
class ScriptHygiene(unittest.TestCase):
    def test_there_are_scripts_and_they_parse(self):
        names = {p.name for p in SCRIPTS}
        self.assertTrue(
            {"preflight.sh", "create.sh", "start.sh", "stop.sh", "status.sh", "ssh.sh", "tunnel.sh",
             "destroy.sh", "bootstrap-node.sh", "build-images.sh", "post-boot-check.sh"} <= names
        )  # fmt: skip
        for path in SCRIPTS:
            subprocess.run([BASH, "-n", str(path)], check=True, capture_output=True)

    @unittest.skipUnless(SHELLCHECK, "shellcheck is not installed")
    def test_shellcheck_has_no_warnings(self):
        for directory in (AZURE, VM):
            files = sorted(p.name for p in directory.glob("*.sh"))
            done = subprocess.run(
                [SHELLCHECK, "-x", "--severity=warning", *files],
                cwd=directory, capture_output=True, text=True,
            )  # fmt: skip
            self.assertEqual(done.returncode, 0, done.stdout)

    def test_every_script_stops_on_errors(self):
        for path in SCRIPTS:
            if path.name in ("lib.sh", "post-boot-check.sh"):
                continue  # lib is sourced; the check reports every problem instead of stopping
            self.assertIn("set -euo pipefail", path.read_text(), path.name)

    def test_scripts_are_executable(self):
        for path in SCRIPTS:
            if path.name != "lib.sh":
                self.assertTrue(path.stat().st_mode & 0o100, f"chmod +x {path.name}")


class NoSecretsInTheRepository(unittest.TestCase):
    def test_no_subscription_id_key_or_token_literal(self):
        for path in [*SCRIPTS, AZURE / "config.env.example"]:
            text = path.read_text()
            self.assertFalse(UUID.findall(text), f"{path.name} contains a UUID (subscription or tenant ID?)")
            self.assertNotRegex(text, r"BEGIN [A-Z ]*PRIVATE KEY", path.name)
            self.assertNotRegex(text, r"ssh-(rsa|ed25519) AAAA", path.name)
            self.assertNotRegex(text, r"(?i)(password|secret|token)\s*=\s*[\"']?[A-Za-z0-9+/_-]{12,}", path.name)
            self.assertNotRegex(text, r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}/32\b(?<!203\.0\.113\.7/32)", path.name)

    def test_config_example_leaves_personal_values_empty(self):
        values = dict(
            line.split("=", 1)
            for line in (AZURE / "config.env.example").read_text().splitlines()
            if "=" in line and not line.startswith("#")
        )
        for name in ("AZ_SUBSCRIPTION", "OPERATOR_CIDR", "NOTIFY_EMAIL"):
            self.assertEqual(values[name].split("#")[0].strip(), "", name)

    def test_real_configuration_is_ignored_by_git(self):
        ignored = (ROOT / ".gitignore").read_text().splitlines()
        self.assertIn("deploy/azure/config.env", ignored)
        self.assertNotIn("deploy/azure/config.env.example", ignored)


class SpendingAndDataGuards(unittest.TestCase):
    def test_only_the_lifecycle_scripts_change_azure(self):
        for path in AZURE_SCRIPTS:
            if path.name in MAY_MUTATE or path.name == "lib.sh":
                continue
            self.assertNotRegex(code_of(path), MUTATING, f"{path.name} must be read-only")

    def test_preflight_and_status_are_read_only(self):
        for name in ("preflight.sh", "status.sh"):
            code = code_of(AZURE / name)
            self.assertNotRegex(code, MUTATING)
            self.assertNotRegex(code, r"\baz\s+\S+\s+(create|delete|update|start|deallocate)\b")

    def test_destroy_has_every_guard(self):
        text = (AZURE / "destroy.sh").read_text()
        code = code_of(AZURE / "destroy.sh")
        self.assertIn("--i-have-exported-evidence", text)
        self.assertRegex(code, r'\[\[ "\$\{exported\}" == 1 \]\] \|\| die')
        self.assertRegex(code, r"\[\[ -t 0 \]\] \|\| die")  # a terminal is required to type the name
        self.assertRegex(code, r'read -r -p .*resource group name')
        self.assertRegex(code, r'\[\[ "\$\{typed\}" == "\$\{RESOURCE_GROUP\}" \]\] \|\| die')
        self.assertNotIn("--yes)", code)  # no flag skips the typed confirmation
        self.assertNotIn("ASSUME_YES", code)
        self.assertIn("az disk list", code)  # lists the disks that will be lost
        self.assertEqual(code.count("az group delete"), 1)
        # the deletion comes after every guard
        position = code.index("az group delete")
        for guard in ("exported", "-t 0", "typed"):
            self.assertLess(code.index(guard), position, guard)
        for path in AZURE_SCRIPTS:
            if path.name != "destroy.sh":
                self.assertNotIn("az group delete", code_of(path), path.name)

    def test_stop_deallocates_and_verifies(self):
        code = code_of(AZURE / "stop.sh")
        self.assertIn("az vm deallocate", code)
        self.assertNotRegex(code, r"az vm stop\b")  # a stopped VM would keep billing compute
        self.assertIn("PowerState/deallocated", code)
        self.assertIn("log_cost_event stop", code)
        self.assertRegex(code, r"exit 1")

    def test_create_limits_ssh_to_the_operator_and_sets_the_disk_and_safety_settings(self):
        code = code_of(AZURE / "create.sh")
        lib = code_of(AZURE / "lib.sh")
        self.assertIn("allow-ssh-operator", code)
        self.assertIn('--source-address-prefixes "${OPERATOR_CIDR}"', code)
        self.assertIn("--destination-port-ranges 22", code)
        ssh_rule = code[code.index("allow-ssh-operator") : code.index("allow-vnet-all")]
        self.assertNotRegex(ssh_rule, r"--source-address-prefixes\s+('\*'|\"\*\"|Internet|0\.0\.0\.0/0)")
        self.assertIn("allow-vnet-all", code)
        self.assertIn("deny-all-other-inbound", code)
        for needle in ("--lun 0", "--caching None", "--delete-option Detach", "--allocation-method Static",
                       "--sku Standard", "--private-ip-address", "az vm auto-shutdown", "--os-disk-size-gb",
                       "--authentication-type ssh", "Microsoft.Consumption/budgets", "--dry-run", "confirm "):  # fmt: skip
            self.assertIn(needle, code, needle)
        self.assertIn("--yes", (AZURE / "create.sh").read_text())
        self.assertIn("OPERATOR_CIDR must not be open to the internet", lib)

    def test_budget_alerts_match_the_cost_controls(self):
        example = (AZURE / "config.env.example").read_text()
        self.assertIn('BUDGET_ALERTS_USD="40 60 70"', example)
        self.assertIn("BUDGET_USD=80", example)
        self.assertIn("VM_SIZE=Standard_D4as_v5", example)
        self.assertIn("ubuntu-24_04-lts", example)
        self.assertIn("OS_DISK_GB=64", example)
        self.assertIn("DATA_DISK_GB=128", example)
        self.assertIn("DISK_SKU=StandardSSD_LRS", example)
        self.assertIn("NODE_A_IP=10.0.0.4", example)
        self.assertIn("NODE_B_IP=10.0.0.5", example)

    def test_preflight_refuses_without_quota(self):
        code = code_of(AZURE / "preflight.sh")
        self.assertIn("standardDASv5Family", code)
        self.assertIn("need_vcpus=8", code)
        self.assertIn("prices.azure.com/api/retail/prices", code)
        self.assertRegex(code, r"exit 1")

    def test_bootstrap_never_formats_a_disk_that_has_data(self):
        text = (VM / "bootstrap-node.sh").read_text()
        format_at = text.index("mkfs.ext4")
        for guard in ("blkid -o value -s TYPE", "wipefs --no-act", "has partitions; refusing"):
            self.assertLess(text.index(guard), format_at, guard)
        self.assertEqual(text.count("mkfs"), text.count("mkfs.ext4"))
        self.assertIn("chattr +i", text)  # an unmounted /data cannot silently fill the OS disk


if __name__ == "__main__":
    unittest.main()
