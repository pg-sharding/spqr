import unittest
from unittest.mock import patch

from draft import URL, prepare, verify_assets
from check import check_ci, check_notes


class ReleaseNotesTest(unittest.TestCase):
    @patch("check.run")
    def test_empty_notes_path(self, run):
        with self.assertRaisesRegex(SystemExit, "Provide the approved notes file"):
            prepare("1.0.1", "", "token", False)
        run.assert_not_called()

    def test_ignore_pr_link_in_title(self):
        link = f"**Full Changelog**: {URL}/compare/1.0.0...1.0.1"
        notes = ("Fix a routing error.\n\nThis release covers all changes from **1.0.0** to **1.0.1**.\n\n"
                 "## What's Changed\n\n### Routing\n\n- Fix prepared statements\n\n" + link)
        check_notes(notes, link, "1.0.0", "1.0.1")
        generated = f"* Fix {URL}/pull/42 by @login in {URL}/pull/1"
        with self.assertRaises(SystemExit):
            check_notes(notes, generated, "1.0.0", "1.0.1")
        credited = notes.replace("prepared statements", "prepared statements by @login #1")
        check_notes(credited, generated, "1.0.0", "1.0.1")

    @patch("check.print", new=lambda *args: None)
    @patch("check.api")
    def test_manual_run_only_replaces_missing_push(self, api):
        runs = [dict(name=name, conclusion="success", html_url=URL)
                for name in ("linters", "tests", "Docker Image Build")]
        build = dict(name="build", conclusion="success", html_url=URL)
        api.side_effect = [{"workflow_runs": runs}, {"workflow_runs": [build]}]
        check_ci("sha")
        api.assert_called_with("/actions/workflows/build.yaml/runs?event=workflow_dispatch&branch=master&head_sha=sha")
        api.side_effect = [{"workflow_runs": [*runs, dict(build, conclusion="failure")]}]
        with self.assertRaisesRegex(SystemExit, "Check build"):
            check_ci("sha")

    @patch("draft.tags", return_value={"1.0.1": "sha"})
    @patch("draft.api")
    @patch("draft.verify_assets")
    @patch("draft.draft")
    @patch("draft.wait_for_release")
    @patch("draft.check")
    def test_resume_preserves_concurrent_edits(self, check, wait, lookup, verify, api, tags):
        archive = dict(id=2, name="router.tar.gz", state="uploaded", size=1, digest="sha256:abc")
        release = dict(id=1, name="1.0.1", tag_name="1.0.1", draft=True, prerelease=False,
                       body="approved", assets=[archive], html_url=f"{URL}/releases/tag/1.0.1")
        check.return_value = ("sha", "approved", "token", release)
        lookup.return_value = release
        for edit in (dict(body="edited during verification"), dict(assets=[])):
            with self.subTest(edit=edit):
                api.reset_mock()
                api.return_value = dict(release, **edit)
                with self.assertRaises(SystemExit):
                    prepare("1.0.1", "notes.md", "token", True)
                api.assert_called_once_with("/releases/1")


class ReleaseAssetsTest(unittest.TestCase):
    @patch("draft.github")
    def test_require_all_four_archives_with_matching_checksums(self, github):
        names = [f"spqr-router-3.2.2-{target}.tar.gz" for target in
                 ("linux-amd64", "linux-arm64", "darwin-amd64", "darwin-arm64")]
        assets = [dict(id=i, name=name, state="uploaded", size=1, digest=f"sha256:{i:064x}")
                  for i, name in enumerate(["SHA256SUMS", *names])]
        github.return_value = "\n".join(f"{i:064x}  {name}" for i, name in enumerate(names, 1))
        verify_assets("3.2.2", assets)
        with self.assertRaises(SystemExit):
            verify_assets("3.2.2", assets[:-1])
        assets[1]["digest"] = assets[2]["digest"]
        with self.assertRaises(SystemExit):
            verify_assets("3.2.2", assets)


if __name__ == "__main__":
    unittest.main()
