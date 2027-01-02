import importlib.util
import pathlib
import unittest

spec = importlib.util.spec_from_file_location("agent_benchmark", pathlib.Path(__file__).with_name("agent_benchmark.py"))
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


class BenchmarkTests(unittest.TestCase):
    def test_scores_are_strict_and_safe(self):
        self.assertTrue(bench.score("build-holdout", {"expression": "base * multiplier"}))
        self.assertFalse(bench.score("build-holdout", {"expression": "__import__('os').system('bad')"}))
        self.assertTrue(bench.score("fix-train", {"expression": "count < limit"}))
        self.assertFalse(bench.score("fix-train", {"expression": "count <= limit"}))
        self.assertFalse(bench.score("merge-train", {"ready": 0}))
        self.assertFalse(bench.score("validate-train", {"status": "incomplete", "extra": True}))
        self.assertTrue(bench.score("test-holdout", {"tests": [[11, True], [9, False], [10, True]]}))

    def test_fixture_mcp_rejects_unknown_arguments(self):
        client = bench.FixtureClient()
        try:
            self.assertEqual(client.tools[0]["function"]["name"], "bench_read")
            result = client.rpc("tools/call", {"name": "bench_read", "arguments": {"case_id": "merge-train"}})
            self.assertIn("task", result["content"][0]["text"])
            with self.assertRaises(ValueError):
                client.rpc("tools/call", {"name": "bench_read", "arguments": {"case_id": "missing"}})
        finally:
            client.close()

    def test_prompt_and_suite_hashes_are_stable_and_distinct(self):
        self.assertEqual(bench.digest(bench.CASES), bench.digest(bench.CASES))
        self.assertNotEqual(bench.digest(bench.PROMPTS["v1"]), bench.digest(bench.PROMPTS["v2"]))
        self.assertEqual(set(bench.STAGES), {case[0] for case in bench.CASES})


if __name__ == "__main__":
    unittest.main()
