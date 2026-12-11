import unittest

from multiserver.jobs import JobQueue
from multiserver.sweeps import expand_parameter_sweep


class ParameterSweepTests(unittest.TestCase):
    def test_expands_cartesian_grid_with_provenance_and_safe_argv(self):
        sweep_id, jobs = expand_parameter_sweep({
            "name": "trial",
            "working_directory": "/tmp/project",
            "command": ["python", "train.py", "--lr", "${lr}", "--seed", "${seed}"],
            "env": {"RUN_SEED": "${seed}"},
            "parameters": {"lr": [0.1, 0.01], "seed": [1, 2]},
        })
        self.assertEqual(len(jobs), 4)
        self.assertEqual({job["sweep_id"] for job in jobs}, {sweep_id})
        self.assertEqual([job["sweep_index"] for job in jobs], [1, 2, 3, 4])
        self.assertEqual(jobs[0]["command"], ["python", "train.py", "--lr", "0.1", "--seed", "1"])
        self.assertEqual(jobs[0]["env"], {"RUN_SEED": "1"})
        self.assertEqual(jobs[-1]["sweep_parameters"], {"lr": 0.01, "seed": 2})

    def test_rejects_unknown_placeholders_invalid_values_and_oversized_grids(self):
        base = {
            "name": "trial", "command": ["python", "train.py", "${missing}"],
            "working_directory": "/tmp", "parameters": {"seed": [1]},
        }
        with self.assertRaisesRegex(ValueError, "Unknown sweep parameter"):
            expand_parameter_sweep(base)
        base["command"] = ["python", "train.py"]
        base["parameters"] = {1: [1], "seed": [1]}
        with self.assertRaisesRegex(ValueError, "Parameter names"):
            expand_parameter_sweep(base)
        base["parameters"] = {"seed": list(range(1001))}
        with self.assertRaisesRegex(ValueError, "1000-job limit"):
            expand_parameter_sweep(base)

    def test_batch_submission_is_atomic_on_invalid_dependency(self):
        import tempfile

        with tempfile.TemporaryDirectory() as directory:
            queue = JobQueue(directory + "/jobs.sqlite3")
            with self.assertRaisesRegex(ValueError, "Unknown dependency"):
                queue.submit_many([
                    {"name": "valid"},
                    {"name": "invalid", "depends_on": ["missing"]},
                ])
            self.assertEqual(queue.list(), [])
            sweep_id, specifications = expand_parameter_sweep({
                "name": "trial", "command": ["python", "run.py", "${seed}"],
                "working_directory": "/tmp", "parameters": {"seed": [1, 2, 3]},
            })
            jobs = queue.submit_many(specifications)
            self.assertEqual(len(jobs), 3)
            self.assertEqual({job["spec"]["sweep_id"] for job in jobs}, {sweep_id})


if __name__ == "__main__":
    unittest.main()
