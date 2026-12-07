"""How the batch job picks its Spark master. Standard library only."""

import os
import types
import unittest
from unittest import mock


class SessionTests(unittest.TestCase):
    def session(self, environ):
        """Parse arguments and build a session with a recorded fake builder."""
        from streaming import quality_batch

        builder = mock.MagicMock()
        for name in ("appName", "config", "master"):
            getattr(builder, name).return_value = builder
        fake = types.SimpleNamespace(SparkSession=types.SimpleNamespace(builder=builder))
        with mock.patch.dict("os.environ", environ), mock.patch.dict(
            "sys.modules", {"pyspark": types.SimpleNamespace(sql=fake), "pyspark.sql": fake}
        ):
            if not environ:
                os.environ.pop("SPARK_MASTER", None)
            args = quality_batch.parser().parse_args([
                "--archive-root", "r", "--cutoff-file", "c", "--output-path", "o", "--database",
                "d", "--generation", "g", "--rule-version", "rules-v2"])
            quality_batch.spark_session("x", args.master, args.shuffle_partitions)
        return builder

    def test_master_comes_from_the_environment_or_stays_unset(self):
        master = "k8s://https://kubernetes.default.svc"
        self.session({"SPARK_MASTER": master}).master.assert_called_once_with(master)
        builder = self.session({})
        builder.master.assert_not_called()
        self.assertNotIn("spark.sql.shuffle.partitions",
                         [call.args[0] for call in builder.config.call_args_list])


if __name__ == "__main__":
    unittest.main()
