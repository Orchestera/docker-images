#!/usr/bin/env bash
set -euo pipefail

image=${1:?usage: smoke-spark-runtime.sh <image>}

# Dockerfile.spark's ORCHESTERA_LIB_VERSION, recorded as an image label.
label() { docker image inspect --format "{{ index .Config.Labels \"$1\" }}" "${image}"; }
lib_version=$(label io.orchestera.lib.version)
test -n "${lib_version}"
# Dockerfile.spark's pandas, pyarrow and numpy pins, also recorded as labels.
pandas_version=$(label io.orchestera.pandas.version)
pyarrow_version=$(label io.orchestera.pyarrow.version)
numpy_version=$(label io.orchestera.numpy.version)
test -n "${pandas_version}" && test -n "${pyarrow_version}" && test -n "${numpy_version}"

# This intentionally does not start a Kubernetes cluster. It verifies the
# immutable runtime contract before the image is published; the data-plane
# integration test proves the client-mode driver/executor path.
docker run --rm -e EXPECTED_LIB_VERSION="${lib_version}" \
  -e EXPECTED_PANDAS_ARROW_NUMPY="${pandas_version} ${pyarrow_version} ${numpy_version}" --entrypoint /bin/sh "${image}" -ceu '
  test -x /opt/entrypoint.sh
  # Pod Security restricted pins runAsUser 185 (orchestera-lib, sparklith-next).
  test "$(id -u):$(id -g)" = "185:185"
  test -w /workspace
  test -w "$HOME"
  test -f "$SPARK_HOME/jars/hadoop-aws-3.3.4.jar"
  test -f "$SPARK_HOME/jars/aws-java-sdk-bundle-1.12.746.jar"
  test -f "$SPARK_HOME/jars/postgresql-42.7.4.jar"
  test -f "$SPARK_HOME/jars/mysql-connector-j-9.1.0.jar"
  test "$(python -c "import pyspark; print(pyspark.__version__)")" = "3.5.6"
  python -c "import marimo, orchestera; assert marimo.__version__ == \"0.24.2\"; print(orchestera.__name__)"
  test "$(python -c "from importlib.metadata import version; print(version(\"orchestera-lib\"))")" = "$EXPECTED_LIB_VERSION"
  # Karpenter must not evict live executors mid-job.
  python -c "from orchestera.kubernetes.pod_spec_builder import build_executor_pod_spec as b; assert b(application_name=\"s\", in_cluster=True, namespace=\"t\")[\"metadata\"][\"annotations\"] == {\"karpenter.sh/do-not-disrupt\": \"true\"}"
  # The notebook AI chat panel: provider clients and the MCP client.
  test "$(python -c "from importlib.metadata import version; print(version(\"pydantic-ai-slim\"))")" = "2.51.0"
  python -c "import mcp, pydantic_ai, anthropic, openai, google.genai; from marimo._server.ai.mcp import get_mcp_client"
  test "$(python -c "from importlib.metadata import version as v; print(v(\"anthropic\"), v(\"openai\"), v(\"google-genai\"))")" = "1.9.0 3.20.0 2.25.0"
  # What pydantic-ai 2.51 does on every Anthropic request; a Union under anthropic 2.x.
  python -c "from anthropic.types.beta import BetaMessageParam; BetaMessageParam(role=\"user\", content=\"x\")"
  spark-submit --version 2>&1 | grep -F "version 3.5.6"
  # PySpark pandas/Arrow support (Dockerfile.spark PANDAS/PYARROW/NUMPY_VERSION).
  test "$(python -c "import pandas, pyarrow, numpy; print(pandas.__version__, pyarrow.__version__, numpy.__version__)")" = "$EXPECTED_PANDAS_ARROW_NUMPY"
'

# A real local-mode Spark session in the image: toPandas() with Arrow on and
# off, createDataFrame(pandas) both ways, a pandas UDF (the executor's Python
# worker), and Marimo's table viewer on a Spark DataFrame.
docker run --rm -i --entrypoint python "${image}" - < "$(dirname "$0")/smoke-spark-pandas.py"
