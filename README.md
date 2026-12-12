# Orchestera public runtime images

`Dockerfile.spark` produces the single public runtime used for an Orchestera
Marimo notebook (the Spark client-mode driver) and every Spark executor it
creates. Deployments must use the published GHCR **digest**, not `latest` or a
version tag:

```text
ghcr.io/orchestera/docker-images/spark@sha256:<published-digest>
```

The runtime is currently `linux/amd64` only. It contains Apache Spark/PySpark
3.5.6, Marimo, `orchestera-lib`, S3A dependencies, and PostgreSQL/MySQL JDBC
drivers. It also has pandas, pyarrow and numpy at versions PySpark 3.5
supports (numpy 1.x, pandas 2.x), for `toPandas()`, `createDataFrame(pandas)`,
pandas UDFs and Marimo's table viewer on Spark DataFrames. Marimo carries its
AI chat panel's dependencies (`marimo[mcp]` and the Anthropic/OpenAI/Google
clients via `pydantic-ai-slim`); the data plane
configures the panel per notebook, with the user's own keys and the
workspace's Spark History MCP server. The provider SDKs are pinned because
pydantic-ai-slim leaves them unbounded and anthropic 2.x breaks its Anthropic
model. `/opt/entrypoint.sh` remains Apache
Spark's executor entrypoint; Orchestera launches Marimo by overriding the
notebook pod command.

## Validation before merge

Pull requests build and smoke-test the image without publishing it. This lets
runtime work be validated before merge. The smoke test checks the non-root
runtime paths, Spark entrypoint, Python packages, and bundled JARs. It also
runs `scripts/smoke-spark-pandas.py` in a local-mode Spark session: pandas
round trips with Arrow on and off, pandas UDFs, and Marimo's table viewer:

```bash
./scripts/smoke-spark-runtime.sh orchestera-spark-runtime:ci
```

The end-to-end Kubernetes driver/executor test belongs to the Orchestera data
plane and uses the exact digest printed by the publishing workflow.

## Publication

The image pins `orchestera-lib` to `ARG ORCHESTERA_LIB_VERSION` in
`Dockerfile.spark`, the only place to change it. Publish that
`orchestera-lib` release to PyPI **before** merging an image update that
uses it; its PR smoke build must fetch the published wheel. After the image
publishes, use its new immutable digest for fresh notebooks; old notebooks
continue using the image they were launched with.

Merges touching the runtime and explicit releases publish to public GHCR. The
workflow prints an immutable digest, SBOM, and provenance. It also tags the
source commit; version tags are only conveniences and must be resolved to a
digest before deployment.
