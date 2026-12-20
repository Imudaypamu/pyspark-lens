# ⚡ PySpark Lens

![VS Code](https://img.shields.io/badge/VS%20Code-%5E1.85-007ACC?logo=visualstudiocode) ![License](https://img.shields.io/badge/license-MIT-green) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-brightgreen) ![Spark](https://img.shields.io/badge/Apache%20Spark-3.x-E25A1C?logo=apachespark&logoColor=white)

**PySpark Lens is a static analyzer for PySpark and AWS Glue jobs.** It finds the performance, reliability and security anti-patterns that make Spark jobs slow, expensive or fragile. It flags them as you type, offers one-click quick fixes, and scores your whole workspace on a health dashboard.

> Catch the `collect()` that OOMs the driver, the `withColumn` loop that explodes your plan, and the hard-coded S3 key, **before** the job hits EMR or Glue.

© 2026 Imudaypamu · Source: [github.com/Imudaypamu/pyspark-lens](https://github.com/Imudaypamu/pyspark-lens)

---

## Features

### 🔎 Live diagnostics while you code
- **20 Spark-specific rules** covering performance, reliability, security and maintainability. See the [rule catalog](#rule-catalog).
- Diagnostics appear in the editor and the **Problems** panel. Each one links to its rule documentation.
- **Hover** over a finding to see *why* it matters and *how* to fix it.
- Python-aware engine: it masks strings and comments, joins multi-line method chains and tracks loop indentation, so false positives stay low.
- Only analyzes files that use PySpark, AWS Glue or a `SparkSession`. Set `pysparkLens.analyzeAllPython` to analyze every Python file.

### 🛠 Quick fixes (`Ctrl+.`)
| Finding | Quick fix |
|---|---|
| `df.count() == 0` | → `df.isEmpty()` (handles `> 0`, `!= 0`, `>= 1` too) |
| `from pyspark.sql.functions import *` | → `from pyspark.sql import functions as F` |
| `.select("*")` | remove the redundant projection |
| `df.write.parquet(...)` with no mode | add `.mode("overwrite")` / `.mode("append")` |
| `inferSchema=true` | insert an explicit `StructType` schema template |
| any rule | ignore on this line (`# noqa: PSL0xx`) or disable it in settings |

### 📊 Workspace health dashboard
Run **PySpark Lens: Open Workspace Dashboard**, or click the `⚡ Spark 87` status-bar item:
- **Health score gauge (0–100)**, weighted by severity per 100 lines of Spark code.
- KPI tiles: PySpark files, lines of code, findings, and critical + serious counts.
- Donut charts of findings by **severity** and **category**.
- **Most frequent rules** and **hotspot files** bar charts. Click a bar to jump to the file.
- **Top recommendations**, ranked by severity and frequency, with an explanation and fix for each.
- **Findings** tab: filter by severity or category, search, then click a row to jump to the exact line.
- **Files** tab: per-file score, LOC and findings. Sort to find the worst offenders.
- **Rule catalog** tab: enable or disable rules from the UI.
- **Export report** as Markdown for code reviews or pull requests.
- Jupyter notebooks (`.ipynb`) are scanned too. Findings are reported per cell.

### 🟢 Status-bar score
The active file's health score shows in the status bar and changes color as quality drops.

---

## Rule catalog

| ID | Severity | Category | What it detects |
|---|---|---|---|
| PSL001 | warning | Performance | `collect()` pulling a whole DataFrame to the driver (bounded `limit().collect()` is allowed) |
| PSL002 | warning | Performance | `toPandas()` without `limit`, `sample` or `agg` |
| PSL003 | warning | Performance | Row-at-a-time Python UDFs (`@udf`, `F.udf`, `spark.udf.register`). `pandas_udf` is fine |
| PSL004 | warning | Performance | `withColumn` / `withColumnRenamed` inside `for`/`while` loops or `reduce(lambda…)` |
| PSL005 | warning | Performance | `count()` used only to test emptiness |
| PSL006 | info | Maintainability | Redundant `select("*")` |
| PSL007 | serious | Performance | `crossJoin` / `how="cross"` Cartesian products |
| PSL008 | warning | Performance | `repartition(1)` / `coalesce(1)` single-task bottlenecks |
| PSL009 | **critical** | Security | Hard-coded AWS keys (`AKIA…`), secrets, passwords, `fs.s3a.secret.key` |
| PSL010 | info | Performance | `inferSchema=true` (extra pass, unstable types) |
| PSL011 | info | Reliability | `cache()`/`persist()` with no `unpersist()` anywhere in the file |
| PSL012 | info | Performance | Several actions on the same uncached DataFrame (lineage recomputed) |
| PSL013 | info | Performance | Low-level RDD API (`.rdd.map`, `.rdd.flatMap`, …) |
| PSL014 | info | Performance | `distinct().count()` instead of `countDistinct` / `approx_count_distinct` |
| PSL015 | warning | Reliability | `from pyspark.sql.functions import *` shadowing `sum`, `max`, `round`… |
| PSL016 | hint | Maintainability | `show()` left in job code |
| PSL017 | warning | Performance | RDD `groupByKey()` |
| PSL018 | warning | Reliability | `write` without an explicit `.mode()` (fails on re-run) |
| PSL019 | serious | Performance | Python `for` loops over `collect()` / `toLocalIterator()` / `toPandas().iterrows()` |
| PSL020 | serious | Performance | `Window.orderBy()` with no `partitionBy` (single-partition window) |

### Suppressing findings
```python
rows = small_df.collect()          # noqa: PSL001
rows = df.collect()                # psl: ignore
# psl: disable-file                 ← anywhere in a file to skip it entirely
```

---

## Commands

| Command | Description |
|---|---|
| `PySpark Lens: Open Workspace Dashboard` | Scan the workspace and open the health dashboard |
| `PySpark Lens: Analyze Current File` | Re-analyze the active file and open the Problems panel |

## Settings

| Setting | Default | Description |
|---|---|---|
| `pysparkLens.enable` | `true` | Live diagnostics in Python editors |
| `pysparkLens.analyzeAllPython` | `false` | Analyze every `.py` file, not just Spark ones |
| `pysparkLens.disabledRules` | `[]` | Rule IDs to turn off, e.g. `["PSL016"]` |
| `pysparkLens.severityOverrides` | `{}` | e.g. `{ "PSL001": "serious" }` |
| `pysparkLens.exclude` | `""` | Extra glob to exclude from workspace scans |
| `pysparkLens.maxFiles` | `3000` | Maximum files scanned for the dashboard |

## Try it in 10 seconds
Open [`samples/sales_etl_job.py`](samples/sales_etl_job.py). It deliberately contains 14 different anti-patterns. Then run **PySpark Lens: Open Workspace Dashboard**.

## Privacy
All analysis runs locally inside VS Code. No code or telemetry leaves your machine.

<!-- common:start -->
## Installation

**From a release (recommended)**

1. Download `pyspark-lens-x.y.z.vsix` from the [Releases](https://github.com/Imudaypamu/pyspark-lens/releases) page.
2. In VS Code, open the Extensions view → `⋯` menu → **Install from VSIX…** and pick the file.
   Or from a terminal: `code --install-extension pyspark-lens-1.0.0.vsix`

**From source**

```bash
git clone https://github.com/Imudaypamu/pyspark-lens.git
cd pyspark-lens
code .        # then press F5 to launch an Extension Development Host
```

The extension is written in plain JavaScript with **zero runtime dependencies**. There's no `npm install` and no build step.

## Development

| Task | Command |
|---|---|
| Run unit tests | `node test/run.js` (or `npm test`) |
| Debug the extension | Open the folder in VS Code and press **F5** |
| Build a `.vsix` | `npx @vscode/vsce package` |
| Publish to the Marketplace | `npx @vscode/vsce publish` (requires a publisher + PAT) |

Project layout:

```
extension.js      # activation, commands, providers
lib/              # analysis engine (unit-tested, no VS Code dependency) + webview helper
media/            # dashboard UI: app.js, ui.css and charts.js (self-contained SVG charts, no CDN)
samples/          # example inputs to try the extension instantly
test/             # zero-dependency unit tests
```

## Branching model

| Branch | Purpose |
|---|---|
| `main` | Stable, released code. Every commit is tagged and shippable. |
| `develop` | Integration branch. Feature branches merge here first. |
| `release` | Release staging: version bumps, changelog and final QA before merging into `main`. |

Workflow: `feature/*` → `develop` → `release` → `main` (tagged `vX.Y.Z`).

## License

[MIT](LICENSE) · © 2026 Imudaypamu · Source: [github.com/Imudaypamu/pyspark-lens](https://github.com/Imudaypamu/pyspark-lens)
<!-- common:end -->
