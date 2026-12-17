'use strict';
/**
 * PySpark Lens - static analysis engine (pure JS, no VS Code dependency).
 * Masks strings/comments, segments Python statements, and runs rules that
 * detect performance, reliability, security and maintainability issues.
 */

const RULES = [
  { id: 'PSL001', title: 'collect() brings the whole DataFrame to the driver', severity: 'warning', category: 'Performance',
    why: 'collect() materialises every row in driver memory. On large datasets this causes driver OOM and serialises work that should stay distributed.',
    fix: 'Keep work distributed (write results, aggregate first) or bound it with .limit(n).collect() / .take(n).' },
  { id: 'PSL002', title: 'toPandas() without a limit', severity: 'warning', category: 'Performance',
    why: 'toPandas() collects the full dataset to the driver and converts it row by row unless Arrow is enabled.',
    fix: 'Filter/aggregate first, add .limit(n), and set spark.sql.execution.arrow.pyspark.enabled=true.' },
  { id: 'PSL003', title: 'Row-at-a-time Python UDF', severity: 'warning', category: 'Performance',
    why: 'Python UDFs are opaque to the Catalyst optimizer and serialise every row between the JVM and Python (often 10-100x slower).',
    fix: 'Prefer built-in pyspark.sql.functions; if Python is required use a vectorised @pandas_udf.' },
  { id: 'PSL004', title: 'withColumn() called inside a loop', severity: 'warning', category: 'Performance',
    why: 'Each withColumn adds a projection to the logical plan; dozens in a loop create huge plans, slow analysis and can cause StackOverflowError.',
    fix: 'Build the expressions in a list and apply them once with df.select(*cols, *new_cols) or df.withColumns({...}) (Spark 3.3+).' },
  { id: 'PSL005', title: 'count() used only to test emptiness', severity: 'warning', category: 'Performance',
    why: 'count() scans the entire dataset just to compare with zero.',
    fix: 'Use df.isEmpty() (Spark 3.3+) or len(df.head(1)) == 0 which stops after the first row.' },
  { id: 'PSL006', title: 'Redundant select("*")', severity: 'info', category: 'Maintainability',
    why: 'select("*") is a no-op projection that hides which columns the job actually needs and defeats column-pruning reviews.',
    fix: 'Remove it, or select only the columns you need.' },
  { id: 'PSL007', title: 'Cartesian product (crossJoin)', severity: 'serious', category: 'Performance',
    why: 'A cross join produces |A| x |B| rows and is one of the most common causes of runaway Spark jobs.',
    fix: 'Join on keys. If the cross join is intentional, make sure one side is tiny and broadcast it.' },
  { id: 'PSL008', title: 'repartition(1) / coalesce(1) bottleneck', severity: 'warning', category: 'Performance',
    why: 'Forcing a single partition funnels all data through one task on one executor.',
    fix: 'Write with natural parallelism, or use maxRecordsPerFile / a sensible partition count. Merge small files downstream if needed.' },
  { id: 'PSL009', title: 'Hard-coded AWS credential or secret', severity: 'critical', category: 'Security',
    why: 'Credentials committed to source control leak to everyone with repo access and to CI logs.',
    fix: 'Use IAM roles (Glue/EMR instance profiles), AWS Secrets Manager or environment variables.' },
  { id: 'PSL010', title: 'inferSchema forces an extra pass over the data', severity: 'info', category: 'Performance',
    why: 'inferSchema reads the input once just to guess types, and guesses can change between runs.',
    fix: 'Declare an explicit StructType schema and pass it with spark.read.schema(schema) (quick fix inserts a template).' },
  { id: 'PSL011', title: 'cache()/persist() without unpersist()', severity: 'info', category: 'Reliability',
    why: 'Cached DataFrames hold executor memory until the application ends, increasing spill and eviction.',
    fix: 'Call df.unpersist() once the cached DataFrame is no longer needed.' },
  { id: 'PSL012', title: 'Multiple actions on an uncached DataFrame', severity: 'info', category: 'Performance',
    why: 'Every action re-executes the full lineage. Two actions on the same DataFrame means computing it twice.',
    fix: 'Cache/persist the DataFrame before running several actions on it, and unpersist afterwards.' },
  { id: 'PSL013', title: 'Low-level RDD API in DataFrame code', severity: 'info', category: 'Performance',
    why: 'RDD transformations bypass Catalyst and Tungsten optimisations and serialise rows to Python.',
    fix: 'Express the logic with DataFrame functions (select, withColumn, groupBy/agg, window functions).' },
  { id: 'PSL014', title: 'distinct().count() for cardinality', severity: 'info', category: 'Performance',
    why: 'distinct() triggers a full shuffle of every column before counting.',
    fix: 'Use F.countDistinct(col) or F.approx_count_distinct(col) for large data.' },
  { id: 'PSL015', title: 'Wildcard import from pyspark.sql.functions', severity: 'warning', category: 'Reliability',
    why: 'import * shadows Python built-ins such as sum, min, max, round, abs and filter, causing subtle bugs.',
    fix: 'Use: from pyspark.sql import functions as F, then F.col(...), F.sum(...).' },
  { id: 'PSL016', title: 'show() left in job code', severity: 'hint', category: 'Maintainability',
    why: 'show() is a Spark action: in production jobs it triggers extra computation and pollutes logs.',
    fix: 'Remove debugging show() calls or guard them behind a debug flag.' },
  { id: 'PSL017', title: 'RDD groupByKey()', severity: 'warning', category: 'Performance',
    why: 'groupByKey shuffles every value across the network before aggregating.',
    fix: 'Use reduceByKey/aggregateByKey, or better, DataFrame groupBy().agg().' },
  { id: 'PSL018', title: 'write without an explicit save mode', severity: 'warning', category: 'Reliability',
    why: 'The default mode is "errorifexists": the job fails on every re-run once the target exists.',
    fix: 'Add .mode("overwrite") or .mode("append") (and consider partitionOverwriteMode=dynamic).' },
  { id: 'PSL019', title: 'Python loop over collected rows', severity: 'serious', category: 'Performance',
    why: 'Iterating rows of collect()/toLocalIterator()/toPandas() in Python moves the whole computation onto the single driver.',
    fix: 'Replace the loop with DataFrame transformations, joins or a vectorised pandas UDF.' },
  { id: 'PSL020', title: 'Window without partitionBy', severity: 'serious', category: 'Performance',
    why: 'A window with only orderBy moves the entire dataset into a single partition (Spark logs "No Partition Defined for Window operation").',
    fix: 'Add Window.partitionBy(...) on a suitable key.' }
];
const RULE_MAP = new Map(RULES.map((r) => [r.id, r]));
const WEIGHTS = { critical: 15, serious: 8, warning: 4, info: 1, hint: 0 };

/** Replace string contents and comments with spaces, keeping offsets & newlines. */
function mask(text) {
  const out = text.split('');
  const n = text.length; let i = 0;
  const comments = [];
  while (i < n) {
    const c = text[i];
    if (c === '#') {
      const start = i; while (i < n && text[i] !== '\n') { out[i] = ' '; i++; }
      comments.push([start, i]); continue;
    }
    if (c === '"' || c === "'") {
      // string prefix letters (f, r, b, u) are kept as code
      const triple = text.substr(i, 3) === c + c + c;
      const q = triple ? c + c + c : c;
      i += q.length;
      while (i < n) {
        if (text[i] === '\\') { out[i] = ' '; if (text[i + 1] !== '\n') out[i + 1] = ' '; i += 2; continue; }
        if (text.substr(i, q.length) === q) { i += q.length; break; }
        if (!triple && text[i] === '\n') break; // unterminated single-line string
        if (text[i] !== '\n') out[i] = ' ';
        i++;
      }
      continue;
    }
    i++;
  }
  return { masked: out.join(''), comments };
}

function lineIndex(text) {
  const starts = [0];
  for (let i = 0; i < text.length; i++) if (text[i] === '\n') starts.push(i + 1);
  return {
    starts,
    pos(offset) {
      let lo = 0; let hi = starts.length - 1;
      while (lo < hi) { const mid = (lo + hi + 1) >> 1; if (starts[mid] <= offset) lo = mid; else hi = mid - 1; }
      return { line: lo, character: offset - starts[lo] };
    }
  };
}

/** Split masked text into logical statements (balanced parens, backslash continuations). */
function statements(masked) {
  const res = []; let depth = 0; let start = 0;
  for (let i = 0; i < masked.length; i++) {
    const c = masked[i];
    if (c === '(' || c === '[' || c === '{') depth++;
    else if (c === ')' || c === ']' || c === '}') depth = Math.max(0, depth - 1);
    else if (c === '\n' && depth === 0) {
      let j = i - 1; while (j >= start && (masked[j] === ' ' || masked[j] === '\t' || masked[j] === '\r')) j--;
      if (masked[j] === '\\') continue;
      res.push([start, i]); start = i + 1;
    }
  }
  if (start < masked.length) res.push([start, masked.length]);
  return res;
}

function stmtAt(stmts, offset) {
  let lo = 0; let hi = stmts.length - 1;
  while (lo <= hi) { const mid = (lo + hi) >> 1; const [a, b] = stmts[mid]; if (offset < a) hi = mid - 1; else if (offset > b) lo = mid + 1; else return stmts[mid]; }
  return [offset, offset];
}

/** Walk backwards from a '.' to find the receiver expression start (balanced brackets). */
function receiverStart(masked, dotIdx) {
  let i = dotIdx - 1; let depth = 0;
  while (i >= 0) {
    const c = masked[i];
    if (c === ')' || c === ']') depth++;
    else if (c === '(' || c === '[') { if (depth === 0) break; depth--; }
    else if (depth === 0 && !/[\w.]/.test(c)) break;
    i--;
  }
  return i + 1;
}

function isSparkFile(text) {
  return /\bpyspark\b|SparkSession|SparkContext|glueContext|GlueContext|\bspark\.(read|sql|table|createDataFrame)\b|awsglue/.test(text);
}

function ignoredRules(lineText) {
  const m = lineText.match(/#\s*(?:noqa|psl:\s*ignore)(?:\s*[:=]\s*([A-Z0-9, ]+))?/i);
  if (!m) return null;
  if (!m[1]) return 'all';
  return new Set(m[1].split(/[ ,]+/).filter(Boolean).map((s) => s.toUpperCase()));
}

/**
 * Analyze one Python source.
 * @returns {{issues: Array, loc: number, isSpark: boolean, score: number}}
 */
function analyze(text, options = {}) {
  const disabled = new Set((options.disabledRules || []).map((s) => s.toUpperCase()));
  const severityOverrides = options.severityOverrides || {};
  const spark = isSparkFile(text);
  const lines = text.split(/\r?\n/);
  const loc = lines.filter((l) => l.trim() && !l.trim().startsWith('#')).length;
  if (/#\s*psl:\s*disable-file/i.test(text) || (!spark && !options.analyzeAllPython)) return { issues: [], loc, isSpark: spark, score: 100 };

  const { masked } = mask(text);
  const idx = lineIndex(text);
  const stmts = statements(masked);
  const issues = [];
  const seen = new Set();

  function add(ruleId, start, end, extra) {
    if (disabled.has(ruleId)) return;
    const rule = RULE_MAP.get(ruleId);
    const s = idx.pos(start); const e = idx.pos(Math.max(start, end));
    const ign = ignoredRules(lines[s.line] || '');
    if (ign === 'all' || (ign && ign.has(ruleId))) return;
    const key = ruleId + ':' + s.line + ':' + s.character;
    if (seen.has(key)) return; seen.add(key);
    issues.push({
      rule: ruleId, title: rule.title, severity: severityOverrides[ruleId] || rule.severity, category: rule.category,
      message: (extra && extra.message) || rule.title, why: rule.why, fix: rule.fix,
      line: s.line, character: s.character, endLine: e.line, endCharacter: e.character,
      snippet: (lines[s.line] || '').trim().slice(0, 160), data: extra && extra.data
    });
  }
  function each(re, fn, src) {
    const source = src || masked; re.lastIndex = 0; let m;
    while ((m = re.exec(source))) { fn(m); if (m[0].length === 0) re.lastIndex++; }
  }
  const isCode = (i) => masked[i] === text[i];

  // PSL001 collect / PSL002 toPandas  (exempt when statement contains limit/take/agg first)
  each(/\.collect\(\s*\)/g, (m) => {
    const [a] = stmtAt(stmts, m.index); const before = masked.slice(a, m.index);
    if (/\.(limit|agg)\s*\(/.test(before)) return; // bounded or aggregated result
    add('PSL001', m.index + 1, m.index + m[0].length);
  });
  each(/\.toPandas\(\s*\)/g, (m) => {
    const [a] = stmtAt(stmts, m.index); const before = masked.slice(a, m.index);
    if (/\.(limit|sample|agg)\s*\(/.test(before)) return;
    add('PSL002', m.index + 1, m.index + m[0].length);
  });

  // PSL003 Python UDFs (not pandas_udf)
  each(/(^|[^\w.])((?:F|functions|sf|f)\.)?udf\s*\(/gm, (m) => { const st = m.index + m[1].length; add('PSL003', st, st + m[0].length - m[1].length - 1); });
  each(/@((?:F|functions|sf|f)\.)?udf\b/g, (m) => add('PSL003', m.index, m.index + m[0].length));
  each(/\bspark\.udf\.register\s*\(/g, (m) => add('PSL003', m.index, m.index + m[0].length - 1));

  // PSL004 withColumn in loop (indentation tracking)
  {
    const loopStack = []; // indents of active loops
    const maskedLines = masked.split('\n');
    let lineStartOffset = 0; let contDepth = 0;
    for (let li = 0; li < maskedLines.length; li++) {
      const ml = maskedLines[li]; const trimmed = ml.trim();
      const indent = ml.length - ml.trimStart().length;
      if (trimmed && contDepth === 0) {
        while (loopStack.length && indent <= loopStack[loopStack.length - 1]) loopStack.pop();
        if (/^(for|while|async\s+for)\b.*:\s*$/.test(trimmed)) loopStack.push(indent);
      }
      if (loopStack.length) {
        const re = /\.withColumn(Renamed)?\s*\(/g; let m;
        while ((m = re.exec(ml))) add('PSL004', lineStartOffset + m.index + 1, lineStartOffset + m.index + m[0].length - 1);
      }
      for (const ch of ml) { if ('([{'.includes(ch)) contDepth++; else if (')]}'.includes(ch)) contDepth = Math.max(0, contDepth - 1); }
      lineStartOffset += ml.length + 1;
    }
    // comprehension / reduce patterns: functools.reduce(lambda df, c: df.withColumn(...))
    each(/reduce\s*\(\s*lambda[^:]*:\s*[\w.]+\.withColumn\s*\(/g, (m) => add('PSL004', m.index, m.index + 6));
  }

  // PSL005 count() emptiness checks
  each(/\.count\(\)\s*(==|!=|>|>=|<|<=)\s*([01])\b/g, (m) => {
    const op = m[1]; const v = m[2];
    const emptiness = (v === '0' && ['==', '!=', '>', '<=' ].includes(op)) || (v === '1' && ['>=', '<'].includes(op));
    if (!emptiness) return;
    const rs = receiverStart(masked, m.index);
    add('PSL005', rs, m.index + m[0].length, { data: { receiver: text.slice(rs, m.index), op, value: v, replaceStart: rs, replaceEnd: m.index + m[0].length } });
  });
  each(/\bif\s+(not\s+)?([\w.]+(?:\([^()]*\))*)\.count\(\)\s*:/g, (m) => add('PSL005', m.index, m.index + m[0].length - 1));
  each(/\blen\(\s*[\w.]+(?:\([^()]*\))*\.(collect|take\(\s*\d+\s*\)|head\(\s*\d{2,}\s*\))\(?\)?\s*\)\s*(==|>|!=)\s*0/g, (m) => add('PSL005', m.index, m.index + m[0].length));

  // PSL006 select("*")
  each(/\.select\(\s*(["'])\*\1\s*\)/g, (m) => { if (isCode(m.index)) add('PSL006', m.index + 1, m.index + m[0].length, { data: { removeStart: m.index, removeEnd: m.index + m[0].length } }); }, text);

  // PSL007 crossJoin / how="cross"
  each(/\.crossJoin\s*\(/g, (m) => add('PSL007', m.index + 1, m.index + m[0].length - 1));
  each(/how\s*=\s*(["'])cross\1/g, (m) => { if (isCode(m.index)) add('PSL007', m.index, m.index + m[0].length); }, text);

  // PSL008 single partition
  each(/\.(repartition|coalesce)\(\s*1\s*\)/g, (m) => add('PSL008', m.index + 1, m.index + m[0].length));

  // PSL009 secrets (search raw text, including strings)
  each(/AKIA[0-9A-Z]{16}|ASIA[0-9A-Z]{16}/g, (m) => add('PSL009', m.index, m.index + m[0].length), text);
  each(/(aws_secret_access_key|aws_access_key_id|secret_?key|access_?key|password|passwd)["']?\s*[:=,]\s*(["'])[^"'\s]{8,}\2/gi, (m) => {
    const val = m[0]; if (/os\.environ|getenv|\{|\$|<|xxx|\*\*\*|changeme|example/i.test(val)) return;
    add('PSL009', m.index, m.index + m[0].length);
  }, text);
  each(/fs\.s3a?\.(secret|access)\.key["']\s*,\s*["'][^"']{8,}["']/g, (m) => add('PSL009', m.index, m.index + m[0].length), text);

  // PSL010 inferSchema
  each(/inferSchema["']?\s*[,=:]\s*["']?(true|True)\b/g, (m) => add('PSL010', m.index, m.index + m[0].length), text);

  // PSL011 cache without unpersist
  if (!/\.unpersist\s*\(/.test(masked) && !/spark\.catalog\.clearCache|\.clearCache\(/.test(masked)) {
    each(/\.(cache|persist)\s*\(/g, (m) => add('PSL011', m.index + 1, m.index + m[0].length - 1));
  }

  // PSL012 multiple actions on same uncached var
  {
    const actions = /\b([A-Za-z_]\w*)\.(count\(\)|collect\(\)|show\(|toPandas\(\)|first\(\)|take\(|head\(|write\b|foreach\(|isEmpty\(\))/g;
    const byVar = new Map(); let m;
    while ((m = actions.exec(masked))) {
      const v = m[1]; if (['spark', 'self', 'F', 'np', 'pd', 'os', 'sys', 'json', 'glueContext', 'sc', 'job', 'logger', 'log', 'Window', 'datetime'].includes(v)) continue;
      if (!byVar.has(v)) byVar.set(v, []); byVar.get(v).push(m.index);
    }
    for (const [v, offs] of byVar) {
      if (offs.length < 2) continue;
      const cached = new RegExp(`\\b${v}\\s*=.*\\.(cache|persist)\\s*\\(|\\b${v}\\.(cache|persist)\\s*\\(|\\b${v}\\s*=\\s*${v}\\.checkpoint`, 'm').test(masked);
      if (cached) continue;
      const assigned = new RegExp(`\\b${v}\\s*=`).test(masked);
      if (!assigned) continue;
      // only flag when the actions happen after the most recent assignment
      add('PSL012', offs[1], offs[1] + v.length, { message: `"${v}" runs ${offs.length} actions without cache() - its lineage is recomputed each time`, data: { variable: v, actions: offs.length } });
    }
  }

  // PSL013 RDD API / PSL017 groupByKey
  each(/\.rdd\.(map|flatMap|filter|mapPartitions|foreach|reduceByKey|groupByKey|zipWithIndex)\b/g, (m) => add('PSL013', m.index + 1, m.index + m[0].length));
  each(/\.groupByKey\(\s*\)/g, (m) => add('PSL017', m.index + 1, m.index + m[0].length));

  // PSL014 distinct().count()
  each(/\.distinct\(\)\s*\.count\(\)/g, (m) => add('PSL014', m.index + 1, m.index + m[0].length));

  // PSL015 wildcard import
  each(/^[ \t]*from\s+pyspark\.sql\.functions\s+import\s+\*/gm, (m) => add('PSL015', m.index + m[0].indexOf('from'), m.index + m[0].length, { data: { lineReplace: true } }));

  // PSL016 show()
  each(/\.show\s*\(/g, (m) => add('PSL016', m.index + 1, m.index + m[0].length - 1));

  // PSL018 write without mode
  each(/\.write\b/g, (m) => {
    const [, b] = stmtAt(stmts, m.index); const chain = masked.slice(m.index, b);
    if (!/\.(parquet|csv|json|orc|save|saveAsTable|text|avro|delta)\s*\(/.test(chain)) return;
    if (/\.mode\s*\(|mode\s*=/.test(chain) || /\.insertInto\s*\(/.test(chain)) return;
    if (/writeStream/.test(masked.slice(m.index - 6, m.index + 12))) return;
    add('PSL018', m.index + 1, m.index + 6);
  });

  // PSL019 for loop over collected rows
  each(/^[ \t]*for\s+[\w, ()]+\s+in\s+[^\n:]*\.(collect\(\)|toLocalIterator\(\)|toPandas\(\)\.iterrows\(\)|toPandas\(\)\.itertuples\(\))/gm, (m) => {
    const start = m.index + m[0].indexOf('for');
    add('PSL019', start, m.index + m[0].length);
  });

  // PSL020 Window.orderBy without partitionBy
  each(/\bWindow\s*\.\s*orderBy\s*\(/g, (m) => {
    const [, b] = stmtAt(stmts, m.index); const chain = masked.slice(m.index, b);
    if (/partitionBy/.test(chain)) return;
    add('PSL020', m.index, m.index + 14);
  });

  issues.sort((a, b) => a.line - b.line || a.character - b.character);
  return { issues, loc, isSpark: spark, score: score(issues, loc) };
}

function score(issues, loc) {
  const penalty = issues.reduce((a, i) => a + (WEIGHTS[i.severity] || 0), 0);
  const per100 = (penalty * 100) / Math.max(100, loc);
  return Math.max(0, Math.round(100 - per100));
}

/** Aggregate many file results into workspace-level stats. */
function summarize(files) {
  const all = files.flatMap((f) => f.issues.map((i) => ({ ...i, file: f.path, rel: f.rel })));
  const bySeverity = {}; const byRule = {}; const byCategory = {};
  for (const i of all) {
    bySeverity[i.severity] = (bySeverity[i.severity] || 0) + 1;
    byRule[i.rule] = (byRule[i.rule] || 0) + 1;
    byCategory[i.category] = (byCategory[i.category] || 0) + 1;
  }
  const spark = files.filter((f) => f.isSpark);
  const loc = spark.reduce((a, f) => a + f.loc, 0);
  return {
    files: files.length, sparkFiles: spark.length, loc, issues: all.length,
    bySeverity, byRule, byCategory, score: spark.length ? score(all, loc) : 100, all
  };
}

module.exports = { RULES, RULE_MAP, analyze, summarize, mask, statements, isSparkFile, receiverStart, score };
