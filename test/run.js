'use strict';
const fs = require('fs');
const path = require('path');
const { test, run, assert } = require('./harness');
const { analyze, mask, statements, RULES, summarize } = require('../lib/rules');

const ids = (src, opts) => analyze(src, opts).issues.map((i) => i.rule);
const SPARK = 'from pyspark.sql import SparkSession\n';

test('masks strings and comments without shifting offsets', () => {
  const src = 'x = "a.collect()"  # df.collect()\ny = 1';
  const { masked } = mask(src);
  assert.strictEqual(masked.length, src.length);
  assert.ok(!masked.includes('collect'));
});

test('segments multi-line statements', () => {
  const st = statements('a = (1 +\n 2)\nb = 3 \\\n + 4\nc = 5');
  assert.strictEqual(st.length, 3);
});

test('ignores non-spark files by default', () => {
  assert.deepStrictEqual(ids('x = df.collect()'), []);
  assert.ok(ids('x = df.collect()', { analyzeAllPython: true }).includes('PSL001'));
});

test('PSL001 collect and limit exemption', () => {
  assert.ok(ids(SPARK + 'rows = df.collect()').includes('PSL001'));
  assert.ok(!ids(SPARK + 'rows = df.limit(10).collect()').includes('PSL001'));
  assert.ok(!ids(SPARK + 's = "df.collect()"').includes('PSL001'));
});

test('PSL003 detects udf but not pandas_udf', () => {
  assert.ok(ids(SPARK + '@udf("string")\ndef f(x): return x').includes('PSL003'));
  assert.ok(ids(SPARK + 'f = F.udf(lambda x: x)').includes('PSL003'));
  assert.ok(!ids(SPARK + '@pandas_udf("double")\ndef f(s): return s').includes('PSL003'));
});

test('PSL004 withColumn in loop only', () => {
  const inLoop = SPARK + 'for c in cols:\n    df = df.withColumn(c, F.col(c))\n';
  const outLoop = SPARK + 'for c in cols:\n    print(c)\ndf = df.withColumn("a", F.lit(1))\n';
  assert.ok(ids(inLoop).includes('PSL004'));
  assert.ok(!ids(outLoop).includes('PSL004'));
});

test('PSL005 emptiness checks capture receiver for quick fix', () => {
  const r = analyze(SPARK + 'if df.filter(F.col("a") > 1).count() == 0:\n    pass').issues.find((i) => i.rule === 'PSL005');
  assert.ok(r);
  assert.strictEqual(r.data.receiver, 'df.filter(F.col("a") > 1)');
  assert.ok(!ids(SPARK + 'n = df.count() == 5').includes('PSL005'));
});

test('PSL009 finds hard-coded keys, ignores env lookups', () => {
  assert.ok(ids(SPARK + 'k = "AKIAABCDEFGHIJKLMNOP"').includes('PSL009'));
  assert.ok(!ids(SPARK + 'aws_secret_access_key = os.environ["SECRET"]').includes('PSL009'));
});

test('PSL018 write without mode, accepts mode()', () => {
  assert.ok(ids(SPARK + 'df.write.parquet("s3://b/p")').includes('PSL018'));
  assert.ok(!ids(SPARK + 'df.write.mode("overwrite").parquet("s3://b/p")').includes('PSL018'));
  assert.ok(!ids(SPARK + '(df.write\n  .format("parquet")\n  .mode("append")\n  .save("s3://b/p"))').includes('PSL018'));
});

test('PSL020 window without partitionBy', () => {
  assert.ok(ids(SPARK + 'w = Window.orderBy("a")').includes('PSL020'));
  assert.ok(!ids(SPARK + 'w = Window.partitionBy("k").orderBy("a")').includes('PSL020'));
});

test('noqa suppression', () => {
  assert.ok(!ids(SPARK + 'rows = df.collect()  # noqa: PSL001').includes('PSL001'));
  assert.ok(!ids(SPARK + 'rows = df.collect()  # noqa').includes('PSL001'));
});

test('sample job triggers a broad set of rules', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'samples', 'sales_etl_job.py'), 'utf8');
  const res = analyze(src);
  const found = new Set(res.issues.map((i) => i.rule));
  for (const r of ['PSL003', 'PSL004', 'PSL005', 'PSL006', 'PSL008', 'PSL009', 'PSL010', 'PSL011', 'PSL014', 'PSL015', 'PSL016', 'PSL018', 'PSL019', 'PSL020']) {
    assert.ok(found.has(r), 'expected ' + r + ' in sample, got ' + [...found].join(','));
  }
  assert.ok(res.score < 60);
  const sum = summarize([{ path: 'a', rel: 'a', ...res }]);
  assert.strictEqual(sum.issues, res.issues.length);
});

test('every rule has docs', () => {
  for (const r of RULES) assert.ok(r.why && r.fix && r.title && r.category, r.id);
});

run();
