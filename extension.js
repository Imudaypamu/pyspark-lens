'use strict';
const vscode = require('vscode');
const path = require('path');
const { RULES, RULE_MAP, analyze, summarize, score } = require('./lib/rules');
const { createPanel, findFiles, readText, relPath, openUntitled } = require('./lib/panel');

const SECTION = 'pysparkLens';
const DOCS = 'https://github.com/Imudaypamu/pyspark-lens#rule-catalog';
let diagnostics; let statusItem; let dashboard = null;
const timers = new Map();

function cfg() { return vscode.workspace.getConfiguration(SECTION); }
function options() {
  return { analyzeAllPython: cfg().get('analyzeAllPython'), disabledRules: cfg().get('disabledRules') || [], severityOverrides: cfg().get('severityOverrides') || {} };
}
function toSeverity(s) {
  switch (s) {
    case 'critical': return vscode.DiagnosticSeverity.Error;
    case 'serious': case 'warning': return vscode.DiagnosticSeverity.Warning;
    case 'info': return vscode.DiagnosticSeverity.Information;
    default: return vscode.DiagnosticSeverity.Hint;
  }
}

function lintDocument(doc) {
  if (doc.languageId !== 'python' || doc.uri.scheme === 'git') return;
  if (!cfg().get('enable')) { diagnostics.delete(doc.uri); return; }
  const res = analyze(doc.getText(), options());
  const diags = res.issues.map((i) => {
    const d = new vscode.Diagnostic(new vscode.Range(i.line, i.character, i.endLine, i.endCharacter), `${i.message}\n💡 ${i.fix}`, toSeverity(i.severity));
    d.source = 'PySpark Lens';
    d.code = { value: i.rule, target: vscode.Uri.parse(DOCS) };
    d.issue = i;
    return d;
  });
  diagnostics.set(doc.uri, diags);
  if (vscode.window.activeTextEditor && vscode.window.activeTextEditor.document === doc) updateStatus(res);
}

function updateStatus(res) {
  if (!res) { statusItem.hide(); return; }
  if (!res.isSpark && !cfg().get('analyzeAllPython')) { statusItem.hide(); return; }
  const n = res.issues.length;
  statusItem.text = `$(zap) Spark ${res.score}${n ? ` · ${n}` : ''}`;
  statusItem.tooltip = new vscode.MarkdownString(`**PySpark Lens** — file health **${res.score}/100**\n\n${n ? `${n} issue(s) found` : 'No issues found'}\n\n$(graph) Click to open the workspace dashboard`, true);
  statusItem.backgroundColor = res.score < 50 ? new vscode.ThemeColor('statusBarItem.errorBackground') : res.score < 75 ? new vscode.ThemeColor('statusBarItem.warningBackground') : undefined;
  statusItem.show();
}

function schedule(doc) {
  clearTimeout(timers.get(doc.uri.toString()));
  timers.set(doc.uri.toString(), setTimeout(() => lintDocument(doc), 400));
}

// ------------------------------------------------------------------ quick fixes
class LensActions {
  provideCodeActions(doc, range, ctx) {
    const actions = [];
    for (const d of ctx.diagnostics) {
      if (d.source !== 'PySpark Lens') continue;
      const rule = typeof d.code === 'object' ? d.code.value : d.code;
      const i = d.issue;
      if (rule === 'PSL005' && i && i.data && i.data.receiver) {
        const { receiver, op, value, replaceStart, replaceEnd } = i.data;
        const empty = (value === '0' && op === '==') || (value === '0' && op === '<=') || (value === '1' && op === '<');
        const a = new vscode.CodeAction(`Replace with ${empty ? '' : 'not '}${receiver}.isEmpty()`, vscode.CodeActionKind.QuickFix);
        a.edit = new vscode.WorkspaceEdit();
        a.edit.replace(doc.uri, new vscode.Range(doc.positionAt(replaceStart), doc.positionAt(replaceEnd)), `${empty ? '' : 'not '}${receiver}.isEmpty()`);
        a.diagnostics = [d]; a.isPreferred = true; actions.push(a);
      }
      if (rule === 'PSL015') {
        const a = new vscode.CodeAction('Use "from pyspark.sql import functions as F"', vscode.CodeActionKind.QuickFix);
        a.edit = new vscode.WorkspaceEdit();
        const line = doc.lineAt(d.range.start.line);
        a.edit.replace(doc.uri, line.range, line.text.replace(/from\s+pyspark\.sql\.functions\s+import\s+\*/, 'from pyspark.sql import functions as F'));
        a.diagnostics = [d]; actions.push(a);
      }
      if (rule === 'PSL006' && i && i.data) {
        const a = new vscode.CodeAction('Remove redundant .select("*")', vscode.CodeActionKind.QuickFix);
        a.edit = new vscode.WorkspaceEdit();
        a.edit.delete(doc.uri, new vscode.Range(doc.positionAt(i.data.removeStart), doc.positionAt(i.data.removeEnd)));
        a.diagnostics = [d]; a.isPreferred = true; actions.push(a);
      }
      if (rule === 'PSL018') {
        for (const mode of ['overwrite', 'append']) {
          const a = new vscode.CodeAction(`Add .mode("${mode}")`, vscode.CodeActionKind.QuickFix);
          a.edit = new vscode.WorkspaceEdit();
          a.edit.insert(doc.uri, d.range.end, `.mode("${mode}")`);
          a.diagnostics = [d]; actions.push(a);
        }
      }
      if (rule === 'PSL010') {
        const a = new vscode.CodeAction('Insert an explicit StructType schema template', vscode.CodeActionKind.QuickFix);
        a.command = { command: 'pysparkLens.schemaHint', title: 'Schema template', arguments: [doc.uri, d.range.start.line] }; a.diagnostics = [d]; actions.push(a);
      }
      const line = doc.lineAt(d.range.start.line);
      const ign = new vscode.CodeAction(`Ignore ${rule} on this line`, vscode.CodeActionKind.QuickFix);
      ign.edit = new vscode.WorkspaceEdit();
      const existing = line.text.match(/#\s*noqa:\s*([A-Z0-9, ]+)$/);
      if (existing) ign.edit.replace(doc.uri, line.range, line.text.replace(/#\s*noqa:\s*([A-Z0-9, ]+)$/, `# noqa: ${existing[1].trim()}, ${rule}`));
      else ign.edit.insert(doc.uri, line.range.end, `  # noqa: ${rule}`);
      ign.diagnostics = [d]; actions.push(ign);
      const dis = new vscode.CodeAction(`Disable rule ${rule} in settings`, vscode.CodeActionKind.QuickFix);
      dis.command = { command: 'pysparkLens.disableRule', title: 'Disable rule', arguments: [rule] };
      dis.diagnostics = [d]; actions.push(dis);
    }
    return actions;
  }
}

// ------------------------------------------------------------------ hover with rule docs
class LensHover {
  provideHover(doc, pos) {
    const diags = diagnostics.get(doc.uri) || [];
    const hit = diags.find((d) => d.range.contains(pos));
    if (!hit) return null;
    const rule = RULE_MAP.get(hit.code.value);
    const md = new vscode.MarkdownString(`**$(zap) ${rule.id} · ${rule.title}**\n\n*${rule.category} · ${rule.severity}*\n\n${rule.why}\n\n**Fix:** ${rule.fix}`, true);
    return new vscode.Hover(md, hit.range);
  }
}

// ------------------------------------------------------------------ workspace scan
async function scanWorkspace(progress) {
  const max = cfg().get('maxFiles') || 3000;
  const exclude = cfg().get('exclude') || undefined;
  const uris = await findFiles('**/*.{py,ipynb}', exclude, max);
  const files = [];
  let done = 0;
  for (const uri of uris) {
    try {
      const raw = await readText(uri);
      if (uri.fsPath.endsWith('.ipynb')) {
        const nb = JSON.parse(raw);
        const cells = (nb.cells || []).filter((c) => c.cell_type === 'code');
        const merged = { issues: [], loc: 0, isSpark: false };
        cells.forEach((c, ci) => {
          const src = Array.isArray(c.source) ? c.source.join('') : String(c.source || '');
          const r = analyze(src, { ...options(), analyzeAllPython: true });
          merged.loc += r.loc; merged.isSpark = merged.isSpark || /pyspark|spark\.|glueContext/.test(src);
          r.issues.forEach((i) => merged.issues.push({ ...i, cell: ci + 1 }));
        });
        if (!merged.isSpark && !cfg().get('analyzeAllPython')) merged.issues = [];
        files.push({ path: uri.fsPath, rel: relPath(uri), notebook: true, ...merged, score: score(merged.issues, merged.loc) });
      } else {
        const r = analyze(raw, options());
        files.push({ path: uri.fsPath, rel: relPath(uri), ...r });
      }
    } catch (e) { /* unreadable file - skip */ }
    done++;
    if (progress && done % 25 === 0) progress.report({ message: `${done}/${uris.length} files`, increment: (25 / uris.length) * 100 });
  }
  const sum = summarize(files);
  return {
    generatedAt: new Date().toISOString(),
    workspace: vscode.workspace.name || 'Workspace',
    rules: RULES,
    disabledRules: cfg().get('disabledRules') || [],
    summary: { ...sum, all: undefined },
    files: files.map((f) => ({ path: f.path, rel: f.rel, loc: f.loc, isSpark: f.isSpark, score: f.score, notebook: !!f.notebook, issueCount: f.issues.length,
      critical: f.issues.filter((i) => i.severity === 'critical').length })),
    issues: sum.all.map((i) => ({ rule: i.rule, title: i.title, severity: i.severity, category: i.category, message: i.message, fix: i.fix, line: i.line, character: i.character, cell: i.cell, file: i.file, rel: i.rel, snippet: i.snippet }))
  };
}

async function openDashboard(context) {
  const { panel, reused, post } = createPanel(context, {
    viewType: 'pysparkLens.dashboard', title: 'PySpark Lens', script: 'app.js',
    onMessage: async (msg, _panel, postMsg) => {
      if (msg.type === 'ready' || msg.type === 'rescan') await sendScan(postMsg);
      else if (msg.type === 'disableRule') { await disableRule(msg.payload.rule); await sendScan(postMsg); }
      else if (msg.type === 'enableRule') {
        const list = (cfg().get('disabledRules') || []).filter((r) => r !== msg.payload.rule);
        await cfg().update('disabledRules', list, vscode.workspace.workspaceFolders ? vscode.ConfigurationTarget.Workspace : vscode.ConfigurationTarget.Global);
        await sendScan(postMsg);
      } else if (msg.type === 'exportReport') await exportReport(msg.payload);
      else if (msg.type === 'openIssue') {
        const uri = vscode.Uri.file(msg.payload.file);
        if (msg.payload.cell) { await vscode.commands.executeCommand('vscode.open', uri); return; }
        const doc = await vscode.workspace.openTextDocument(uri);
        const ed = await vscode.window.showTextDocument(doc, { viewColumn: vscode.ViewColumn.One, preview: false });
        const p = new vscode.Position(msg.payload.line || 0, msg.payload.character || 0);
        ed.selection = new vscode.Selection(p, p); ed.revealRange(new vscode.Range(p, p), vscode.TextEditorRevealType.InCenter);
      }
    }
  });
  dashboard = { panel, post };
  panel.onDidDispose(() => { dashboard = null; });
  if (reused) await sendScan(post);
}

async function sendScan(post) {
  post('loading', {});
  const data = await vscode.window.withProgress({ location: { viewId: 'workbench.view.explorer' }, title: 'PySpark Lens: scanning' }, (p) => scanWorkspace(p));
  post('data', data);
}

async function disableRule(rule) {
  const list = new Set(cfg().get('disabledRules') || []); list.add(rule);
  const target = vscode.workspace.workspaceFolders ? vscode.ConfigurationTarget.Workspace : vscode.ConfigurationTarget.Global;
  await cfg().update('disabledRules', [...list], target);
  vscode.window.showInformationMessage(`PySpark Lens: rule ${rule} disabled.`);
}

async function exportReport(data) {
  const s = data.summary; const lines = [];
  lines.push(`# PySpark Lens report — ${data.workspace}`, '', `Generated: ${new Date(data.generatedAt).toLocaleString()}`, '');
  lines.push(`| Metric | Value |`, `|---|---|`, `| Health score | **${s.score}/100** |`, `| PySpark files | ${s.sparkFiles} of ${s.files} |`, `| Lines of code | ${s.loc} |`, `| Issues | ${s.issues} |`, '');
  lines.push('## Issues by rule', '', '| Rule | Title | Count |', '|---|---|---|');
  Object.entries(s.byRule).sort((a, b) => b[1] - a[1]).forEach(([r, c]) => lines.push(`| ${r} | ${RULE_MAP.get(r).title} | ${c} |`));
  lines.push('', '## All findings', '');
  data.issues.forEach((i) => lines.push(`- **${i.severity.toUpperCase()}** \`${i.rule}\` ${i.rel}:${(i.line || 0) + 1}${i.cell ? ` (cell ${i.cell})` : ''} — ${i.message}  \n  _Fix:_ ${i.fix}`));
  await openUntitled(lines.join('\n'), 'markdown');
}

function activate(context) {
  diagnostics = vscode.languages.createDiagnosticCollection('pysparkLens');
  statusItem = vscode.window.createStatusBarItem(vscode.StatusBarAlignment.Right, 100);
  statusItem.command = 'pysparkLens.openDashboard';
  context.subscriptions.push(diagnostics, statusItem);

  context.subscriptions.push(
    vscode.commands.registerCommand('pysparkLens.openDashboard', () => openDashboard(context)),
    vscode.commands.registerCommand('pysparkLens.analyzeFile', () => {
      const ed = vscode.window.activeTextEditor; if (!ed) return;
      lintDocument(ed.document);
      const n = (diagnostics.get(ed.document.uri) || []).length;
      vscode.window.showInformationMessage(`PySpark Lens: ${n} issue(s) in ${path.basename(ed.document.fileName)}`);
      if (n) vscode.commands.executeCommand('workbench.actions.view.problems');
    }),
    vscode.commands.registerCommand('pysparkLens.disableRule', (rule) => disableRule(rule)),
    vscode.commands.registerCommand('pysparkLens.schemaHint', async (uri, line) => {
      const doc = await vscode.workspace.openTextDocument(uri);
      const indent = doc.lineAt(line).text.match(/^\s*/)[0];
      const tpl = [
        'from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType, TimestampType',
        'schema = StructType([',
        '    StructField("id", LongType(), nullable=False),',
        '    StructField("name", StringType(), nullable=True),',
        '    StructField("amount", DoubleType(), nullable=True),',
        '    StructField("created_at", TimestampType(), nullable=True),',
        '])  # TODO: adjust fields, then use spark.read.schema(schema) and drop inferSchema',
        ''
      ].map((l) => (l ? indent + l : l)).join('\n');
      const edit = new vscode.WorkspaceEdit();
      edit.insert(uri, new vscode.Position(line, 0), tpl);
      await vscode.workspace.applyEdit(edit);
    }),
    vscode.languages.registerCodeActionsProvider({ language: 'python' }, new LensActions(), { providedCodeActionKinds: [vscode.CodeActionKind.QuickFix] }),
    vscode.languages.registerHoverProvider({ language: 'python' }, new LensHover()),
    vscode.workspace.onDidOpenTextDocument(lintDocument),
    vscode.workspace.onDidChangeTextDocument((e) => schedule(e.document)),
    vscode.workspace.onDidCloseTextDocument((d) => diagnostics.delete(d.uri)),
    vscode.window.onDidChangeActiveTextEditor((ed) => {
      if (!ed || ed.document.languageId !== 'python') { statusItem.hide(); return; }
      lintDocument(ed.document);
    }),
    vscode.workspace.onDidChangeConfiguration((e) => { if (e.affectsConfiguration(SECTION)) vscode.workspace.textDocuments.forEach(lintDocument); })
  );
  vscode.workspace.textDocuments.forEach(lintDocument);
  return { analyze, scanWorkspace };
}

function deactivate() {}
module.exports = { activate, deactivate };
