/* PySpark Lens dashboard */
(function () {
  const { h, clear, fmt, post, on, badge, hero, btn, kpis, card, empty, tabs, table, segmented } = UI;
  const app = document.getElementById('app');
  const SEV_LABEL = { critical: 'Critical', serious: 'Serious', warning: 'Warning', info: 'Info', hint: 'Hint' };
  const SEV_STATUS = { critical: 'critical', serious: 'serious', warning: 'warning', info: 'info', hint: 'info' };
  let data = null;

  on('loading', () => {
    if (!data) { clear(app); app.appendChild(h('div', { class: 'boot' }, h('span', { class: 'spinner' }), h('div', { class: 'mt-8' }, 'Scanning workspace for PySpark code…'))); }
  });
  on('data', (d) => { data = d; render(); });
  on('error', (e) => UI.toast(e.message));

  function openIssue(i) { post('openIssue', { file: i.file, line: i.line, character: i.character, cell: i.cell }); }

  function render() {
    clear(app);
    const s = data.summary;
    app.appendChild(hero({
      icon: '⚡', title: 'PySpark Lens', subtitle: `Static analysis for Spark jobs · ${data.workspace}`,
      meta: [`${fmt.num(s.files)} Python files scanned`, `Updated ${new Date(data.generatedAt).toLocaleTimeString()}`],
      actions: [btn('↻ Rescan', () => post('rescan')), btn('⤓ Export report', () => post('exportReport', data), { kind: 'primary' })]
    }));
    const crit = (s.bySeverity.critical || 0) + (s.bySeverity.serious || 0);
    app.appendChild(kpis([
      { label: 'Health score', value: s.score + '/100', status: s.score >= 90 ? 'good' : s.score >= 70 ? 'warning' : s.score >= 50 ? 'serious' : 'critical', foot: 'weighted by severity per 100 LOC' },
      { label: 'PySpark files', value: fmt.num(s.sparkFiles), foot: `of ${fmt.num(s.files)} Python/notebook files` },
      { label: 'Lines of Spark code', value: fmt.compact(s.loc), foot: 'non-blank, non-comment' },
      { label: 'Findings', value: fmt.num(s.issues), status: s.issues ? 'warning' : 'good', foot: `${Object.keys(s.byRule).length} distinct rules triggered` },
      { label: 'Critical + serious', value: fmt.num(crit), status: crit ? 'critical' : 'good', foot: crit ? 'fix these first' : 'nothing urgent' }
    ]));
    if (!s.sparkFiles) {
      app.appendChild(UI.card(null, empty('🔍', 'No PySpark code found', 'Open a folder that contains PySpark / AWS Glue scripts (files importing pyspark or awsglue), or enable "pysparkLens.analyzeAllPython".', btn('↻ Rescan', () => post('rescan'), { kind: 'primary' }))));
      app.lastChild.style.marginTop = '16px';
      return;
    }
    const host = h('div'); app.appendChild(host);
    tabs(host, [
      { id: 'overview', label: 'Overview', render: overview },
      { id: 'issues', label: 'Findings', count: s.issues, render: issuesTab },
      { id: 'files', label: 'Files', count: data.files.filter((f) => f.isSpark).length, render: filesTab },
      { id: 'rules', label: 'Rule catalog', count: data.rules.length, render: rulesTab }
    ], { key: 'main' });
  }

  function overview(el) {
    const s = data.summary;
    const grid = h('div', { class: 'grid' }); el.appendChild(grid);
    grid.appendChild(card('Workspace health', Charts.gauge(s.score, { caption: `${fmt.num(s.issues)} findings across ${fmt.num(s.sparkFiles)} Spark files (${fmt.compact(s.loc)} LOC).` }), { span: 4 }));
    const sevData = ['critical', 'serious', 'warning', 'info', 'hint'].filter((k) => s.bySeverity[k]).map((k) => ({ label: SEV_LABEL[k], value: s.bySeverity[k], status: SEV_STATUS[k], color: k === 'hint' ? 'var(--ink-3)' : undefined }));
    grid.appendChild(card('By severity', Charts.donut(sevData, { centerLabel: 'findings', sort: false }), { span: 4 }));
    const catData = Object.entries(s.byCategory).map(([k, v]) => ({ label: k, value: v }));
    grid.appendChild(card('By category', Charts.donut(catData, { centerLabel: 'findings' }), { span: 4 }));

    const ruleData = Object.entries(s.byRule).sort((a, b) => b[1] - a[1]).map(([r, v]) => {
      const rule = data.rules.find((x) => x.id === r);
      return { label: `${r} · ${rule.title}`, value: v, color: 'var(--s1)' };
    });
    grid.appendChild(card('Most frequent rules', Charts.hbars(ruleData, { labelWidth: '62%', valueLabel: 'Findings', limit: 12 }), { span: 6, hint: 'click a tab to drill in' }));
    const hot = data.files.filter((f) => f.issueCount).sort((a, b) => b.issueCount - a.issueCount).slice(0, 12)
      .map((f) => ({ label: f.rel, value: f.issueCount, path: f.path, color: f.critical ? 'var(--s8)' : 'var(--s2)', extra: [{ k: 'Score', v: f.score + '/100' }] }));
    grid.appendChild(card('Hotspot files', Charts.hbars(hot, { labelWidth: '62%', valueLabel: 'Findings', onClick: (d) => post('openFile', { file: d.path }) }), { span: 6, hint: 'red = has critical findings' }));

    // top recommendations grouped by rule
    const recs = Object.entries(s.byRule).sort((a, b) => sevRank(a[0]) - sevRank(b[0]) || b[1] - a[1]).slice(0, 6).map(([r, c]) => {
      const rule = data.rules.find((x) => x.id === r);
      return { severity: SEV_STATUS[rule.severity], severityLabel: SEV_LABEL[rule.severity], title: `${rule.title}`, code: `${r} · ${c}×`, detail: rule.why, fix: rule.fix };
    });
    grid.appendChild(card('Top recommendations', UI.findingsList(recs), { span: 12 }));
  }
  function sevRank(ruleId) { const r = data.rules.find((x) => x.id === ruleId); return UI.SEVERITY_ORDER[SEV_STATUS[r.severity]] + (r.severity === 'hint' ? 1 : 0); }

  function issuesTab(el) {
    let sev = 'all'; let cat = 'all';
    const cats = [...new Set(data.issues.map((i) => i.category))].sort();
    const holder = h('div');
    const catSel = h('select', { class: 'input', onchange: (e) => { cat = e.target.value; draw(); } }, h('option', { value: 'all' }, 'All categories'), cats.map((c) => h('option', { value: c }, c)));
    const bar = h('div', { class: 'row wrap mt-16' },
      segmented([{ label: 'All', value: 'all' }, { label: 'Critical', value: 'critical' }, { label: 'Serious', value: 'serious' }, { label: 'Warning', value: 'warning' }, { label: 'Info', value: 'info' }, { label: 'Hint', value: 'hint' }], 'all', (v) => { sev = v; draw(); }),
      catSel);
    el.appendChild(bar);
    el.appendChild(h('div', { class: 'card mt-12' }, h('div', { class: 'card-body flush' }, holder)));
    function draw() {
      clear(holder);
      const rows = data.issues.filter((i) => (sev === 'all' || i.severity === sev) && (cat === 'all' || i.category === cat));
      holder.appendChild(table(rows, [
        { key: 'severity', label: 'Severity', render: (r) => badge(SEV_STATUS[r.severity], SEV_LABEL[r.severity]), sortValue: (r) => UI.SEVERITY_ORDER[SEV_STATUS[r.severity]] * 10 + (r.severity === 'hint' ? 1 : 0), width: '110px' },
        { key: 'rule', label: 'Rule', width: '80px', render: (r) => h('code', null, r.rule) },
        { key: 'message', label: 'Finding', render: (r) => h('div', null, h('div', { style: { fontWeight: 600 } }, r.message), h('div', { class: 'muted mono ellipsis', style: { maxWidth: '520px' } }, r.snippet)) },
        { key: 'category', label: 'Category', width: '120px' },
        { key: 'rel', label: 'Location', render: (r) => h('span', { class: 'mono' }, `${r.rel}:${(r.line || 0) + 1}${r.cell ? ` · cell ${r.cell}` : ''}`) }
      ], { onRowClick: openIssue, sort: { key: 'severity', dir: 'asc' }, maxHeight: 640, placeholder: 'Filter findings, files, rules…' }));
    }
    draw();
  }

  function filesTab(el) {
    const rows = data.files.filter((f) => f.isSpark);
    el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body flush' }, table(rows, [
      { key: 'rel', label: 'File', render: (r) => h('span', { class: 'mono' }, (r.notebook ? '📓 ' : '🐍 ') + r.rel) },
      { key: 'score', label: 'Score', num: true, render: (r) => badge(r.score >= 90 ? 'good' : r.score >= 70 ? 'warning' : r.score >= 50 ? 'serious' : 'critical', r.score + '/100') },
      { key: 'loc', label: 'LOC', num: true, fmt: (v) => fmt.num(v) },
      { key: 'issueCount', label: 'Findings', num: true, bar: { color: 'var(--s2)' } },
      { key: 'critical', label: 'Critical', num: true }
    ], { onRowClick: (r) => post('openFile', { file: r.path }), sort: { key: 'score', dir: 'asc' }, maxHeight: 640 }))));
  }

  function rulesTab(el) {
    const s = data.summary; const disabled = new Set(data.disabledRules);
    const list = h('div', { class: 'list' });
    data.rules.forEach((r) => {
      const off = disabled.has(r.id);
      list.appendChild(h('div', { class: 'list-item finding', style: { opacity: off ? 0.55 : 1 } },
        badge(SEV_STATUS[r.severity], SEV_LABEL[r.severity]),
        h('div', { style: { flex: 1 } },
          h('div', { class: 'title' }, h('code', { style: { marginRight: '8px' } }, r.id), r.title, h('span', { class: 'pill', style: { marginLeft: '8px' } }, r.category), s.byRule[r.id] ? h('span', { class: 'pill', style: { marginLeft: '6px' } }, `${s.byRule[r.id]} found`) : null),
          h('div', { class: 'desc' }, r.why), h('div', { class: 'fix' }, h('b', null, 'Fix: '), r.fix)),
        btn(off ? 'Enable' : 'Disable', () => post(off ? 'enableRule' : 'disableRule', { rule: r.id }), { sm: true })));
    });
    el.appendChild(h('div', { class: 'card mt-16' }, h('div', { class: 'card-body' }, list)));
  }

  post('ready');
})();
