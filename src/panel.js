const $ = (selector, root = document) => root.querySelector(selector);

function h(tag, attrs = {}, children = []) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (value == null) continue;
    if (key === 'class') node.className = value;
    else if (key === 'text') node.textContent = value;
    else if (key === 'value' || key === 'checked' || key === 'readOnly' || key === 'disabled') node[key] = value;
    else node.setAttribute(key, value);
  }
  for (const child of children) {
    if (child == null) continue;
    node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}

const iconMarkup = {
  'activity': '<path d="M22 12h-4l-3 9L9 3l-3 9H2"/>',
  'alarm-clock': '<circle cx="12" cy="13" r="8"/><path d="M12 9v4l2 2M5 3 2 6m20 0-3-3M6.3 18.7 4 21m13.7-2.3L20 21"/>',
  'arrow-right': '<path d="M5 12h14m-7-7 7 7-7 7"/>',
  'audio-lines': '<path d="M2 10v3m4-7v11m4-14v17m4-13v9m4-12v15m4-11v7"/>',
  'brain': '<path d="M12 18V5a3 3 0 0 0-5.8-1A4 4 0 0 0 4 11.5 4 4 0 0 0 7 18a3 3 0 0 0 5 0Zm0 0V5a3 3 0 0 1 5.8-1A4 4 0 0 1 20 11.5 4 4 0 0 1 17 18a3 3 0 0 1-5 0Z"/>',
  'check': '<path d="m5 12 4 4L19 6"/>',
  'chevron-right': '<path d="m9 18 6-6-6-6"/>',
  'circle-dot': '<circle cx="12" cy="12" r="10"/><circle cx="12" cy="12" r="1"/>',
  'circle-help': '<circle cx="12" cy="12" r="10"/><path d="M9.1 9a3 3 0 0 1 5.8 1c0 2-3 3-3 3m.1 4h.01"/>',
  'circle-stop': '<circle cx="12" cy="12" r="10"/><rect x="9" y="9" width="6" height="6" rx="1"/>',
  'contact-round': '<path d="M16 21v-2a4 4 0 0 0-4-4H8a4 4 0 0 0-4 4v2"/><circle cx="10" cy="7" r="4"/><path d="M20 8v6m3-3h-6"/>',
  'database': '<ellipse cx="12" cy="5" rx="9" ry="3"/><path d="M3 5v14c0 1.7 4 3 9 3s9-1.3 9-3V5M3 12c0 1.7 4 3 9 3s9-1.3 9-3"/>',
  'download': '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4m4-5 5 5 5-5m-5 5V3"/>',
  'flask-conical': '<path d="M10 2v7.3L4.5 19a2 2 0 0 0 1.7 3h11.6a2 2 0 0 0 1.7-3L14 9.3V2M8 2h8m-9 13h10"/>',
  'hard-drive': '<rect x="3" y="5" width="18" height="14" rx="2"/><path d="M7 15h.01M11 15h.01M3 10h18"/>',
  'image': '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="9" cy="9" r="2"/><path d="m21 15-5-5L5 21"/>',
  'inbox': '<path d="M4 4h16l2 11h-6l-2 3h-4l-2-3H2L4 4Z"/><path d="M2 15h6l2 3h4l2-3h6"/>',
  'layout-dashboard': '<rect x="3" y="3" width="7" height="9" rx="1"/><rect x="14" y="3" width="7" height="5" rx="1"/><rect x="14" y="12" width="7" height="9" rx="1"/><rect x="3" y="16" width="7" height="5" rx="1"/>',
  'log-out': '<path d="M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4m7 14 5-5-5-5m5 5H9"/>',
  'menu': '<path d="M4 6h16M4 12h16M4 18h16"/>',
  'messages-square': '<path d="M21 15a4 4 0 0 1-4 4H7l-4 3V7a4 4 0 0 1 4-4h10a4 4 0 0 1 4 4z"/><path d="M8 9h8m-8 4h5"/>',
  'mic': '<rect x="9" y="2" width="6" height="12" rx="3"/><path d="M5 10v2a7 7 0 0 0 14 0v-2m-7 9v3m-4 0h8"/>',
  'moon': '<path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8Z"/>',
  'pause': '<rect x="6" y="4" width="4" height="16" rx="1"/><rect x="14" y="4" width="4" height="16" rx="1"/>',
  'pencil': '<path d="M12 20h9"/><path d="M16.5 3.5a2.1 2.1 0 0 1 3 3L8 18l-4 1 1-4Z"/>',
  'play': '<path d="m7 4 14 8-14 8z"/>',
  'plus': '<path d="M12 5v14m-7-7h14"/>',
  'radio': '<circle cx="12" cy="12" r="2"/><path d="M16.2 7.8a6 6 0 0 1 0 8.4m-8.4 0a6 6 0 0 1 0-8.4m11.3-2.9a10 10 0 0 1 0 14.2m-14.2 0a10 10 0 0 1 0-14.2"/>',
  'refresh-cw': '<path d="M20 7v5h-5M4 17v-5h5"/><path d="M5.6 9a7 7 0 0 1 11.6-2L20 12M4 12l2.8 5a7 7 0 0 0 11.6-2"/>',
  'rotate-ccw': '<path d="M3 12a9 9 0 1 0 2.6-6.4L3 8"/><path d="M3 3v5h5"/>',
  'save': '<path d="M19 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11l5 5v11a2 2 0 0 1-2 2Z"/><path d="M17 21v-8H7v8M7 3v5h8"/>',
  'search': '<circle cx="11" cy="11" r="8"/><path d="m21 21-4.3-4.3"/>',
  'server': '<rect x="3" y="3" width="18" height="8" rx="2"/><rect x="3" y="13" width="18" height="8" rx="2"/><path d="M7 7h.01M7 17h.01M11 7h6m-6 10h6"/>',
  'settings': '<path d="M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8Z"/><path d="m19.4 15 .1.1 1.4 1.1-1.4 2.4-1.8-.6a8 8 0 0 1-1.5.9l-.3 1.9h-2.8l-.3-1.9a8 8 0 0 1-1.5-.9l-1.8.6-1.4-2.4L7.5 15a8 8 0 0 1 0-1.8L6.1 12l1.4-2.4 1.8.6a8 8 0 0 1 1.5-.9l.3-1.9h2.8l.3 1.9a8 8 0 0 1 1.5.9l1.8-.6 1.4 2.4-1.4 1.2a8 8 0 0 1-.1 1.8Z"/>',
  'shield-check': '<path d="M12 22s8-4 8-11V5l-8-3-8 3v6c0 7 8 11 8 11Z"/><path d="m9 12 2 2 4-4"/>',
  'speech': '<path d="M21 11.5a8.4 8.4 0 0 1-.9 3.8 8.5 8.5 0 0 1-7.6 4.7 8.4 8.4 0 0 1-3.8-.9L3 21l1.9-5.7a8.4 8.4 0 0 1-.9-3.8 8.5 8.5 0 0 1 4.7-7.6 8.4 8.4 0 0 1 3.8-.9h.5a8.5 8.5 0 0 1 8 8v.5Z"/>',
  'sun': '<circle cx="12" cy="12" r="4"/><path d="M12 2v2m0 16v2M4.9 4.9l1.4 1.4m11.4 11.4 1.4 1.4M2 12h2m16 0h2M4.9 19.1l1.4-1.4m11.4-11.4 1.4-1.4"/>',
  'trash-2': '<path d="M3 6h18m-2 0-.9 14H5.9L5 6m4 0V4h6v2m-5 4v6m4-6v6"/>',
  'upload': '<path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4m4-5 5-5 5 5m-5-5v12"/>',
  'x': '<path d="m18 6-12 12M6 6l12 12"/>',
  'bot': '<path d="M12 8V4H8"/><rect x="4" y="8" width="16" height="12" rx="2"/><path d="M2 14h2m16 0h2M9 13h.01M15 13h.01"/>'
};

const SVG_NS = 'http://www.w3.org/2000/svg';
function svgIcon(name, className = '') {
  const paths = iconMarkup[name];
  if (!paths) return null;
  const node = document.createElementNS(SVG_NS, 'svg');
  node.setAttribute('viewBox', '0 0 24 24');
  node.setAttribute('width', '18');
  node.setAttribute('height', '18');
  node.setAttribute('fill', 'none');
  node.setAttribute('stroke', 'currentColor');
  node.setAttribute('stroke-width', '1.8');
  node.setAttribute('stroke-linecap', 'round');
  node.setAttribute('stroke-linejoin', 'round');
  node.setAttribute('aria-hidden', 'true');
  if (className) node.setAttribute('class', className);
  node.innerHTML = paths;
  return node;
}
function hydrateIcons(root = document) {
  root.querySelectorAll('[data-icon]').forEach(slot => {
    const node = svgIcon(slot.dataset.icon, slot.className);
    if (node) slot.replaceWith(node);
  });
}
function icon(name) { return h('i', { 'data-icon': name, 'aria-hidden': 'true' }); }

const state = {
  token: sessionStorage.getItem('aurabot-token') || '',
  data: {},
  page: 'overview',
  session: '',
  personas: {}
};
const pageNames = {
  overview: '概览', chats: '会话', persona: '人格', memory: '记忆',
  stickers: '表情包', voice: '语音', proactive: '主动搭话',
  permissions: '权限', system: '系统'
};
const iconByLabel = [
  [/刷新/, 'refresh-cw'], [/启动/, 'play'], [/暂停/, 'pause'], [/停止当前回复/, 'circle-stop'],
  [/保存|设为默认|应用人格/, 'save'], [/导入|恢复/, 'upload'], [/导出/, 'download'],
  [/编辑/, 'pencil'], [/删除|清除/, 'trash-2'], [/添加/, 'plus'], [/搜索/, 'search'],
  [/插话/, 'arrow-right'], [/清理/, 'rotate-ccw'], [/连接/, 'arrow-right']
];
const memoryKinds = { fact: '事实', profile: '人物档案', experience: '相处经验', style: '说话方式' };

let toastTimer;
function showToast(message) {
  const node = $('#toast');
  if (!node) return;
  node.textContent = message;
  node.classList.remove('hidden');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => node.classList.add('hidden'), 2800);
}
function reportError(error) {
  if (error?.status === 401) {
    state.token = '';
    sessionStorage.removeItem('aurabot-token');
    showLogin(error.message);
    return;
  }
  showToast(error?.message || '请求失败');
}
function guarded(fn) {
  return async event => {
    try { return await fn(event); } catch (error) { reportError(error); }
  };
}

/* 主题 */
function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  try { localStorage.setItem('dfybot-theme', theme); } catch (error) {}
  $('#themeColor')?.setAttribute('content', theme === 'light' ? '#f3f6fb' : '#070b14');
  const button = $('#theme');
  if (!button) return;
  const label = theme === 'light' ? '切换到深色' : '切换到浅色';
  button.title = label;
  button.setAttribute('aria-label', label);
  button.replaceChildren(icon(theme === 'light' ? 'moon' : 'sun'));
  hydrateIcons(button);
}
function toggleTheme() {
  applyTheme(document.documentElement.dataset.theme === 'light' ? 'dark' : 'light');
}

/* 通用组件 */
function button(label, fn, kind = '', iconName = '') {
  const match = iconByLabel.find(([pattern]) => pattern.test(label));
  const node = h('button', { type: 'button', class: kind, 'aria-label': label, title: label });
  const selectedIcon = iconName || match?.[1];
  if (selectedIcon) node.append(icon(selectedIcon));
  if (label) node.append(h('span', { class: 'button-label', text: label }));
  node.addEventListener('click', guarded(fn));
  hydrateIcons(node);
  return node;
}
function field(title, control, className = '') {
  return h('label', { class: `field ${className}`.trim() }, [h('span', { text: title }), control]);
}
function input(value, attrs = {}) { return h('input', { ...attrs, value: String(value ?? '') }); }
function toggle(title, value) {
  const label = h('label', { class: 'toggle' });
  const control = input('', { type: 'checkbox', 'aria-label': title });
  control.checked = !!value;
  label.append(control, h('span', { text: title }));
  return [label, control];
}
function select(options, value = '') {
  const node = h('select');
  options.forEach(([key, label]) => node.append(h('option', { value: key, text: label })));
  const wanted = value ?? '';
  node.value = options.some(([key]) => key === wanted) ? wanted : (options[0]?.[0] ?? '');
  return node;
}
function heading(title, subtitle = '', actions = []) {
  return h('div', { class: 'pagehead' }, [
    h('div', {}, [h('h1', { text: title }), ...(subtitle ? [h('div', { class: 'sub', text: subtitle })] : [])]),
    h('div', { class: 'row-actions' }, actions)
  ]);
}
function section(title, content, action = null) {
  const titleRow = h('div', { class: 'section-title' }, [h('span', { text: title })]);
  if (action) titleRow.append(action);
  const body = h('div', { class: 'section-body' });
  if (Array.isArray(content)) body.append(...content);
  else if (content) body.append(content);
  return h('section', { class: 'section' }, [titleRow, body]);
}
function table(headers, rows) {
  const header = h('tr', {}, headers.map(label => h('th', { text: label })));
  const body = h('tbody');
  rows.forEach(row => {
    if (row instanceof Node) { body.append(row); return; }
    const cells = Array.isArray(row) ? row : [row];
    body.append(h('tr', {}, cells.map(value => value instanceof Node ? value : h('td', { text: value }))));
  });
  return h('div', { class: 'table-wrap' }, [h('table', {}, [h('thead', {}, [header]), body])]);
}
function td(value, className = '') { return h('td', { class: className, text: value }); }
function tag(label, tone = '') { return h('span', { class: `tag ${tone}`.trim(), text: label }); }
function empty(title, detail = '') {
  const node = h('div', { class: 'empty' }, [h('span', { class: 'empty-icon', 'data-icon': 'inbox' }), h('div', { class: 'empty-title', text: title })]);
  if (detail) node.append(h('div', { class: 'sub', text: detail }));
  hydrateIcons(node);
  return node;
}
function notice(iconName, text) {
  return h('div', { class: 'notice' }, [h('span', { class: 'notice-icon', 'data-icon': iconName }), h('span', { class: 'sub', text })]);
}
function traceList(logs, fallback) {
  if (!logs.length) return empty(fallback);
  return h('div', { class: 'trace-list' }, logs.map(log => h('div', { class: 'trace' }, [
    h('span', { class: 'mono', text: fmt(log.timestamp) }), tag(log.kind), h('span', { text: log.detail })
  ])));
}
function fmt(timestamp) { return new Date((timestamp || 0) * 1000).toLocaleString(); }

/* 外壳 */
function setNavOpen(open) {
  document.body.classList.toggle('nav-open', open);
  $('#menu')?.setAttribute('aria-expanded', String(open));
  $('#navBackdrop')?.classList.toggle('hidden', !open);
}
function showLogin(message = '') {
  $('#login')?.classList.remove('hidden');
  $('#loginError').textContent = message;
  $('#token').value = state.token;
  setTimeout(() => $('#token')?.focus(), 0);
}
function updateStatus() {
  const { enabled, dry_run: dryRun } = state.data;
  $('#dot').className = `dot ${enabled ? 'on' : ''}`.trim();
  $('#health').textContent = enabled ? (dryRun ? '试运行中' : '运行中') : '已暂停';
  const toggleButton = $('#toggle');
  toggleButton.replaceChildren(icon(enabled ? 'pause' : 'play'), h('span', { class: 'button-label', text: enabled ? '暂停' : '启动' }));
  toggleButton.classList.toggle('primary', !enabled);
  $('#dry').classList.toggle('primary', !!dryRun);
  $('#lastSync').textContent = `更新于 ${new Date().toLocaleTimeString()}`;
  hydrateIcons(toggleButton);
}

/* 数据 */
async function api(path, options = {}) {
  const headers = {
    Authorization: `Bearer ${state.token}`,
    ...(options.body instanceof FormData ? {} : { 'Content-Type': 'application/json' }),
    ...options.headers
  };
  const response = await fetch(`/api${path}`, { ...options, headers });
  if (response.status === 401) {
    const error = new Error('管理令牌无效，请重新连接');
    error.status = 401;
    throw error;
  }
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(body.error || `请求失败 ${response.status}`);
  }
  return response.headers.get('content-type')?.includes('json') ? response.json() : response.blob();
}
async function saveSettings(patch) {
  const current = await api('/settings');
  await api('/settings', { method: 'PUT', body: JSON.stringify({ ...current, ...patch }) });
  showToast('设置已保存');
  await refresh();
}
async function refresh({ quiet = false, preserveEditor = false } = {}) {
  try {
    state.data = await api('/status');
    updateStatus();
    $('#login').classList.add('hidden');
    if (!preserveEditor || !$('#content').contains(document.activeElement)) await render();
  } catch (error) {
    $('#health').textContent = '未连接';
    $('#dot').className = 'dot';
    if (error.status === 401) reportError(error);
    else if (!quiet) reportError(error);
  }
}
async function render() {
  const content = $('#content');
  $('#title').textContent = pageNames[state.page] || pageNames.overview;
  content.replaceChildren();
  await (views[state.page] || overview)(content);
  hydrateIcons(content);
}
function go(nextPage) {
  if (!pageNames[nextPage]) return;
  state.page = nextPage;
  document.querySelectorAll('#nav button[data-page]').forEach(node => node.classList.toggle('active', node.dataset.page === state.page));
  setNavOpen(false);
  render().catch(reportError);
}

/* 视图 */
async function overview(content) {
  const [sessions, logs, settings] = await Promise.all([api('/sessions?limit=8'), api('/traces?limit=12'), api('/settings')]);
  const metrics = h('div', { class: 'metrics' });
  const enabledChannels = Number(!!state.data.onebot_enabled) + Number(!!state.data.official_enabled);
  [
    ['最近会话', sessions.length, '最多展示 8 条', 'messages-square', 'blue'],
    ['表情包', settings.sticker_count, '当前收藏数量', 'image', 'yellow'],
    ['启用渠道', enabledChannels, 'OneBot 与 QQ 官方机器人', 'radio', 'green'],
    ['语音回复', settings.voice_replies ? '开启' : '关闭', '回复策略', 'mic', settings.voice_replies ? 'green' : '']
  ].forEach(([label, value, note, iconName, tone]) => {
    metrics.append(h('div', { class: 'metric' }, [
      h('span', { class: `metric-icon ${tone}`.trim(), 'data-icon': iconName }),
      h('div', { class: 'metric-label', text: label }), h('div', { class: 'metric-value', text: value }), h('div', { class: 'sub', text: note })
    ]));
  });
  const connections = h('div', { class: 'connection-list' });
  [
    ['OneBot', state.data.onebot_enabled, '反向 WebSocket', 'radio'],
    ['QQ 官方机器人', state.data.official_enabled, 'Webhook / Gateway', 'bot'],
    ['语音识别', state.data.voice_enabled, 'ASR', 'mic'],
    ['语音回复', settings.voice_replies, 'TTS 策略', 'audio-lines']
  ].forEach(([label, enabled, detail, iconName]) => {
    connections.append(h('div', { class: 'connection-row' }, [
      h('span', { class: 'connection-icon', 'data-icon': iconName }),
      h('div', { class: 'connection-copy' }, [h('strong', { text: label }), h('span', { class: 'sub', text: detail })]),
      tag(enabled ? '已启用' : '未启用', enabled ? 'green' : 'yellow')
    ]));
  });
  const recent = sessions.length ? table(['会话', '渠道', '类型', '最近活动', '消息数'], sessions.map(session => {
    const row = h('tr');
    row.append(td(session.target, 'mono'), td(session.channel), td(session.scene), td(fmt(session.updated_at)), td(session.messages));
    row.tabIndex = 0;
    row.setAttribute('role', 'button');
    row.setAttribute('aria-label', `打开会话 ${session.target}`);
    const open = () => { state.session = session.key; go('chats'); };
    row.addEventListener('click', open);
    row.addEventListener('keydown', event => { if (event.key === 'Enter' || event.key === ' ') open(); });
    return row;
  })) : empty('暂无会话');
  content.append(
    heading('运行概览', '服务状态与最近活动'), metrics,
    h('div', { class: 'workspace-grid' }, [
      h('div', { class: 'overview-main' }, [section('最近会话', recent), section('运行记录', traceList(logs, '暂无运行记录'))]),
      h('aside', { class: 'overview-side' }, [section('接入状态', connections)])
    ])
  );
}

async function chats(content) {
  const sessions = await api('/sessions?limit=150');
  const list = h('div', { class: 'session-list' });
  if (!sessions.length) list.append(empty('还没有聊天记录'));
  sessions.forEach(session => {
    const item = button('', () => { state.session = session.key; render(); }, 'session-item');
    item.removeAttribute('title');
    item.removeAttribute('aria-label');
    item.replaceChildren(
      h('span', { class: 'session-target mono', text: session.target }),
      h('span', { class: 'sub', text: `${session.channel} · ${session.scene}` }),
      h('span', { class: 'sub', text: `${fmt(session.updated_at)} · ${session.messages} 条消息` })
    );
    item.classList.toggle('active', state.session === session.key);
    list.append(item);
  });
  const detail = h('div', { class: 'session-detail' });
  const selected = sessions.find(session => session.key === state.session);
  if (selected) await renderSession(selected, detail);
  else detail.append(empty('选择一个会话'));
  content.append(heading('聊天会话', '按渠道隔离的会话记录'), h('div', { class: 'session-layout' }, [list, detail]));
}
async function renderSession(session, detail) {
  const key = encodeURIComponent(session.key);
  const [messages, personas, currentPersona] = await Promise.all([
    api(`/sessions/${key}?limit=80`), api('/personas'),
    api(`/sessions/${key}/persona`).catch(error => { if (error.status === 401) throw error; return { persona: '' }; })
  ]);
  state.personas = personas;
  const controls = h('div', { class: 'row-actions' });
  const personaSelect = select([['', '使用默认人格'], ...Object.keys(personas).map(name => [name, name])], currentPersona.persona || '');
  controls.append(
    personaSelect,
    button('应用人格', () => api(`/sessions/${key}/persona`, { method: 'PUT', body: JSON.stringify({ persona: personaSelect.value || null }) }).then(() => showToast('已更新'))),
    button('停止当前回复', async () => {
      const result = await api(`/sessions/${key}/interrupt`, { method: 'POST' });
      showToast(result.interrupted ? '已停止当前回复' : '当前会话没有正在生成的回复');
    }, 'danger'),
    button('清除会话', async () => {
      if (!confirm('清除该会话的对话和个人记忆？作为来源的共享记忆可能保留，但会删除指向此会话的来源引用。')) return;
      await api(`/sessions/${key}`, { method: 'DELETE' });
      state.session = '';
      await render();
    }, 'danger')
  );
  const messagesBox = h('div', { class: 'chat-messages' });
  if (!messages.length) messagesBox.append(empty('暂无消息记录'));
  messages.forEach(message => {
    const assistant = message.role === 'assistant';
    messagesBox.append(h('article', { class: `chat-message ${assistant ? 'assistant' : ''}`.trim() }, [
      h('div', { class: 'message-meta' }, [h('strong', { text: assistant ? '大肥鱼' : message.sender }), h('time', { text: fmt(message.timestamp) })]),
      h('div', { class: 'message-body', text: message.content })
    ]));
  });
  const interjectText = h('textarea', { placeholder: '向这个会话插入一条消息', 'aria-label': '插入消息内容' });
  const interject = button('插话并继续对话', async () => {
    await api(`/sessions/${key}/interject`, { method: 'POST', body: JSON.stringify({ text: interjectText.value }) });
    interjectText.value = '';
    showToast('消息已加入队列');
  }, 'primary');
  detail.append(
    heading(`会话 · ${session.target}`, `${session.channel} · ${session.scene}`, [tag(`${session.messages} 条消息`, 'blue')]),
    section('会话设置', controls), section('对话记录', messagesBox),
    section('插入消息', h('div', { class: 'editor' }, [interjectText, h('div', { class: 'form-footer' }, [interject])]))
  );
}

async function persona(content) {
  const personas = await api('/personas');
  const settings = await api('/settings');
  state.personas = personas;
  const chooser = select(Object.keys(personas).map(name => [name, name]), settings.persona);
  content.append(heading('人格', '管理人格卡片，并为机器人选择默认人格'));
  content.append(section('当前人格', h('div', { class: 'form' }, [
    field('默认人格', chooser),
    field('切换', button('设为默认', () => saveSettings({ persona: chooser.value }), 'primary'))
  ])));
  const editorName = input(chooser.value, { id: 'personaName', maxlength: 50 });
  const editor = h('textarea', { rows: 12, maxlength: 32000 });
  editor.value = personas[chooser.value] || '';
  chooser.addEventListener('change', () => { editorName.value = chooser.value; editor.value = personas[chooser.value] || ''; });
  const save = button('保存人格', async () => {
    await api('/personas', { method: 'POST', body: JSON.stringify({ name: editorName.value, content: editor.value }) });
    state.personas = await api('/personas');
    showToast('人格已保存');
    await render();
  }, 'primary');
  content.append(section('人格卡片', h('div', { class: 'editor' }, [
    field('名称', editorName), field('内容', editor), h('div', { class: 'form-footer' }, [save])
  ])));
}

async function memory(content) {
  const [sessions, settings] = await Promise.all([api('/sessions?limit=150'), api('/settings')]);
  const scope = select([['*', '所有记忆'], ...sessions.map(session => [session.key, `${session.channel}/${session.scene} · ${session.target}`])], '*');
  const search = input('', { placeholder: '搜索主题和内容', 'aria-label': '搜索记忆' });
  const results = h('div', { class: 'memory-list' });
  const kind = select(Object.entries(memoryKinds));
  const importance = input(2, { type: 'number', min: 0, max: 5 });
  const subject = input('', { maxlength: 100, placeholder: '人物 / 主题' });
  const text = h('textarea', { maxlength: 2000, placeholder: '记忆内容' });
  async function loadMemories() {
    const memories = await api(`/memories?session=${encodeURIComponent(scope.value)}&q=${encodeURIComponent(search.value)}&limit=200`);
    results.replaceChildren();
    if (!memories.length) results.append(empty('暂无匹配记忆'));
    memories.forEach(item => {
      const sources = h('div', { class: 'memory-sources hidden' });
      let sourcesLoaded = false;
      const sourceButton = button(`来源 ${item.source_count || 0}`, async () => {
        if (!sources.classList.contains('hidden')) {
          sources.classList.add('hidden');
          return;
        }
        if (!sourcesLoaded) {
          const rows = await api(`/memories/${item.id}/sources?session=${encodeURIComponent(scope.value)}`);
          sources.replaceChildren();
          if (!rows.length) sources.append(h('span', { class: 'sub', text: '暂无来源记录' }));
          rows.forEach(source => {
            sources.append(h('div', { class: 'memory-source' }, [
              h('div', { class: 'memory-meta sub mono', text: `${source.source_session} · ${source.role} · ${fmt(source.created_at)}` }),
              source.original_present
                ? h('p', { text: source.preview || '' })
                : h('p', { class: 'sub', text: '原消息已清理' }),
              source.stale ? tag('记忆内容已变化', 'yellow') : null
            ]));
          });
          sourcesLoaded = true;
        }
        sources.classList.remove('hidden');
      });
      sourceButton.disabled = !(item.source_count > 0);
      const copy = h('div', {}, [
        h('strong', { text: `${item.subject} · ${memoryKinds[item.kind] || '事实'} · 重要度 ${item.importance}` }),
        h('p', { text: item.text }), h('div', { class: 'memory-meta sub', text: `${fmt(item.updated_at)} · 来源 ${item.source_count || 0}` }),
        sources
      ]);
      const actions = h('div', { class: 'row-actions' });
      actions.append(sourceButton);
      actions.append(button('编辑', async () => {
        const nextSubject = prompt('主题', item.subject);
        if (nextSubject === null) return;
        const nextText = prompt('记忆内容', item.text);
        if (nextText === null) return;
        const nextKind = prompt('类型：fact / profile / experience / style', item.kind);
        if (nextKind === null) return;
        const nextImportance = Number(prompt('重要度 0-5', item.importance));
        await api(`/memories/${item.id}`, { method: 'PUT', body: JSON.stringify({ session: item.session, kind: nextKind, subject: nextSubject, text: nextText, importance: nextImportance }) });
        await loadMemories();
      }), button('删除', async () => {
        if (!confirm('删除这条记忆？')) return;
        await api(`/memories/${item.id}`, { method: 'DELETE' });
        await loadMemories();
      }, 'danger'));
      results.append(h('article', { class: 'memory' }, [copy, actions]));
    });
  }
  scope.addEventListener('change', guarded(loadMemories));
  search.addEventListener('keydown', event => { if (event.key === 'Enter') guarded(loadMemories)(event); });
  const autoMemory = toggle('私聊自动整理记忆', settings.auto_memory);
  const extractEvery = input(settings.memory_extract_every, { type: 'number', min: 1, max: 20 });
  const memoryRecall = input(settings.memory_recall, { type: 'number', min: 0, max: 20 });
  const add = button('添加记忆', async () => {
    await api('/memories', { method: 'POST', body: JSON.stringify({ session: scope.value, kind: kind.value, subject: subject.value, text: text.value, importance: Number(importance.value) }) });
    text.value = '';
    await loadMemories();
    showToast('记忆已添加');
  }, 'primary');
  const saveMemorySettings = button('保存记忆设置', () => saveSettings({
    auto_memory: autoMemory[1].checked,
    memory_extract_every: Number(extractEvery.value),
    memory_recall: Number(memoryRecall.value)
  }), 'primary');
  const file = input('', { type: 'file', accept: 'application/json,.json' });
  const importButton = button('导入 JSON', async () => {
    if (!file.files?.[0]) { showToast('先选择记忆 JSON 文件'); return; }
    const raw = JSON.parse(await file.files[0].text());
    const items = Array.isArray(raw) ? raw : raw.memories;
    if (!Array.isArray(items)) throw new Error('JSON 须为数组或包含 memories 数组');
    const normalized = items.map(item => ({
      session: item.session || scope.value,
      kind: Object.keys(memoryKinds).includes(item.kind) ? item.kind : 'fact',
      subject: item.subject || item.name || '未分类',
      text: item.text || item.content || '',
      importance: Number(item.importance ?? 2)
    }));
    const result = await api('/memories/import', { method: 'POST', body: JSON.stringify(normalized) });
    await loadMemories();
    showToast(`已导入 ${result.imported} 条记忆`);
  });
  const exportButton = button('导出 JSON', async () => {
    const memories = await api(`/memories?session=${encodeURIComponent(scope.value)}&limit=500`);
    const url = URL.createObjectURL(new Blob([JSON.stringify({ memories }, null, 2)], { type: 'application/json' }));
    h('a', { href: url, download: 'dfybot-memories.json' }).click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
  const tools = h('div', { class: 'row-actions memory-tools' }, [search, button('搜索', loadMemories), exportButton, file, importButton]);
  const addForm = h('div', { class: 'form' }, [
    field('记忆范围', scope), field('分类', kind), field('主题', subject), field('内容', text, 'wide'),
    field('重要度 0-5', importance), h('div', { class: 'form-footer' }, [add])
  ]);
  const memorySettings = h('div', { class: 'form' }, [
    autoMemory[0],
    field('每轮次整理频率（1-20）', extractEvery),
    field('自动注入上限（0-20）', memoryRecall),
    h('div', { class: 'form-footer' }, [saveMemorySettings])
  ]);
  content.append(
    heading('长期记忆', '事实、人物档案、相处经验与说话方式'),
    section('自动整理与召回设置', memorySettings),
    section('来源与隐私', notice('circle-help', '来源只保存消息引用，不复制聊天原文。原消息存在时点击来源可查看最多 300 个字符；清理会话会移除来源引用，共享记忆本体可能保留。memory_recall 设为 0 时关闭自动注入，模型仍可通过 search_memory 查询。')),
    section('添加记忆', addForm), section('检索与迁移', tools), section('记忆库', results)
  );
  await loadMemories();
}

async function stickers(content) {
  const stickers = await api('/stickers?limit=100');
  const rows = stickers.map(sticker => {
    const row = h('tr');
    row.append(
      h('td', {}, [h('img', { src: sticker.url, alt: sticker.name, class: 'sticker-preview' })]),
      td(sticker.name), td(sticker.tags), td(sticker.uses)
    );
    const actions = h('td', { class: 'row-actions' });
    actions.append(button('编辑', async () => {
      const name = prompt('表情名称', sticker.name);
      if (name === null) return;
      const tags = prompt('标签，以逗号分隔', sticker.tags);
      if (tags === null) return;
      await api(`/stickers/${sticker.id}`, { method: 'PUT', body: JSON.stringify({ name, tags }) });
      await render();
    }), button('删除', async () => {
      if (!confirm('删除此表情包？')) return;
      await api(`/stickers/${sticker.id}`, { method: 'DELETE' });
      await render();
    }, 'danger'));
    row.append(actions);
    return row;
  });
  content.append(heading('表情包', '收藏、标签与使用记录'), stickers.length ? table(['预览', '名称', '标签', '使用次数', '操作'], rows) : empty('还没有收藏的表情包'));
}

async function voice(content) {
  const settings = await api('/settings');
  const replies = toggle('自动使用语音回复', settings.voice_replies);
  const form = h('div', { class: 'form' }, [
    field('语音识别模型', input(settings.asr_model, { readOnly: true })), field('语音合成模型', input(settings.tts_model, { readOnly: true })),
    field('合成音色', input(settings.tts_voice, { readOnly: true })), replies[0],
    field('语音状态', tag(state.data.voice_enabled ? '已配置' : '服务未启用', state.data.voice_enabled ? 'green' : 'yellow')),
    h('div', { class: 'form-footer' }, [button('保存', () => saveSettings({ voice_replies: replies[1].checked }), 'primary')])
  ]);
  content.append(
    heading('语音', '接收语音后转文字理解，并按设置合成语音回复'),
    section('语音策略', form),
    section('配置说明', notice('circle-help', 'ASR 与 TTS 使用兼容 OpenAI 的语音接口。服务 URL、密钥、音频大小上限及 OneBot 音频编码器由服务器配置文件设置。官方机器人语音能力受平台消息接口限制。'))
  );
}

async function proactive(content) {
  const [settings, sessions] = await Promise.all([api('/settings'), api('/proactive/sessions')]);
  const enabled = toggle('允许主动搭话', settings.proactive);
  const night = toggle('每天在设定时段道晚安', settings.night_message);
  const awakeStart = input(settings.awake_start, { type: 'number', min: 0, max: 23 });
  const awakeEnd = input(settings.awake_end, { type: 'number', min: 1, max: 24 });
  const interval = input(settings.proactive_interval_minutes, { type: 'number', min: 5, max: 1440 });
  const timezone = input(settings.utc_offset_hours, { type: 'number', min: -12, max: 14 });
  const nightHour = input(settings.night_message_hour, { type: 'number', min: 0, max: 23 });
  const goals = h('textarea', { rows: 5, maxlength: 2400 });
  goals.value = settings.proactive_goals.join('\n');
  const allowlist = h('div', { class: 'editor' });
  const checks = [];
  sessions.forEach(session => {
    const row = toggle(`${session.channel}/${session.scene} · ${session.target}`, settings.proactive_sessions.includes(session.key));
    checks.push([row[1], session.key]);
    allowlist.append(row[0]);
  });
  if (!sessions.length) allowlist.append(empty('暂无主人私聊会话'));
  const schedule = h('div', { class: 'form' }, [
    field('醒来时间 0-23', awakeStart), field('休息时间 0-24', awakeEnd), field('最短间隔（分钟）', interval),
    field('时区 UTC 偏移', timezone), night[0], field('晚安时段（本地时间）', nightHour)
  ]);
  const save = button('保存主动搭话设置', () => saveSettings({
    proactive: enabled[1].checked, awake_start: Number(awakeStart.value), awake_end: Number(awakeEnd.value),
    proactive_interval_minutes: Number(interval.value), utc_offset_hours: Number(timezone.value),
    proactive_sessions: checks.filter(([control]) => control.checked).map(([, key]) => key),
    proactive_goals: goals.value.split('\n').map(line => line.trim()).filter(Boolean),
    night_message: night[1].checked, night_message_hour: Number(nightHour.value)
  }), 'primary');
  content.append(
    heading('主动搭话', '仅面向白名单中的主人私聊；群聊和其他用户不会收到主动消息'),
    section('总开关', enabled[0]), section('作息与晚安', schedule), section('搭话目标', field('每行一个目标（最多 12 条）', goals)),
    section('主人私聊白名单', allowlist), h('div', { class: 'form-footer page-actions' }, [save])
  );
}

async function permissions(content) {
  const settings = await api('/settings');
  const mode = select([['mention', '仅被提及时回复'], ['keyword', '命中关键词时回复'], ['all', '所有群消息都可参与']], settings.group_mode);
  const voice = toggle('主人私聊中允许语音回复', settings.voice_replies);
  const proactiveEnabled = toggle('允许主动搭话', settings.proactive);
  const dryRun = toggle('试运行（不实际发送）', settings.dry_run);
  const form = h('div', { class: 'form' }, [
    field('群聊响应策略', mode), voice[0], proactiveEnabled[0], dryRun[0], field('当前配对的主人', tag('由服务器配置文件管理', 'blue')),
    h('div', { class: 'form-footer' }, [button('保存权限策略', () => saveSettings({ group_mode: mode.value, voice_replies: voice[1].checked, proactive: proactiveEnabled[1].checked, dry_run: dryRun[1].checked }), 'primary')])
  ]);
  const channels = table(['渠道', '场景', '可用能力'], [['OneBot', '私聊 / 群聊', '按服务器配置'], ['QQ 官方机器人', '私聊 / 群聊 / 频道', '受开放平台场景及审核权限限制']]);
  content.append(
    heading('权限与安全', '群聊默认仅在被提及时回复。敏感操作需要主人私聊授权。'),
    section('会话权限', form), section('渠道权限', channels),
    section('安全设置', notice('shield-check', '管理接口需要 Bearer 管理令牌。模型及 QQ 机器人密钥只从服务端环境变量读取。群聊上下文、人物记忆和会话历史严格按渠道与会话隔离。'))
  );
}

async function system(content) {
  const backup = button('导出数据库备份', async () => {
    const blob = await api('/backup');
    const url = URL.createObjectURL(blob);
    h('a', { href: url, download: 'dfybot-backup.sqlite' }).click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
  const file = input('', { type: 'file', accept: '.sqlite,.db,application/vnd.sqlite3' });
  const restore = button('恢复备份', async () => {
    if (!file.files?.[0]) { showToast('先选择备份文件'); return; }
    if (!confirm('恢复会覆盖当前数据库数据，确定继续？')) return;
    await api('/restore', { method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: file.files[0] });
    showToast('数据已恢复');
    await refresh();
  }, 'danger');
  const maintenance = button('清理过期数据', async () => { await api('/maintenance', { method: 'POST' }); showToast('清理完成'); });
  const tools = h('div', { class: 'row-actions system-tools' }, [backup, file, restore, maintenance]);
  const logs = await api('/traces?limit=200');
  const channels = [state.data.onebot_enabled ? 'OneBot' : '', state.data.official_enabled ? 'QQ 官方 Bot' : ''].filter(Boolean).join('、') || '未启用';
  content.append(
    heading('系统', '服务运行、数据维护与备份'),
    section('数据管理', tools),
    section('服务信息', table(['项目', '值'], [['渠道', channels], ['处理线程', state.data.workers], ['队列上限', state.data.queue_capacity], ['管理界面', '仅本机或反向代理']])),
    section('运行日志', traceList(logs, '暂无运行日志'))
  );
}

const views = { overview, chats, persona, memory, stickers, voice, proactive, permissions, system };

function wireShell() {
  $('#nav')?.addEventListener('click', event => {
    const target = event.target.closest('button[data-page]');
    if (target) go(target.dataset.page);
  });
  $('#menu')?.addEventListener('click', () => setNavOpen(!document.body.classList.contains('nav-open')));
  $('#navBackdrop')?.addEventListener('click', () => setNavOpen(false));
  document.addEventListener('keydown', event => { if (event.key === 'Escape') setNavOpen(false); });
  $('#toggle')?.addEventListener('click', guarded(() => saveSettings({ enabled: !state.data.enabled })));
  $('#dry')?.addEventListener('click', guarded(async () => { const settings = await api('/settings'); await saveSettings({ dry_run: !settings.dry_run }); }));
  $('#refresh')?.addEventListener('click', guarded(() => refresh()));
  $('#theme')?.addEventListener('click', toggleTheme);
  $('#logout')?.addEventListener('click', () => {
    state.token = '';
    sessionStorage.removeItem('aurabot-token');
    showLogin('');
  });
  $('#loginForm')?.addEventListener('submit', guarded(async event => {
    event.preventDefault();
    state.token = $('#token')?.value || '';
    sessionStorage.setItem('aurabot-token', state.token);
    await api('/status');
    $('#login')?.classList.add('hidden');
    $('#loginError').textContent = '';
    await refresh();
  }));
  applyTheme(document.documentElement.dataset.theme === 'light' ? 'light' : 'dark');
  hydrateIcons(document);
  if (state.token) $('#login')?.classList.add('hidden');
  else showLogin('');
  refresh({ quiet: true });
  setInterval(() => { if (state.token) refresh({ quiet: true, preserveEditor: true }); }, 30000);
}

wireShell();
